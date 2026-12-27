//! Bounded progress of the largest commands on the crafted and grown roots below
//! (section 12). This is shown for these cases and not proved for every valid command.
//! The format itself has exceptions where no maintenance makes room: a checkpoint
//! without a free place, and an insert into a tree with the most cells.
//!
//! [`attempt`] sends one identical command until it is published. If a maintenance
//! round leaves everything as it was that decides whether the command fits, and the
//! command is refused again, it fails at once with its numbers and not at a time limit.

use std::io::Write as _;
use std::sync::atomic::AtomicUsize;
use std::time::Instant;

use super::*;
use crate::format::{MAX_CHECKPOINT_PACKS, MAX_KEY, MAX_LEVEL, MAX_RECENT, WIDTH, WRITE_PAGE};
use crate::publish::HeadWrite;

mod seed;

use seed::{ABSENT, ABSENT_REVISIONS, Case, Fill, Leaves, MAX_CELLS, Removal, edge, pad};

/// Without another writer at most two rounds make room between two refusals of one
/// command: the first packs all recent roots, and the second moves all packs into the
/// checkpoint. The third finds nothing to do. Consolidation needs two packs in HEAD,
/// so it has no work either by then.
const MAX_ROUNDS: usize = 3;
/// Operations of one maintenance round.
const STEPS: usize = 3;
/// Units and different keys of a largest command.
const UNITS: usize = 16;
const KEYS: usize = 32;
/// Bytes that section 12 computes for the pages of a largest command.
const LARGEST_COMMAND: u64 = 3_031_102;
/// Recent and staged pages up to which section 12 lets another command join.
const JOIN_BYTES: usize = 950_272;
const JOIN_PAGES: usize = 670;
/// The setup of the case near the byte limit stops less than this below it.
const JOIN_TOLERANCE: usize = 7_000;

/// One command that can be sent again without any difference.
#[derive(Default)]
struct Command {
    /// Keys that earlier commands of the same revision insert.
    earlier: Vec<Vec<String>>,
    gets: Vec<String>,
    removes: Vec<String>,
    puts: Vec<String>,
    /// Bytes of each value.
    value: usize,
}

impl Command {
    /// The largest command for these leaves. `place` is the cell of a full leaf after
    /// which it inserts, so commands with different places write different keys.
    fn largest(leaves: &Leaves, place: &str) -> Self {
        let thin: Vec<_> = leaves.thin.iter().map(|(leaf, _)| leaf).collect();
        let puts: Vec<_> = leaves
            .full
            .iter()
            .map(|leaf| pad(&format!("{leaf}{place}"), "n"))
            .collect();
        let removes: Vec<_> = thin
            .iter()
            .map(|leaf| pad(&format!("{leaf}0"), "m"))
            .collect();
        // Absent keys on the same paths use up the rest of the key limit.
        let mut gets = Vec::new();
        for cell in ["1", "2"] {
            for leaf in leaves.full.iter().chain(thin.iter().copied()) {
                gets.push(pad(&format!("{leaf}{cell}"), "n"));
            }
        }
        gets.truncate(KEYS - puts.len() - 2 * removes.len());
        let command = Self {
            gets,
            removes,
            puts,
            value: MAX_VALUE,
            ..Self::default()
        };
        assert_eq!((command.units(), command.keys()), (UNITS, KEYS));
        command
    }

    /// Sixteen inserts of the longest keys and values into both trees.
    fn inserts(number: usize) -> Self {
        let puts = (0..UNITS)
            .map(|at| {
                let prefix = if at % 2 == 0 { "kv/" } else { "zz/" };
                pad(&format!("{prefix}{at:02}{number:03}"), "k")
            })
            .collect();
        Self {
            puts,
            value: MAX_VALUE,
            ..Self::default()
        }
    }

    fn units(&self) -> usize {
        self.puts.len() + 2 * self.removes.len()
    }

    fn keys(&self) -> usize {
        self.gets.len() + self.units()
    }

    fn bytes(&self) -> usize {
        let keys = self.gets.iter().chain(&self.removes).chain(&self.puts);
        keys.map(String::len).sum::<usize>() + self.puts.len() * self.value
    }
}

async fn insert(txn: &mut PointTxn, keys: &[String], value: usize) -> Result<()> {
    for key in keys {
        txn.put_with_expiry(key, vec![255; value], i64::MAX).await?;
    }
    Ok(())
}

/// What [`attempt`] needs from an engine.
trait Engine {
    fn authority(&self) -> &Authority;
    async fn send(&self, command: &Command) -> Result<Token>;
    /// One of the [`STEPS`] operations of a maintenance round.
    async fn maintain(&self, step: usize) -> Result<()>;
}

impl Engine for Authority {
    fn authority(&self) -> &Authority {
        self
    }

    async fn send(&self, command: &Command) -> Result<Token> {
        let mut txn = self.begin_points().await?;
        for keys in &command.earlier {
            insert(&mut txn, keys, command.value).await?;
            txn.next_command()?;
        }
        for key in &command.gets {
            assert_eq!(txn.get(key).await?, None);
        }
        for key in &command.removes {
            txn.remove(key).await?;
        }
        insert(&mut txn, &command.puts, command.value).await?;
        Ok(txn.publish().await?.0)
    }

    async fn maintain(&self, step: usize) -> Result<()> {
        match step {
            0 => self.pack_with_checkpoint().await?,
            1 => self.checkpoint().await?,
            _ => self.consolidate().await?,
        };
        Ok(())
    }
}

/// Everything in HEAD that decides whether a command fits. A write that changes only
/// the write counter, the attempt or the name of an object makes no room.
#[derive(Debug, PartialEq)]
struct Room {
    /// Bytes of HEAD with a fixed write counter.
    bytes: usize,
    recent: Vec<u64>,
    pages: BTreeMap<String, usize>,
    /// Revisions and sizes of each pack.
    packs: Vec<[u64; 4]>,
    /// Level, packs, revisions and page size of the checkpoint.
    checkpoint: Option<(u8, [u64; 4])>,
}

impl Room {
    async fn of(authority: &Authority) -> Self {
        let mut head = authority.pin().await.unwrap().head;
        head.metadata.write.sequence = 1;
        let bytes = head.encode().unwrap().len();
        let pages = head.pages().iter();
        let fields = &head.metadata;
        Self {
            bytes,
            recent: fields.recent.iter().map(|root| root.revision).collect(),
            pages: pages
                .map(|(name, page)| (name.clone(), page.len()))
                .collect(),
            packs: fields
                .packs
                .iter()
                .map(|pack| [pack.first, pack.last, pack.bytes, pack.index_bytes])
                .collect(),
            checkpoint: fields
                .checkpoint
                .as_ref()
                .map(|top| (top.level, [top.count, top.first, top.last, top.bytes])),
        }
    }
}

enum Failure {
    /// Any refusal except a temporary one. Maintenance was not tried for it.
    Refused(Error),
    /// Still refused as temporary when maintenance could not help any more.
    Stuck(String),
}

/// Sends `command` until it is published. Returns its token and the number of
/// maintenance rounds that it needed.
async fn attempt(
    root: &impl Engine,
    command: &Command,
) -> std::result::Result<(Token, usize), Failure> {
    let mut rounds = 0;
    let mut changed = true;
    loop {
        let refusal = match root.send(command).await {
            Ok(token) => return Ok((token, rounds)),
            Err(error @ Error::Backpressure(_)) => error,
            Err(error) => return Err(Failure::Refused(error)),
        };
        if !changed || rounds == MAX_ROUNDS {
            let state = describe(root.authority(), command).await;
            return Err(Failure::Stuck(format!(
                "no progress: \"{refusal}\" after {rounds} maintenance rounds, \
                 last round made a change: {changed}; {state}"
            )));
        }
        changed = maintain(root).await;
        rounds += 1;
    }
}

/// [`attempt`] for a command that must be published.
async fn progress(authority: &Authority, command: &Command) -> (Token, usize) {
    match attempt(authority, command).await {
        Ok(done) => done,
        Err(Failure::Refused(error)) => panic!("refused as permanent: {error}"),
        Err(Failure::Stuck(report)) => panic!("{report}"),
    }
}

/// One maintenance round: operations until one changes the [`Room`] of HEAD. Returns
/// whether any did.
async fn maintain(root: &impl Engine) -> bool {
    let before = Room::of(root.authority()).await;
    for step in 0..STEPS {
        match root.maintain(step).await {
            Ok(()) | Err(Error::Backpressure(_)) => {}
            Err(error) => panic!("maintenance failed: {error}"),
        }
        if Room::of(root.authority()).await != before {
            return true;
        }
    }
    false
}

async fn describe(authority: &Authority, command: &Command) -> String {
    let head = authority.pin().await.unwrap().head;
    let fields = &head.metadata;
    let packs: Vec<_> = fields.packs.iter().map(|pack| pack.bytes).collect();
    format!(
        "HEAD {} of {MAX_HEAD} bytes, {} pages, {} recent roots, {} packs of {packs:?} bytes, \
         {} packs in the checkpoint; command {} units, {} keys, {} bytes",
        head.encode().unwrap().len(),
        head.pages().len(),
        fields.recent.len(),
        packs.len(),
        fields.checkpoint.as_ref().map_or(0, |top| top.count),
        command.units(),
        command.keys(),
        command.bytes(),
    )
}

/// Level and packs of the checkpoint, and the entries of its rightmost leaf.
async fn checkpoint(authority: &Authority) -> (u8, u64, usize) {
    let authority = authority.cold();
    let mut session = authority.pin().await.unwrap();
    let Some(top) = session.head.metadata.checkpoint.clone() else {
        return (0, 0, 0);
    };
    let mut next = top.clone();
    loop {
        let page = authority.checkpoint_page(&next, &mut session).await;
        next = match page.unwrap().as_ref() {
            CheckpointPage::Leaf(packs) => return (top.level, top.count, packs.len()),
            CheckpointPage::Branch(children) => children.last().unwrap().clone(),
        };
    }
}

/// A cold session with room to read whole trees.
async fn reader(authority: &Authority) -> (Authority, Session) {
    let authority = authority.cold();
    let mut session = authority.pin().await.unwrap();
    session.budget = Budget {
        reads: u64::MAX,
        bytes: u64::MAX,
    };
    (authority, session)
}

/// Reads all pages of both trees and checks their size. References to the revisions
/// before `absent` are left alone. Returns the number of pages.
async fn walk(authority: &Authority, root: &Root, absent: u64) -> usize {
    let (authority, mut session) = reader(authority).await;
    let mut pages = 0;
    for tree in root.trees() {
        let mut open = vec![tree.clone()];
        while let Some(page) = open.pop() {
            if page.revision < absent {
                continue;
            }
            pages += 1;
            assert!(page.bytes <= WRITE_PAGE as u64);
            let (entries, least) = match authority.page(&page, &mut session).await.unwrap().as_ref()
            {
                Node::Leaf(cells) => (cells.len(), 4),
                Node::Branch(children) => {
                    open.extend(children.iter().cloned());
                    (children.len(), 8)
                }
            };
            let least = if page == *tree { 2 } else { least };
            assert!((least..=WIDTH).contains(&entries), "level {}", page.level);
        }
    }
    pages
}

/// Entries of each page on the path to `key`, from the leaf up.
async fn path_sizes(authority: &Authority, tree: &Ref, key: &str) -> Vec<usize> {
    let (authority, mut session) = reader(authority).await;
    let mut sizes = Vec::new();
    let mut page = tree.clone();
    loop {
        let node = authority.page(&page, &mut session).await.unwrap();
        match node.as_ref() {
            Node::Leaf(cells) => {
                sizes.push(cells.len());
                sizes.reverse();
                return sizes;
            }
            Node::Branch(children) => {
                sizes.push(children.len());
                page = children[tree::child_for(children, key)].clone();
            }
        }
    }
}

/// Checks each page below the root on the path of one removal.
fn check_removal(removal: Removal, sizes: &[usize]) {
    for (level, size) in sizes[..sizes.len() - 1].iter().enumerate() {
        let expected = match (removal.share.map(usize::from), level) {
            // Nothing was lost below this page.
            (Some(share), level) if share < level => 8..=8,
            // 3 large cells and 16 smaller ones, cut where the bytes are closest.
            (Some(0), 0) => 8..=9,
            // 7 and 16 children, cut in the middle.
            (Some(share), level) if share == level => 11..=12,
            // 3 and 4 cells, or 7 and 8 children, in one page.
            (_, 0) => 7..=7,
            _ => 15..=15,
        };
        assert!(expected.contains(size), "{removal:?}: {sizes:?}");
    }
}

/// Writes past the capture of the test harness, so that a CI log has the numbers.
fn note(line: &str) {
    let line = format!("progress: {line}\n");
    std::io::stderr().write_all(line.as_bytes()).unwrap();
}

/// No read may ask for an object that [`seed`] left out.
fn check_reads(backend: &Backend) {
    let ranges = std::mem::take(&mut *backend.ranges.lock().unwrap());
    assert!(!ranges.is_empty());
    assert!(ranges.iter().all(|(path, _)| !path.contains(ABSENT)));
}

/// Sends the largest command to the root of `case` and checks what was published.
async fn check(case: Case) {
    let started = Instant::now();
    let (backend, authority, leaves) = edge(&case).await;
    let mut command = Command::largest(&leaves, "8");
    if case.extra {
        command.earlier = earlier_commands(&authority, &leaves.extra).await;
    }
    let before = authority.pin().await.unwrap().head.metadata.current;
    let (level, listed, _) = checkpoint(&authority).await;
    let seeded = started.elapsed();
    backend.counts.reset();
    let (token, rounds) = progress(&authority, &command).await;
    let sent = started.elapsed() - seeded;

    // Only a commit that finds all 16 places used is refused, and one round is enough.
    let full = case.packs == MAX_PACKS;
    assert_eq!(rounds, usize::from(full));
    // A pack and HEAD. The round before it wrote a checkpoint, a pack and HEAD.
    assert_eq!(backend.counts.snapshot()[4], if full { 5 } else { 2 });
    let head = authority.pin().await.unwrap().head.metadata;
    assert_eq!(head.packs.len(), if full { 2 } else { case.packs + 1 });
    assert!(head.recent.is_empty());
    if full {
        // A full checkpoint page stays, and a new one starts on its right.
        let last = (case.tail + MAX_PACKS - 1) % 128 + 1;
        let expected = (1, listed + MAX_PACKS as u64, last);
        assert_eq!(checkpoint(&authority).await, expected);
    } else {
        assert_eq!(checkpoint(&authority).await, (level, listed, case.tail));
    }
    let pack = head.packs.last().unwrap();
    assert!(pack.bytes >= case.least, "{} bytes", pack.bytes);
    if full {
        // This pack has the pages of the command and nothing else.
        assert!(pack.bytes - pack.index_bytes <= LARGEST_COMMAND);
    }

    // Every change was made, on every level.
    assert_eq!(token.revision(), before.revision + 1);
    let cells = |root: &Root| root.catalog.count + root.records.count;
    let earlier: usize = command.earlier.iter().map(Vec::len).sum();
    assert_eq!(
        cells(&token.root) + command.removes.len() as u64,
        cells(&before) + (command.puts.len() + earlier) as u64
    );
    assert!(token.root.trees().iter().all(|t| t.level == case.after));
    let changed = command.puts.iter().chain(&command.removes);
    let keys: Vec<_> = changed.map(String::as_str).collect();
    let cold = authority.cold();
    let (values, _) = cold.get_many_at(&token, &keys).await.unwrap();
    let (put, removed) = values.split_at(command.puts.len());
    assert!(
        put.iter()
            .all(|v| v.as_ref() == Some(&vec![255; MAX_VALUE]))
    );
    assert!(removed.iter().all(Option::is_none));
    for ((_, removal), key) in leaves.thin.iter().zip(&command.removes) {
        let sizes = path_sizes(&authority, token.tree(key), key).await;
        check_removal(*removal, &sizes);
    }
    let absent = if case.stored { 0 } else { ABSENT_REVISIONS };
    let pages = walk(&authority, &token.root, absent).await;

    if !full && !case.extra && !leaves.full.is_empty() {
        // The commit took the last place, so the next one meets 16 packs and no
        // recent roots. Then a checkpoint alone makes room.
        let next = Command::largest(&leaves, "4");
        assert_eq!(progress(&authority, &next).await.1, 1);
        let head = authority.pin().await.unwrap().head.metadata;
        assert_eq!(head.packs.len(), 1);
        // 128 full and 16 new entries.
        let count = listed + MAX_PACKS as u64;
        assert_eq!(checkpoint(&authority).await, (1, count, MAX_PACKS));
    }
    check_reads(&backend);
    let fill = if case.stored {
        "real commits".to_owned()
    } else {
        format!("{:?}", case.fill)
    };
    note(&format!(
        "{}, {}, {} packs, last checkpoint page {}: {rounds} rounds, pack {} bytes, \
         {pages} pages read, seed {} ms, command {} ms, all {} ms",
        case.name,
        fill,
        case.packs,
        case.tail,
        pack.bytes,
        seeded.as_millis(),
        sent.as_millis(),
        started.elapsed().as_millis(),
    ));
}

/// Commands for the start of a revision, up to at most [`JOIN_TOLERANCE`] bytes below
/// the byte limit for joining. This says nothing about the page limit.
///
/// A cut can add references on several levels, so one insert may take more than the
/// tolerance. Then the engine may rightly refuse to open the next command. That is a
/// failure of this setup and not of the largest command, and the message says so.
async fn earlier_commands(authority: &Authority, leaves: &[String]) -> Vec<Vec<String>> {
    let mut txn = authority.begin_points().await.unwrap();
    let mut commands = Vec::new();
    let mut number = 0;
    loop {
        let mut pages = authority.staged_pages(&txn.trees, &txn.session).unwrap();
        pages.extend(txn.session.head.pages().clone());
        assert!(pages.len() <= JOIN_PAGES, "SETUP failed: too many pages");
        let bytes: usize = pages.values().map(Bytes::len).sum();
        let Some(room) = JOIN_BYTES.checked_sub(bytes) else {
            panic!("SETUP failed: {bytes} bytes are above the joining limit");
        };
        let count = (room / JOIN_TOLERANCE).min(UNITS);
        if count == 0 {
            return commands;
        }
        let keys: Vec<_> = (number..number + count)
            .map(|at| pad(&format!("{}8{at:03}", leaves[at % leaves.len()]), "n"))
            .collect();
        number += count;
        let mut done = insert(&mut txn, &keys, MAX_VALUE).await;
        if done.is_ok() {
            done = txn.next_command().map(|_| ());
        }
        if let Err(error) = done {
            panic!(
                "SETUP failed, the largest command was not sent: {error} after {} earlier \
                 commands, with {room} bytes left before the last one",
                commands.len()
            );
        }
        commands.push(keys);
    }
}

const fn joined(last: bool) -> Removal {
    Removal { share: None, last }
}
const fn shared(level: u8, last: bool) -> Removal {
    Removal {
        share: Some(level),
        last,
    }
}

/// Sixteen inserts that cut a full page on every level of trees of the last level.
const INSERTS: Case = Case {
    name: "inserts",
    level: MAX_LEVEL,
    after: MAX_LEVEL,
    width: 8,
    full: 4,
    paths: 2,
    removals: &[],
    extra: false,
    most_cells: false,
    stored: false,
    fill: Fill::Bytes,
    packs: MAX_PACKS,
    tail: 128,
    least: 2_500_000,
};
/// Eight removals that join two pages on every level.
const REMOVALS: Case = Case {
    name: "removals that join",
    full: 0,
    removals: &[joined(false); 4],
    least: 1_100_000,
    ..INSERTS
};

#[tokio::test]
async fn the_largest_inserts_pass_a_head_full_of_bytes_with_sixteen_packs() {
    // The next checkpoint fills its last page exactly.
    check(Case {
        tail: 112,
        ..INSERTS
    })
    .await;
}

#[tokio::test]
async fn the_largest_inserts_take_the_last_place_and_pass_again_after_a_checkpoint() {
    check(Case {
        packs: MAX_PACKS - 1,
        ..INSERTS
    })
    .await;
}

#[tokio::test]
async fn the_largest_inserts_that_raise_both_trees_pass_a_head_full_of_pages() {
    // The next checkpoint fills one page and starts another.
    check(Case {
        name: "inserts that add a level",
        level: MAX_LEVEL - 1,
        width: WIDTH,
        fill: Fill::Pages,
        tail: 120,
        least: 2_200_000,
        ..INSERTS
    })
    .await;
}

/// The earlier commands end less than [`JOIN_TOLERANCE`] bytes below the byte limit.
#[tokio::test]
async fn the_largest_inserts_still_fit_behind_a_revision_near_the_joining_byte_limit() {
    check(Case {
        name: "inserts near the joining byte limit",
        extra: true,
        packs: MAX_PACKS - 1,
        least: 3_400_000,
        ..INSERTS
    })
    .await;
}

#[tokio::test]
async fn the_largest_removals_pass_a_head_full_of_pages_with_sixteen_packs() {
    check(Case {
        fill: Fill::Pages,
        ..REMOVALS
    })
    .await;
}

#[tokio::test]
async fn the_largest_removals_from_last_children_join_the_left_siblings() {
    check(Case {
        name: "removals that join on the left",
        removals: const { &[joined(true); 4] },
        packs: MAX_PACKS - 1,
        ..REMOVALS
    })
    .await;
}

/// The union is too large for one page, so the two siblings share it: once for leaves,
/// and for branches at the lowest, a middle and the highest level.
#[tokio::test]
async fn the_largest_removals_that_share_with_siblings_pass_eight_recent_roots() {
    check(Case {
        name: "removals that share",
        removals: const {
            &[
                shared(0, false),
                shared(1, true),
                shared(3, false),
                shared(6, true),
            ]
        },
        fill: Fill::Roots,
        least: 900_000,
        ..REMOVALS
    })
    .await;
    check(Case {
        name: "removals that share leaves on the left",
        removals: const {
            &[
                shared(0, true),
                shared(1, false),
                shared(5, true),
                shared(6, false),
            ]
        },
        fill: Fill::Roots,
        packs: MAX_PACKS - 1,
        least: 900_000,
        ..REMOVALS
    })
    .await;
}

#[tokio::test]
async fn the_largest_mixed_command_passes_eight_recent_roots_with_sixteen_packs() {
    check(Case {
        name: "8 inserts and 4 removals",
        full: 2,
        removals: const { &[joined(false); 2] },
        fill: Fill::Roots,
        least: 1_800_000,
        ..INSERTS
    })
    .await;
}

/// Removals need no free cell. An insert into the same root is refused.
#[tokio::test]
async fn the_largest_removals_pass_in_trees_with_the_most_cells() {
    let case = Case {
        name: "removals at the cell limit",
        width: 9,
        most_cells: true,
        ..REMOVALS
    };
    let (_, authority, leaves) = edge(&case).await;
    let root = authority.pin().await.unwrap().head.metadata.current;
    assert!(root.trees().iter().all(|tree| tree.count == MAX_CELLS));
    let mut txn = authority.begin_points().await.unwrap();
    let key = pad(&format!("{}1", leaves.thin[0].0), "n");
    assert!(matches!(
        txn.put(&key, vec![1]).await,
        Err(Error::Backpressure("the tree is full"))
    ));
    check(case).await;
}

/// Trees of 5 levels with every page stored, below 128 real packs in the checkpoint.
/// The next checkpoint puts a new root above its full page.
#[tokio::test]
async fn the_largest_mixed_command_passes_on_a_root_that_is_stored_completely() {
    check(Case {
        name: "12 inserts and 2 removals, all stored",
        level: 4,
        after: 4,
        width: 3,
        full: 1,
        paths: 6,
        removals: const { &[joined(false)] },
        stored: true,
        least: 1_100_000,
        ..INSERTS
    })
    .await;
}

/// The same without any crafted page, from the first commit on.
#[tokio::test]
async fn large_commands_in_a_row_never_need_more_than_one_round() {
    let (_, _, authority) = open().await;
    let mut refused = 0;
    let mut last = None;
    for number in 0..28 {
        let (token, rounds) = progress(&authority, &Command::inserts(number)).await;
        assert!(rounds <= 1);
        refused += rounds;
        last = Some(token);
    }
    assert!(refused >= 1, "HEAD never had 16 packs");
    let token = last.unwrap();
    assert_eq!(token.revision(), 28);
    let value = read(&authority, &token, &Command::inserts(0).puts[0]).await;
    assert_eq!(value.unwrap(), vec![255; MAX_VALUE]);
}

#[tokio::test]
async fn a_command_above_a_limit_is_permanent_and_gets_no_maintenance() {
    let (backend, _, authority) = open().await;
    // HEAD ends with 16 packs, so maintenance has work to do.
    let mut commits = 0;
    while !matches!(
        authority.send(&Command::inserts(commits % 2)).await,
        Err(Error::Backpressure(_))
    ) {
        commits += 1;
        assert!(commits <= MAX_PACKS * (MAX_RECENT + 1));
    }
    let names = |count: usize| (0..count).map(|at| format!("kv/new{at:02}")).collect();
    let refused = [
        Command {
            puts: names(1),
            value: MAX_VALUE + 1,
            ..Command::default()
        },
        Command {
            puts: vec![format!("{}k", pad("kv/", "k"))],
            ..Command::default()
        },
        Command {
            puts: names(UNITS + 1),
            ..Command::default()
        },
        // One key, but every change of it counts.
        Command {
            puts: vec!["kv/new".to_owned(); UNITS + 1],
            ..Command::default()
        },
        Command {
            removes: names(UNITS / 2),
            puts: vec!["zz/new".to_owned()],
            ..Command::default()
        },
        Command {
            gets: names(KEYS + 1),
            ..Command::default()
        },
    ];
    for (number, command) in refused.iter().enumerate() {
        backend.counts.reset();
        let result = attempt(&authority, command).await;
        assert!(
            matches!(result, Err(Failure::Refused(Error::Limit(_)))),
            "command {number}"
        );
        // One HEAD read is one attempt. A maintenance round would read it again.
        let [heads, .., puts, _, _] = backend.counts.snapshot();
        assert_eq!((heads, puts), (1, 0), "command {number}");
    }
    let (_, rounds) = progress(&authority, &Command::inserts(commits % 2)).await;
    assert_eq!(rounds, 1, "maintenance had work to do all the time");
}

/// What the maintenance of [`TooLarge`] does.
#[derive(Clone, Copy, Debug)]
enum Upkeep {
    Nothing,
    /// Writes HEAD with a new counter and attempt, and changes nothing else.
    Counter,
    /// Makes some change every time, which never helps.
    Endless,
}

/// An engine that finds one command too large for a pack, whatever maintenance does.
/// The real one has no such state, so only a double can show that the helper sees it.
struct TooLarge {
    authority: Authority,
    upkeep: Upkeep,
    sent: AtomicUsize,
}

impl Engine for TooLarge {
    fn authority(&self) -> &Authority {
        &self.authority
    }

    async fn send(&self, _: &Command) -> Result<Token> {
        self.sent.fetch_add(1, Ordering::SeqCst);
        Err(Error::Backpressure("pack is full"))
    }

    async fn maintain(&self, _: usize) -> Result<()> {
        match self.upkeep {
            Upkeep::Nothing => {}
            Upkeep::Counter => raise_counter(&self.authority).await,
            Upkeep::Endless => {
                put(&self.authority, "kv/a", "again").await;
            }
        }
        Ok(())
    }
}

/// Writes HEAD again with the next counter and no other change.
async fn raise_counter(authority: &Authority) {
    let mut session = authority.pin().await.unwrap();
    session.head.begin_write(&new_id()).unwrap();
    let bytes = session.head.encode().unwrap();
    let version = session.version.clone();
    let write = authority
        .write_head(bytes, &version, &mut session.work)
        .await;
    assert!(matches!(write, HeadWrite::Selected(_)));
}

/// The owner's case: the identical command stays too large, and maintenance makes no
/// room. A HEAD write by itself is no progress and does not end the round early.
#[tokio::test]
async fn a_command_that_stays_too_large_fails_as_soon_as_maintenance_makes_no_room() {
    // (maintenance, rounds, commands sent, HEAD writes). These are plain numbers, so
    // that a higher limit in the helper fails here.
    for (upkeep, rounds, sent, writes) in [
        (Upkeep::Nothing, 1, 2, 0),
        (Upkeep::Counter, 1, 2, 3),
        (Upkeep::Endless, 3, 4, 3),
    ] {
        let (_, _, authority) = open().await;
        put(&authority, "kv/a", "first").await;
        // From 9 the next write makes the counter, and so HEAD, one byte longer.
        for _ in 0..7 {
            raise_counter(&authority).await;
        }
        let before = authority.pin().await.unwrap().head.metadata.write.sequence;
        assert_eq!(before, 9);
        let root = TooLarge {
            authority,
            upkeep,
            sent: AtomicUsize::new(0),
        };
        let Err(Failure::Stuck(report)) = attempt(&root, &Command::inserts(0)).await else {
            panic!("{upkeep:?}: the helper did not notice");
        };
        assert_eq!(root.sent.load(Ordering::SeqCst), sent, "{upkeep:?}");
        let head = root.authority.pin().await.unwrap().head;
        assert_eq!(head.metadata.write.sequence, before + writes, "{upkeep:?}");
        let changed = matches!(upkeep, Upkeep::Endless);
        let size = UNITS * (MAX_KEY + MAX_VALUE);
        for part in [
            format!("no progress: \"backpressure: pack is full\" after {rounds} maintenance"),
            format!("last round made a change: {changed}"),
            format!("HEAD {} of 262144 bytes", head.encode().unwrap().len()),
            format!("{} recent roots, 0 packs of []", head.metadata.recent.len()),
            format!("command 16 units, 16 keys, {size} bytes"),
        ] {
            assert!(report.contains(&part), "{part} is not in: {report}");
        }
    }
}

/// The last place of the checkpoint can be used. After it the real engine has no way
/// forward, and the helper must say so.
///
/// Only the right edge of this checkpoint is stored, which is all that a command or a
/// new checkpoint reads: the current trees are newer than the absent packs.
#[tokio::test]
async fn the_last_checkpoint_place_is_used_and_then_the_root_fails_at_once() {
    let (backend, storage, authority) = open().await;
    let scope = authority.scope();
    seed::start_after(&storage, &authority, |push| {
        let packs = (0..127).map(|at| seed::absent_pack(scope, MAX_CHECKPOINT_PACKS - 128 + at));
        let mut edge = push(CheckpointPage::Leaf(packs.collect()));
        for level in [0_u8, 1] {
            let entries = 128_u64.pow(u32::from(level) + 1);
            let left = (MAX_CHECKPOINT_PACKS / entries - 128..MAX_CHECKPOINT_PACKS / entries - 1)
                .map(|at| seed::absent_pointer(scope, level, at));
            let mut children: Vec<_> = left.collect();
            children.push(edge);
            edge = push(CheckpointPage::Branch(children));
        }
        edge
    })
    .await;
    let last = (2, MAX_CHECKPOINT_PACKS - 1, 127);
    assert_eq!(checkpoint(&authority).await, last);

    // Commands pass while they fit in HEAD, and one of them can still use a pack.
    let mut sent = 0;
    let report = loop {
        backend.counts.reset();
        match attempt(&authority, &Command::inserts(sent)).await {
            Ok((_, rounds)) => assert_eq!(rounds, 0),
            Err(Failure::Stuck(report)) => break report,
            Err(Failure::Refused(error)) => panic!("refused as permanent: {error}"),
        }
        sent += 1;
        assert!(sent < MAX_RECENT);
    };
    // The first round moved that pack into the checkpoint. The second found nothing.
    assert_eq!(backend.counts.snapshot()[4], 2);
    let expected = (2, MAX_CHECKPOINT_PACKS, 128);
    assert_eq!(checkpoint(&authority).await, expected);
    for part in [
        "no progress: \"backpressure: the checkpoint is full\" after 2 maintenance rounds",
        "last round made a change: false",
        "0 packs of [] bytes, 2097152 packs in the checkpoint",
    ] {
        assert!(report.contains(part), "{part} is not in: {report}");
    }
    let token = authority.capture_current().await.unwrap().token().clone();
    let value = read(&authority, &token, &Command::inserts(0).puts[0]).await;
    assert_eq!(value.unwrap(), vec![255; MAX_VALUE]);
    check_reads(&backend);
}
