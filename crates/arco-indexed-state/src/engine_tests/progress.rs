//! Every valid command makes progress after bounded maintenance (section 12).
//!
//! [`attempt`] sends one identical command until it is published. It gives up at once
//! when maintenance has nothing left to do and the command is still refused, so an
//! engine that is stuck fails here with its numbers and not at a time limit.
//!
//! The largest commands need trees of 8 levels, which would hold millions of rows.
//! [`Seed`] writes only the pages that a command can touch. All their other children
//! are references with the counts and key lengths of a valid tree, and no test reads
//! them.

use std::io::Write as _;
use std::time::Instant;

use super::*;
use crate::format::{
    Cell, CheckpointWriter, MAX_CHECKPOINT_PACKS, MAX_HEAD_PAGES, MAX_KEY, MAX_LEVEL, MAX_PACK,
    MAX_RECENT, WIDTH, WRITE_PAGE,
};

/// Without another writer at most two rounds change HEAD between two refusals of one
/// command: the first packs all recent roots, and the second moves all packs into the
/// checkpoint. The third finds nothing to do. Consolidation needs two packs in HEAD,
/// so it has no work either by then.
const MAX_ROUNDS: usize = 3;
/// Units and different keys of a largest command.
const UNITS: usize = 16;
const KEYS: usize = 32;
/// Bytes that section 12 computes for the pages of a largest command.
const LARGEST_COMMAND: u64 = 3_031_102;

/// One command that can be sent again without any difference.
#[derive(Default)]
struct Command {
    gets: Vec<String>,
    removes: Vec<String>,
    puts: Vec<String>,
    /// Bytes of each value.
    value: usize,
}

impl Command {
    /// The largest command for these leaves. `place` is the cell of a full leaf after
    /// which it inserts, so commands with different places write different keys.
    fn largest(seeded: &Leaves, place: &str) -> Self {
        let puts: Vec<_> = seeded
            .full
            .iter()
            .map(|leaf| pad(&format!("{leaf}{place}"), "n"))
            .collect();
        let removes: Vec<_> = seeded
            .thin
            .iter()
            .map(|leaf| pad(&format!("{leaf}0"), "m"))
            .collect();
        // Absent keys on the same paths use up the rest of the key limit.
        let gets = ["1", "2"]
            .iter()
            .flat_map(|cell| {
                let leaves = seeded.full.iter().chain(&seeded.thin);
                leaves.map(move |leaf| pad(&format!("{leaf}{cell}"), "n"))
            })
            .take(KEYS - puts.len() - 2 * removes.len())
            .collect();
        let command = Self {
            gets,
            removes,
            puts,
            value: MAX_VALUE,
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

    async fn send(&self, authority: &Authority) -> Result<Token> {
        let mut txn = authority.begin_points().await?;
        for key in &self.gets {
            assert_eq!(txn.get(key).await?, None);
        }
        for key in &self.removes {
            txn.remove(key).await?;
        }
        for key in &self.puts {
            txn.put_with_expiry(key, vec![255; self.value], i64::MAX)
                .await?;
        }
        Ok(txn.publish().await?.0)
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
    authority: &Authority,
    command: &Command,
) -> std::result::Result<(Token, usize), Failure> {
    let mut rounds = 0;
    let mut changed = true;
    loop {
        let refusal = match command.send(authority).await {
            Ok(token) => return Ok((token, rounds)),
            Err(error @ Error::Backpressure(_)) => error,
            Err(error) => return Err(Failure::Refused(error)),
        };
        if !changed || rounds == MAX_ROUNDS {
            let state = describe(authority, command).await;
            return Err(Failure::Stuck(format!(
                "no progress: \"{refusal}\" after {rounds} maintenance rounds, \
                 last round changed HEAD: {changed}; {state}"
            )));
        }
        changed = maintain(authority).await;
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

/// One maintenance round: the first operation that has something to do. Returns
/// whether HEAD changed, which every HEAD write shows in its sequence.
async fn maintain(authority: &Authority) -> bool {
    let before = sequence(authority).await;
    for step in 0..3 {
        let done = match step {
            0 => authority.pack_with_checkpoint().await,
            1 => authority.checkpoint().await,
            _ => authority.consolidate().await,
        };
        match done {
            Ok(_) | Err(Error::Backpressure(_)) => {}
            Err(error) => panic!("maintenance failed: {error}"),
        }
        if sequence(authority).await != before {
            return true;
        }
    }
    false
}

async fn sequence(authority: &Authority) -> u64 {
    let session = authority.pin().await.unwrap();
    session.head.metadata.write.sequence
}

async fn describe(authority: &Authority, command: &Command) -> String {
    let head = authority.pin().await.unwrap().head;
    let fields = &head.metadata;
    format!(
        "HEAD {} of {MAX_HEAD} bytes, {} pages, {} recent roots, {} packs, \
         {} packs in the checkpoint; command {} units, {} keys, {} bytes",
        head.encode().unwrap().len(),
        head.pages().len(),
        fields.recent.len(),
        fields.packs.len(),
        fields.checkpoint.as_ref().map_or(0, |top| top.count),
        command.units(),
        command.keys(),
        command.bytes(),
    )
}

/// A key of the greatest length that starts with `prefix`.
fn pad(prefix: &str, fill: &str) -> String {
    format!("{prefix}{}", fill.repeat(MAX_KEY - prefix.len()))
}

/// Key prefixes of the leaves that a largest command changes.
#[derive(Default)]
struct Leaves {
    full: Vec<String>,
    thin: Vec<String>,
}

/// Writes the pages of one crafted revision.
struct Seed<'a> {
    scope: &'a str,
    revision: u64,
    pages: Pages,
    leaves: Leaves,
}

impl<'a> Seed<'a> {
    fn new(scope: &'a str, revision: u64) -> Self {
        Self {
            scope,
            revision,
            pages: Pages::new(),
            leaves: Leaves::default(),
        }
    }

    fn page(&mut self, node: &Node) -> Ref {
        let (page, bytes) = format::encode_page(self.scope, node, self.revision).unwrap();
        self.pages.insert(page.digest.clone(), bytes);
        page
    }

    fn cell(&self, value: usize) -> Cell {
        Cell {
            generation: self.revision,
            expires_at_ms: None,
            value: vec![7; value],
            object: None,
        }
    }

    /// A page that no command here reads, with the fewest cells of its level.
    fn distant(&self, prefix: &str, level: u8) -> Ref {
        Ref {
            digest: format::digest(self.scope, "page", prefix.as_bytes()),
            bytes: 20_000,
            level,
            count: 4 * 8_u64.pow(u32::from(level)),
            revision: self.revision,
            first: pad(prefix, "0"),
            last: pad(prefix, "z"),
        }
    }

    fn leaf(&self, prefix: &str, cells: usize, value: usize) -> Node {
        Node::Leaf(
            (0..cells)
                .map(|at| (pad(&format!("{prefix}{at:x}"), "m"), self.cell(value)))
                .collect(),
        )
    }

    /// A page with no room at all, so that an insert below it cuts every level.
    /// `paths` of its children are full pages too, and each of them has one path.
    fn full(&mut self, prefix: &str, level: u8, paths: usize) -> Ref {
        if level == 0 {
            self.leaves.full.push(prefix.to_owned());
            let room = WRITE_PAGE - encode(&self.leaf(prefix, WIDTH, 0)).unwrap().len();
            let leaf = self.leaf(prefix, WIDTH, room / WIDTH / 4 * 3);
            return self.page(&leaf);
        }
        let children = (0..WIDTH)
            .map(|at| {
                let child = format!("{prefix}{at:x}");
                if at < paths {
                    self.full(&child, level - 1, 1)
                } else {
                    self.distant(&child, level - 1)
                }
            })
            .collect();
        self.page(&Node::Branch(children))
    }

    /// A page with the fewest entries. A removal on its `path` joins two siblings on
    /// every level, so the sibling on each level is written as well.
    fn thin(&mut self, prefix: &str, level: u8, path: bool) -> Ref {
        if level == 0 {
            if path {
                self.leaves.thin.push(prefix.to_owned());
            }
            let leaf = self.leaf(prefix, 4, MAX_VALUE);
            return self.page(&leaf);
        }
        let children = (0..8)
            .map(|at| {
                let child = format!("{prefix}{at:x}");
                if path && at < 2 {
                    self.thin(&child, level - 1, at == 0)
                } else {
                    self.distant(&child, level - 1)
                }
            })
            .collect();
        self.page(&Node::Branch(children))
    }

    /// A root with `width` children and the paths of one tree.
    fn tree(&mut self, prefix: &str, case: &Case) -> Ref {
        let level = case.level - 1;
        let full = case.inserts / 2;
        let children = (0..case.width)
            .map(|at| {
                let child = format!("{prefix}{at:x}");
                if at < full {
                    self.full(&child, level, 2)
                } else if at < full + 2 * case.removals {
                    self.thin(&child, level, (at - full).is_multiple_of(2))
                } else {
                    self.distant(&child, level)
                }
            })
            .collect();
        let root = self.page(&Node::Branch(children));
        assert!(root.count < 16_000_000 - UNITS as u64, "a valid tree");
        root
    }

    /// One leaf with short keys.
    fn filler(&mut self, prefix: &str, cells: usize, value: usize) -> Ref {
        let cells = (0..cells)
            .map(|at| (format!("{prefix}fill{at:02}"), self.cell(value)))
            .collect();
        self.page(&Node::Leaf(cells))
    }

    /// A tree of 511 small pages.
    fn many_pages(&mut self) -> Ref {
        let mut level: Vec<Ref> = (0..478)
            .map(|leaf| {
                let cells = (0..4)
                    .map(|at| {
                        let mut cell = self.cell(0);
                        cell.generation = 0;
                        (format!("kv/{:04x}", leaf * 4 + at), cell)
                    })
                    .collect();
                self.page(&Node::Leaf(cells))
            })
            .collect();
        while level.len() > 1 {
            level = level
                .chunks(WIDTH)
                .map(|children| self.page(&Node::Branch(children.to_vec())))
                .collect();
        }
        level.remove(0)
    }
}

/// The limit of HEAD that the recent roots reach.
#[derive(Clone, Copy, Debug)]
enum Fill {
    Bytes,
    Roots,
    Pages,
}

/// A root at the edge and the largest command on it.
struct Case {
    name: &'static str,
    /// Level and children of both roots.
    level: u8,
    width: usize,
    /// Changes in each tree.
    inserts: usize,
    removals: usize,
    fill: Fill,
    /// Packs in HEAD and in the checkpoint.
    packs: usize,
    checkpoint: usize,
    /// Least bytes of the new pack, so that the command cannot become a small one.
    least: u64,
}

fn next_root(scope: &str, before: &Root, catalog: &Ref, records: &Ref) -> Root {
    let revision = before.revision + 1;
    Root {
        revision,
        commit_id: format::digest(scope, "commit", &revision.to_be_bytes()),
        committed_at_ms: before.committed_at_ms,
        catalog: catalog.clone(),
        records: records.clone(),
    }
}

/// Adds recent roots until HEAD is at the limit. The last one selects the deep trees
/// again, whose pages are in a pack. `tuned` sets the bytes of one page.
fn fill_head(scope: &str, head: &mut Head, fill: Fill, tuned: usize) {
    let deep = head.metadata.current.clone();
    let mut last = deep.clone();
    let mut roots = Vec::new();
    let mut pages = Pages::new();
    let fillers = match fill {
        Fill::Bytes | Fill::Roots => MAX_RECENT - 1,
        Fill::Pages => 1,
    };
    for number in 0..fillers {
        let mut seed = Seed::new(scope, last.revision + 1);
        let (catalog, records) = match fill {
            Fill::Roots => (seed.filler("kv/", 1, 1), deep.records.clone()),
            Fill::Pages => (seed.many_pages(), seed.filler("zz/", 1, 1)),
            Fill::Bytes if number == 0 => {
                (seed.filler("kv/", 11, 2_046), seed.filler("zz/", 11, tuned))
            }
            Fill::Bytes => (seed.filler("kv/", 11, 2_046), deep.records.clone()),
        };
        last = next_root(scope, &last, &catalog, &records);
        roots.push(last.clone());
        pages.extend(seed.pages);
    }
    last = next_root(scope, &last, &deep.catalog, &deep.records);
    roots.push(last.clone());
    head.metadata.recent = roots;
    head.metadata.current = last;
    head.set_pages(pages);
}

/// Builds the root of `case`. Packs and checkpoint come from real commits, except the
/// last pack, which holds the deep trees.
async fn edge(case: &Case) -> (Arc<Backend>, Authority, Leaves) {
    let (backend, storage, authority) = open().await;
    let scope = authority.scope();
    for number in 1..=case.checkpoint {
        put(&authority, "kv/a", &number.to_string()).await;
        authority.pack().await.unwrap();
        if number % 8 == 0 {
            authority.checkpoint().await.unwrap();
        }
    }
    for number in 1..case.packs {
        put(&authority, "kv/a", &number.to_string()).await;
        authority.pack().await.unwrap();
    }

    let mut head = authority.pin().await.unwrap().head;
    let before = head.metadata.current.clone();
    let mut seed = Seed::new(scope, before.revision + 1);
    let catalog = seed.tree("kv/", case);
    let records = seed.tree("zz/", case);
    let root = next_root(scope, &before, &catalog, &records);
    let (pack, _, object) = format::encode_pack(
        scope,
        &new_id(),
        head.metadata.write.sequence,
        (root.revision, root.revision),
        vec![root.clone()],
        &seed.pages,
    )
    .unwrap();
    let leaves = seed.leaves;
    let path = format::pack_path(&pack.object);
    storage
        .put_raw(&path, object, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    head.metadata.packs.push(pack);
    head.metadata.current = root;
    head.begin_write(&new_id()).unwrap();

    let mut full = head.clone();
    fill_head(scope, &mut full, case.fill, 0);
    let mut bytes = full.encode().unwrap();
    if matches!(case.fill, Fill::Bytes) {
        // The page length has two more digits in its reference and in the directory.
        let room = MAX_HEAD - bytes.len() - 8;
        fill_head(scope, &mut head, case.fill, room / 11 / 4 * 3);
        full = head;
        bytes = full.encode().unwrap();
    }
    let fields = &full.metadata;
    assert_eq!(fields.packs.len(), case.packs);
    let count = fields.checkpoint.as_ref().map_or(0, |top| top.count);
    assert_eq!(count, case.checkpoint as u64);
    match case.fill {
        Fill::Bytes => assert!(MAX_HEAD - bytes.len() < 64, "{} bytes", bytes.len()),
        Fill::Roots => assert_eq!(fields.recent.len(), MAX_RECENT),
        Fill::Pages => assert_eq!(full.pages().len(), MAX_HEAD_PAGES),
    }
    replace_head(&storage, bytes.to_vec()).await;
    (backend, authority, leaves)
}

/// Sends the largest command to the root of `case` and checks what was published.
async fn check(case: Case) {
    let started = Instant::now();
    let (backend, authority, leaves) = edge(&case).await;
    let command = Command::largest(&leaves, "8");
    let before = authority.pin().await.unwrap().head.metadata.current;
    let seeded = started.elapsed();
    backend.counts.reset();
    let (token, rounds) = progress(&authority, &command).await;
    let sent = started.elapsed() - seeded;

    // Only a commit that finds all 16 places used is refused, and one round is enough.
    let full = case.packs == MAX_PACKS;
    assert_eq!(rounds, usize::from(full));
    let puts = backend.counts.snapshot()[4];
    // A pack and HEAD. The round before it wrote a checkpoint, a pack and HEAD.
    assert_eq!(puts, if full { 5 } else { 2 });
    let head = authority.pin().await.unwrap().head.metadata;
    let moved = if full { MAX_PACKS } else { 0 };
    let count = head.checkpoint.as_ref().map_or(0, |top| top.count);
    assert_eq!(count, (case.checkpoint + moved) as u64);
    assert_eq!(head.packs.len(), if full { 2 } else { case.packs + 1 });
    assert!(head.recent.is_empty());
    let pack = head.packs.last().unwrap();
    assert!((case.least..=MAX_PACK as u64).contains(&pack.bytes));
    if full {
        // This pack has the pages of the command and nothing else.
        assert!(pack.bytes - pack.index_bytes <= LARGEST_COMMAND);
    }

    // Every change was made, on every level.
    assert_eq!(token.revision(), before.revision + 1);
    let cells = |root: &Root| root.catalog.count + root.records.count;
    assert_eq!(
        cells(&token.root) + command.removes.len() as u64,
        cells(&before) + command.puts.len() as u64
    );
    assert!(token.root.trees().iter().all(|t| t.level == MAX_LEVEL));
    for key in &command.puts {
        let value = read(&authority, &token, key).await;
        assert_eq!(value.unwrap(), vec![255; MAX_VALUE]);
    }
    for key in &command.removes {
        assert_eq!(read(&authority, &token, key).await, None);
    }

    if !full && !leaves.full.is_empty() {
        // The commit took the last place, so the next one meets 16 packs and no
        // recent roots. Then a checkpoint alone makes room.
        let next = Command::largest(&leaves, "4");
        assert_eq!(progress(&authority, &next).await.1, 1);
        let head = authority.pin().await.unwrap().head.metadata;
        assert_eq!(head.packs.len(), 1);
        let count = head.checkpoint.unwrap().count;
        assert_eq!(count, (case.checkpoint + MAX_PACKS) as u64);
    }
    // Written past the capture of the test harness, so that a CI log has the numbers.
    let line = format!(
        "progress: {}, {:?}, {} + {} packs: {rounds} rounds, pack {} bytes, \
         seed {} ms, command {} ms, all {} ms\n",
        case.name,
        case.fill,
        case.checkpoint,
        case.packs,
        pack.bytes,
        seeded.as_millis(),
        sent.as_millis(),
        started.elapsed().as_millis(),
    );
    std::io::stderr().write_all(line.as_bytes()).unwrap();
}

/// Sixteen inserts that cut a full page on every level of trees of the last level.
const INSERTS: Case = Case {
    name: "inserts",
    level: MAX_LEVEL,
    width: 8,
    inserts: 8,
    removals: 0,
    fill: Fill::Bytes,
    packs: MAX_PACKS,
    checkpoint: 0,
    least: 2_500_000,
};
/// Eight removals that join two pages on every level.
const REMOVALS: Case = Case {
    name: "removals",
    inserts: 0,
    removals: 4,
    least: 1_100_000,
    ..INSERTS
};
/// Eight inserts and four removals.
const MIXED: Case = Case {
    name: "mixed",
    inserts: 4,
    removals: 2,
    least: 1_800_000,
    ..INSERTS
};

#[tokio::test]
async fn the_largest_inserts_pass_a_head_full_of_bytes_with_sixteen_packs() {
    check(INSERTS).await;
}

#[tokio::test]
async fn the_largest_inserts_take_the_last_place_and_pass_again_after_a_checkpoint() {
    // The first checkpoint page is full, so the next checkpoint adds a level.
    check(Case {
        packs: MAX_PACKS - 1,
        checkpoint: 128,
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
        checkpoint: 120,
        least: 2_200_000,
        ..INSERTS
    })
    .await;
}

#[tokio::test]
async fn the_largest_removals_pass_a_head_full_of_pages_with_sixteen_packs() {
    // The next checkpoint fills its page exactly.
    check(Case {
        fill: Fill::Pages,
        checkpoint: 112,
        ..REMOVALS
    })
    .await;
}

#[tokio::test]
async fn the_largest_removals_take_the_last_place_below_a_head_full_of_bytes() {
    check(Case {
        packs: MAX_PACKS - 1,
        ..REMOVALS
    })
    .await;
}

#[tokio::test]
async fn the_largest_mixed_command_passes_eight_recent_roots_with_sixteen_packs() {
    check(Case {
        fill: Fill::Roots,
        checkpoint: 128,
        ..MIXED
    })
    .await;
}

#[tokio::test]
async fn the_largest_mixed_command_takes_the_last_place_below_a_head_full_of_pages() {
    check(Case {
        fill: Fill::Pages,
        packs: MAX_PACKS - 1,
        ..MIXED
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
        Command::inserts(commits % 2).send(&authority).await,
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

/// Shows that [`attempt`] itself works: with a full checkpoint no pack is admitted,
/// so no maintenance can make room.
#[tokio::test]
async fn a_root_without_any_way_forward_fails_at_once_with_its_numbers() {
    let (backend, storage, authority) = open().await;
    let scope = authority.scope();
    let mut head = authority.pin().await.unwrap().head;
    let object = new_id();
    let each = MAX_CHECKPOINT_PACKS / 128;
    let children = (0..128)
        .map(|at| Pointer {
            object: new_id(),
            offset: 100,
            bytes: 30_000,
            digest: format::digest(scope, "checkpoint-page", &[at as u8]),
            level: 1,
            count: each,
            first: at * each,
            last: (at + 1) * each - 1,
        })
        .collect();
    let mut writer = CheckpointWriter::new(scope, &object, 1);
    let top = writer.push(&CheckpointPage::Branch(children)).unwrap();
    assert_eq!(top.count, MAX_CHECKPOINT_PACKS);
    storage
        .put_raw(
            &format::checkpoint_path(&object),
            writer.finish().unwrap(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    // The two empty trees again, as the first revision after the checkpoint.
    let root = &mut head.metadata.current;
    root.revision = top.last + 1;
    root.catalog.revision = root.revision;
    root.records.revision = root.revision;
    head.metadata.recent = vec![head.metadata.current.clone()];
    head.metadata.checkpoint = Some(top);
    replace_head(&storage, head.encode().unwrap().to_vec()).await;

    // Commands pass while they fit in HEAD. The first that needs a pack is stuck.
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
    assert!(sent > 0);
    let [heads, .., puts, _, _] = backend.counts.snapshot();
    // Two attempts, one round of three operations with four checks, and the report.
    assert_eq!((heads, puts), (10, 0));
    let bytes = authority.pin().await.unwrap().head.encode().unwrap().len();
    let size = UNITS * (MAX_KEY + MAX_VALUE);
    for part in [
        "no progress: \"backpressure: the checkpoint is full\" after 1 maintenance rounds",
        "last round changed HEAD: false",
        &format!("HEAD {bytes} of 262144 bytes"),
        &format!("{} recent roots, 0 packs", sent + 1),
        "2097152 packs in the checkpoint",
        &format!("command 16 units, 16 keys, {size} bytes"),
    ] {
        assert!(report.contains(part), "{part} is not in: {report}");
    }
}
