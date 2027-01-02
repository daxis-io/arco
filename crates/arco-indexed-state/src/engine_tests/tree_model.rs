//! Random histories of both trees against sorted maps.
//!
//! The worst failure of this engine is a false absence: every digest is right, but a
//! lookup says that a stored key does not exist. These tests look for it. They compare
//! rows, key ranges and results, and never an encoding or the size of a page.
//!
//! A failure prints its seed and operation. To run one seed again:
//!
//! ```text
//! ARCO_TREE_SEED=7 cargo test -p arco-indexed-state --lib tree_model::replay \
//!     -- --ignored --nocapture
//! ```

use std::ops::Bound;

use super::*;
use crate::format::MAX_KEY;

mod faults;
mod pages;

use pages::PageStore;

/// A tree of this many rows starts to shrink, and one of `LOW` rows grows again.
/// In between it has three levels, which `EVENTS` checks.
const HIGH: usize = 260;
const LOW: usize = 60;
const LEAST_REVISIONS: usize = 40;
const MOST_REVISIONS: usize = 400;

/// What every history must contain. Page events count only in a tree that has three
/// levels before or after the change.
const EVENTS: [&str; 26] = [
    "leaf split",
    "leaf join",
    "leaf borrow",
    "branch split",
    "branch join",
    "branch borrow",
    "root growth",
    "root collapse",
    "first key of a page removed",
    "last key of a page removed",
    "insert",
    "overwrite",
    "remove",
    "remove of a missing key",
    "smallest catalog key",
    "largest catalog key",
    "smallest record key",
    "largest record key",
    "several commands in one revision",
    "excluded command",
    "abandoned transaction",
    "restore",
    "write from a cold authority",
    "pack",
    "checkpoint",
    "consolidation",
];

/// One cell as the model keeps it.
#[derive(Clone, Debug, PartialEq)]
struct Row {
    value: Vec<u8>,
    generation: u64,
    expiry: Option<i64>,
}
type Rows = BTreeMap<String, Row>;
/// The rows of the catalog tree and of the records tree.
type Model = [Rows; 2];
/// A key with its new value and expiry, or with `None` to remove it.
type Change = (String, Option<(Vec<u8>, Option<i64>)>);

/// The tree of a key, stated here again and not taken from the engine.
fn place(key: &str) -> usize {
    if key.starts_with("kv/") {
        CATALOG
    } else {
        RECORDS
    }
}

/// The smallest and the largest legal key of one tree.
fn extremes(at: usize) -> [String; 2] {
    let (smallest, prefix) = [("kv/", "kv/"), ("!", "")][at];
    let largest = format!("{prefix}{}", "~".repeat(MAX_KEY - prefix.len()));
    [smallest.into(), largest]
}

/// The parts of the key space that one scan may cover. The end is not included, so
/// only a point read can find the largest record key.
fn regions() -> [[String; 2]; 3] {
    [
        ["kv/".into(), "kv0".into()],
        ["!".into(), "kv/".into()],
        ["kv0".into(), "~".repeat(MAX_KEY)],
    ]
}

/// The smallest legal key above `key`.
fn after(key: &str) -> Option<String> {
    if key.len() < MAX_KEY {
        return Some(format!("{key}!"));
    }
    let mut bytes = key.trim_end_matches('~').as_bytes().to_vec();
    let next = match bytes.pop()? {
        b'!' => b'#',
        b'[' => b']',
        byte => byte + 1,
    };
    bytes.push(next);
    Some(String::from_utf8(bytes).unwrap())
}

/// The largest legal key below `key`.
fn before(key: &str) -> Option<String> {
    let mut bytes = key.as_bytes().to_vec();
    let previous = match bytes.pop()? {
        b'!' if bytes.is_empty() => return None,
        b'!' => return Some(String::from_utf8(bytes).unwrap()),
        b'#' => b'!',
        b']' => b'[',
        byte => byte - 1,
    };
    bytes.push(previous);
    bytes.resize(MAX_KEY, b'~');
    Some(String::from_utf8(bytes).unwrap())
}

/// SplitMix64. The same seed gives the same history on every machine.
struct Rng(u64);

impl Rng {
    fn draw(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, end: usize) -> usize {
        (self.draw() % end as u64) as usize
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<'a, T>(&mut self, from: &'a [T]) -> &'a T {
        &from[self.below(from.len())]
    }

    /// A stored key, and often the first or last one of a leaf.
    fn stored(&mut self, rows: &Rows, edges: &[String]) -> Option<String> {
        if rows.is_empty() {
            return None;
        }
        if !edges.is_empty() && self.chance(50) {
            let key = self.pick(edges);
            if rows.contains_key(key) {
                return Some(key.clone());
            }
        }
        rows.keys().nth(self.below(rows.len())).cloned()
    }

    /// Up to 28 keys: both ends of each tree, and stored keys with the closest legal
    /// key on each side, which is hardly ever stored.
    fn probes(&mut self, model: &Model, edges: &[Vec<String>; 2]) -> Vec<String> {
        let mut keys = Vec::new();
        for at in [CATALOG, RECORDS] {
            keys.extend(extremes(at));
            for _ in 0..4 {
                if let Some(key) = self.stored(&model[at], &edges[at]) {
                    keys.extend(before(&key));
                    keys.extend(after(&key));
                    keys.push(key);
                }
            }
        }
        keys
    }

    /// A key that shares a long prefix with many others.
    fn key(&mut self, at: usize) -> String {
        let families: &[&str] = if at == CATALOG {
            &["kv/", "kv/", "kv/02"]
        } else {
            &["audit/", "guard/", "kv.", "kv0", "receipt/", "zz/"]
        };
        let family = self.pick(families);
        let shared = "s".repeat(*self.pick(&[0, 20, 20, 90, 560]));
        format!("{family}{shared}{:04}", self.below(3_000))
    }

    fn value(&mut self) -> (Vec<u8>, Option<i64>) {
        let length = match self.below(100) {
            0..4 => MAX_VALUE,
            4..20 => self.below(300),
            _ => self.below(24),
        };
        let byte = self.draw() as u8;
        let expiry = self.chance(10).then(|| 1 + self.below(1_000) as i64);
        (vec![byte; length], expiry)
    }
}

/// Says on failure how to get there again.
struct Trace {
    seed: u64,
    operation: usize,
    what: String,
}

impl Drop for Trace {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "ARCO_TREE_SEED={} failed at operation {}: {}",
                self.seed, self.operation, self.what
            );
        }
    }
}

/// One random history with the model of every revision, all of which stay retained.
struct History {
    trace: Trace,
    rng: Rng,
    /// Keeps its cache for the whole history.
    warm: Authority,
    successor: Option<Successor>,
    pages: PageStore,
    revisions: Vec<(Token, Arc<Model>)>,
    /// First and last key of each leaf in the newest tree that was checked.
    edges: [Vec<String>; 2],
    draining: [bool; 2],
    /// Where consecutive removals began, which empties one part of a tree.
    sweep: [Option<String>; 2],
    /// Only removals from now on.
    finishing: bool,
    seen: BTreeMap<&'static str, u64>,
    /// Events of the open transaction, which count once it is published.
    staged: Vec<(&'static str, Option<usize>)>,
    structural: [BTreeMap<&'static str, u64>; 2],
}

impl History {
    async fn open(seed: u64) -> Self {
        let (_, _, warm) = open().await;
        let current = warm.pin().await.unwrap().head.metadata.current;
        let token = warm.token(current);
        let mut pages = PageStore::default();
        pages.read(&warm, &token).await;
        Self {
            trace: Trace {
                seed,
                operation: 0,
                what: String::new(),
            },
            rng: Rng(seed),
            warm,
            successor: None,
            pages,
            revisions: vec![(token, Arc::default())],
            edges: Default::default(),
            draining: [false; 2],
            sweep: [None, None],
            finishing: false,
            seen: BTreeMap::new(),
            staged: Vec::new(),
            structural: Default::default(),
        }
    }

    fn step(&mut self, what: String) {
        self.trace.operation += 1;
        self.trace.what = what;
    }

    fn saw(&mut self, event: &'static str) {
        *self.seen.entry(event).or_default() += 1;
    }

    fn missing(&self) -> Vec<&'static str> {
        let missing = EVENTS
            .iter()
            .filter(|event| !self.seen.contains_key(*event));
        missing.copied().collect()
    }

    fn now(&self) -> &Model {
        &self.revisions[self.revisions.len() - 1].1
    }

    /// The warm authority, or a new one without a cache.
    fn authority(&mut self) -> Authority {
        if self.rng.chance(60) {
            self.warm.clone()
        } else {
            self.warm.cold()
        }
    }

    fn check_trees(&mut self, trees: [&Ref; 2], model: &Model) {
        for at in [CATALOG, RECORDS] {
            self.edges[at] = self.pages.check(trees[at], &model[at]);
        }
    }

    fn choose(&mut self, model: &Model) -> Change {
        let mut at = self.rng.below(2);
        if self.finishing && model[at].is_empty() {
            at = 1 - at;
        }
        let rows = &model[at];
        if self.finishing || rows.len() >= HIGH {
            self.draining[at] = true;
        } else if rows.len() <= LOW {
            self.draining[at] = false;
        }
        let Some(stored) = self.rng.stored(rows, &self.edges[at]) else {
            let value = (!self.finishing).then(|| self.rng.value());
            return (self.rng.key(at), value);
        };
        let removals = match (self.finishing, self.draining[at]) {
            (true, _) => 96,
            (false, true) => 70,
            (false, false) => 12,
        };
        let roll = self.rng.below(100);
        if roll < removals {
            return (self.victim(rows, at, stored), None);
        }
        if roll < removals + 4 {
            return (after(&stored).unwrap_or(stored), None);
        }
        let key = if roll < removals + 14 {
            stored
        } else if roll < removals + 18 {
            after(&stored).unwrap_or(stored)
        } else if roll < removals + 22 {
            // Closely below, but without the full length.
            let mut key = before(&stored).unwrap_or_else(|| stored.clone());
            key.truncate(stored.len() + 1);
            key
        } else if self.rng.chance(5) {
            self.rng.pick(&extremes(at)).clone()
        } else {
            self.rng.key(at)
        };
        (key, Some(self.rng.value()))
    }

    /// The next stored key of a running sweep, or else `other`.
    fn victim(&mut self, rows: &Rows, at: usize, other: String) -> String {
        if self.rng.chance(5) {
            self.sweep[at] = self.rng.chance(75).then(|| other.clone());
        }
        let Some(from) = &self.sweep[at] else {
            return other;
        };
        let rest = (Bound::Included(from.as_str()), Bound::Unbounded);
        let next = rows.range::<str, _>(rest).next();
        next.or_else(|| rows.iter().next())
            .map_or(other, |(key, _)| key.clone())
    }

    /// Applies one change to the open command and to the model, and records what it
    /// did to the pages.
    async fn change(&mut self, txn: &mut PointTxn, model: &mut Model, (key, new): Change) {
        let at = place(&key);
        let verb = if new.is_some() { "put" } else { "remove" };
        self.step(format!("{verb} {key} in revision {}", txn.revision));
        let old = txn.trees[at].clone();
        let had = model[at].contains_key(&key);
        let removal = new.is_none();
        match new {
            Some((value, expiry)) => {
                if let Some(expiry) = expiry {
                    let put = txn.put_with_expiry(&key, value.clone(), expiry);
                    put.await.unwrap();
                } else {
                    txn.put(&key, value.clone()).await.unwrap();
                }
                let row = Row {
                    value,
                    generation: txn.revision,
                    expiry,
                };
                model[at].insert(key.clone(), row);
                self.staged
                    .push((if had { "overwrite" } else { "insert" }, None));
                let names = [
                    ["smallest catalog key", "largest catalog key"],
                    ["smallest record key", "largest record key"],
                ];
                for (extreme, name) in extremes(at).iter().zip(names[at]) {
                    if *extreme == key {
                        self.staged.push((name, None));
                    }
                }
            }
            None => {
                assert_eq!(txn.remove(&key).await.unwrap(), had);
                model[at].remove(&key);
                self.staged.push((
                    if had {
                        "remove"
                    } else {
                        "remove of a missing key"
                    },
                    None,
                ));
            }
        }
        if removal && !had {
            assert_eq!(txn.trees[at], old, "nothing was removed");
            return;
        }
        self.pages.stage(txn);
        let new = txn.trees[at].clone();
        if old.level.max(new.level) < 2 {
            return;
        }
        let mut record = |event| self.staged.push((event, Some(at)));
        for (level, [gone, made]) in self.pages.replaced(&old, &new) {
            let leaf = level == 0;
            match (gone.len(), made.len()) {
                (0, 0) | (1, 1) => {}
                (0, 1) => record("root growth"),
                (1, 0) => record("root collapse"),
                (1, 2) => record(if leaf { "leaf split" } else { "branch split" }),
                (2, 1) => record(if leaf { "leaf join" } else { "branch join" }),
                (2, 2) => record(if leaf { "leaf borrow" } else { "branch borrow" }),
                other => panic!("one change replaced {other:?} pages of level {level}"),
            }
            for page in gone.iter().filter(|_| leaf && removal) {
                if page.first == key {
                    record("first key of a page removed");
                }
                if page.last == key {
                    record("last key of a page removed");
                }
            }
        }
    }

    /// Fills the open command. Returns the keys that no later command may change.
    async fn command(
        &mut self,
        txn: &mut PointTxn,
        model: &mut Model,
        closed: &BTreeSet<String>,
    ) -> Vec<String> {
        let quota = if self.rng.chance(60) {
            16
        } else {
            1 + self.rng.below(16)
        };
        let mut units = 0;
        let mut used = Vec::new();
        for _ in 0..40 {
            let change = self.choose(model);
            units += if change.1.is_some() { 1 } else { 2 };
            if units > quota {
                break;
            }
            if closed.contains(&change.0) {
                self.sweep = [None, None];
                continue;
            }
            used.push(change.0.clone());
            self.change(txn, model, change).await;
        }
        used
    }

    /// The open transaction must already show what it would publish, and its absence
    /// check must see the state before the open command.
    async fn check_staged(&mut self, txn: &mut PointTxn, model: &Model, start: &Model) {
        self.check_trees(txn.trees.each_ref(), model);
        // One command may name 32 keys, of which its changes can take 16.
        let skip = self.rng.below(3);
        let keys = self.rng.probes(model, &self.edges);
        for key in keys.iter().skip(skip).step_by(3) {
            let expected = model[place(key)].get(key).map(|row| {
                let committed = row.generation != txn.revision;
                let generation = committed.then_some(row.generation);
                (row.value.clone(), generation, row.expiry)
            });
            assert_eq!(txn.get_with_expiry(key).await.unwrap(), expected, "{key}");
            if !start[place(key)].contains_key(key) {
                txn.assert_absent(key).await.unwrap();
            }
        }
    }

    /// One transaction, which is published, abandoned or found to be empty.
    async fn revision(&mut self) {
        self.pages.forget_staged();
        self.staged.clear();
        let mut model = self.now().clone();
        let successor = self.successor.take();
        let mut warm = true;
        self.step("begin".into());
        let mut txn = if !self.finishing && self.rng.chance(6) {
            self.staged.push(("restore", None));
            let at = self.rng.below(self.revisions.len());
            let (source, old) = self.revisions[at].clone();
            model[CATALOG] = old[CATALOG].clone();
            self.warm.begin_restore(&source).await.unwrap()
        } else if let Some(successor) = successor {
            self.warm.begin_successor(successor).unwrap()
        } else if self.rng.chance(60) {
            self.warm.begin_points().await.unwrap()
        } else {
            self.staged.push(("write from a cold authority", None));
            warm = false;
            self.warm.cold().begin_points().await.unwrap()
        };
        let mut closed = BTreeSet::new();
        let mut commands = 0;
        for _ in 0..1 + self.rng.below(4) {
            let trees = txn.trees.clone();
            let start = model.clone();
            let events = self.staged.len();
            let used = self.command(&mut txn, &mut model, &closed).await;
            self.check_staged(&mut txn, &model, &start).await;
            let excluded = self.rng.chance(12);
            if excluded || txn.trees == trees {
                self.step("exclude the command".into());
                txn.exclude_command();
                assert_eq!(txn.trees, trees);
                model = start;
                self.staged.truncate(events);
                self.check_trees(txn.trees.each_ref(), &model);
                if excluded {
                    self.saw("excluded command");
                }
                continue;
            }
            commands += 1;
            closed.extend(used);
            match txn.next_command() {
                Ok(_) => {}
                Err(Error::NextRevision) => break,
                Err(error) => panic!("{error}"),
            }
        }
        if txn.ready().is_err() {
            assert_eq!(model, *self.now(), "only an unchanged state is refused");
            return;
        }
        if self.rng.chance(8) {
            self.saw("abandoned transaction");
            return;
        }
        self.step(format!("publish revision {}", txn.revision));
        let revision = txn.revision;
        let token = if warm && self.rng.chance(50) {
            let (token, _, successor) = txn.publish_successor().await.unwrap();
            self.successor = successor;
            token
        } else {
            txn.publish().await.unwrap().0
        };
        assert_eq!(token.revision(), revision);
        if commands > 1 {
            self.staged.push(("several commands in one revision", None));
        }
        for (event, tree) in std::mem::take(&mut self.staged) {
            if let Some(at) = tree {
                *self.structural[at].entry(event).or_default() += 1;
            }
            self.saw(event);
        }
        self.pages.forget_staged();
        self.pages.read(&self.warm.cold(), &token).await;
        self.check_trees(token.root.trees(), &model);
        self.revisions.push((token, Arc::new(model)));
        self.compare_some().await;
    }

    /// Packs, checkpoints or consolidates, which must change no result.
    async fn maintain(&mut self) {
        let packs = self.warm.pin().await.unwrap().head.metadata.packs.len();
        let full = packs >= MAX_PACKS - 3;
        if !full && !self.rng.chance(30) {
            return;
        }
        let what = if full {
            "checkpoint"
        } else {
            *self.rng.pick(&["pack", "checkpoint", "consolidation"])
        };
        self.step(what.into());
        let authority = self.authority();
        let done = match what {
            "pack" => authority.pack().await,
            "checkpoint" => authority.checkpoint().await,
            _ => authority.consolidate().await,
        };
        match done {
            Ok(work) if work.put_attempts > 0 => self.saw(what),
            Ok(_) => return,
            Err(Error::Backpressure(_)) if what == "consolidation" => return,
            Err(error) => panic!("{error}"),
        }
        self.successor = None;
        self.compare_some().await;
    }

    /// Compares the newest revision and an older one, each from a warm or a cold
    /// authority.
    async fn compare_some(&mut self) {
        let newest = self.revisions.len() - 1;
        let authority = self.authority();
        self.compare(&authority, newest).await;
        self.compare_absence(&authority).await;
        let older = self.rng.below(self.revisions.len());
        let authority = self.authority();
        self.compare(&authority, older).await;
    }

    async fn compare(&mut self, authority: &Authority, at: usize) {
        let (token, model) = self.revisions[at].clone();
        self.trace.what = format!("compare revision {}", token.revision());
        let trees = token.root.trees();
        let edges = [CATALOG, RECORDS].map(|at| self.pages.check(trees[at], &model[at]));
        let keys = self.rng.probes(&model, &edges);
        let asked: Vec<&str> = keys.iter().map(String::as_str).collect();
        let (values, _) = authority.get_many_at(&token, &asked).await.unwrap();
        for (key, value) in keys.iter().zip(values) {
            let expected = model[place(key)].get(key).map(|row| row.value.clone());
            assert_eq!(value, expected, "{key}");
        }
        for [low, high] in regions() {
            let limit = *self.rng.pick(&[128, 128, 61]);
            scan(authority, &token, &model, [&low, &high], limit).await;
            // A short range that begins and ends at, before or after stored keys.
            let rows: Vec<&String> = model[place(&low)]
                .range::<str, _>((
                    Bound::Included(low.as_str()),
                    Bound::Excluded(high.as_str()),
                ))
                .map(|(key, _)| key)
                .collect();
            if rows.is_empty() {
                continue;
            }
            let first = self.rng.below(rows.len());
            let last = (first + self.rng.below(20)).min(rows.len() - 1);
            let [mut start, mut end] = [first, last].map(|at| {
                let key = rows[at];
                let near = [before(key), Some(key.clone()), after(key)];
                let near = self.rng.pick(&near).clone();
                near.unwrap_or_else(|| key.clone())
                    .clamp(low.clone(), high.clone())
            });
            if self.rng.chance(10) {
                std::mem::swap(&mut start, &mut end);
            }
            let limit = 1 + self.rng.below(12);
            scan(authority, &token, &model, [&start, &end], limit).await;
            scan(authority, &token, &model, [&start, &start], limit).await;
        }
    }

    /// The check that lets a new object take a name, on the newest revision.
    async fn compare_absence(&mut self, authority: &Authority) {
        let model = self.now().clone();
        let mut txn = authority.begin_points().await.unwrap();
        for key in self.rng.probes(&model, &self.edges) {
            let absent = txn.assert_absent(&key).await;
            if model[place(&key)].contains_key(&key) {
                let expected = matches!(absent, Err(Error::Invalid("point absence precondition")));
                assert!(expected, "{key} is stored: {absent:?}");
                txn.exclude_command();
            } else {
                absent.unwrap();
            }
        }
    }

    /// Compares every revision after the last one left HEAD, from one new authority.
    async fn compare_all(&mut self) {
        self.step("compare every revision".into());
        self.warm.pack().await.unwrap();
        self.warm.checkpoint().await.unwrap();
        self.successor = None;
        let cold = self.warm.cold();
        self.pages = PageStore::default();
        for at in 0..self.revisions.len() {
            let token = self.revisions[at].0.clone();
            self.pages.read(&cold, &token).await;
            self.compare(&cold, at).await;
        }
    }
}

/// Reads a range in parts of `limit` rows, each from just after the last row.
async fn scan(
    authority: &Authority,
    token: &Token,
    model: &Model,
    [start, end]: [&str; 2],
    limit: usize,
) {
    let mut expected = Vec::new();
    if start < end {
        let range = (Bound::Included(start), Bound::Excluded(end));
        let rows = model[place(start)].range::<str, _>(range);
        expected.extend(rows.map(|(key, row)| (key.clone(), row.value.clone())));
    }
    let mut found = Vec::new();
    let mut from = start.to_owned();
    loop {
        let part = authority.scan_at(token, &from, end, limit).await.unwrap();
        assert!(part.entries.len() <= limit);
        found.extend(part.entries);
        if part.complete {
            break;
        }
        let (last, _) = found.last().expect("an unfinished scan returns rows");
        from = after(last).expect("a row below the end has a next key");
    }
    let wrong = found.iter().zip(&expected).position(|(a, b)| a != b);
    assert_eq!(
        (wrong, found.len()),
        (None, expected.len()),
        "first wrong row and row count from {start} to {end}"
    );
}

async fn run(seed: u64) {
    let began = std::time::Instant::now();
    let mut history = History::open(seed).await;
    while history.revisions.len() < LEAST_REVISIONS || !history.missing().is_empty() {
        let revisions = history.revisions.len();
        let missing = history.missing();
        assert!(revisions < MOST_REVISIONS, "never happened: {missing:?}");
        history.revision().await;
        history.maintain().await;
    }
    history.finishing = true;
    while history.now().iter().any(|rows| !rows.is_empty()) {
        assert!(history.revisions.len() < 2 * MOST_REVISIONS);
        history.revision().await;
        history.maintain().await;
    }
    // Empty trees must take rows again.
    history.finishing = false;
    history.revision().await;
    history.compare_all().await;
    println!(
        "seed {seed}: {} revisions, {} operations, {:?}, {:?}",
        history.revisions.len(),
        history.trace.operation,
        began.elapsed(),
        (history.seen, history.structural)
    );
}

#[tokio::test]
async fn random_history_1_matches_the_model() {
    run(1).await;
}

#[tokio::test]
async fn random_history_2_matches_the_model() {
    run(2).await;
}

#[tokio::test]
async fn random_history_3_matches_the_model() {
    run(3).await;
}

#[tokio::test]
#[ignore = "runs the history of ARCO_TREE_SEED"]
async fn replay() {
    let seed = std::env::var("ARCO_TREE_SEED").expect("ARCO_TREE_SEED is set");
    run(seed.parse().expect("the seed is a number")).await;
}

#[test]
fn neighbours_of_a_key_are_legal_and_adjacent() {
    for at in [CATALOG, RECORDS] {
        let [smallest, largest] = extremes(at);
        assert!(format::is_key(&smallest) && format::is_key(&largest));
        assert_eq!([place(&smallest), place(&largest)], [at, at]);
    }
    assert_eq!(before("!"), None);
    assert_eq!(after(&"~".repeat(MAX_KEY)), None);
    for key in ["kv/", "kv/#", "kv/]", "kv/a!", "kv/["] {
        let below = before(key).unwrap();
        assert!(format::is_key(&below) && below.as_str() < key);
        assert_eq!(after(&below).unwrap(), key);
        let above = after(key).unwrap();
        assert!(format::is_key(&above) && above.as_str() > key);
        assert_eq!(before(&above).unwrap(), key);
    }
}
