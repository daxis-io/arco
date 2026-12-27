//! Load test of grouped commits on the indexed engine, in simulated time.
//!
//! The delays are synthetic unless a samples file is given, and the engine's own CPU
//! time counts as zero. Storage identity checks, permission loading, tenant reads and
//! HTTP are outside the engine and missing here.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod direct;
#[path = "../../../../crates/arco-indexed-state/tests/support/faults.rs"]
mod faults;
mod harness;
#[path = "../../examples/support/production.rs"]
#[allow(dead_code)]
mod production;
#[path = "../support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::io::Write;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use arco_core::storage::{StorageBackend as _, WritePrecondition};
use arco_core::{ScopedStorage, WriteResult};
use arco_incremental_catalog_probe::{Authority, FIXTURE_ALLOCATION, HEAD, Work};
use bytes::Bytes;
use direct::{Direct, keys, names};
use faults::{Delay, Faults, Kind};
use harness::{Command, Fate, Load, Outcome, Run, arrivals, report, serve};
use serde_json::{Value, json};
use support::Backend;

/// Milliseconds of the reads, the creating writes and the conditional writes.
type Delays = [Vec<f64>; 3];

fn fixed(read: f64, create: f64, conditional: f64) -> Delays {
    [vec![read], vec![create], vec![conditional]]
}

/// Invented round figures. They describe no real store.
fn synthetic() -> Delays {
    [
        vec![20.0, 20.0, 20.0, 40.0],
        vec![40.0, 40.0, 40.0, 100.0],
        vec![40.0, 40.0, 40.0, 100.0],
    ]
}

fn load(seed: u64, per_second: f64, seconds: u64) -> Load {
    Load {
        seed,
        per_second,
        window: Duration::from_secs(seconds),
        beside: false,
        checkpoint_at: 15,
        outside: Duration::ZERO,
    }
}

fn at(times: impl IntoIterator<Item = u64>) -> Vec<Command> {
    let times = times.into_iter().map(Duration::from_millis).enumerate();
    times.map(|(number, at)| Command { number, at }).collect()
}

/// One loaded catalog. Every run starts from the same HEAD.
struct History {
    backend: Arc<Backend>,
    schemas: usize,
    head: Bytes,
    revision: u64,
}

impl History {
    /// Loads pages that are 12 of 16 full, and then adds packs until HEAD lists `packs`.
    async fn load(schemas: usize, packs: usize) -> Self {
        let backend = Arc::new(Backend::default());
        let storage = backend.storage("workspace");
        let engine = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
        let rows = direct::history(schemas);
        let token = engine.initialize_history_fixture(rows, 12).await.unwrap();
        let mut revision = token.revision();
        while engine.selected_pack_paths().await.unwrap().1.len() < packs {
            let mut txn = engine.begin_points().await.unwrap();
            let filler = format!("filler/{revision:06}");
            txn.put(&filler, vec![1]).await.unwrap();
            revision = txn.publish().await.unwrap().0.revision();
            engine.pack().await.unwrap();
        }
        let head = storage.get_raw(HEAD).await.unwrap();
        Self {
            backend,
            schemas,
            head,
            revision,
        }
    }

    fn unmetered(&self) -> Authority {
        Authority::new(self.backend.storage("workspace"), FIXTURE_ALLOCATION)
    }

    fn faults(&self, seed: u64, delays: Delays) -> Arc<Faults> {
        let kinds = [Kind::RangeGet, Kind::CreatePut, Kind::ConditionalPut];
        let faults = Faults::new(self.backend.clone(), seed);
        Arc::new(
            kinds
                .into_iter()
                .zip(delays)
                .fold(faults, |faults, (kind, times)| {
                    let times = times
                        .into_iter()
                        .map(|ms| Duration::from_secs_f64(ms / 1_000.0));
                    faults.with_delay(kind, Delay::Samples(times.collect()))
                }),
        )
    }

    async fn run(&self, commands: Vec<Command>, load: &Load, faults: &Arc<Faults>) -> (Run, Value) {
        self.backend.ranges.lock().unwrap().clear();
        let restored = self.backend.storage("workspace");
        let restored = restored.put_raw(HEAD, self.head.clone(), WritePrecondition::None);
        assert!(matches!(restored.await, Ok(WriteResult::Success { .. })));
        let storage = ScopedStorage::new(faults.clone(), "tenant", "workspace").unwrap();
        let publisher = Direct {
            engine: Authority::new(storage, FIXTURE_ALLOCATION),
            unmetered: self.unmetered(),
            schemas: self.schemas,
        };
        let run = serve(&publisher, commands, load).await;
        let mut report = report(&run, load, &faults.log());
        let whole = &mut report["whole_run"];
        let packs = &whole["requests_with_upkeep_and_retries"]["pack_get"]["total"];
        whole["immutable_reads_by_range"] = self.ranges(packs.as_u64().unwrap()).await;
        (run, report)
    }

    /// What the immutable reads of the last run asked for. The log of the wrapper has
    /// no ranges, but the backend below it does. The labels of packs add up to
    /// `pack_gets`, the count of the wrapper. A pack is looked up after the run, so a
    /// read that missed it before a successful retry counts as `pack_upload_check`.
    async fn ranges(&self, pack_gets: u64) -> Value {
        let ranges = std::mem::take(&mut *self.backend.ranges.lock().unwrap());
        let mut counts = [0; 6];
        for (path, range) in ranges {
            let object = self.backend.inner.head(&path).await.unwrap();
            let kind = match (range.start, object.map(|object| object.size)) {
                _ if path.contains("/checkpoints/") => 5,
                (_, None) => 4,
                // Only the check of an uncertain upload asks for a byte too many.
                (_, Some(size)) if range.end > size => 3,
                (0, Some(size)) if range.end == size => 1,
                (0, _) => 0,
                _ => 2,
            };
            counts[kind] += 1;
        }
        let [index, whole, page, check, missing, checkpoint] = counts;
        json!({"pack_index": index, "whole_pack": whole, "tree_page": page,
            "pack_upload_check": check, "pack_missing_after_run": missing,
            "did_not_reach_storage": pack_gets - (index + whole + page + check + missing),
            "checkpoint_object": checkpoint})
    }

    /// Compares the stored state with what the run says. Each saved group is one
    /// revision, and its commands have their places there in the order of arrival.
    async fn check(&self, run: &Run) {
        let (mut places, mut revision) = (Vec::new(), self.revision);
        for group in run.turns.iter().map(|turn| &turn.group) {
            match group.outcome {
                Outcome::Saved => {
                    revision += 1;
                    places.extend((0..group.taken).map(|place| Some((revision, place))));
                }
                Outcome::Failed(_) => places.extend(vec![None; group.taken]),
                Outcome::Conflict => {}
                Outcome::Unknown => panic!("the stored state can be either"),
            }
        }
        places.resize(run.commands.len(), None);
        let engine = self.unmetered();
        let token = engine.begin_points().await.unwrap().base_token().clone();
        assert_eq!(token.revision(), revision, "one revision for each group");
        let commands: Vec<_> = run.commands.iter().zip(&run.fates).zip(places).collect();
        for chunk in commands.chunks(8) {
            let wanted: Vec<_> = chunk
                .iter()
                .flat_map(|((command, _), _)| {
                    let (id, name) = names(command.number, self.schemas);
                    keys(&id, &name)
                })
                .collect();
            let wanted: Vec<_> = wanted.iter().map(String::as_str).collect();
            let (cells, _) = engine.get_many_at(&token, &wanted).await.unwrap();
            for (((command, fate), place), cells) in chunk.iter().zip(cells.chunks(4)) {
                let stored = cells[2].as_ref().map(|receipt| {
                    let text = String::from_utf8(receipt.clone()).unwrap();
                    let mut parts = text.split(' ');
                    let mut part = || parts.next().unwrap().parse::<u64>().unwrap();
                    (part(), part() as usize)
                });
                assert_eq!(stored, *place, "place of {command:?}");
                let saved = matches!(fate, Fate::Saved(_));
                assert_eq!(saved, place.is_some(), "{command:?} is {fate:?}");
                assert!(cells.iter().all(|cell| cell.is_some() == saved));
            }
        }
    }
}

#[test]
fn arrivals_repeat_for_one_seed_and_are_poisson() {
    let commands = arrivals(&load(1, 25.0, 400));
    assert_eq!(commands, arrivals(&load(1, 25.0, 400)));
    assert_ne!(commands, arrivals(&load(2, 25.0, 400)));
    // 10,000 are expected with a standard deviation of 100.
    assert!((9_600..=10_400).contains(&commands.len()));
    // A share of 1/e of exponential gaps is longer than their mean of 40 ms.
    let gaps = commands.windows(2).map(|pair| pair[1].at - pair[0].at);
    let long = gaps.filter(|gap| gap.as_millis() > 40).count();
    assert!((3_400..=3_900).contains(&long), "{long} long gaps");
}

#[tokio::test(start_paused = true)]
async fn results_repeat_for_one_seed() {
    let history = History::load(100, 14).await;
    let mut results = Vec::new();
    for seed in [7, 7, 8] {
        let mut load = load(seed, 25.0, 3);
        load.beside = true;
        let faults = history.faults(seed, synthetic());
        let (run, report) = history.run(arrivals(&load), &load, &faults).await;
        results.push((run.fates, report));
    }
    assert_eq!(results[0], results[1]);
    assert_ne!(results[0].0, results[2].0);
}

#[tokio::test(start_paused = true)]
async fn latency_counts_from_the_arrival() {
    let history = History::load(0, 0).await;
    let mut load = load(1, 0.0, 10);
    load.outside = Duration::from_millis(4);
    let faults = history.faults(1, fixed(10.0, 30.0, 40.0));
    // The first command warms the cache. A later group takes 4 + 10 + 40 = 54 ms:
    // the fixed part, one HEAD read and one HEAD write.
    let commands = at([0, 1_000, 1_010, 1_020]);
    let (run, report) = history.run(commands, &load, &faults).await;
    let ends: Vec<_> = run.fates[1..].to_vec();
    // The last two wait for the second command and then share a group.
    let expected = [1_054, 1_108, 1_108].map(|ms| Fate::Saved(Duration::from_millis(ms)));
    assert_eq!(ends, expected);
    let reads = faults
        .log()
        .iter()
        .filter(|r| r.kind == Kind::RangeGet)
        .count()
        - 3;
    let latency = &report["latency_from_arrival_ms"]["finished"];
    // Sorted: 54, the first command, 88 and 98.
    let first = 54 + 10 * reads;
    assert!((55..88).contains(&first), "{first}");
    assert_eq!(
        *latency,
        json!({"count": 4, "median": first, "p95": 98, "p99": 98, "max": 98})
    );
    // Three from 1,020 to 1,054, while the last two wait for the group of the first.
    assert_eq!(report["most_commands_waiting_or_in_progress"], 3);
    history.check(&run).await;
}

#[tokio::test(start_paused = true)]
async fn a_rate_above_capacity_shows_a_growing_queue_and_unfinished_commands() {
    let history = History::load(100, 0).await;
    let load = load(3, 100.0, 6);
    // A group takes at least 1,100 ms. About 110 commands arrive meanwhile, and one
    // revision holds at most 64.
    let faults = history.faults(3, fixed(100.0, 200.0, 1_000.0));
    let (run, report) = history.run(arrivals(&load), &load, &faults).await;
    let arrived = report["arrived"].as_u64().unwrap();
    let count = |name: &str| report["at_the_end_of_the_window"][name].as_u64().unwrap();
    assert!((500..=700).contains(&arrived));
    assert_eq!(count("finished") + count("unfinished"), arrived);
    assert!(count("unfinished") > arrived / 2);
    assert!(run.turns.len() >= 2 && run.turns.is_sorted_by(|a, b| a.waiting < b.waiting));
    let most = report["most_commands_waiting_or_in_progress"].as_u64();
    assert!(most.unwrap() > arrived / 2);
    // Each figure per change has the changes of its own scope below it.
    let late = report["unfinished_ones_later"]["saved"].as_u64().unwrap();
    assert!(late > 0);
    let whole = &report["whole_run"];
    assert_eq!(whole["saved_changes"], count("finished") + late);
    let inside = &report["commit_work"]["saved_inside_window"];
    assert_eq!(inside["changes"], count("finished"));
    let puts = &whole["requests_with_upkeep_and_retries"]["head_put"];
    let each = puts["total"].as_f64().unwrap() / whole["saved_changes"].as_f64().unwrap();
    assert!((puts["per_saved_change"].as_f64().unwrap() - each).abs() < 0.006);
    let all = &report["latency_from_arrival_ms"]["finished_and_unfinished_at_their_age"];
    assert_eq!(all["count"], arrived);
    assert!(all["p99"].as_u64().unwrap() > 3_000, "{all}");
    history.check(&run).await;
}

#[tokio::test(start_paused = true)]
async fn arrival_order_is_kept_when_a_group_is_split() {
    let history = History::load(100, 0).await;
    let faults = history.faults(1, fixed(2.0, 2.0, 2.0));
    // One revision holds at most 64 commands.
    let (run, report) = history.run(at([0; 70]), &load(1, 0.0, 60), &faults).await;
    history.check(&run).await;
    assert!(run.turns.len() >= 2);
    assert_eq!(report["at_the_end_of_the_window"]["finished"], 70);
}

#[tokio::test(start_paused = true)]
async fn refused_commands_are_reported_as_failed_and_are_not_saved() {
    let history = History::load(100, 15).await;
    let mut load = load(1, 0.0, 60);
    load.checkpoint_at = usize::MAX;
    let faults = history.faults(1, fixed(2.0, 2.0, 2.0));
    // Twenty creates need a pack. The first group takes the last place in HEAD.
    let bursts = [0, 10_000, 20_000].into_iter().flat_map(|ms| [ms; 20]);
    let (run, report) = history.run(at(bursts), &load, &faults).await;
    assert_eq!(
        report["at_the_end_of_the_window"],
        json!({"finished": 20, "failed_and_not_saved": {"backpressure": 40},
            "outcome_unknown": 0, "unfinished": 0})
    );
    assert_eq!(report["whole_run"]["pack_puts_acknowledged"], 1);
    history.check(&run).await;
}

#[tokio::test(start_paused = true)]
async fn a_lost_reply_is_neither_finished_nor_a_known_failure() {
    let history = History::load(0, 0).await;
    let faults = history.faults(1, fixed(2.0, 2.0, 2.0));
    faults.lose_reply(HEAD, 1);
    let (_, report) = history
        .run(at([0, 1_000]), &load(1, 0.0, 10), &faults)
        .await;
    assert_eq!(faults.unfired(), Vec::<String>::new());
    assert_eq!(
        report["at_the_end_of_the_window"],
        json!({"finished": 1, "failed_and_not_saved": {}, "outcome_unknown": 1, "unfinished": 0})
    );
}

/// Twenty creates at once need a pack. Returns the report after `fault`.
async fn with_uncertain_upload(fault: impl FnOnce(&Faults)) -> Value {
    let history = History::load(100, 15).await;
    let mut load = load(1, 0.0, 10);
    load.checkpoint_at = usize::MAX;
    let faults = history.faults(1, fixed(2.0, 2.0, 2.0));
    fault(&faults);
    let (run, report) = history.run(at([0; 20]), &load, &faults).await;
    assert_eq!(faults.unfired(), Vec::<String>::new());
    history.check(&run).await;
    report
}

#[tokio::test(start_paused = true)]
async fn the_check_of_a_landed_upload_is_not_an_index_read() {
    let report = with_uncertain_upload(|faults| faults.lose_reply("/packs/", 1)).await;
    assert_eq!(report["at_the_end_of_the_window"]["finished"], 20);
    // The pack landed, but its reply was lost.
    assert_eq!(report["whole_run"]["pack_puts_acknowledged"], 0);
    let ranges = &report["whole_run"]["immutable_reads_by_range"];
    assert_eq!(ranges["pack_upload_check"], 1);
    assert_eq!(ranges["pack_missing_after_run"], 0);
    assert_eq!(ranges["did_not_reach_storage"], 0);
}

#[tokio::test(start_paused = true)]
async fn uploads_that_never_land_are_reported_as_a_known_failure() {
    let report = with_uncertain_upload(|faults| {
        faults.fail_write("/packs/", 1);
        faults.fail_write("/packs/", 2);
    })
    .await;
    let failed = &report["at_the_end_of_the_window"]["failed_and_not_saved"];
    assert_eq!(*failed, json!({"storage": 20}));
    let ranges = &report["whole_run"]["immutable_reads_by_range"];
    assert_eq!(ranges["pack_missing_after_run"], 2);
    assert_eq!(ranges["pack_upload_check"], 0);
    assert_eq!(ranges["did_not_reach_storage"], 0);
}

/// The second group starts 1 ms before the end of this window, and any takes longer.
fn cut_short() -> Load {
    let mut load = load(1, 0.0, 60);
    load.checkpoint_at = usize::MAX;
    load.window = Duration::from_millis(1_001);
    load
}

#[tokio::test(start_paused = true)]
async fn a_failure_after_the_window_keeps_its_reason() {
    let history = History::load(100, 15).await;
    let faults = history.faults(1, fixed(2.0, 2.0, 2.0));
    let bursts = [0, 1_000].into_iter().flat_map(|ms| [ms; 20]);
    let (run, report) = history.run(at(bursts), &cut_short(), &faults).await;
    assert_eq!(
        report["at_the_end_of_the_window"],
        json!({"finished": 20, "failed_and_not_saved": {}, "outcome_unknown": 0, "unfinished": 20})
    );
    let later = &report["unfinished_ones_later"];
    assert_eq!(later["failed_and_not_saved"], json!({"backpressure": 20}));
    assert_eq!(
        (&later["saved"], &later["never_settled"]),
        (&json!(0), &json!(0))
    );
    history.check(&run).await;
}

#[tokio::test(start_paused = true)]
async fn an_unknown_outcome_after_the_window_is_not_a_known_one() {
    let history = History::load(0, 0).await;
    for (lost, saved) in [(1, 0), (0, 1)] {
        let faults = history.faults(1, fixed(2.0, 2.0, 2.0));
        if lost == 1 {
            faults.lose_reply(HEAD, 2);
        }
        let (_, report) = history.run(at([0, 1_000]), &cut_short(), &faults).await;
        assert_eq!(faults.unfired(), Vec::<String>::new());
        assert_eq!(report["at_the_end_of_the_window"]["unfinished"], 1);
        let later = &report["unfinished_ones_later"];
        assert_eq!(later["outcome_unknown"], lost);
        assert_eq!(later["saved"], saved);
        assert_eq!(later["failed_and_not_saved"], json!({}));
        assert_eq!(later["never_settled"], 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_checkpoint_beside_the_writer_and_a_commit_can_each_lose() {
    let history = History::load(0, 15).await;
    let mut load = load(1, 0.0, 10);
    load.beside = true;
    // Both start at once. A slow upload lets the commit write HEAD first, and with a
    // fast one the checkpoint is ahead of a commit that has pages to read.
    for (create, checkpoint_conflicts, commit_conflicts) in [(400.0, 1, 0), (2.0, 0, 1)] {
        let faults = history.faults(1, fixed(10.0, create, 20.0));
        let (run, report) = history.run(at([0, 5_000]), &load, &faults).await;
        assert_eq!(
            report["whole_run"]["checkpoints"],
            json!({"done": 1, "conflicts": checkpoint_conflicts, "failed": 0})
        );
        assert_eq!(report["whole_run"]["commit_conflicts"], commit_conflicts);
        assert_eq!(report["at_the_end_of_the_window"]["finished"], 2);
        history.check(&run).await;
    }
}

#[tokio::test(start_paused = true)]
async fn requests_agree_with_the_work_that_the_engine_counts() {
    // Large enough for a pack that the engine does not read whole.
    let history = History::load(1_000, 15).await;
    let faults = history.faults(1, fixed(2.0, 2.0, 2.0));
    let commands = at((0..6).map(|number| number * 1_000));
    let (run, report) = history.run(commands, &load(1, 0.0, 10), &faults).await;
    let mut commits = Work::default();
    run.turns
        .iter()
        .for_each(|turn| commits.add(&turn.group.work));
    let upkeep = &run.checkpoints.work;
    let whole = &report["whole_run"];
    let requests = &whole["requests_with_upkeep_and_retries"];
    let total = |name: &str| requests[name]["total"].as_u64().unwrap();
    // Six commits and one checkpoint, each with one HEAD read and one HEAD write.
    assert_eq!(whole["checkpoints"]["done"], 1);
    assert_eq!((commits.head_reads, upkeep.head_reads), (6, 1));
    assert_eq!((total("head_get"), total("head_put")), (7, 7));
    let immutable = commits.range_reads + upkeep.range_reads;
    assert_eq!(total("pack_get") + total("checkpoint_get"), immutable);
    let puts = total("head_put") + total("pack_put") + total("checkpoint_put");
    assert_eq!(puts, commits.put_attempts + upkeep.put_attempts);
    assert_eq!(whole["other_requests"], 0);
    assert_eq!(requests["head_put"]["per_saved_change"], 1.17);
    let ranges = &whole["immutable_reads_by_range"];
    let range = |name: &str| ranges[name].as_u64().unwrap();
    for unused in [
        "pack_upload_check",
        "pack_missing_after_run",
        "did_not_reach_storage",
    ] {
        assert_eq!(range(unused), 0, "{unused}");
    }
    // One index leads to many pages, and it stays in the cache.
    assert!((1..range("tree_page")).contains(&range("pack_index")));
    assert_eq!(range("checkpoint_object"), total("checkpoint_get"));
    let counted = &report["commit_work"]["saved_inside_window"];
    assert_eq!(counted["immutable_reads"], commits.range_reads);
    history.check(&run).await;
}

fn setting<T: FromStr>(name: &str, default: T) -> T {
    let value = std::env::var(format!("ARCO_COMMIT_LOAD_{name}"));
    value.map_or(default, |text| {
        let parsed = text.parse().ok();
        parsed.unwrap_or_else(|| panic!("bad value of {name}: {text}"))
    })
}

/// Prints one line of JSON for each rate and upkeep policy. No figure is judged here.
/// With these delays the server keeps up with `low` in this window, but not with 25.
async fn measure(schemas: usize, low: f64) {
    let file = std::env::var("ARCO_COMMIT_LOAD_SAMPLES").ok();
    let delays = file.as_ref().map_or_else(synthetic, |path| {
        let text = std::fs::read_to_string(path).unwrap();
        let samples: BTreeMap<String, Vec<f64>> = serde_json::from_str(&text).unwrap();
        ["RangeGet", "CreatePut", "ConditionalPut"].map(|kind| samples[kind].clone())
    });
    let rate = setting("RATE", 0.0);
    let loads = if rate > 0.0 {
        vec![(rate, setting("SECONDS", 60))]
    } else {
        vec![(low, 30), (25.0, 8)]
    };
    // The next pack makes a checkpoint due, so that a short run has one.
    let checkpoint_at = setting("CHECKPOINT_AT", 12);
    let history = History::load(schemas, 11).await;
    for ((rate, seconds), beside) in loads.into_iter().flat_map(|l| [(l, false), (l, true)]) {
        let load = Load {
            beside,
            checkpoint_at,
            outside: Duration::from_millis(setting("OUTSIDE_MS", 0)),
            ..load(setting("SEED", 1), rate, seconds)
        };
        let faults = history.faults(load.seed, delays.clone());
        let (run, mut report) = history.run(arrivals(&load), &load, &faults).await;
        report["schemas"] = schemas.into();
        report["delays"] = file.as_ref().map_or("synthetic", |_| "samples file").into();
        // The test runner does not capture this handle, so a passing run shows it.
        let line = format!("\ncommit-load {report}\n");
        std::io::stdout().write_all(line.as_bytes()).unwrap();
        history.check(&run).await;
    }
}

#[tokio::test(start_paused = true)]
async fn load_on_a_small_history() {
    measure(1_000, 5.0).await;
}

/// Loading 100,000 schemas takes most of a minute in CI, so the default is smaller.
#[tokio::test(start_paused = true)]
async fn load_on_a_large_history() {
    measure(setting("LARGE", 20_000), 2.0).await;
}
