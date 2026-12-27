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

use arco_core::storage::WritePrecondition;
use arco_core::{ScopedStorage, WriteResult};
use arco_incremental_catalog_probe::{Authority, FIXTURE_ALLOCATION, HEAD};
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
        let report = report(&run, load, &faults.log());
        (run, report)
    }

    /// Compares the stored state with what the run says. Each saved group is one
    /// revision, and its commands have their places there in the order of arrival.
    async fn check(&self, run: &Run) {
        let (mut places, mut revision) = (Vec::new(), self.revision);
        for group in &run.groups {
            match group.outcome {
                Outcome::Saved => {
                    revision += 1;
                    places.extend((0..group.taken).map(|place| Some((revision, place))));
                }
                Outcome::Failed(_) => places.extend(vec![None; group.taken]),
                Outcome::Conflict => {}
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
    let count = |name: &str| report[name].as_u64().unwrap();
    let arrived = count("arrived");
    assert!((500..=700).contains(&arrived));
    let ended = count("finished_inside_window") + count("unfinished_at_end");
    assert_eq!(ended, arrived);
    assert!(count("unfinished_at_end") > arrived / 2);
    assert!(run.queues.len() >= 2 && run.queues.is_sorted_by(|a, b| a < b));
    assert!(count("longest_queue") > arrived / 2);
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
    assert!(run.groups.len() >= 2);
    assert_eq!(report["finished_inside_window"], 70);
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
    assert_eq!(report["failed"], json!({"backpressure": 40}));
    assert_eq!(report["finished_inside_window"], 20);
    assert_eq!(report["packs_uploaded"], 1);
    history.check(&run).await;
}

#[tokio::test(start_paused = true)]
async fn a_lost_reply_is_not_counted_as_finished() {
    let history = History::load(0, 0).await;
    let faults = history.faults(1, fixed(2.0, 2.0, 2.0));
    faults.lose_reply(HEAD, 1);
    let (_, report) = history
        .run(at([0, 1_000]), &load(1, 0.0, 10), &faults)
        .await;
    assert_eq!(faults.unfired(), Vec::<String>::new());
    assert_eq!(report["failed"], json!({"outcome unknown": 1}));
    assert_eq!(report["finished_inside_window"], 1);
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
            report["checkpoints"],
            json!({"done": 1, "conflicts": checkpoint_conflicts, "failed": 0})
        );
        assert_eq!(report["groups"]["conflicts"], commit_conflicts);
        assert_eq!(report["finished_inside_window"], 2);
        history.check(&run).await;
    }
}

#[tokio::test(start_paused = true)]
async fn requests_agree_with_the_work_that_the_engine_counts() {
    let history = History::load(100, 15).await;
    let faults = history.faults(1, fixed(2.0, 2.0, 2.0));
    let commands = at((0..6).map(|number| number * 1_000));
    let (run, report) = history.run(commands, &load(1, 0.0, 10), &faults).await;
    let mut work = run.checkpoints.work.clone();
    run.groups.iter().for_each(|group| work.add(&group.work));
    let requests = &report["requests_with_upkeep_and_retries"];
    let total = |kind: &str| requests[kind]["total"].as_u64().unwrap();
    assert_eq!(total("RangeGet"), work.head_reads + work.range_reads);
    assert_eq!(
        total("CreatePut") + total("ConditionalPut"),
        work.put_attempts
    );
    // Six commits and one checkpoint.
    assert_eq!(report["checkpoints"]["done"], 1);
    assert_eq!(total("ConditionalPut"), 7);
    assert_eq!(requests["ConditionalPut"]["per_change"], 1.17);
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
/// With these delays `low` is below the capacity of one server, and 25 is above it.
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
        vec![(low, 40), (25.0, 12)]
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

#[tokio::test(start_paused = true)]
async fn load_on_a_large_history() {
    measure(setting("LARGE", 100_000), 2.0).await;
}
