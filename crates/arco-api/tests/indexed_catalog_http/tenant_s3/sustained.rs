//! Fixed-rate, single-process load through the JWT routes. One binding is
//! also the local destination of a preferred-writer deployment. There is no
//! network forwarding in this test. Competing bindings share only storage.
use super::*;
use std::collections::BTreeSet;
use tokio::task::JoinSet;
use tokio::time::{sleep_until, timeout_at};

const RATE: u32 = 25;
const MAX_IN_FLIGHT: usize = 64;
const PERIOD: Duration = Duration::from_secs(1);
const SAMPLE: Duration = Duration::from_millis(250);
const CHECKPOINT_AT: usize = 12;
static START: OnceLock<Instant> = OnceLock::new();
static REFUSALS: Mutex<Vec<Value>> = Mutex::new(Vec::new());

fn refusal(sequence: u64, packs: usize, commands: u8, reason: &'static str) {
    let at = START.get().unwrap().elapsed().as_micros();
    REFUSALS.lock().unwrap().push(json!({
        "at_us":at, "base_sequence":sequence, "pinned_packs":packs,
        "command_slots":commands, "reason":reason
    }));
}

#[derive(serde::Serialize)]
struct Observation {
    slot: u32,
    binding: usize,
    issuer: u32,
    started_us: u128,
    finished_us: u128,
    latency_us: u128,
    outcome: &'static str,
    #[serde(skip)]
    answer: Answer,
}

// Linux reports the high-water mark of resident memory for this actor alone.
// Read it before the restart scan. This includes setup and all worker threads.
fn peak_rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status.lines().find_map(|line| {
        line.strip_prefix("VmHWM:")?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    })
}

fn offset(slot: u32, issuers: u32) -> Duration {
    Duration::from_millis(u64::from(slot / issuers) * 1_000 / u64::from(RATE))
}

// Schedule independently of completions. The harness records missed slots
// separately from server refusals. Never submit new work during the drain.
async fn drive(
    servers: &[Router],
    start: Instant,
    end: Instant,
    offers: u32,
    issuers: u32,
) -> Vec<Observation> {
    let mut running: JoinSet<Option<Observation>> = JoinSet::new();
    let mut rows: Vec<Observation> = Vec::new();
    for slot in 0..offers {
        let scheduled = start + offset(slot, issuers);
        // Dispatch an entire wave before waiting for the next one.
        if slot.is_multiple_of(issuers) {
            sleep_until(scheduled.into()).await;
        }
        while let Some(done) = running.try_join_next() {
            rows.extend(done.unwrap());
        }
        if Instant::now() >= end {
            break;
        }
        if running.len() >= MAX_IN_FLIGHT {
            continue;
        }
        let binding = usize::try_from(slot).unwrap() % servers.len();
        let server = servers.get(binding).unwrap().clone();
        running.spawn(async move {
            let name = format!("load{slot}");
            let submitted = Instant::now();
            if submitted >= end {
                return None;
            }
            let answer = create(&server, SUBJECT, &name, &name).await;
            let finished = Instant::now();
            Some(Observation {
                slot,
                binding,
                issuer: slot % issuers,
                started_us: submitted.duration_since(start).as_micros(),
                finished_us: finished.duration_since(start).as_micros(),
                latency_us: finished.duration_since(scheduled).as_micros(),
                outcome: outcome(&answer, StatusCode::CREATED),
                answer,
            })
        });
    }
    sleep_until(end.into()).await;
    while let Some(done) = running.join_next().await {
        rows.extend(done.unwrap());
    }
    rows.sort_unstable_by_key(|r| r.slot);
    rows
}

fn should_checkpoint(packs: Option<usize>, ready: Instant, end: Instant) -> bool {
    ready < end && packs.is_some_and(|count| count >= CHECKPOINT_AT)
}

// One independent maintenance writer owns the disposable fixture. Packing
// retains its original clock in both arms and takes priority on equal ticks.
// The added sample is advisory. checkpoint() takes its own pin and still
// requires a conditional HEAD write. No sampling or packing overlaps.
async fn upkeep(engine: &Authority, start: Instant, end: Instant, early: bool) -> Vec<Value> {
    let mut calls = Vec::new();
    let mut pack = start + PERIOD;
    let mut sample = if early { start + SAMPLE } else { end };
    while pack.min(sample) < end {
        sleep_until(pack.min(sample).into()).await;
        let began = Instant::now();
        if began >= end {
            break;
        }
        let packing = pack <= began;
        let (action, due, packs) = if packing {
            ("pack_with_checkpoint", pack, None)
        } else {
            let (_, paths) = Box::pin(engine.selected_pack_paths()).await.unwrap();
            ("checkpoint_only", sample, Some(paths.len()))
        };
        let ready = Instant::now();
        let attempt = if packing {
            Some(Box::pin(engine.pack_with_checkpoint()).await)
        } else if should_checkpoint(packs, ready, end) {
            Some(Box::pin(engine.checkpoint()).await)
        } else {
            None
        };
        let finished = Instant::now();
        let result = match attempt {
            None => json!({"outcome": "sampled"}),
            Some(Ok(work)) => {
                let outcome = match (work.put_attempts, packing) {
                    (0, _) => "noop",
                    (_, true) => "packed",
                    (_, false) => "checkpointed",
                };
                json!({"outcome":outcome,"work":work})
            }
            Some(Err(arco_indexed_state::Error::Conflict)) => json!({"outcome":"conflict"}),
            Some(Err(other)) => panic!("maintenance failed: {other}"),
        };
        calls.push(json!({
            "action":action, "due_us":due.duration_since(start).as_micros(),
            "started_us":began.duration_since(start).as_micros(),
            "finished_us":finished.duration_since(start).as_micros(),
            "sampled_packs":packs, "sample_us":ready.duration_since(began).as_micros(),
            "operation_us":finished.duration_since(ready).as_micros(), "result":result,
        }));
        // Skip ticks missed by this operation only. In particular, do not
        // drop the pack due while a sample or its checkpoint was in flight.
        let (next, interval) = if packing {
            (&mut pack, PERIOD)
        } else {
            (&mut sample, SAMPLE)
        };
        while *next <= Instant::now() {
            *next += interval;
        }
    }
    calls
}

fn summarize(rows: &[Observation], offers: u32, window: Duration) -> Value {
    let mut outcomes = BTreeMap::<_, usize>::new();
    let mut inside = BTreeMap::<_, usize>::new();
    let mut latencies = Vec::new();
    for row in rows {
        *outcomes.entry(row.outcome).or_default() += 1;
        if row.finished_us < window.as_micros() {
            *inside.entry(row.outcome).or_default() += 1;
        }
        if row.outcome == "success" {
            latencies.push(row.latency_us);
        }
    }
    latencies.sort_unstable();
    let percentile = |p: usize| {
        latencies
            .get((p * latencies.len()).div_ceil(100).saturating_sub(1))
            .copied()
    };
    let completed = u32::try_from(inside.get("success").copied().unwrap_or(0)).unwrap();
    let submitted = u32::try_from(rows.len()).unwrap();
    json!({
        "scheduled":offers,"submitted":submitted,"missed":offers-submitted,
        "outcomes":outcomes,"in_window":inside,"completed_in_window":completed,
        "completed_per_second":f64::from(completed)/window.as_secs_f64(),
        "in_flight_at_end":rows.len()-inside.values().sum::<usize>(),
        "success_latency_us":{"p50":percentile(50),"p95":percentile(95),"p99":percentile(99)}
    })
}

async fn verify(server: &Router, rows: &[Observation]) -> (usize, usize) {
    let mut ids = BTreeSet::new();
    let mut verified = 0;
    for chunk in rows.chunks(WIDTH) {
        let checks = chunk.iter().map(|row| async move {
            let name = format!("load{}", row.slot);
            let read = get(server, SUBJECT, &name).await;
            if row.outcome == "success" {
                assert_eq!(read.status, StatusCode::OK, "{}", read.body);
                assert_eq!(read.raw, row.answer.raw);
                let replay = create(server, SUBJECT, &name, &name).await;
                assert_eq!(replay.status, StatusCode::CREATED, "{}", replay.body);
                assert_eq!(replay.raw, row.answer.raw);
            } else if matches!(row.outcome, "contention" | "maintenance") {
                assert_eq!(read.status, StatusCode::NOT_FOUND, "{}", read.body);
            }
            // Record ambiguous results that became visible, but never replay
            // them here. A replay could publish work absent on restart.
            if read.status == StatusCode::NOT_FOUND {
                return None;
            }
            assert_eq!(read.status, StatusCode::OK, "{}", read.body);
            assert_eq!(read.body.get("name").unwrap(), &name);
            let id = read
                .body
                .get("id")
                .and_then(Value::as_str)
                .unwrap()
                .to_owned();
            Some((id, row.outcome == "success"))
        });
        for (id, acknowledged) in futures::future::join_all(checks)
            .await
            .into_iter()
            .flatten()
        {
            assert!(ids.insert(id));
            verified += usize::from(acknowledged);
        }
    }
    (verified, ids.len() - verified)
}

fn early_checkpoint() -> bool {
    match env::var("ARCO_SUSTAINED_CHECKPOINT") {
        Ok(value) => match value.as_str() {
            "control" => false,
            "early" => true,
            _ => panic!("invalid checkpoint arm"),
        },
        Err(env::VarError::NotPresent) => false,
        Err(error) => panic!("invalid checkpoint setting: {error}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated S3 buckets, explicit mode and a fixed duration"]
async fn indexed_sustained_s3() {
    let mode = env::var("ARCO_SUSTAINED_MODE").unwrap();
    let bindings = match mode.as_str() {
        "direct" | "queued" => 1,
        "competing" => 3,
        _ => panic!("invalid sustained publication mode"),
    };
    let seconds: u32 = env::var("ARCO_SUSTAINED_SECONDS").unwrap().parse().unwrap();
    assert!((2..=60).contains(&seconds));
    let issuers: u32 = env::var("ARCO_SUSTAINED_ISSUERS").map_or(1, |s| s.parse().unwrap());
    assert!((1..=3).contains(&issuers));
    let early = early_checkpoint();
    let target = Target::admit();
    let mut config = Box::pin(target.setup()).await;
    config.indexed_catalog_queue = mode != "direct";
    // Isolate publisher backpressure from the unrelated edge quota.
    config.rate_limit.enabled = false;
    let engine = Authority::new(
        ScopedStorage::new_metastore_scoped(target.backend(&target.data), &scope()).unwrap(),
        Allocation::new(
            config.indexed_catalog.as_ref().unwrap().operation_id,
            FIRST_INCARNATION,
        ),
    );
    let mut servers = Vec::new();
    for _ in 0..bindings {
        let server = Box::pin(target.open(config.clone())).await;
        // Other bindings replay the same seed to warm independent caches
        // while keeping the initial catalog size constant.
        let seed = create(&server, SUBJECT, "seed", "seed").await;
        assert_eq!(seed.status, StatusCode::CREATED, "{}", seed.body);
        assert_eq!(get(&server, SUBJECT, "seed").await.raw, seed.raw);
        servers.push(server);
    }
    let setup = target.take();
    let setup_peak_rss_kib = peak_rss_kib();
    let offers = seconds * RATE * issuers;
    let window = Duration::from_secs(u64::from(seconds));
    assert!(arco_indexed_state::PointTxn::observe_publication_backpressure(refusal));
    let start = Instant::now();
    START.set(start).unwrap();
    let end = start + window;
    let (rows, maintenance) = timeout_at((end + Duration::from_secs(90)).into(), async {
        tokio::join!(
            drive(&servers, start, end, offers, issuers),
            upkeep(&engine, start, end, early)
        )
    })
    .await
    .expect("timed out draining writes and maintenance");
    let drain_us = end.elapsed().as_micros();
    let load_peak_rss_kib = peak_rss_kib();
    let wire = target.take();
    let refusals = std::mem::take(&mut *REFUSALS.lock().unwrap());
    drop((servers, engine));

    let fresh = Box::pin(target.open(config)).await;
    let restart = target.take();
    let (verified, unacknowledged_visible) = Box::pin(verify(&fresh, &rows)).await;
    let verification = target.take();
    let summary = summarize(&rows, offers, window);
    let report = json!({
        "transport":env::var("ARCO_INDEXED_TENANT_BENCH").unwrap(),
        "region":env::var("AWS_REGION").unwrap(),"prefix":target.prefix,
        "mode":mode,"bindings":bindings,"seconds":seconds,"rate":RATE * issuers,
        "issuers":issuers,"rate_per_issuer":RATE,
        "early_checkpoint":early,"sample_interval_ms":SAMPLE.as_millis(),
        "checkpoint_at":CHECKPOINT_AT,"publication_refusals":refusals,
        "setup_peak_rss_kib":setup_peak_rss_kib,"load_peak_rss_kib":load_peak_rss_kib,
        "in_flight_limit":MAX_IN_FLIGHT,"maintenance_interval_ms":PERIOD.as_millis(),
        "setup_wire":setup,"load_and_maintenance_wire":wire,"drain_us":drain_us,
        "summary":summary,"maintenance":maintenance,"observations":rows,
        "restart_open_wire":restart,"verification_wire":verification,"verified":verified,
        "unacknowledged_visible":unacknowledged_visible,
    });
    println!("{report}");
    assert!(
        maintenance
            .iter()
            .any(|row| row.get("action").and_then(Value::as_str) == Some("pack_with_checkpoint"))
    );
    assert_eq!(
        early,
        maintenance
            .iter()
            .any(|row| row.get("action").and_then(Value::as_str) == Some("checkpoint_only"))
    );
    assert_eq!(unacknowledged_visible, 0);
    assert_eq!(wire.lists + verification.lists, 0);
    assert!(!verification.methods.contains_key("PUT"));
    assert_eq!(
        verified,
        rows.iter().filter(|r| r.outcome == "success").count()
    );
    assert_eq!(
        summary.get("completed_in_window").unwrap(),
        &offers,
        "missed fixed-window target"
    );
}

#[test]
fn fixed_window_excludes_misses_refusals_and_completions_at_the_deadline() {
    let sample = |slot: u32, finished_us, outcome| {
        let started_us = u128::from(slot) * 40_000;
        Observation {
            slot,
            binding: 0,
            issuer: 0,
            started_us,
            finished_us,
            latency_us: finished_us - started_us,
            outcome,
            answer: Answer {
                status: if outcome == "success" {
                    StatusCode::CREATED
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                },
                retry_after: outcome != "success",
                headers: Vec::new(),
                raw: String::new(),
                body: Value::Null,
            },
        }
    };
    let rows = [
        sample(0, 350_000, "success"),
        sample(1, 300_000, "contention"),
        sample(2, 1_000_000, "success"),
        sample(3, 1_100_000, "maintenance"),
    ];
    let summary = summarize(&rows, RATE, Duration::from_secs(1));
    assert_eq!(summary.pointer("/missed").unwrap(), &21);
    assert_eq!(summary.pointer("/in_flight_at_end").unwrap(), &2);
    assert_eq!(summary.pointer("/completed_in_window").unwrap(), &1);
    assert_eq!(
        summary.pointer("/in_window").unwrap(),
        &json!({"success":1, "contention":1})
    );
    assert_eq!(summary.pointer("/outcomes/success").unwrap(), &2);
    assert_eq!(
        summary.pointer("/success_latency_us/p99").unwrap(),
        &920_000
    );
}

#[test]
fn simultaneous_issuers_keep_the_whole_window_and_per_issuer_rate() {
    for issuers in 1..=3 {
        for tick in 0..RATE {
            for issuer in 0..issuers {
                assert_eq!(
                    offset(tick * issuers + issuer, issuers),
                    Duration::from_millis(u64::from(tick) * 40)
                );
            }
        }
        assert_eq!(offset(RATE * issuers, issuers), Duration::from_secs(1));
    }
}

#[test]
fn early_upkeep_requires_a_live_window_and_twelve_selected_packs() {
    let now = Instant::now();
    let end = now + PERIOD;
    assert!(!should_checkpoint(None, now, end));
    assert!(!should_checkpoint(Some(11), now, end));
    assert!(should_checkpoint(Some(12), now, end));
    assert!(should_checkpoint(Some(16), now, end));
    assert!(!should_checkpoint(Some(16), end, end));
}
