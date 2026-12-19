//! Warm versus on-demand writer lifecycle comparison.
//!
//! The ignored benchmark uses the real Arco catalog authority for the Arco
//! path and a deliberately narrow durable/idempotent SlateDB writer contract.
//! It is a lifecycle experiment, not evidence of live-provider performance.

#![allow(
    clippy::expect_used,
    clippy::print_stdout,
    clippy::too_many_lines,
    reason = "contract test and opt-in benchmark keep setup explicit"
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use arco_catalog::StateToken;
use moraine_slatedb_probe::oracle::CatalogFixture;
use moraine_slatedb_probe::writer::SlateWriter;
use slatedb::config::Settings;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;

const TENANT: &str = "writer-lifecycle-tenant";

fn memory_store() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn slatedb_settings() -> Settings {
    Settings {
        flush_interval: Some(slatedb_flush_interval()),
        ..Settings::default()
    }
}

fn slatedb_flush_interval() -> Duration {
    let default = Settings::default()
        .flush_interval
        .expect("SlateDB Settings::default must define flush_interval");
    let Some(value) = std::env::var_os("SLATEDB_FLUSH_INTERVAL_MS") else {
        return default;
    };
    let milliseconds = value
        .to_str()
        .expect("SLATEDB_FLUSH_INTERVAL_MS must be valid UTF-8")
        .parse::<u64>()
        .expect("SLATEDB_FLUSH_INTERVAL_MS must be a positive integer");
    assert!(
        milliseconds > 0,
        "SLATEDB_FLUSH_INTERVAL_MS must be a positive integer"
    );
    Duration::from_millis(milliseconds)
}

#[derive(Default)]
struct Samples(Vec<Duration>);

impl Samples {
    fn push(&mut self, elapsed: Duration) {
        self.0.push(elapsed);
    }

    fn summary(&self) -> serde_json::Value {
        let mut sorted = self.0.clone();
        sorted.sort();
        let count = sorted.len();
        let pick = |quantile: f64| -> f64 {
            if count == 0 {
                return 0.0;
            }
            #[allow(
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                clippy::cast_precision_loss,
                reason = "nearest-rank index over a bounded benchmark sample count"
            )]
            let rank = ((quantile * count as f64).ceil() as usize).clamp(1, count);
            micros(sorted[rank - 1])
        };
        #[allow(clippy::cast_precision_loss, reason = "report-only mean")]
        let mean = if count == 0 {
            0.0
        } else {
            sorted.iter().map(|value| micros(*value)).sum::<f64>() / count as f64
        };
        serde_json::json!({
            "samples": count,
            "p50_us": pick(0.50),
            "p95_us": pick(0.95),
            "p99_us": pick(0.99),
            "mean_us": round(mean),
            "max_us": sorted.last().map_or(0.0, |value| micros(*value)),
        })
    }
}

fn micros(duration: Duration) -> f64 {
    round(duration.as_secs_f64() * 1e6)
}

fn round(value: f64) -> f64 {
    (value * 10.0).round() / 10.0
}

struct ColdRoot {
    fixture: CatalogFixture,
    store: Arc<dyn ObjectStore>,
    path: String,
    initial_token: StateToken,
}

struct WarmRoot {
    fixture: CatalogFixture,
    writer: SlateWriter,
    initial_token: StateToken,
}

async fn cold_root(index: usize) -> ColdRoot {
    let fixture = CatalogFixture::new(TENANT, &format!("cold-{index:04}"))
        .await
        .expect("fixture");
    let initial_token = fixture.token().await.expect("initial token");
    let store = memory_store();
    let path = format!("writer-lifecycle/cold-{index:04}");
    let writer = SlateWriter::open_with_settings(&path, Arc::clone(&store), slatedb_settings())
        .await
        .expect("slatedb genesis open");
    writer.ensure_genesis().await.expect("slatedb genesis");
    writer.close().await.expect("slatedb genesis close");
    ColdRoot {
        fixture,
        store,
        path,
        initial_token,
    }
}

async fn warm_root(index: usize) -> WarmRoot {
    let fixture = CatalogFixture::new(TENANT, &format!("warm-{index:04}"))
        .await
        .expect("fixture");
    let initial_token = fixture.token().await.expect("initial token");
    let writer = SlateWriter::open_with_settings(
        &format!("writer-lifecycle/warm-{index:04}"),
        memory_store(),
        slatedb_settings(),
    )
    .await
    .expect("slatedb warm open");
    writer.ensure_genesis().await.expect("slatedb warm genesis");
    WarmRoot {
        fixture,
        writer,
        initial_token,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slatedb_writer_is_idempotent_after_durable_reopen() {
    let store = memory_store();
    let path = "writer-lifecycle/contract";
    let writer = SlateWriter::open(path, Arc::clone(&store))
        .await
        .expect("open");
    writer.ensure_genesis().await.expect("genesis");
    let committed = writer.mutate("req-1", "orders").await.expect("commit");
    assert_eq!(committed.revision, 1);
    assert!(!committed.duplicate);
    let duplicate = writer.mutate("req-1", "orders").await.expect("duplicate");
    assert_eq!(
        duplicate,
        moraine_slatedb_probe::writer::CommitReceipt {
            revision: 1,
            duplicate: true,
        }
    );
    assert_eq!(writer.head().await.expect("head"), 1);
    assert!(writer.mutate("req-1", "customers").await.is_err());
    assert_eq!(writer.head().await.expect("head after rejected reuse"), 1);
    assert!(writer.mutate("req-2", "orders").await.is_err());
    writer.close().await.expect("close");

    let reopened = SlateWriter::open(path, store).await.expect("reopen");
    assert_eq!(reopened.head().await.expect("reopened head"), 1);
    assert_eq!(
        reopened
            .table_value("orders")
            .await
            .expect("reopened table"),
        Some(bytes::Bytes::from_static(b"req-1"))
    );
    let after_reopen = reopened
        .mutate("req-1", "orders")
        .await
        .expect("reopened duplicate");
    assert_eq!(after_reopen, duplicate);
    assert!(reopened.mutate("req-2", "orders").await.is_err());
    reopened.close().await.expect("reopened close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slatedb_submitted_handle_can_be_awaited_for_durability() {
    let store = memory_store();
    let writer = SlateWriter::open("writer-lifecycle/submitted", Arc::clone(&store))
        .await
        .expect("open");
    writer.ensure_genesis().await.expect("genesis");
    let (receipt, handle) = writer
        .mutate_submitted("req-1", "orders")
        .await
        .expect("submit");
    assert_eq!(receipt.revision, 1);
    handle
        .expect("new write handle")
        .await_durable()
        .await
        .expect("durability");
    assert_eq!(
        writer.table_value("orders").await.expect("table"),
        Some(bytes::Bytes::from_static(b"req-1"))
    );
    writer.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slatedb_concurrent_submitters_share_one_durable_writer() {
    let writer = SlateWriter::open("writer-lifecycle/concurrent", memory_store())
        .await
        .expect("open");
    writer.ensure_genesis().await.expect("genesis");
    let count = 8;
    let mut tasks = Vec::with_capacity(count);
    for index in 0..count {
        let writer = writer.clone();
        tasks.push(tokio::spawn(async move {
            writer
                .mutate(
                    &format!("concurrent-request-{index:04}"),
                    &format!("concurrent-table-{index:04}"),
                )
                .await
                .expect("durable concurrent mutation")
                .revision
        }));
    }
    let mut revisions = Vec::with_capacity(count);
    for task in tasks {
        revisions.push(task.await.expect("concurrent task"));
    }
    revisions.sort_unstable();
    assert_eq!(revisions, (1..=count as u64).collect::<Vec<_>>());
    assert_eq!(writer.head().await.expect("head"), count as u64);
    writer.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn arco_fresh_handle_retry_does_not_create_a_new_commit() {
    let fixture = CatalogFixture::new(TENANT, "arco-idempotency")
        .await
        .expect("fixture");
    let (first, committed) = fixture
        .register_fresh_handle("orders", "req-1")
        .await
        .expect("first commit");
    let (retry, retried) = fixture
        .register_fresh_handle("orders", "req-1")
        .await
        .expect("retry");

    assert_eq!(first.id, retry.id);
    assert_eq!(committed, retried);
    assert_eq!(
        fixture
            .table_at_head("orders")
            .await
            .expect("lookup")
            .unwrap()
            .id,
        first.id
    );
}

/// Opt-in lifecycle benchmark. Run with:
/// `cargo shared test --locked --release --manifest-path experiments/moraine-slatedb-probe/Cargo.toml --test writer_lifecycle -- --ignored --nocapture --test-threads=1`
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "opt-in lifecycle benchmark; run with --release -- --ignored --nocapture"]
async fn writer_lifecycle_report() {
    let roots = env_usize("WRITER_ROOTS", 16).clamp(1, 64);
    let mutations = env_usize("WRITER_MUTATIONS", 4).clamp(1, 16);
    let mut cold = Vec::with_capacity(roots);
    let mut warm = Vec::with_capacity(roots);
    for index in 0..roots {
        cold.push(cold_root(index).await);
        warm.push(warm_root(index).await);
    }

    let mut cold_arco = Samples::default();
    for round in 0..mutations {
        for (index, root) in cold.iter().enumerate() {
            let request_id = format!("cold-arco-{index:04}-{round:04}");
            let table_name = format!("cold_arco_{index:04}_{round:04}");
            let started = Instant::now();
            let (_, token) = root
                .fixture
                .register_fresh_handle(&table_name, &request_id)
                .await
                .expect("cold Arco mutation");
            cold_arco.push(started.elapsed());
            assert_eq!(
                token.logical_sequence(),
                root.initial_token.logical_sequence() + round as u64 + 1
            );
        }
    }

    let mut cold_slatedb_ack = Samples::default();
    let mut cold_slatedb_open = Samples::default();
    let mut cold_slatedb_close = Samples::default();
    for round in 0..mutations {
        for (index, root) in cold.iter().enumerate() {
            let request_id = format!("cold-slate-{index:04}-{round:04}");
            let table_name = format!("cold_slate_{index:04}_{round:04}");
            let started = Instant::now();
            let writer = SlateWriter::open_with_settings(
                &root.path,
                Arc::clone(&root.store),
                slatedb_settings(),
            )
            .await
            .expect("cold SlateDB open");
            cold_slatedb_open.push(started.elapsed());
            let started = Instant::now();
            let receipt = writer
                .mutate(&request_id, &table_name)
                .await
                .expect("cold SlateDB mutation");
            cold_slatedb_ack.push(started.elapsed());
            assert_eq!(receipt.revision, round as u64 + 1);
            assert!(!receipt.duplicate);
            let started = Instant::now();
            writer.close().await.expect("cold SlateDB close");
            cold_slatedb_close.push(started.elapsed());
        }
    }

    let mut warm_arco = Samples::default();
    for round in 0..mutations {
        for (index, root) in warm.iter().enumerate() {
            let request_id = format!("warm-arco-{index:04}-{round:04}");
            let table_name = format!("warm_arco_{index:04}_{round:04}");
            let started = Instant::now();
            let (_, token) = root
                .fixture
                .register_with_request_id(&table_name, &request_id)
                .await
                .expect("warm Arco mutation");
            warm_arco.push(started.elapsed());
            assert_eq!(
                token.logical_sequence(),
                root.initial_token.logical_sequence() + round as u64 + 1
            );
        }
    }

    let mut warm_slatedb = Samples::default();
    let mut warm_slatedb_submission = Samples::default();
    let mut warm_slatedb_durability = Samples::default();
    for round in 0..mutations {
        for (index, root) in warm.iter().enumerate() {
            let request_id = format!("warm-slate-{index:04}-{round:04}");
            let table_name = format!("warm_slate_{index:04}_{round:04}");
            let total_started = Instant::now();
            let submission_started = Instant::now();
            let (receipt, handle) = root
                .writer
                .mutate_submitted(&request_id, &table_name)
                .await
                .expect("warm SlateDB submission");
            warm_slatedb_submission.push(submission_started.elapsed());
            let durability_started = Instant::now();
            handle
                .expect("new warm SlateDB write handle")
                .await_durable()
                .await
                .expect("warm SlateDB durability");
            warm_slatedb_durability.push(durability_started.elapsed());
            warm_slatedb.push(total_started.elapsed());
            assert_eq!(receipt.revision, round as u64 + 1);
            assert!(!receipt.duplicate);
        }
    }

    // The same request must replay the original result without advancing
    // either side's head.
    let cold_request = "cold-arco-0000-0000";
    let cold_table = "cold_arco_0000_0000";
    let before = cold[0].fixture.token().await.expect("cold before retry");
    cold[0]
        .fixture
        .register_fresh_handle(cold_table, cold_request)
        .await
        .expect("cold Arco retry");
    assert_eq!(
        cold[0].fixture.token().await.expect("cold after retry"),
        before
    );
    let duplicate = SlateWriter::mutate_cold_with_settings(
        &cold[0].path,
        Arc::clone(&cold[0].store),
        "cold-slate-0000-0000",
        "cold_slate_0000_0000",
        slatedb_settings(),
    )
    .await
    .expect("cold SlateDB retry");
    assert_eq!(duplicate.revision, 1);
    assert!(duplicate.duplicate);

    for (index, root) in warm.iter().enumerate() {
        let arco_table = format!("warm_arco_{index:04}_0000");
        let arco_request = format!("warm-arco-{index:04}-0000");
        let duplicate = root
            .fixture
            .register_with_request_id(&arco_table, &arco_request)
            .await
            .expect("warm Arco retry");
        assert_eq!(
            duplicate.1,
            root.fixture.token().await.expect("warm Arco head")
        );
        let slate_request = format!("warm-slate-{index:04}-0000");
        let slate_table = format!("warm_slate_{index:04}_0000");
        let slate_duplicate = root
            .writer
            .mutate(&slate_request, &slate_table)
            .await
            .expect("warm SlateDB retry");
        assert_eq!(slate_duplicate.revision, 1);
        assert!(slate_duplicate.duplicate);
        assert_eq!(
            root.writer.head().await.expect("warm SlateDB head"),
            mutations as u64
        );
    }
    for root in &cold {
        let writer = SlateWriter::open_with_settings(
            &root.path,
            Arc::clone(&root.store),
            slatedb_settings(),
        )
        .await
        .expect("cold reopen");
        assert_eq!(writer.head().await.expect("cold head"), mutations as u64);
        writer.close().await.expect("cold close");
    }
    for root in &warm {
        root.writer.close().await.expect("warm close");
    }

    let report = serde_json::json!({
        "probe": "moraine-slatedb-writer-lifecycle",
        "profile": if cfg!(debug_assertions) { "debug (unoptimized)" } else { "release" },
        "data": {
            "roots": roots,
            "mutations_per_root": mutations,
            "samples_per_path": roots * mutations,
        },
        "backends": {
            "arco": "ControlCatalogAuthority format 9 on arco_core::MemoryBackend; fresh-handle path constructs a new authority per mutation; warm path reuses the authority",
            "slatedb": "slatedb 0.16.0 on object_store::memory::InMemory; cold path opens, fences, durably writes, and closes per mutation; warm path reuses one fenced writer",
            "slatedb_flush_interval_ms": slatedb_flush_interval().as_millis(),
        },
        "semantic_checks": [
            "durable revision head survives writer close and reopen",
            "request-id retry returns the original revision without advancing the head",
            "request-id reuse for a different table is rejected",
        ],
        "fresh_authority_handle": {
            "arco_mutation": cold_arco.summary(),
            "meaning": "fresh ControlCatalogAuthority construction plus the real Arco mutation; no separate writer close phase",
        },
        "slatedb_on_demand": {
            "durable_acknowledgement": cold_slatedb_ack.summary(),
            "open_and_fence": cold_slatedb_open.summary(),
            "close": cold_slatedb_close.summary(),
            "meaning": "SlateDB writer open/fence, mutation through durable acknowledgement, and close are reported as separate phases",
        },
        "warm_reused_writer": {
            "arco": warm_arco.summary(),
            "slatedb": warm_slatedb.summary(),
            "slatedb_request_to_durable_acknowledgement": warm_slatedb.summary(),
            "slatedb_submission": warm_slatedb_submission.summary(),
            "slatedb_durability_wait": warm_slatedb_durability.summary(),
        },
        "limitations": [
            "in-memory object store only; no network, S3 request, or provider pricing claim",
            "SlateDB side uses a synthetic revision contract, not Arco StateToken",
            "mutation bodies differ: Arco performs full format-9 registration while SlateDB writes three synthetic keys",
            "the default SlateDB flush interval is 100 ms; the diagnostic override is reported above and no broader settings or compaction sweep is included",
            "no concurrent independent-process race or crash-at-every-commit fault campaign",
            "idle writer memory and scheduler cost are not measured",
            "one fixed execution order; repeat with interleaved trials before treating latency differences as stable",
        ],
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&report).expect("report JSON")
    );
}
