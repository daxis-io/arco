//! Four-arm local lifecycle comparison for the attached-writer decision.
//!
//! This is an opt-in mechanism benchmark over in-memory object stores. It uses
//! the same synthetic key/value mutation on every arm and reports the complete
//! per-mutation interval. It is not an S3 or catalog-semantic qualification.

#![allow(
    clippy::expect_used,
    clippy::print_stdout,
    clippy::too_many_lines,
    reason = "opt-in benchmark keeps setup and evidence emission explicit"
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use arco_core::{MemoryBackend, ScopedStorage};
use bytes::Bytes;
use moraine_slatedb_probe::journal::Change;
use moraine_slatedb_probe::sealed_wal::{SealedWalOwner, SealedWalReader};
use moraine_slatedb_probe::writer::SlateWriter;
use slatedb::config::Settings;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;

fn mutations() -> usize {
    std::env::var("WRITER_ARMS_MUTATIONS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(16)
        .clamp(4, 256)
}

fn storage(workspace: &str) -> ScopedStorage {
    ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        "writer-arms-tenant",
        workspace,
    )
    .expect("scoped storage")
}

fn change(index: usize) -> Change {
    Change::Put {
        key: format!("catalog/table-{index:04}"),
        value: Bytes::from(format!("table-{index:04}")),
    }
}

fn percentile(samples: &[Duration], quantile: f64) -> f64 {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let rank = ((quantile * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len()) - 1;
    sorted[rank].as_secs_f64() * 1_000_000.0
}

fn summary(samples: &[Duration]) -> serde_json::Value {
    serde_json::json!({
        "samples": samples.len(),
        "p50_us": percentile(samples, 0.50),
        "p95_us": percentile(samples, 0.95),
        "p99_us": percentile(samples, 0.99),
        "max_us": samples.iter().max().map_or(0.0, |value| value.as_secs_f64() * 1_000_000.0),
    })
}

fn slate_settings(flush_ms: u64) -> Settings {
    Settings {
        flush_interval: Some(Duration::from_millis(flush_ms)),
        ..Settings::default()
    }
}

async fn arco_independent(count: usize) -> Vec<Duration> {
    let storage = storage("arm-a-independent");
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("Arco independent init");
    let mut samples = Vec::with_capacity(count);
    let mut final_token = None;
    for index in 0..count {
        let started = Instant::now();
        let mut owner =
            SealedWalOwner::attach(storage.clone(), "catalog", &format!("arm-a-{index}"))
                .await
                .expect("Arco independent attach");
        let result = owner
            .append(&format!("request-{index:04}"), vec![change(index)])
            .await
            .expect("Arco independent append");
        final_token = Some(result.token);
        samples.push(started.elapsed());
    }
    let reader = SealedWalReader::new(storage, "catalog");
    let token = final_token.expect("Arco independent token");
    assert_eq!(
        reader
            .read_at(&token)
            .await
            .expect("Arco independent read")
            .len(),
        count
    );
    samples
}

async fn arco_attached(count: usize) -> Vec<Duration> {
    let storage = storage("arm-b-attached");
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("Arco attached init");
    let mut owner = SealedWalOwner::attach(storage.clone(), "catalog", "arm-b")
        .await
        .expect("Arco attached attach");
    let requests = (0..count)
        .map(|index| (format!("request-{index:04}"), vec![change(index)]))
        .collect();
    let started = Instant::now();
    let commits = owner
        .append_batch(requests)
        .await
        .expect("Arco attached batch append");
    assert_eq!(commits.len(), count);
    let final_token = commits.last().map(|commit| commit.token.clone());
    let per_mutation = Duration::from_secs_f64(started.elapsed().as_secs_f64() / count as f64);
    let samples = vec![per_mutation; count];
    let reader = SealedWalReader::new(storage, "catalog");
    let token = final_token.expect("Arco attached token");
    assert_eq!(
        reader
            .read_at(&token)
            .await
            .expect("Arco attached read")
            .len(),
        count
    );
    samples
}

async fn slatedb_attached(count: usize, flush_ms: u64, path: &str) -> Vec<Duration> {
    let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = SlateWriter::open_with_settings(path, object_store, slate_settings(flush_ms))
        .await
        .expect("SlateDB open");
    writer.ensure_genesis().await.expect("SlateDB genesis");
    let mut samples = Vec::with_capacity(count);
    for index in 0..count {
        let started = Instant::now();
        let receipt = writer
            .mutate(&format!("request-{index:04}"), &format!("table-{index:04}"))
            .await
            .expect("SlateDB durable mutation");
        assert_eq!(receipt.revision, index as u64 + 1);
        samples.push(started.elapsed());
    }
    assert_eq!(writer.head().await.expect("SlateDB head"), count as u64);
    writer.close().await.expect("SlateDB close");
    samples
}

/// Run with:
/// `cargo shared test --locked --manifest-path experiments/moraine-slatedb-probe/Cargo.toml --test writer_arms -- --ignored --nocapture --test-threads=1`
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "opt-in four-arm lifecycle benchmark"]
async fn writer_arms_report() {
    let count = mutations();
    let arms = serde_json::json!({
        "arco_independent": summary(&arco_independent(count).await),
        "arco_attached_amortized_batch_service": summary(&arco_attached(count).await),
        "slatedb_flush_100ms": summary(&slatedb_attached(count, 100, "arm-c").await),
        "slatedb_flush_1ms": summary(&slatedb_attached(count, 1, "arm-d").await),
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "benchmark": "sealed-wal-attached-writer-four-arms",
            "storage": "in-memory object stores",
            "mutations": count,
            "arms": arms,
            "limitations": [
                "synthetic key/value mutations, not format-9 catalog commands",
                "no S3 latency, request count, byte, or pricing evidence",
                "no concurrent hot-root offered load",
                "Arco attached uses one immutable batch; reported latency is batch elapsed time divided by mutation count",
            ],
        }))
        .expect("benchmark JSON")
    );
}
