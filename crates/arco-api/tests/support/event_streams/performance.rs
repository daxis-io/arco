//! Matched storage call counts and acknowledgement latency for event streams.

use std::ops::Range;
use std::sync::Mutex;
use std::time::Instant;

use arco_core::Result;
use arco_core::storage::{ListPage, ObjectMeta};
use async_trait::async_trait;
use bytes::Bytes;
use futures::future::join_all;

use super::*;

const SAMPLES: usize = 128;
const RECORDER: &str = "activity_recorder";

#[derive(Default)]
struct Operations {
    calls: BTreeMap<&'static str, usize>,
    put_bytes: usize,
    stage_put_us: Vec<u64>,
}

struct MeteredStorage {
    inner: Arc<dyn StorageBackend>,
    operations: Mutex<Operations>,
    delay: Duration,
}

impl MeteredStorage {
    async fn record(&self, method: &'static str) {
        *self
            .operations
            .lock()
            .unwrap()
            .calls
            .entry(method)
            .or_default() += 1;
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
    }

    fn take_operations(&self) -> Operations {
        std::mem::take(&mut *self.operations.lock().unwrap())
    }
}

#[async_trait]
impl StorageBackend for MeteredStorage {
    async fn get(&self, path: &str) -> Result<Bytes> {
        self.record("GET").await;
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.record("GET (range)").await;
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> Result<WriteResult> {
        let size = data.len();
        let started = Instant::now();
        self.record("PUT").await;
        let result = self.inner.put(path, data, condition).await;
        let elapsed = micros(started.elapsed());
        let mut operations = self.operations.lock().unwrap();
        operations.put_bytes += size;
        if path.contains("/delta/staging/") {
            operations.stage_put_us.push(elapsed);
        }
        result
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.record("DELETE").await;
        self.inner.delete(path).await
    }

    async fn list(&self, path: &str) -> Result<Vec<ObjectMeta>> {
        self.record("LIST").await;
        self.inner.list(path).await
    }

    async fn list_page(&self, path: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.record("LIST (page)").await;
        self.inner.list_page(path, after, limit).await
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.record("HEAD").await;
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[tokio::test]
#[ignore = "performance harness; set ARCO_EVENT_STREAM_PROFILE"]
#[allow(
    clippy::print_stdout,
    reason = "The runner retains the emitted measurements"
)]
async fn event_stream_append_cost() -> anyhow::Result<()> {
    let profile = std::env::var("ARCO_EVENT_STREAM_PROFILE").unwrap();
    let (width, gap) = match profile.as_str() {
        "singleton" => (1, Duration::ZERO),
        "sparse" => (2, Duration::from_millis(4)),
        "burst" | "producer" => (8, Duration::ZERO),
        _ => anyhow::bail!("unknown workload {profile}"),
    };
    let (root, inner, delay): (_, Arc<dyn StorageBackend>, _) =
        std::env::var("ARCO_DELTA_PROOF_BUCKET").map_or_else(
            |_| {
                let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
                (STORAGE_ROOT.to_string(), backend, Duration::from_millis(1))
            },
            |bucket| {
                let backend = arco_storage::from_bucket(&bucket).unwrap();
                (bucket, backend, Duration::ZERO)
            },
        );
    let storage = Arc::new(MeteredStorage {
        inner,
        operations: Mutex::default(),
        delay,
    });
    let fixture = seed_activity_table(storage.clone(), &root, "acme", RECORDER).await;
    let mut config = production_rs256_config(&root);
    // Both arms can finish the full measured workload at storage speed.
    config.rate_limit.burst_size = u32::try_from(SAMPLES + 1)?;
    config.unity_catalog.activity_tables =
        serde_json::from_value(json!({(format!("{TENANT}/acme")): fixture.table_id})).unwrap();
    let router = ServerBuilder::new()
        .config(config)
        .storage_backend(storage.clone())
        .build()
        .test_router();
    let token = table_read_rs256_jwt(TENANT, "acme", RECORDER);
    let (status, warmup) = post_json(&router, QUERY_ACTIVITY_STREAM, &token, sample()).await;
    assert_eq!(status, StatusCode::OK, "{warmup}");
    assert_eq!(warmup["commitVersion"], 1);
    storage.take_operations();

    let mut latencies = Vec::with_capacity(SAMPLES);
    let mut published = BTreeMap::<i64, usize>::new();
    let started = Instant::now();
    for _ in 0..SAMPLES / width {
        for (latency, version) in
            post_wave(&router, &token, profile == "producer", width, gap).await
        {
            latencies.push(latency);
            *published.entry(version).or_default() += 1;
        }
    }
    let duration = micros(started.elapsed());
    let operations = storage.take_operations();
    let groups = published
        .values()
        .fold(BTreeMap::new(), |mut groups, size| {
            *groups.entry(size).or_insert(0) += 1;
            groups
        });
    assert_eq!(latencies.len(), SAMPLES);
    assert_eq!(operations.stage_put_us.len(), published.len());
    assert_eq!(
        published.keys().copied().last().unwrap(),
        i64::try_from(published.len()).unwrap() + 1
    );
    println!(
        "event_stream_cost {}",
        json!({
            "profile": profile,
            "injected_operation_delay_us": micros(delay),
            "events": SAMPLES,
            "elapsed_us": duration,
            "ack_us": latencies,
            "events_per_commit": groups,
            "storage_calls": operations.calls,
            "put_bytes": operations.put_bytes,
            "stage_put_us": operations.stage_put_us,
        }),
    );
    Ok(())
}

async fn post_wave(
    router: &Router,
    token: &str,
    producer: bool,
    width: usize,
    gap: Duration,
) -> Vec<(u64, i64)> {
    if producer {
        let events = (0..width).map(|_| sample()).collect::<Vec<_>>();
        let started = Instant::now();
        let (status, receipts) = post_json(
            router,
            QUERY_ACTIVITY_BATCH,
            token,
            json!({"events": events}),
        )
        .await;
        let latency = micros(started.elapsed());
        assert_eq!(status, StatusCode::OK, "{receipts}");
        let results = receipts["results"].as_array().unwrap();
        assert_eq!(results.len(), width);
        return results
            .iter()
            .zip(events)
            .map(|(receipt, event)| (latency, verify_receipt(receipt, &event["sourceEventId"])))
            .collect();
    }
    let arrival = tokio::time::Instant::now();
    join_all((0..width).map(|offset| async move {
        if offset > 0 && !gap.is_zero() {
            tokio::time::sleep_until(arrival + gap * u32::try_from(offset).unwrap()).await;
        }
        let started = Instant::now();
        let event = sample();
        let id = event["sourceEventId"].clone();
        let (status, receipt) = post_json(router, QUERY_ACTIVITY_STREAM, token, event).await;
        assert_eq!(status, StatusCode::OK, "{receipt}");
        (micros(started.elapsed()), verify_receipt(&receipt, &id))
    }))
    .await
}

fn verify_receipt(receipt: &Value, event_id: &Value) -> i64 {
    assert_eq!(&receipt["sourceEventId"], event_id);
    receipt["commitVersion"].as_i64().unwrap()
}

fn sample() -> Value {
    json!({
        "schemaVersion": 1,
        "sourceEventId": Uuid::now_v7(),
        "occurredAtMs": 1_800_000_000_000_i64,
        "fields": {
            "stage": "admission", "outcome": "admitted",
            "surface_id": "revenue", "release_id": "rel_revenue", "operation_id": "bench"
        }
    })
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap()
}
