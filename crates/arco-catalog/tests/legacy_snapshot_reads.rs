//! Request overlap, failure order and buffer accounting for loading one legacy
//! catalog snapshot.
#![cfg(feature = "test-utils")]
#![allow(clippy::expect_used)]
// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(
    clippy::indexing_slicing,
    clippy::significant_drop_tightening,
    clippy::too_many_lines
)]

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::Write as _;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_catalog::tier1_state::load_catalog_state;
use arco_catalog::{
    CatalogWriter, ColumnDefinition, RegisterTableInSchemaRequest, Tier1Compactor, Tier1Writer,
    WriteOptions,
};
use arco_core::lock::LockInfo;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::test_inputs::FixedInputs;
use arco_core::{CatalogDomain, CatalogPaths, Error, Result, ScopedStorage};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use tokio::time::{Instant, sleep, timeout};

const LATENCY: Duration = Duration::from_millis(10);
/// A response that does not arrive while the test cares about it.
const STALLED: Duration = Duration::from_hours(24);
/// The catalog lock lease.
const LOCK_LEASE: Duration = Duration::from_secs(30);

/// The order in which one load reports failures.
const SNAPSHOT_FILES: [&str; 5] = [
    "catalogs.parquet",
    "namespaces.parquet",
    "tables.parquet",
    "columns.parquet",
    "commits.parquet",
];

/// Snapshot GETs that one load keeps in flight.
const READS_IN_FLIGHT: usize = 5;
/// Time one load waits for its five snapshot GETs.
const READ_STAGE: Duration = LATENCY;

#[derive(Debug, Clone, Copy)]
enum Fault {
    NotFound,
    ResourceNotFound,
    Get,
    Corrupt,
}

#[derive(Debug, Clone)]
struct Call {
    kind: &'static str,
    path: String,
    start: Instant,
    /// `None` while the request is outstanding, and for good once it is cancelled.
    end: Option<Instant>,
}

/// Raw snapshot bytes returned by the backend and not yet dropped by the loader.
#[derive(Debug, Default)]
struct RawBytes {
    total: usize,
    live: usize,
    peak: usize,
}

struct RawBuffer {
    bytes: Bytes,
    raw: Arc<Mutex<RawBytes>>,
}

impl RawBuffer {
    fn track(bytes: Bytes, raw: &Arc<Mutex<RawBytes>>) -> Bytes {
        let mut counts = raw.lock().expect("raw bytes");
        counts.total += bytes.len();
        counts.live += bytes.len();
        counts.peak = counts.peak.max(counts.live);
        drop(counts);
        Bytes::from_owner(Self {
            bytes,
            raw: Arc::clone(raw),
        })
    }
}

impl AsRef<[u8]> for RawBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for RawBuffer {
    fn drop(&mut self) {
        self.raw.lock().expect("raw bytes").live -= self.bytes.len();
    }
}

/// Counts a request until it finishes or its future is dropped.
struct InFlight<'a>(&'a AtomicUsize);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Memory storage that delays and times every request, and can fail the GETs of
/// individual snapshot files.
#[derive(Default)]
struct TimedBackend {
    inner: MemoryBackend,
    calls: Mutex<Vec<Call>>,
    in_flight: AtomicUsize,
    raw: Arc<Mutex<RawBytes>>,
    faults: Mutex<BTreeMap<&'static str, Fault>>,
    delays: Mutex<BTreeMap<&'static str, Duration>>,
}

impl TimedBackend {
    async fn call<T: Send>(
        &self,
        kind: &'static str,
        path: &str,
        delay: Duration,
        request: impl Future<Output = Result<T>> + Send,
    ) -> Result<T> {
        let index = self.begin(kind, path);
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        let _request = InFlight(&self.in_flight);
        sleep(delay).await;
        let result = request.await;
        self.calls.lock().expect("calls")[index].end = Some(Instant::now());
        result
    }

    fn begin(&self, kind: &'static str, path: &str) -> usize {
        let mut calls = self.calls.lock().expect("calls");
        calls.push(Call {
            kind,
            path: path.to_string(),
            start: Instant::now(),
            end: None,
        });
        calls.len() - 1
    }

    fn reset(&self) {
        self.calls.lock().expect("calls").clear();
        *self.raw.lock().expect("raw bytes") = RawBytes::default();
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().expect("calls").clone()
    }

    fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Relaxed)
    }

    fn set_faults(&self, faults: impl IntoIterator<Item = (&'static str, Fault)>) {
        *self.faults.lock().expect("faults") = faults.into_iter().collect();
    }

    fn set_delays(&self, delays: impl IntoIterator<Item = (&'static str, Duration)>) {
        *self.delays.lock().expect("delays") = delays.into_iter().collect();
    }

    async fn get_snapshot_file(&self, path: &str, file: &'static str) -> Result<Bytes> {
        let fault = self.faults.lock().expect("faults").get(file).copied();
        let bytes = match fault {
            None => self.inner.get(path).await?,
            Some(Fault::NotFound) => return Err(Error::NotFound(path.to_string())),
            Some(Fault::ResourceNotFound) => {
                return Err(Error::ResourceNotFound {
                    resource_type: "object",
                    id: path.to_string(),
                });
            }
            Some(Fault::Get) => return Err(Error::storage(format!("injected failure: {file}"))),
            Some(Fault::Corrupt) => corrupt_parquet(file),
        };
        Ok(RawBuffer::track(bytes, &self.raw))
    }
}

/// A Parquet footer that claims more metadata than the file holds. The claimed
/// length differs per file, so the decode error identifies the file.
fn corrupt_parquet(file: &str) -> Bytes {
    let index = SNAPSHOT_FILES
        .iter()
        .position(|candidate| *candidate == file)
        .expect("snapshot file");
    let claimed = 1000 + u32::try_from(index).expect("small index");
    Bytes::from([&claimed.to_le_bytes()[..], b"PAR1"].concat())
}

fn snapshot_file(path: &str) -> Option<&'static str> {
    let (dir, name) = path.rsplit_once('/')?;
    if !dir.contains("/snapshots/catalog/") {
        return None;
    }
    SNAPSHOT_FILES.into_iter().find(|file| *file == name)
}

#[async_trait]
impl StorageBackend for TimedBackend {
    async fn get(&self, path: &str) -> Result<Bytes> {
        let Some(file) = snapshot_file(path) else {
            return self.call("get", path, LATENCY, self.inner.get(path)).await;
        };
        let delay = self.delays.lock().expect("delays").get(file).copied();
        self.call(
            "get",
            path,
            delay.unwrap_or(LATENCY),
            self.get_snapshot_file(path, file),
        )
        .await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.call("range", path, LATENCY, self.inner.get_range(path, range))
            .await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> Result<WriteResult> {
        let kind = match &condition {
            WritePrecondition::DoesNotExist => "create",
            WritePrecondition::MatchesVersion(_) => "cas",
            WritePrecondition::None => "unconditional",
        };
        self.call(kind, path, LATENCY, self.inner.put(path, data, condition))
            .await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.call("delete", path, LATENCY, self.inner.delete(path))
            .await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.call("list", prefix, LATENCY, self.inner.list(prefix))
            .await
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.call("head", path, LATENCY, self.inner.head(path))
            .await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.call("sign", path, LATENCY, self.inner.signed_url(path, expiry))
            .await
    }
}

struct Fixture {
    backend: Arc<TimedBackend>,
    storage: ScopedStorage,
    writer: CatalogWriter,
    snapshot_path: String,
}

/// A legacy catalog whose current snapshot has rows in all five files.
async fn fixture() -> Fixture {
    let backend = Arc::new(TimedBackend::default());
    let storage = ScopedStorage::new(backend.clone(), "acme", "production").expect("scope");
    let writer = CatalogWriter::new(storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())));
    writer.initialize().await.expect("initialize");
    writer
        .create_catalog("default", None, WriteOptions::default())
        .await
        .expect("create catalog");
    writer
        .create_schema("default", "analytics", None, WriteOptions::default())
        .await
        .expect("create schema");
    create_table(&writer, "seed").await;
    let snapshot_path = Tier1Writer::new(storage.clone())
        .read_manifest()
        .await
        .expect("manifest")
        .catalog
        .snapshot_path;
    backend.reset();
    Fixture {
        backend,
        storage,
        writer,
        snapshot_path,
    }
}

async fn create_table(writer: &CatalogWriter, name: &str) {
    try_create_table(writer, name).await.expect("create table");
}

async fn try_create_table(writer: &CatalogWriter, name: &str) -> arco_catalog::Result<()> {
    writer
        .register_table_in_schema(
            "default",
            "analytics",
            RegisterTableInSchemaRequest {
                name: name.to_string(),
                description: None,
                location: None,
                format: Some("delta".to_string()),
                table_type: None,
                properties: None,
                columns: vec![ColumnDefinition {
                    name: "event_id".to_string(),
                    data_type: "STRING".to_string(),
                    is_nullable: false,
                    ordinal: 0,
                    description: None,
                }],
            },
            WriteOptions::default(),
        )
        .await
        .map(|_| ())
}

impl Fixture {
    async fn load_error(&self) -> String {
        let error = load_catalog_state(&self.storage, &self.snapshot_path)
            .await
            .expect_err("load must fail");
        format!("{error:?}")
    }

    async fn lock_record(&self) -> LockInfo {
        let record = self
            .storage
            .get_raw(&CatalogPaths::domain_lock(CatalogDomain::Catalog))
            .await
            .expect("lock record");
        serde_json::from_slice(&record).expect("parse lock record")
    }

    async fn file_sizes(&self) -> Vec<usize> {
        let mut sizes = Vec::new();
        for file in SNAPSHOT_FILES {
            let path = format!("{}/{file}", self.snapshot_path.trim_end_matches('/'));
            let meta = self.storage.head_raw(&path).await.expect("head");
            sizes.push(usize::try_from(meta.expect("snapshot file").size).expect("size"));
        }
        sizes
    }
}

fn snapshot_gets(calls: &[Call]) -> Vec<Call> {
    calls
        .iter()
        .filter(|call| call.kind == "get" && snapshot_file(&call.path).is_some())
        .cloned()
        .collect()
}

fn sorted_files(calls: &[Call]) -> Vec<&'static str> {
    let mut files: Vec<_> = calls
        .iter()
        .filter_map(|call| snapshot_file(&call.path))
        .collect();
    files.sort_unstable();
    files
}

fn all_files() -> Vec<&'static str> {
    let mut files = SNAPSHOT_FILES.to_vec();
    files.sort_unstable();
    files
}

fn finished(call: &Call) -> Instant {
    call.end.expect("request finished")
}

fn max_overlap(calls: &[Call]) -> usize {
    calls
        .iter()
        .map(|at| {
            calls
                .iter()
                .filter(|call| call.start <= at.start && at.start < finished(call))
                .count()
        })
        .max()
        .unwrap_or(0)
}

fn stage_time(calls: &[Call]) -> Duration {
    let start = calls.iter().map(|call| call.start).min().expect("calls");
    let end = calls.iter().map(finished).max().expect("calls");
    end - start
}

fn counts(calls: &[Call]) -> BTreeMap<&'static str, usize> {
    let mut counts = BTreeMap::new();
    for call in calls {
        *counts.entry(call.kind).or_default() += 1;
    }
    counts
}

/// Writes past the test harness's output capture, so a passing CI run keeps the
/// numbers in its log.
fn report(line: &str) {
    writeln!(std::io::stderr(), "\nlegacy_snapshot_reads: {line}").expect("stderr");
}

#[tokio::test(start_paused = true)]
async fn one_load_reads_five_files() {
    let fixture = fixture().await;
    let sizes = fixture.file_sizes().await;
    fixture.backend.reset();

    let start = Instant::now();
    let state = load_catalog_state(&fixture.storage, &fixture.snapshot_path)
        .await
        .expect("load");
    let elapsed = start.elapsed();

    let calls = fixture.backend.calls();
    let overlap = max_overlap(&calls);
    let raw = fixture.backend.raw.lock().expect("raw bytes");
    report(&format!(
        "helper: {:?}, max_in_flight={overlap}, elapsed={elapsed:?}, file_bytes={sizes:?}, {raw:?}",
        counts(&calls)
    ));
    assert_eq!(counts(&calls), BTreeMap::from([("get", 5)]));
    assert_eq!(sorted_files(&calls), all_files());
    assert_eq!(overlap, READS_IN_FLIGHT);
    assert_eq!(elapsed, READ_STAGE);

    assert_eq!(raw.total, sizes.iter().sum::<usize>());
    assert_eq!(raw.live, 0, "the loader keeps no raw buffer");

    assert_eq!(state.catalogs.len(), 1);
    assert_eq!(state.namespaces.len(), 1);
    assert_eq!(state.tables.len(), 1);
    assert_eq!(state.columns.len(), 1);
    assert!(!state.commits.is_empty());
}

#[tokio::test(start_paused = true)]
async fn table_create_loads_the_snapshot_twice() {
    let fixture = fixture().await;

    let start = Instant::now();
    create_table(&fixture.writer, "events").await;
    let elapsed = start.elapsed();

    let calls = fixture.backend.calls();
    let gets = snapshot_gets(&calls);
    assert_eq!(gets.len(), 10, "one load each in the writer and compactor");
    let (writer, compactor) = gets.split_at(5);
    let overlap = max_overlap(&gets);
    let stage = stage_time(writer) + stage_time(compactor);
    // Other requests on this path are not this test's subject: report the totals
    // without asserting them.
    report(&format!(
        "table create: snapshot_gets={}, max_in_flight={overlap}, snapshot_stage={stage:?}, \
         all_requests={:?}, total_elapsed={elapsed:?}",
        gets.len(),
        counts(&calls)
    ));
    assert_eq!(sorted_files(writer), all_files());
    assert_eq!(sorted_files(compactor), all_files());
    assert_eq!(overlap, READS_IN_FLIGHT);
    assert_eq!(stage, READ_STAGE * 2);
}

#[tokio::test(start_paused = true)]
async fn empty_snapshot_issues_no_requests() {
    let fixture = fixture().await;
    fixture
        .backend
        .set_faults(SNAPSHOT_FILES.map(|file| (file, Fault::Get)));
    for path in ["", "snapshots/catalog/v0", "snapshots/catalog/v0/"] {
        let state = load_catalog_state(&fixture.storage, path)
            .await
            .expect("empty snapshot");
        assert!(state.catalogs.is_empty() && state.commits.is_empty());
    }
    assert!(fixture.backend.calls().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_missing_file_is_an_empty_table() {
    let fixture = fixture().await;
    let complete = load_catalog_state(&fixture.storage, &fixture.snapshot_path)
        .await
        .expect("load");
    for fault in [Fault::NotFound, Fault::ResourceNotFound] {
        for missing in SNAPSHOT_FILES {
            fixture.backend.set_faults([(missing, fault)]);
            let state = load_catalog_state(&fixture.storage, &fixture.snapshot_path)
                .await
                .expect("a missing file is not an error");
            let mut expected = complete.clone();
            match missing {
                "catalogs.parquet" => expected.catalogs.clear(),
                "namespaces.parquet" => expected.namespaces.clear(),
                "tables.parquet" => expected.tables.clear(),
                "columns.parquet" => expected.columns.clear(),
                _ => expected.commits.clear(),
            }
            assert_eq!(format!("{state:?}"), format!("{expected:?}"));
        }
    }
}

/// For each file in order, a GET error or a decode error wins over any failure
/// in a later file, even when the later file's response arrives first.
#[tokio::test(start_paused = true)]
async fn mixed_failures_report_the_first_file_in_order() {
    let fixture = fixture().await;
    let failures = [Fault::Get, Fault::Corrupt];
    fixture.backend.set_delays(
        SNAPSHOT_FILES
            .into_iter()
            .zip([5_u32, 4, 3, 2, 1].map(|steps| LATENCY * steps)),
    );

    let mut alone = Vec::new();
    for file in SNAPSHOT_FILES {
        for fault in failures {
            fixture.backend.set_faults([(file, fault)]);
            alone.push((file, fault, fixture.load_error().await));
        }
    }
    let distinct: BTreeSet<_> = alone.iter().map(|(_, _, error)| error).collect();
    assert_eq!(
        distinct.len(),
        10,
        "each failure is identifiable: {alone:?}"
    );

    for (index, first) in SNAPSHOT_FILES.into_iter().enumerate() {
        for (_, fault, expected) in alone.iter().filter(|(file, _, _)| *file == first) {
            for later in SNAPSHOT_FILES.into_iter().skip(index + 1) {
                for later_fault in failures {
                    fixture
                        .backend
                        .set_faults([(first, *fault), (later, later_fault)]);
                    assert_eq!(
                        &fixture.load_error().await,
                        expected,
                        "{first} {fault:?} with {later} {later_fault:?}"
                    );
                }
            }

            // Missing earlier files do not hide or reorder a later failure.
            let earlier = SNAPSHOT_FILES
                .into_iter()
                .take(index)
                .map(|file| (file, Fault::NotFound));
            fixture.backend.set_faults(earlier.chain([(first, *fault)]));
            assert_eq!(&fixture.load_error().await, expected);
        }
    }
}

/// A failed first file is reported without waiting for the other reads.
#[tokio::test(start_paused = true)]
async fn first_failure_drops_a_stalled_read() {
    let fixture = fixture().await;
    fixture.backend.set_delays([("commits.parquet", STALLED)]);
    for fault in [Fault::Get, Fault::Corrupt] {
        fixture.backend.reset();
        fixture.backend.set_faults([("catalogs.parquet", fault)]);

        let start = Instant::now();
        fixture.load_error().await;
        assert_eq!(start.elapsed(), LATENCY);

        assert_eq!(fixture.backend.calls().len(), READS_IN_FLIGHT);
        assert_eq!(fixture.backend.in_flight(), 0);
        assert_eq!(fixture.backend.raw.lock().expect("raw bytes").live, 0);
    }
}

/// The failed load ends the write that holds the catalog lock, and the next
/// writer gets the lock through its release. The lock clock is pinned, so no
/// lease can expire during the test.
#[tokio::test(start_paused = true)]
async fn failed_table_create_releases_the_lock_despite_a_stalled_read() {
    let pinned = Utc::now();
    let _lock_clock = FixedInputs::at(pinned);
    let fixture = fixture().await;
    let before = fixture.lock_record().await;
    fixture
        .backend
        .set_faults([("catalogs.parquet", Fault::Get)]);
    fixture.backend.set_delays([("commits.parquet", STALLED)]);

    let start = Instant::now();
    let error = try_create_table(&fixture.writer, "refused")
        .await
        .expect_err("the snapshot load fails");
    assert!(error.to_string().contains("catalogs.parquet"), "{error}");
    let gets = snapshot_gets(&fixture.backend.calls());
    assert_eq!(gets.len(), 5, "the write stops at its first load");

    fixture.backend.set_faults([]);
    fixture.backend.set_delays([]);
    let next = CatalogWriter::new(fixture.storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(fixture.storage.clone())));
    create_table(&next, "accepted").await;
    assert!(start.elapsed() < LOCK_LEASE, "{:?}", start.elapsed());

    let after = fixture.lock_record().await;
    assert_eq!(
        after.sequence_number,
        before.sequence_number + 2,
        "the refused writer and then the next writer each acquired once"
    );
    assert_eq!(
        after.acquired_at, pinned,
        "the next writer acquired at the instant the refused lease began"
    );
}

/// A later file's failure is not reported until every earlier file has been
/// read and decoded.
#[tokio::test(start_paused = true)]
async fn a_slow_earlier_file_still_decides() {
    let fixture = fixture().await;
    let slow = LATENCY * 3;
    fixture.backend.set_delays([("catalogs.parquet", slow)]);

    for (faults, expected) in [
        (vec![("commits.parquet", Fault::Get)], "commits.parquet"),
        (
            vec![
                ("catalogs.parquet", Fault::Get),
                ("commits.parquet", Fault::Get),
            ],
            "catalogs.parquet",
        ),
    ] {
        fixture.backend.set_faults(faults);
        let start = Instant::now();
        let error = fixture.load_error().await;
        assert!(error.contains(expected), "{error}");
        assert_eq!(start.elapsed(), slow);
    }
}

/// Raw buffers accumulate only behind an earlier file that has not arrived.
#[tokio::test(start_paused = true)]
async fn raw_buffers_overlap_only_behind_an_outstanding_file() {
    let fixture = fixture().await;
    let sizes = fixture.file_sizes().await;
    let largest = sizes.iter().copied().max().expect("sizes");
    for (arrival, steps, expected) in [
        ("file order", [1_u32, 2, 3, 4, 5], largest),
        ("reverse order", [5, 4, 3, 2, 1], sizes.iter().sum()),
    ] {
        fixture.backend.reset();
        fixture.backend.set_delays(
            SNAPSHOT_FILES
                .into_iter()
                .zip(steps.map(|step| LATENCY * step)),
        );
        load_catalog_state(&fixture.storage, &fixture.snapshot_path)
            .await
            .expect("load");
        let peak = fixture.backend.raw.lock().expect("raw bytes").peak;
        report(&format!("raw buffers, {arrival}: peak={peak}"));
        assert_eq!(peak, expected, "{arrival}");
    }
}

#[tokio::test(start_paused = true)]
async fn dropping_a_load_stops_its_requests() {
    let fixture = fixture().await;
    timeout(
        LATENCY / 2,
        load_catalog_state(&fixture.storage, &fixture.snapshot_path),
    )
    .await
    .expect_err("the load is dropped before any response");
    assert_eq!(fixture.backend.in_flight(), 0);
    sleep(LATENCY * 10).await;

    let calls = fixture.backend.calls();
    assert_eq!(calls.len(), READS_IN_FLIGHT);
    assert!(
        calls.iter().all(|call| call.end.is_none()),
        "no request may continue after its load is dropped"
    );
}
