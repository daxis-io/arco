// The public snapshot helper accepts a catalog state whose module is private.
#![allow(clippy::default_trait_access)]

use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use arco_catalog::parquet_util::write_commits;
use arco_catalog::tier1_snapshot::write_catalog_snapshot_in_dir;
use arco_core::Result;
use arco_core::storage::ObjectMeta;
use async_trait::async_trait;
use sha2::{Digest, Sha256};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};

use super::*;

const LATENCY: Duration = Duration::from_millis(10);
const PARTIAL_PUT_COUNT: usize = 2;
const SNAPSHOT_FILES: [&str; 5] = [
    "catalogs.parquet",
    "namespaces.parquet",
    "tables.parquet",
    "columns.parquet",
    "commits.parquet",
];

#[derive(Default)]
struct DelayedBackend {
    inner: MemoryBackend,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    snapshot_puts_in_flight: AtomicUsize,
    completed_snapshot_puts: AtomicUsize,
    snapshot_timing: Mutex<SnapshotTiming>,
    paused_puts: Mutex<Vec<PausedPut>>,
    all_snapshot_puts_submitted: Notify,
    faults: Mutex<SnapshotFaults>,
}

#[derive(Default)]
struct SnapshotFaults {
    fail_put: &'static [&'static str],
    slow_put: Option<&'static str>,
    fail_get: Option<&'static str>,
    lose_response: Option<&'static str>,
    pause_puts: bool,
}

#[derive(Default)]
struct SnapshotTiming {
    first_started: Option<Instant>,
    last_finished: Option<Instant>,
    peak: usize,
}

struct PausedPut {
    path: String,
    data: Bytes,
    precondition: WritePrecondition,
}

struct InFlight<'a>(&'a AtomicUsize);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

impl DelayedBackend {
    fn start_request(&self) -> InFlight<'_> {
        let active = self.in_flight.fetch_add(1, Relaxed) + 1;
        self.max_in_flight.fetch_max(active, Relaxed);
        InFlight(&self.in_flight)
    }

    async fn delay(&self) -> InFlight<'_> {
        let request = self.start_request();
        sleep(LATENCY).await;
        request
    }

    async fn cancel_with_partial_upload(&self, write: impl Future + Send) -> Vec<PausedPut> {
        self.faults.lock().expect("snapshot faults").pause_puts = true;
        let mut write = Box::pin(write);
        let submitted = tokio::select! {
            _ = &mut write => false,
            result = timeout(Duration::from_secs(30), self.all_snapshot_puts_submitted.notified()) => {
                result.is_ok()
            }
        };
        assert!(
            submitted,
            "all five PUTs must be outstanding before cancellation"
        );
        assert_eq!(
            self.snapshot_puts_in_flight.load(Relaxed),
            SNAPSHOT_FILES.len()
        );
        drop(write);
        assert_eq!(self.snapshot_puts_in_flight.load(Relaxed), 0);
        self.faults.lock().expect("snapshot faults").pause_puts = false;

        // Model storage settling only some of the submitted requests after the caller drops them.
        let puts = std::mem::take(&mut *self.paused_puts.lock().expect("paused PUTs"));
        assert_eq!(puts.len(), SNAPSHOT_FILES.len());
        for put in puts.iter().take(PARTIAL_PUT_COUNT) {
            assert!(matches!(put.precondition, WritePrecondition::DoesNotExist));
            assert!(matches!(
                self.inner
                    .put(&put.path, put.data.clone(), put.precondition.clone())
                    .await
                    .expect("persist submitted PUT on the backend"),
                WriteResult::Success { .. }
            ));
        }
        puts
    }
}

#[async_trait]
impl StorageBackend for DelayedBackend {
    async fn get(&self, path: &str) -> Result<Bytes> {
        let _request = self.delay().await;
        let fail = self.faults.lock().expect("snapshot faults").fail_get;
        if fail.is_some_and(|file| path.ends_with(file)) {
            return Err(arco_core::Error::storage(
                "injected verification GET failure",
            ));
        }
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        let _request = self.delay().await;
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> Result<WriteResult> {
        if is_catalog_publication(path) {
            assert_eq!(
                self.snapshot_puts_in_flight.load(Relaxed),
                0,
                "catalog publication started with a snapshot PUT outstanding: {path}"
            );
        }
        if !is_catalog_snapshot_file(path) {
            let _request = self.delay().await;
            return self.inner.put(path, data, condition).await;
        }

        let _request = self.start_request();
        let active = self.snapshot_puts_in_flight.fetch_add(1, Relaxed) + 1;
        let _snapshot_put = InFlight(&self.snapshot_puts_in_flight);
        {
            let mut timing = self.snapshot_timing.lock().expect("snapshot timing");
            timing.first_started.get_or_insert_with(Instant::now);
            timing.peak = timing.peak.max(active);
        }

        let (fail, slow, lose_response, pause) = {
            let faults = self.faults.lock().expect("snapshot faults");
            (
                faults.fail_put.iter().any(|file| path.ends_with(file)),
                faults.slow_put.is_some_and(|file| path.ends_with(file)),
                faults
                    .lose_response
                    .is_some_and(|file| path.ends_with(file)),
                faults.pause_puts,
            )
        };
        if pause {
            {
                let mut puts = self.paused_puts.lock().expect("paused PUTs");
                puts.push(PausedPut {
                    path: path.to_owned(),
                    data,
                    precondition: condition,
                });
                if puts.len() == SNAPSHOT_FILES.len() {
                    self.all_snapshot_puts_submitted.notify_one();
                }
            }
            return std::future::pending().await;
        }

        sleep(LATENCY).await;
        if slow {
            sleep(LATENCY).await;
        }
        let result = if fail {
            Err(arco_core::Error::storage(format!(
                "injected PUT failure: {path}"
            )))
        } else {
            self.inner.put(path, data, condition).await
        };
        self.snapshot_timing
            .lock()
            .expect("snapshot timing")
            .last_finished = Some(Instant::now());
        self.completed_snapshot_puts.fetch_add(1, Relaxed);
        if lose_response && matches!(result, Ok(WriteResult::Success { .. })) {
            return Err(arco_core::Error::storage(format!(
                "injected lost PUT response after storing {path}"
            )));
        }
        result
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let _request = self.delay().await;
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let _request = self.delay().await;
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        let _request = self.delay().await;
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        let _request = self.delay().await;
        self.inner.signed_url(path, expiry).await
    }
}

fn request_counts(ops: &[SpyOp]) -> BTreeMap<&'static str, usize> {
    let mut counts = BTreeMap::new();
    for op in ops {
        let kind = match op {
            SpyOp::Get { .. } => "get",
            SpyOp::GetRange { .. } => "range",
            SpyOp::Head { .. } => "head",
            SpyOp::Put { precondition, .. } => match precondition {
                WritePrecondition::DoesNotExist => "create",
                WritePrecondition::MatchesVersion(_) => "cas",
                WritePrecondition::None => "unconditional",
            },
            SpyOp::Delete { .. } => "delete",
            SpyOp::List { .. } => "list",
            SpyOp::SignedUrl { .. } => "signed_url",
        };
        *counts.entry(kind).or_default() += 1;
    }
    counts
}

fn is_catalog_publication(path: &str) -> bool {
    path.contains("/manifests/catalog/") || path.ends_with("/manifests/catalog.pointer.json")
}

fn is_catalog_snapshot_file(path: &str) -> bool {
    path.contains("/snapshots/catalog/") && path.ends_with(".parquet")
}

fn snapshot_puts(ops: &[SpyOp]) -> Vec<(usize, &str)> {
    ops.iter()
        .enumerate()
        .filter_map(|(index, op)| match op {
            SpyOp::Put {
                path, precondition, ..
            } if is_catalog_snapshot_file(path) => {
                assert!(matches!(precondition, WritePrecondition::DoesNotExist));
                Some((index, path.as_str()))
            }
            _ => None,
        })
        .collect()
}

async fn legacy_fixture(storage: ScopedStorage) -> CatalogWriter {
    let writer = catalog_writer(storage);
    writer.initialize().await.expect("initialize");
    writer
        .create_catalog("default", None, WriteOptions::default())
        .await
        .expect("create catalog");
    writer
        .create_schema("default", "analytics", None, WriteOptions::default())
        .await
        .expect("create schema");
    writer
}

fn table_request(name: &str) -> RegisterTableInSchemaRequest {
    RegisterTableInSchemaRequest {
        name: name.to_string(),
        description: None,
        location: None,
        format: Some("delta".to_string()),
        table_type: None,
        properties: None,
        columns: vec![test_column("event_id")],
    }
}

#[tokio::test(start_paused = true)]
async fn legacy_snapshot_upload_latency() {
    let delayed = Arc::new(DelayedBackend::default());
    let spy = Arc::new(SpyBackend::new(delayed.clone()));
    let storage = scoped_storage(spy.clone());
    let dir = StateKey::snapshot_dir(CatalogDomain::Catalog, 7);
    let state = Default::default();

    let start = Instant::now();
    let snapshot = write_catalog_snapshot_in_dir(&storage, 7, dir.as_ref(), &state, None)
        .await
        .expect("write snapshot");
    let elapsed = start.elapsed();
    let ops = spy.ops();
    let counts = request_counts(&ops);
    let peak = delayed.max_in_flight.load(Relaxed);
    eprintln!("legacy snapshot helper: {counts:?}, max_in_flight={peak}, elapsed={elapsed:?}");
    assert_eq!(counts, BTreeMap::from([("create", 5)]));
    assert_eq!(peak, 5);
    assert_eq!(elapsed, LATENCY);

    assert_eq!(snapshot.version, 7);
    assert_eq!(snapshot.path, dir.as_ref());
    assert_eq!(snapshot.file_paths(), SNAPSHOT_FILES);
    assert_eq!(snapshot.total_rows, 0);
    assert!(snapshot.tail.is_none());
    let expected_payloads = [
        write_catalogs(&[]),
        write_namespaces(&[]),
        write_tables(&[]),
        write_columns(&[]),
        write_commits(&[]),
    ];
    let mut expected_paths = Vec::new();
    let mut total_bytes = 0;
    for (file, expected) in snapshot.files.iter().zip(expected_payloads) {
        let key = StateKey::snapshot_file_in_dir(dir.as_ref(), &file.path);
        expected_paths.push(storage.snapshot_file(CatalogDomain::Catalog, 7, &file.path));
        let expected = expected.expect("render expected Parquet");
        assert_eq!(
            storage.get_raw(key.as_ref()).await.expect("read file"),
            expected
        );
        assert_eq!(file.byte_size, expected.len() as u64);
        assert_eq!(file.checksum_sha256, hex::encode(Sha256::digest(&expected)));
        assert_eq!(file.row_count, 0);
        assert!(file.position_range.is_none());
        total_bytes += file.byte_size;
    }
    assert_eq!(snapshot.total_bytes, total_bytes);
    let mut actual_paths: Vec<_> = snapshot_puts(&ops)
        .into_iter()
        .map(|(_, path)| path)
        .collect();
    actual_paths.sort_unstable();
    expected_paths.sort_unstable();
    assert_eq!(actual_paths, expected_paths);
}

#[tokio::test(start_paused = true)]
async fn legacy_table_create_snapshot_upload_latency() {
    let delayed = Arc::new(DelayedBackend::default());
    let spy = Arc::new(SpyBackend::new(delayed.clone()));
    let storage = scoped_storage(spy.clone());
    let writer = legacy_fixture(storage.clone()).await;
    spy.clear_ops();
    delayed.max_in_flight.store(0, Relaxed);
    *delayed.snapshot_timing.lock().expect("snapshot timing") = SnapshotTiming::default();

    let start = Instant::now();
    let table = writer
        .register_table_in_schema(
            "default",
            "analytics",
            table_request("events"),
            WriteOptions::default(),
        )
        .await
        .expect("register table");
    let elapsed = start.elapsed();
    let ops = spy.ops();
    let counts = request_counts(&ops);
    let peak = delayed.max_in_flight.load(Relaxed);
    let (upload_peak, upload_elapsed) = {
        let timing = delayed.snapshot_timing.lock().expect("snapshot timing");
        let first = timing.first_started.expect("first snapshot PUT started");
        let last = timing.last_finished.expect("last snapshot PUT finished");
        (timing.peak, last.duration_since(first))
    };
    eprintln!(
        "legacy table create: {counts:?}, max_in_flight={peak}, elapsed={elapsed:?}, \
         upload_max_in_flight={upload_peak}, upload_elapsed={upload_elapsed:?}"
    );
    assert_eq!(upload_peak, SNAPSHOT_FILES.len());
    assert_eq!(upload_elapsed, LATENCY);

    let (pointer, manifest, _) = current_catalog_pointer(&storage).await;
    let snapshot = manifest.snapshot.expect("published snapshot");
    assert_eq!(snapshot.file_paths(), SNAPSHOT_FILES);
    let manifest_put = ops.iter().position(|op| matches!(op, SpyOp::Put { path, precondition: WritePrecondition::DoesNotExist, .. } if path.ends_with(&pointer.manifest_path))).expect("immutable manifest PUT");
    let pointer_put = ops.iter().position(|op| matches!(op, SpyOp::Put { path, precondition: WritePrecondition::MatchesVersion(_), .. } if path.ends_with("/manifests/catalog.pointer.json"))).expect("pointer CAS");
    let puts = snapshot_puts(&ops);
    assert_eq!(puts.len(), SNAPSHOT_FILES.len());
    assert!(puts.iter().all(|(index, _)| *index < manifest_put));
    assert!(manifest_put < pointer_put);
    let visible = CatalogReader::new(storage)
        .get_table_in_schema("default", "analytics", "events")
        .await
        .expect("read selected snapshot")
        .expect("table is visible");
    assert_eq!(visible.id, table.id);
}

#[tokio::test(start_paused = true)]
async fn failed_legacy_table_create_drains_uploads_and_keeps_selected_snapshot() {
    let delayed = Arc::new(DelayedBackend::default());
    let spy = Arc::new(SpyBackend::new(delayed.clone()));
    let storage = scoped_storage(spy.clone());
    let writer = legacy_fixture(storage.clone()).await;
    let retained = writer
        .register_table_in_schema(
            "default",
            "analytics",
            table_request("retained"),
            WriteOptions::default(),
        )
        .await
        .expect("publish a table before injecting faults");
    let (before, _, version) = current_catalog_pointer(&storage).await;

    for (failures, expected_error) in [
        (&["tables.parquet"][..], "tables.parquet"),
        (
            &["catalogs.parquet", "tables.parquet", "columns.parquet"][..],
            "catalogs.parquet",
        ),
    ] {
        *delayed.faults.lock().expect("snapshot faults") = SnapshotFaults {
            fail_put: failures,
            slow_put: Some("catalogs.parquet"),
            ..SnapshotFaults::default()
        };
        delayed.completed_snapshot_puts.store(0, Relaxed);
        spy.clear_ops();
        let error = writer
            .register_table_in_schema(
                "default",
                "analytics",
                table_request("refused"),
                WriteOptions::default(),
            )
            .await
            .expect_err("failed snapshot uploads must refuse publication");
        assert!(error.to_string().contains(expected_error), "{error}");
        assert_eq!(
            delayed.completed_snapshot_puts.load(Relaxed),
            SNAPSHOT_FILES.len()
        );
        assert_eq!(delayed.in_flight.load(Relaxed), 0);
        let ops = spy.ops();
        assert_eq!(snapshot_puts(&ops).len(), SNAPSHOT_FILES.len());
        assert!(
            !ops.iter()
                .any(|op| matches!(op, SpyOp::Put { path, .. } if is_catalog_publication(path)))
        );

        let (after, _, after_version) = current_catalog_pointer(&storage).await;
        assert_eq!(after.manifest_path, before.manifest_path);
        assert_eq!(after_version, version);
        let reader = CatalogReader::new(storage.clone());
        let old_table = reader
            .get_table_in_schema("default", "analytics", "retained")
            .await
            .expect("read selected snapshot after failed write")
            .expect("previous table remains visible");
        assert_eq!(old_table.id, retained.id);
        assert!(
            reader
                .get_table_in_schema("default", "analytics", "refused")
                .await
                .expect("read selected snapshot after failed write")
                .is_none()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn legacy_snapshot_retry_reconciles_only_verifiable_identical_files() {
    let delayed = Arc::new(DelayedBackend::default());
    let spy = Arc::new(SpyBackend::new(delayed.clone()));
    let storage = scoped_storage(spy.clone());
    let dir = StateKey::snapshot_dir(CatalogDomain::Catalog, 7);
    let state = Default::default();

    delayed.faults.lock().expect("snapshot faults").fail_put = &["namespaces.parquet"];
    let error = write_catalog_snapshot_in_dir(&storage, 7, dir.as_ref(), &state, None)
        .await
        .expect_err("one upload failed");
    assert!(error.to_string().contains("namespaces.parquet"), "{error}");
    delayed.faults.lock().expect("snapshot faults").fail_put = &[];

    spy.clear_ops();
    let snapshot = write_catalog_snapshot_in_dir(&storage, 7, dir.as_ref(), &state, None)
        .await
        .expect("retry accepts the four identical files and uploads the missing file");
    assert_eq!(snapshot.file_paths(), SNAPSHOT_FILES);
    assert_eq!(
        request_counts(&spy.ops()),
        BTreeMap::from([("create", 5), ("get", 4)])
    );

    delayed.faults.lock().expect("snapshot faults").fail_get = Some("commits.parquet");
    let error = write_catalog_snapshot_in_dir(&storage, 7, dir.as_ref(), &state, None)
        .await
        .expect_err("an existing file could not be verified");
    assert!(
        matches!(
            &error,
            arco_catalog::CatalogError::PreconditionFailed { message }
                if message.contains("commits.parquet") && message.contains("could not be verified")
        ),
        "{error}"
    );
    delayed.faults.lock().expect("snapshot faults").fail_get = None;

    let dir = StateKey::snapshot_dir(CatalogDomain::Catalog, 8);
    let key = StateKey::snapshot_file_in_dir(dir.as_ref(), "tables.parquet");
    let different = Bytes::from_static(b"existing different bytes");
    assert!(matches!(
        storage
            .put_raw(
                key.as_ref(),
                different.clone(),
                WritePrecondition::DoesNotExist
            )
            .await
            .expect("seed different bytes"),
        WriteResult::Success { .. }
    ));
    let error = write_catalog_snapshot_in_dir(&storage, 8, dir.as_ref(), &state, None)
        .await
        .expect_err("an existing file differs");
    assert!(
        matches!(
            &error,
            arco_catalog::CatalogError::PreconditionFailed { message }
                if message.contains("tables.parquet") && message.contains("different content")
        ),
        "{error}"
    );
    assert_eq!(
        storage.get_raw(key.as_ref()).await.expect("existing file"),
        different
    );
}

#[tokio::test(start_paused = true)]
async fn cancelled_snapshot_upload_retries_the_same_directory() {
    let delayed = Arc::new(DelayedBackend::default());
    let spy = Arc::new(SpyBackend::new(delayed.clone()));
    let storage = scoped_storage(spy.clone());
    let dir = StateKey::snapshot_dir(CatalogDomain::Catalog, 7);
    let state = Default::default();

    let submitted = delayed
        .cancel_with_partial_upload(write_catalog_snapshot_in_dir(
            &storage,
            7,
            dir.as_ref(),
            &state,
            None,
        ))
        .await;
    for (index, put) in submitted.iter().enumerate() {
        assert_eq!(
            delayed
                .inner
                .head(&put.path)
                .await
                .expect("inspect after cancellation")
                .is_some(),
            index < PARTIAL_PUT_COUNT
        );
    }

    spy.clear_ops();
    let retry = write_catalog_snapshot_in_dir(&storage, 7, dir.as_ref(), &state, None)
        .await
        .expect("retry reconciles the files that landed and writes the rest");
    assert_eq!(retry.path, dir.as_ref());
    assert_eq!(retry.file_paths(), SNAPSHOT_FILES);
    assert_eq!(
        request_counts(&spy.ops()),
        BTreeMap::from([("create", 5), ("get", 2)])
    );
    for put in submitted {
        assert_eq!(
            delayed
                .inner
                .get(&put.path)
                .await
                .expect("read retried file"),
            put.data
        );
    }
}

#[tokio::test(start_paused = true)]
async fn cancelled_legacy_table_create_does_not_publish() {
    let delayed = Arc::new(DelayedBackend::default());
    let spy = Arc::new(SpyBackend::new(delayed.clone()));
    let storage = scoped_storage(spy.clone());
    let writer = legacy_fixture(storage.clone()).await;
    let (before, _, version) = current_catalog_pointer(&storage).await;
    spy.clear_ops();

    let submitted = delayed
        .cancel_with_partial_upload(writer.register_table_in_schema(
            "default",
            "analytics",
            table_request("cancelled"),
            WriteOptions::default(),
        ))
        .await;

    let (after, _, after_version) = current_catalog_pointer(&storage).await;
    assert_eq!(after.manifest_path, before.manifest_path);
    assert_eq!(after_version, version);
    assert!(
        CatalogReader::new(storage)
            .get_table_in_schema("default", "analytics", "cancelled")
            .await
            .expect("read selected snapshot after cancelled create")
            .is_none()
    );
    let ops = spy.ops();
    assert_eq!(snapshot_puts(&ops).len(), submitted.len());
    assert!(
        !ops.iter()
            .any(|op| matches!(op, SpyOp::Put { path, .. } if is_catalog_publication(path)))
    );
}

#[tokio::test(start_paused = true)]
async fn snapshot_retry_reconciles_a_put_with_a_lost_response() {
    let delayed = Arc::new(DelayedBackend::default());
    let spy = Arc::new(SpyBackend::new(delayed.clone()));
    let storage = scoped_storage(spy.clone());
    let dir = StateKey::snapshot_dir(CatalogDomain::Catalog, 7);
    let tables = StateKey::snapshot_file_in_dir(dir.as_ref(), "tables.parquet");
    let state = Default::default();
    delayed
        .faults
        .lock()
        .expect("snapshot faults")
        .lose_response = Some("tables.parquet");

    let error = write_catalog_snapshot_in_dir(&storage, 7, dir.as_ref(), &state, None)
        .await
        .expect_err("storage accepted the PUT but its response was lost");
    assert!(
        error.to_string().contains("injected lost PUT response"),
        "{error}"
    );
    let stored = storage
        .head_raw(tables.as_ref())
        .await
        .expect("inspect written file")
        .expect("PUT persisted despite the reported error");
    delayed
        .faults
        .lock()
        .expect("snapshot faults")
        .lose_response = None;

    spy.clear_ops();
    let retry = write_catalog_snapshot_in_dir(&storage, 7, dir.as_ref(), &state, None)
        .await
        .expect("retry reconciles every file including the lost response");
    assert_eq!(retry.file_paths(), SNAPSHOT_FILES);
    assert_eq!(
        request_counts(&spy.ops()),
        BTreeMap::from([("create", 5), ("get", 5)])
    );
    let reconciled = storage
        .head_raw(tables.as_ref())
        .await
        .expect("inspect reconciled file")
        .expect("file still exists");
    assert_eq!(reconciled.version, stored.version);
    assert_eq!(
        storage
            .get_raw(tables.as_ref())
            .await
            .expect("read reconciled file"),
        write_tables(&[]).expect("expected table bytes")
    );
}
