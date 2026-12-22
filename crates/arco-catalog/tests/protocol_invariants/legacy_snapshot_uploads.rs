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
use tokio::time::{Instant, sleep};

use super::*;

const LATENCY: Duration = Duration::from_millis(10);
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
    completed_snapshot_puts: AtomicUsize,
    faults: Mutex<SnapshotFaults>,
}

#[derive(Default)]
struct SnapshotFaults {
    fail_put: &'static [&'static str],
    slow_put: Option<&'static str>,
    fail_get: Option<&'static str>,
}

struct InFlight<'a>(&'a AtomicUsize);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

impl DelayedBackend {
    async fn delay(&self) -> InFlight<'_> {
        let active = self.in_flight.fetch_add(1, Relaxed) + 1;
        let request = InFlight(&self.in_flight);
        self.max_in_flight.fetch_max(active, Relaxed);
        sleep(LATENCY).await;
        request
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
                self.in_flight.load(Relaxed),
                0,
                "catalog publication started with a storage request outstanding: {path}"
            );
        }
        let _request = self.delay().await;
        if !is_catalog_snapshot_file(path) {
            return self.inner.put(path, data, condition).await;
        }

        let (fail, slow) = {
            let faults = self.faults.lock().expect("snapshot faults");
            (
                faults.fail_put.iter().any(|file| path.ends_with(file)),
                faults.slow_put.is_some_and(|file| path.ends_with(file)),
            )
        };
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
        self.completed_snapshot_puts.fetch_add(1, Relaxed);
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
    eprintln!("legacy table create: {counts:?}, max_in_flight={peak}, elapsed={elapsed:?}");
    assert_eq!(
        counts,
        BTreeMap::from([("get", 33), ("head", 4), ("create", 8), ("cas", 3)])
    );
    assert_eq!(peak, 5);
    assert_eq!(elapsed, LATENCY * 44);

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
