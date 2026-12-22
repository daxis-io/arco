use std::collections::BTreeMap;
use std::io::Write as _;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arco_core::control_plane_transactions::{
    ControlPlaneTxDomain, ControlPlaneTxKind, ControlPlaneTxPaths, ControlPlaneTxStatus,
    RootTxManifest, RootTxManifestDomain, RootTxReceipt, RootTxRecord,
};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{CatalogDomain, CatalogPaths};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use futures::FutureExt;
use futures::future::join_all;
use tokio::sync::oneshot;

use super::*;
use crate::error::CatalogError;
use crate::manifest::DomainManifestPointer;
use crate::parquet_util::{ColumnRecord, TableRecord};
use crate::state::CatalogState;
use crate::tier1_snapshot::write_catalog_snapshot;
use crate::write_options::WriteOptions;
use crate::writer::{Column, Table};
use crate::{CatalogReader, CatalogWriter, Tier1Compactor};

const ROOMY: usize = 64 * 1024 * 1024;

/// Counts reads of snapshot files; everything else passes through.
#[derive(Default)]
struct CountingBackend {
    inner: MemoryBackend,
    snapshot_reads: AtomicUsize,
}

impl CountingBackend {
    fn take_snapshot_reads(&self) -> usize {
        self.snapshot_reads.swap(0, Ordering::SeqCst)
    }
}

#[async_trait]
impl StorageBackend for CountingBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        if path.ends_with(".parquet") {
            self.snapshot_reads.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

fn shared(max_bytes: usize, max_snapshots: usize) -> Arc<SharedCatalogSnapshots> {
    Arc::new(SharedCatalogSnapshots::new(max_bytes, max_snapshots))
}

fn memory() -> Arc<dyn StorageBackend> {
    Arc::new(MemoryBackend::new())
}

fn storage(backend: &Arc<dyn StorageBackend>, tenant: &str) -> ScopedStorage {
    ScopedStorage::new(Arc::clone(backend), tenant, "workspace").expect("storage")
}

fn manifest(version: u64) -> CatalogDomainManifest {
    let mut manifest = CatalogDomainManifest::new();
    manifest.snapshot_version = version;
    manifest.updated_at = chrono::DateTime::UNIX_EPOCH;
    manifest
}

fn key_for(storage: &ScopedStorage, manifest: &CatalogDomainManifest) -> SnapshotKey {
    let scope = ControlPlaneScope::new(storage.tenant_id(), storage.workspace_id(), "metastore")
        .expect("scope");
    SnapshotKey::new(storage, &scope, manifest).expect("key")
}

fn key(backend: &Arc<dyn StorageBackend>, tenant: &str) -> SnapshotKey {
    key_for(&storage(backend, tenant), &manifest(1))
}

/// A model with `count` tables of `width` columns each.
fn model(count: usize, width: usize) -> CatalogReadModel {
    let mut tables = Vec::new();
    let mut columns = Vec::new();
    for index in 0..count {
        let id = format!("01937f5e-0000-7000-8000-{index:012}");
        tables.push(Table {
            id: id.clone(),
            namespace_id: "01937f5e-0000-7000-8000-namespace000".to_string(),
            name: format!("table_{index:05}"),
            description: Some("A table used to size the model".to_string()),
            location: Some(format!("s3://bucket/warehouse/table_{index:05}")),
            format: Some("delta".to_string()),
            table_type: Some("EXTERNAL".to_string()),
            properties: Some(BTreeMap::from([("team".to_string(), "data".to_string())])),
            created_at: 1,
            updated_at: 1,
            owner_principal_id: Some("user_admin".to_string()),
        });
        for ordinal in 0..width {
            columns.push(Column {
                id: format!("01937f5e-1111-7000-8000-{ordinal:012}"),
                table_id: id.clone(),
                name: format!("column_{ordinal:03}"),
                data_type: "STRING".to_string(),
                is_nullable: true,
                ordinal: i32::try_from(ordinal).expect("ordinal"),
                description: None,
            });
        }
    }
    CatalogReadModel::from_parts(1, Vec::new(), Vec::new(), &tables, columns)
}

async fn load(snapshots: &SharedCatalogSnapshots, key: SnapshotKey) -> Arc<CatalogReadModel> {
    snapshots
        .get_or_load(key, async { Ok(model(1, 1)) })
        .await
        .expect("load")
}

/// Whether `key` is retained, without marking it as used.
fn retains(snapshots: &SharedCatalogSnapshots, key: &SnapshotKey) -> bool {
    let directory = snapshots.directory();
    directory.retained.iter().any(|entry| entry.key == *key)
}

fn assert_accounting(snapshots: &SharedCatalogSnapshots) {
    let directory = snapshots.directory();
    let bytes: usize = directory.retained.iter().map(|entry| entry.bytes).sum();
    assert_eq!(directory.retained_bytes, bytes);
    assert!(directory.retained_bytes <= snapshots.max_bytes);
    assert!(directory.retained.len() <= snapshots.max_snapshots);
    assert!(directory.flights.is_empty(), "no abandoned flights");
}

fn failure() -> CatalogError {
    CatalogError::InvariantViolation {
        message: "injected".to_string(),
    }
}

#[allow(clippy::explicit_write)] // The test harness hides `println!` output of a passing test.
#[test]
fn estimate_covers_the_memory_a_decoded_model_allocates() {
    for (tables, columns) in [(0, 0), (1, 1), (100, 0), (100, 10), (1_000, 10)] {
        let mut built = None;
        // Inputs are built and freed inside, so only the model stays allocated.
        let allocated = allocation_counter::measure(|| built = Some(model(tables, columns)));
        let estimate = built.as_ref().expect("model").estimated_bytes();
        let current = usize::try_from(allocated.bytes_current).expect("allocated bytes");
        writeln!(
            std::io::stdout(),
            "read_model_estimate {tables}x{columns}: allocated={current} estimate={estimate}"
        )
        .expect("record the estimate");
        assert!(
            estimate >= current,
            "{tables}x{columns}: {estimate} < {current}"
        );
        // Conservative, but close enough for the bound to mean something.
        assert!(
            estimate <= 3 * current + 4096,
            "{tables}x{columns}: {estimate} is far above {current}"
        );
        // The size that the documentation of `MAX_RETAINED_BYTES` states.
        if (tables, columns) == (1_000, 10) {
            let per_table = estimate / tables;
            assert!((7 * 1024..=9 * 1024).contains(&per_table), "{per_table}");
        }
    }
}

#[test]
fn key_separates_tenant_workspace_metastore_backend_prefix_and_manifest() {
    let backend = memory();
    let base = storage(&backend, "tenant-a");
    let same = || key_for(&storage(&backend, "tenant-a"), &manifest(1));
    assert!(same() == same(), "equal inputs share");

    let other_workspace =
        ScopedStorage::new(Arc::clone(&backend), "tenant-a", "other").expect("storage");
    let prefixed = base.clone().with_storage_prefix("blue").expect("prefix");
    for (what, other) in [
        ("tenant", key(&backend, "tenant-b")),
        ("workspace", key_for(&other_workspace, &manifest(1))),
        ("backend", key(&memory(), "tenant-a")),
        ("prefix", key_for(&prefixed, &manifest(1))),
    ] {
        assert!(same() != other, "{what}");
        assert!(same().root != other.root, "{what} is part of the root");
    }

    // One metastore root serves several request workspaces and keeps its data
    // in one place. Those requests still do not share.
    let metastore_key = |workspace: &str| {
        let scope = ControlPlaneScope::new("tenant-a", workspace, "metastore").expect("scope");
        let storage =
            ScopedStorage::new_metastore_scoped(Arc::clone(&backend), &scope).expect("storage");
        SnapshotKey::new(&storage, &scope, &manifest(1)).expect("key")
    };
    assert!(metastore_key("one") != metastore_key("two"));

    let first = manifest(1);
    let mut other_id = first.clone();
    other_id.manifest_id = "00000000000000000009".to_string();
    let mut other_commit = first.clone();
    other_commit.last_commit_id = Some("commit".to_string());
    let mut newer = first.clone();
    newer.snapshot_version = 2;
    // The version, manifest ID and commit are reused; only the content moved.
    let mut moved = first.clone();
    moved.snapshot_path = "snapshots/catalog/elsewhere/".to_string();
    for (what, other) in [
        ("version", newer),
        ("manifest id", other_id),
        ("commit", other_commit),
        ("content", moved),
    ] {
        assert!(key_for(&base, &first) != key_for(&base, &other), "{what}");
    }
}

#[tokio::test]
async fn concurrent_requests_for_one_snapshot_load_it_once() {
    let snapshots = shared(ROOMY, 8);
    let backend = memory();
    let loads = AtomicUsize::new(0);
    let models = join_all((0..8).map(|_| {
        snapshots.get_or_load(key(&backend, "tenant"), async {
            loads.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Ok(model(1, 1))
        })
    }))
    .await;
    assert_eq!(loads.load(Ordering::SeqCst), 1);
    let first = models.first().expect("model").as_ref().expect("loaded");
    for model in &models {
        assert!(Arc::ptr_eq(first, model.as_ref().expect("loaded")));
    }
    assert_accounting(&snapshots);
}

#[tokio::test]
async fn failed_load_reaches_only_its_own_request_and_is_not_retained() {
    let snapshots = shared(ROOMY, 8);
    let backend = memory();
    let (fail, failing) = oneshot::channel::<()>();
    let mut leader = Box::pin(snapshots.get_or_load(key(&backend, "tenant"), async {
        failing.await.expect("signal");
        Err(failure())
    }));
    assert!(
        leader.as_mut().now_or_never().is_none(),
        "leader is loading"
    );

    // Both wait for the leader. After it fails, they load side by side: each
    // finishes only once the other has started.
    let barrier = tokio::sync::Barrier::new(2);
    let waiting = || {
        snapshots.get_or_load(key(&backend, "tenant"), async {
            barrier.wait().await;
            Ok(model(1, 1))
        })
    };
    let mut waiters = Box::pin(async { tokio::join!(waiting(), waiting()) });
    assert!(waiters.as_mut().now_or_never().is_none(), "waiters wait");

    fail.send(()).expect("leader is waiting");
    assert!(leader.await.is_err());
    // A request that arrives after the failure starts afresh.
    load(&snapshots, key(&backend, "tenant")).await;
    let (first, second) = tokio::time::timeout(Duration::from_secs(5), waiters)
        .await
        .expect("waiters must not hang");
    assert!(first.is_ok() && second.is_ok());
    assert!(retains(&snapshots, &key(&backend, "tenant")));
    assert_accounting(&snapshots);
}

#[tokio::test]
async fn cancelled_load_passes_to_a_waiting_request() {
    let snapshots = shared(ROOMY, 8);
    let backend = memory();
    let mut leader =
        Box::pin(snapshots.get_or_load(key(&backend, "tenant"), std::future::pending()));
    assert!(
        leader.as_mut().now_or_never().is_none(),
        "leader is loading"
    );
    let mut waiter = Box::pin(load(&snapshots, key(&backend, "tenant")));
    assert!(waiter.as_mut().now_or_never().is_none(), "waiter waits");

    drop(leader);
    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("waiter must not hang");
    assert_accounting(&snapshots);

    // Cancelling the only request leaves nothing behind for the next one.
    let other = || key(&backend, "other");
    let mut only = Box::pin(snapshots.get_or_load(other(), std::future::pending()));
    assert!(only.as_mut().now_or_never().is_none());
    drop(only);
    assert_accounting(&snapshots);
    load(&snapshots, other()).await;
}

#[tokio::test]
async fn slow_load_does_not_block_another_tenant() {
    let snapshots = shared(ROOMY, 8);
    let backend = memory();
    let mut slow = Box::pin(snapshots.get_or_load(key(&backend, "slow"), std::future::pending()));
    assert!(slow.as_mut().now_or_never().is_none(), "still loading");
    // Neither a load nor a retained read of another tenant yields even once.
    for _ in 0..2 {
        let other = load(&snapshots, key(&backend, "fast"));
        assert!(other.now_or_never().is_some());
    }
}

#[tokio::test]
async fn entry_bound_evicts_the_least_recently_used_snapshot() {
    let snapshots = shared(ROOMY, 2);
    let backend = memory();
    let [a, b, c] = ["a", "b", "c"].map(|tenant| key(&backend, tenant));
    load(&snapshots, a.clone()).await;
    let held = load(&snapshots, b.clone()).await;
    load(&snapshots, a.clone()).await;
    load(&snapshots, c.clone()).await;
    assert!(retains(&snapshots, &a) && !retains(&snapshots, &b) && retains(&snapshots, &c));
    assert_accounting(&snapshots);
    // A request that already holds the evicted snapshot keeps using it.
    assert_eq!(held.tables().count(), 1);
    assert_eq!(Arc::strong_count(&held), 1, "nothing else keeps it alive");
}

#[tokio::test]
async fn byte_bound_evicts_and_oversized_snapshots_are_served_but_not_retained() {
    let one = model(1, 1).estimated_bytes();
    let snapshots = shared(one * 2, 8);
    let backend = memory();
    let [a, b, c, large] = ["a", "b", "c", "large"].map(|tenant| key(&backend, tenant));
    for key in [&a, &b, &c] {
        load(&snapshots, key.clone()).await;
        assert_accounting(&snapshots);
    }
    assert!(!retains(&snapshots, &a) && retains(&snapshots, &b) && retains(&snapshots, &c));

    let served = snapshots
        .get_or_load(large.clone(), async { Ok(model(50, 10)) })
        .await
        .expect("served");
    assert_eq!(served.tables().count(), 50);
    assert!(!retains(&snapshots, &large));
    assert!(
        retains(&snapshots, &b) && retains(&snapshots, &c),
        "an oversized snapshot evicts nobody"
    );
    assert_accounting(&snapshots);
}

#[tokio::test]
async fn a_new_snapshot_replaces_its_predecessor_and_dead_backends_are_dropped() {
    let snapshots = shared(ROOMY, 8);
    let backend = memory();
    let root = storage(&backend, "tenant");
    let (old, new) = (key_for(&root, &manifest(1)), key_for(&root, &manifest(2)));
    load(&snapshots, old.clone()).await;
    load(&snapshots, new.clone()).await;
    assert!(!retains(&snapshots, &old) && retains(&snapshots, &new));

    let short_lived = memory();
    let gone = key(&short_lived, "tenant");
    load(&snapshots, gone.clone()).await;
    drop(short_lived);
    load(&snapshots, key(&backend, "other")).await;
    assert!(!retains(&snapshots, &gone) && retains(&snapshots, &new));
    assert_accounting(&snapshots);
}

/// A catalog written by the production writer, read as requests read it.
struct Fixture {
    backend: Arc<CountingBackend>,
    storage: ScopedStorage,
    writer: CatalogWriter,
}

impl Fixture {
    async fn new(tenant: &str, workspace: &str, backend: Arc<CountingBackend>) -> Self {
        let storage =
            ScopedStorage::new(backend.clone(), tenant, workspace).expect("scoped storage");
        let writer = CatalogWriter::new(storage.clone())
            .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())));
        writer.initialize().await.expect("initialize");
        Self {
            backend,
            storage,
            writer,
        }
    }

    async fn create(&self, namespace: &str) {
        self.writer
            .create_namespace(namespace, None, WriteOptions::default())
            .await
            .expect("create namespace");
        self.backend.take_snapshot_reads();
    }

    /// Lists through a fresh reader. Returns the names and snapshot file reads.
    async fn list(&self, snapshots: &Arc<SharedCatalogSnapshots>) -> (Vec<String>, usize) {
        let namespaces = self.reader(snapshots).list_namespaces().await;
        let mut names = namespaces
            .expect("list namespaces")
            .into_iter()
            .map(|namespace| namespace.name)
            .collect::<Vec<_>>();
        names.sort();
        (names, self.backend.take_snapshot_reads())
    }

    fn reader(&self, snapshots: &Arc<SharedCatalogSnapshots>) -> CatalogReader {
        CatalogReader::new(self.storage.clone()).with_shared_snapshots(Arc::clone(snapshots))
    }

    async fn pointer(&self) -> DomainManifestPointer {
        let path = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
        let bytes = self.storage.get_raw(&path).await.expect("pointer");
        serde_json::from_slice(&bytes).expect("pointer JSON")
    }

    async fn manifest(&self, pointer: &DomainManifestPointer) -> CatalogDomainManifest {
        let bytes = self.storage.get_raw(&pointer.manifest_path).await;
        serde_json::from_slice(&bytes.expect("manifest")).expect("manifest JSON")
    }

    async fn put<T: serde::Serialize + Sync>(&self, path: &str, value: &T) {
        let bytes = Bytes::from(serde_json::to_vec(value).expect("encode"));
        self.storage
            .put_raw(path, bytes, WritePrecondition::None)
            .await
            .expect("put");
    }

    async fn publish(&self, pointer: &DomainManifestPointer) {
        let path = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
        self.put(&path, pointer).await;
    }
}

#[tokio::test]
async fn readers_follow_the_pointer_through_publish_rollback_and_version_reuse() {
    let snapshots = shared(ROOMY, 8);
    let fixture = Fixture::new("tenant", "workspace", Arc::default()).await;
    fixture.create("bronze").await;
    assert_eq!(fixture.list(&snapshots).await, (vec!["bronze".into()], 4));
    assert_eq!(fixture.list(&snapshots).await, (vec!["bronze".into()], 0));
    let old_pointer = fixture.pointer().await;
    let old = fixture.manifest(&old_pointer).await;

    fixture.create("silver").await;
    let both = vec!["bronze".to_string(), "silver".to_string()];
    assert_eq!(fixture.list(&snapshots).await, (both.clone(), 4));
    assert_eq!(fixture.list(&snapshots).await, (both.clone(), 0));
    let new = fixture.manifest(&fixture.pointer().await).await;

    // A restore moves the pointer back to the earlier manifest.
    fixture.publish(&old_pointer).await;
    assert_eq!(fixture.list(&snapshots).await, (vec!["bronze".into()], 4));

    // The restored history reuses the version, manifest ID and commit ID of a
    // retained snapshot for other content.
    let mut reused = old.clone();
    reused.snapshot_path.clone_from(&new.snapshot_path);
    reused.snapshot.clone_from(&new.snapshot);
    assert!(CatalogSnapshotIdentity::from(&reused) == CatalogSnapshotIdentity::from(&old));
    fixture.put(&old_pointer.manifest_path, &reused).await;
    assert_eq!(fixture.list(&snapshots).await, (both, 4));
}

#[tokio::test]
async fn catalogs_with_equal_snapshot_identities_do_not_share() {
    let snapshots = shared(ROOMY, 8);
    let one = Arc::new(CountingBackend::default());
    let other = Arc::new(CountingBackend::default());
    let roots = [
        ("tenant-a", "workspace-a", &one, "first"),
        ("tenant-b", "workspace-a", &one, "second"),
        ("tenant-a", "workspace-b", &one, "third"),
        ("tenant-a", "workspace-a", &other, "fourth"),
    ];
    let mut fixtures = Vec::new();
    for (tenant, workspace, backend, namespace) in roots {
        let fixture = Fixture::new(tenant, workspace, Arc::clone(backend)).await;
        fixture.create(namespace).await;
        // Give every root the same manifest identity, as a copied root has.
        let pointer = fixture.pointer().await;
        let mut manifest = fixture.manifest(&pointer).await;
        manifest.last_commit_id = Some("commit".to_string());
        manifest.updated_at = chrono::DateTime::UNIX_EPOCH;
        manifest.epoch = 1;
        manifest.fencing_token = None;
        manifest.previous_manifest_path = None;
        manifest.snapshot = None;
        manifest.commit_ulid = None;
        manifest.parent_hash = None;
        manifest.writer_session_id = None;
        manifest.watermark_event_id = None;
        // The compactor's directory is unique to each attempt. Move the files to
        // one common path, so that only the root and the content differ.
        let common = CatalogPaths::snapshot_dir(CatalogDomain::Catalog, manifest.snapshot_version);
        for file in ["catalogs", "namespaces", "tables", "columns"] {
            let source = format!("{}{file}.parquet", manifest.snapshot_path);
            let bytes = fixture.storage.get_raw(&source).await.expect("file");
            let target = format!("{common}{file}.parquet");
            let put = fixture
                .storage
                .put_raw(&target, bytes, WritePrecondition::None);
            put.await.expect("copy snapshot file");
        }
        manifest.snapshot_path = common;
        fixture.put(&pointer.manifest_path, &manifest).await;
        fixture.backend.take_snapshot_reads();
        fixtures.push((fixture, manifest, namespace));
    }
    let digests = fixtures
        .iter()
        .map(|(fixture, manifest, _)| key_for(&fixture.storage, manifest).manifest_sha256)
        .collect::<Vec<_>>();
    assert!(
        digests.windows(2).all(|pair| pair.first() == pair.last()),
        "only the root tells these snapshots apart"
    );
    for reads in [4, 0] {
        for (fixture, _, namespace) in &fixtures {
            let expected = (vec![(*namespace).to_string()], reads);
            assert_eq!(fixture.list(&snapshots).await, expected);
        }
    }
}

#[tokio::test]
async fn root_token_reads_neither_use_nor_fill_the_shared_snapshots() {
    let snapshots = shared(ROOMY, 8);
    let fixture = Fixture::new("tenant", "workspace", Arc::default()).await;
    fixture.create("bronze").await;
    let pointer = fixture.pointer().await;
    let commit_id = fixture.manifest(&pointer).await.last_commit_id;

    let tx_id = "01JROOTSHAREDSNAPSHOT0000001";
    let super_manifest_path = ControlPlaneTxPaths::root_super_manifest(tx_id);
    let now = Utc::now();
    let domain = RootTxManifestDomain {
        manifest_id: pointer.manifest_id,
        manifest_path: pointer.manifest_path,
        commit_id: commit_id.expect("commit ID"),
    };
    let super_manifest = RootTxManifest {
        tx_id: tx_id.to_string(),
        fencing_token: 1,
        published_at: now,
        domains: BTreeMap::from([(ControlPlaneTxDomain::Catalog, domain)]),
    };
    fixture.put(&super_manifest_path, &super_manifest).await;
    let record = RootTxRecord {
        tx_id: tx_id.to_string(),
        kind: ControlPlaneTxKind::RootCommit,
        status: ControlPlaneTxStatus::Visible,
        repair_pending: false,
        request_id: "request".to_string(),
        idempotency_key: "key".to_string(),
        request_hash: "sha256:request".to_string(),
        lock_path: ControlPlaneTxPaths::root_lock(),
        fencing_token: 1,
        prepared_at: now,
        visible_at: Some(now),
        durable_append: None,
        result: Some(RootTxReceipt {
            tx_id: tx_id.to_string(),
            root_commit_id: "commit".to_string(),
            super_manifest_path,
            domain_commits: Vec::new(),
            read_token: format!("root:{tx_id}"),
            visible_at: now,
        }),
    };
    let path = ControlPlaneTxPaths::record(ControlPlaneTxDomain::Root, tx_id);
    fixture.put(&path, &record).await;

    let token = format!("root:{tx_id}");
    let pinned = async || {
        let reader = fixture.reader(&snapshots);
        let namespaces = reader.list_namespaces_for_root_token(&token).await;
        assert_eq!(namespaces.expect("pinned read").len(), 1);
        fixture.backend.take_snapshot_reads()
    };
    assert_eq!(pinned().await, 4);
    assert!(snapshots.directory().retained.is_empty(), "does not fill");
    assert_eq!(fixture.list(&snapshots).await.1, 4);
    assert_eq!(pinned().await, 4, "does not use the same retained snapshot");
}

/// A catalog as the production snapshot writer receives it: tables of ten
/// columns, with time-ordered IDs and types that repeat.
fn catalog_state(tables: usize) -> CatalogState {
    let id = || uuid::Uuid::now_v7().to_string();
    let namespace_id = id();
    let mut state = CatalogState::default();
    for index in 0..tables {
        let table_id = id();
        for (ordinal, data_type) in (0..10).zip(["LONG", "STRING", "DOUBLE"].iter().cycle()) {
            state.columns.push(ColumnRecord {
                id: id(),
                table_id: table_id.clone(),
                name: format!("column_{ordinal}"),
                data_type: (*data_type).to_string(),
                is_nullable: true,
                ordinal,
                description: None,
            });
        }
        state.tables.push(TableRecord {
            id: table_id,
            namespace_id: namespace_id.clone(),
            name: format!("table_{index:05}"),
            description: Some(format!("Table {index}")),
            location: Some(format!("s3://bucket/warehouse/table_{index:05}")),
            format: Some("delta".to_string()),
            created_at: 1,
            updated_at: 1,
            table_type: Some("EXTERNAL".to_string()),
            properties_json: Some(r#"{"team":"data"}"#.to_string()),
            owner_principal_id: None,
        });
    }
    state
}

/// Records what a repeated read avoids. The bytes are exact. The times are for
/// information only: one machine, unoptimized test build, files in memory.
#[allow(clippy::explicit_write)] // The test harness hides `println!` output of a passing test.
#[tokio::test]
async fn work_that_a_repeated_read_avoids() {
    for tables in [100, 1_000] {
        let storage = storage(&memory(), "tenant");
        let state = catalog_state(tables);
        let snapshot = write_catalog_snapshot(&storage, 1, &state, None)
            .await
            .expect("snapshot");
        let read = |file: &&crate::manifest::SnapshotFile| file.path != "commits.parquet";
        let bytes: u64 = snapshot
            .files
            .iter()
            .filter(read)
            .map(|f| f.byte_size)
            .sum();
        let mut manifest = manifest(1);
        manifest.snapshot_path.clone_from(&snapshot.path);

        let mut times = Vec::new();
        for _ in 0..5 {
            let started = std::time::Instant::now();
            let model = CatalogReadModel::load(&storage, &manifest).await;
            times.push(started.elapsed());
            assert_eq!(model.expect("model").tables().count(), tables);
        }
        times.sort();
        writeln!(
            std::io::stdout(),
            "avoided_by_repeated_read {tables} tables x 10 columns: snapshot_bytes={bytes} \
             decode_times={times:?}"
        )
        .expect("record the avoided work");
    }
}
