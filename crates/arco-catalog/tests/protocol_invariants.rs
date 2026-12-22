#![allow(clippy::expect_used)]
#![allow(missing_docs)]
// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(
    clippy::assigning_clones,
    clippy::needless_collect,
    clippy::too_many_lines
)]

#[path = "protocol_invariants/legacy_snapshot_uploads.rs"]
mod legacy_snapshot_uploads;
#[path = "../../arco-core/tests/support/scripted_backend.rs"]
mod scripted_backend;
#[path = "../../arco-core/tests/support/spy_backend.rs"]
mod spy_backend;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arco_catalog::manifest::{CatalogDomainManifest, DomainManifestPointer};
use arco_catalog::parquet_util::{
    NamespaceRecord, TableRecord, read_commits, write_catalogs, write_columns, write_namespaces,
    write_tables,
};
use arco_catalog::writer::{CatalogTransactionCommit, SchemaPatch};
use arco_catalog::{
    CatalogIdempotencyMarker, CatalogOperation, CatalogReader, CatalogWriter, ColumnDefinition,
    DEFAULT_STALE_TIMEOUT, IdempotencyStatus, RegisterTableInSchemaRequest, RegisterTableRequest,
    TablePatch, Tier1Compactor, Tier1Writer, WriteOptions, canonical_request_hash,
};
use arco_core::control_plane_transactions::{
    ControlPlaneTxDomain, ControlPlaneTxKind, ControlPlaneTxPaths, ControlPlaneTxStatus,
    DomainCommit, RootTxManifest, RootTxManifestDomain, RootTxReceipt, RootTxRecord,
};
use arco_core::lock::LockInfo;
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition, WriteResult};
use arco_core::storage_keys::StateKey;
use arco_core::{CatalogDomain, CatalogPaths, ScopedStorage};
use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use scripted_backend::{PreconditionMatcher, ScriptedBackend, ScriptedEffect, ScriptedRule};
use spy_backend::{SpyBackend, SpyOp};

const TENANT: &str = "test-tenant";
const WORKSPACE: &str = "test-workspace";

fn scoped_storage<B>(backend: Arc<B>) -> ScopedStorage
where
    B: StorageBackend,
{
    ScopedStorage::new(backend, TENANT, WORKSPACE).expect("scoped storage")
}

fn catalog_writer(storage: ScopedStorage) -> CatalogWriter {
    CatalogWriter::new(storage.clone()).with_sync_compactor(Arc::new(Tier1Compactor::new(storage)))
}

fn test_column(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        data_type: "STRING".to_string(),
        is_nullable: false,
        ordinal: 0,
        description: None,
    }
}

async fn assert_visible_commit(storage: &ScopedStorage, commit: &CatalogTransactionCommit) {
    let (pointer, manifest, pointer_version) = current_catalog_pointer(storage).await;
    assert!(
        !commit.event_id.is_empty(),
        "transaction helper must return a ledger event identifier"
    );
    assert_eq!(commit.manifest_id, pointer.manifest_id);
    assert_eq!(commit.snapshot_version, manifest.snapshot_version);
    assert_eq!(commit.pointer_version, pointer_version);
    assert_eq!(
        manifest.last_commit_id.as_deref(),
        Some(commit.commit_id.as_str()),
        "receipt commit id must match the visible immutable manifest head"
    );
    assert_eq!(
        commit.lock_path,
        CatalogPaths::domain_lock(CatalogDomain::Catalog)
    );
    assert!(
        commit.fencing_token > 0,
        "transaction helper must report the held fencing token"
    );

    let commits_path = StateKey::snapshot_file_in_dir(&manifest.snapshot_path, "commits.parquet");
    let commit_bytes = storage
        .get_raw(commits_path.as_ref())
        .await
        .expect("catalog commits snapshot bytes");
    let commit_rows = read_commits(&commit_bytes).expect("parse catalog commits snapshot");
    let latest = commit_rows
        .last()
        .expect("visible catalog snapshot must include at least one commit row");
    assert_eq!(latest.commit_ulid, commit.commit_id);
    assert_eq!(
        latest.snapshot_version,
        i64::try_from(manifest.snapshot_version).expect("snapshot version fits in i64")
    );
    assert_eq!(
        latest.watermark_event_id,
        manifest.watermark_event_id.clone()
    );
    assert_eq!(
        latest.fencing_token,
        i64::try_from(commit.fencing_token).expect("fencing token fits in i64")
    );
    assert_eq!(latest.published_at, manifest.updated_at.timestamp_millis());
}

async fn current_catalog_pointer(
    storage: &ScopedStorage,
) -> (DomainManifestPointer, CatalogDomainManifest, String) {
    let pointer_path = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
    let pointer_bytes = storage
        .get_raw(&pointer_path)
        .await
        .expect("catalog pointer bytes");
    let pointer: DomainManifestPointer =
        serde_json::from_slice(&pointer_bytes).expect("parse catalog pointer");
    let manifest_bytes = storage
        .get_raw(&pointer.manifest_path)
        .await
        .expect("catalog manifest bytes");
    let manifest: CatalogDomainManifest =
        serde_json::from_slice(&manifest_bytes).expect("parse catalog manifest");
    let version = storage
        .head_raw(&pointer_path)
        .await
        .expect("catalog pointer head")
        .expect("catalog pointer exists")
        .version;
    (pointer, manifest, version)
}

async fn seed_root_token_for_catalog(
    storage: &ScopedStorage,
    tx_id: &str,
    pointer: &DomainManifestPointer,
    manifest: &CatalogDomainManifest,
) {
    let visible_at = Utc::now();
    let super_manifest_path = ControlPlaneTxPaths::root_super_manifest(tx_id);
    let root_manifest = RootTxManifest {
        tx_id: tx_id.to_string(),
        fencing_token: 1,
        published_at: visible_at,
        domains: BTreeMap::from([(
            ControlPlaneTxDomain::Catalog,
            RootTxManifestDomain {
                manifest_id: pointer.manifest_id.clone(),
                manifest_path: pointer.manifest_path.clone(),
                commit_id: manifest
                    .last_commit_id
                    .clone()
                    .expect("catalog manifest commit id"),
            },
        )]),
    };
    storage
        .put_raw(
            &super_manifest_path,
            Bytes::from(serde_json::to_vec(&root_manifest).expect("serialize root manifest")),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("write root super-manifest");

    let root_record = RootTxRecord {
        tx_id: tx_id.to_string(),
        kind: ControlPlaneTxKind::RootCommit,
        status: ControlPlaneTxStatus::Visible,
        repair_pending: false,
        request_id: "req-catalog-root-token".to_string(),
        idempotency_key: "idem-catalog-root-token".to_string(),
        request_hash: "sha256:catalog-root-token".to_string(),
        lock_path: ControlPlaneTxPaths::root_lock(),
        fencing_token: 1,
        prepared_at: visible_at,
        visible_at: Some(visible_at),
        durable_append: None,
        result: Some(RootTxReceipt {
            tx_id: tx_id.to_string(),
            root_commit_id: "01JROOTTOKENCOMMIT0000000001".to_string(),
            super_manifest_path: super_manifest_path.clone(),
            domain_commits: vec![DomainCommit {
                domain: ControlPlaneTxDomain::Catalog,
                tx_id: "01JCATTOKENPARTICIPANT000001".to_string(),
                commit_id: manifest
                    .last_commit_id
                    .clone()
                    .expect("catalog manifest commit id"),
                manifest_id: pointer.manifest_id.clone(),
                manifest_path: pointer.manifest_path.clone(),
                read_token: format!("catalog:{}", pointer.manifest_id),
            }],
            read_token: format!("root:{tx_id}"),
            visible_at,
        }),
    };
    storage
        .put_raw(
            &ControlPlaneTxPaths::record(ControlPlaneTxDomain::Root, tx_id),
            Bytes::from(serde_json::to_vec(&root_record).expect("serialize root tx record")),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("write root tx record");
}

async fn load_idempotency_marker(
    storage: &ScopedStorage,
    operation: CatalogOperation,
    key: &str,
) -> CatalogIdempotencyMarker {
    let key_hash = CatalogIdempotencyMarker::hash_key(key);
    let path = CatalogIdempotencyMarker::storage_path(operation, &key_hash);
    let bytes = storage
        .get_raw(&path)
        .await
        .expect("idempotency marker bytes");
    serde_json::from_slice(&bytes).expect("parse idempotency marker")
}

async fn seed_stale_create_catalog_marker(
    storage: &ScopedStorage,
    key: &str,
    name: &str,
    description: Option<&str>,
) {
    seed_stale_create_catalog_marker_with_reserved_entity(storage, key, name, description, None)
        .await;
}

async fn seed_stale_create_catalog_marker_with_reserved_entity(
    storage: &ScopedStorage,
    key: &str,
    name: &str,
    description: Option<&str>,
    entity_id: Option<&str>,
) {
    let request_hash = canonical_request_hash(&serde_json::json!({
        "name": name,
        "description": description,
        "properties": Option::<BTreeMap<String, String>>::None,
        "storage_root": Option::<String>::None,
        "if_match": Option::<u64>::None,
    }))
    .expect("canonical request hash");
    let mut marker = CatalogIdempotencyMarker::new_in_progress(
        key.to_string(),
        CatalogOperation::CreateCatalog,
        request_hash,
    );
    if let Some(entity_id) = entity_id {
        marker.entity_id = Some(entity_id.to_string());
        marker.entity_name = Some(name.to_string());
    }
    marker.started_at = Utc::now() - DEFAULT_STALE_TIMEOUT - ChronoDuration::seconds(1);
    storage
        .put_raw(
            &marker.path(),
            Bytes::from(serde_json::to_vec(&marker).expect("serialize idempotency marker")),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("write stale idempotency marker");
}

async fn seed_legacy_default_namespace_snapshot(
    storage: &ScopedStorage,
    namespace: &str,
    table_name: &str,
) {
    let now = Utc::now().timestamp_millis();
    let namespace_id = "018f0000-0000-7000-8000-000000000777".to_string();
    let table_id = "018f0000-0000-7000-8000-000000000888".to_string();
    let snapshot_version = 1;
    let snapshot_dir = CatalogPaths::snapshot_dir(CatalogDomain::Catalog, snapshot_version);

    storage
        .put_raw(
            &CatalogPaths::snapshot_file(
                CatalogDomain::Catalog,
                snapshot_version,
                "catalogs.parquet",
            ),
            write_catalogs(&[]).expect("serialize legacy catalogs"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("write legacy catalogs snapshot");
    storage
        .put_raw(
            &CatalogPaths::snapshot_file(
                CatalogDomain::Catalog,
                snapshot_version,
                "namespaces.parquet",
            ),
            write_namespaces(&[NamespaceRecord {
                id: namespace_id.clone(),
                catalog_id: None,
                name: namespace.to_string(),
                description: Some("legacy default namespace".to_string()),
                properties_json: None,
                storage_root: None,
                created_at: now,
                updated_at: now,
                owner_principal_id: None,
            }])
            .expect("serialize legacy namespaces"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("write legacy namespaces snapshot");
    storage
        .put_raw(
            &CatalogPaths::snapshot_file(
                CatalogDomain::Catalog,
                snapshot_version,
                "tables.parquet",
            ),
            write_tables(&[TableRecord {
                id: table_id,
                namespace_id,
                name: table_name.to_string(),
                description: Some("legacy table".to_string()),
                location: None,
                format: Some("iceberg".to_string()),
                table_type: None,
                properties_json: None,
                created_at: now,
                updated_at: now,
                owner_principal_id: None,
            }])
            .expect("serialize legacy tables"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("write legacy tables snapshot");
    storage
        .put_raw(
            &CatalogPaths::snapshot_file(
                CatalogDomain::Catalog,
                snapshot_version,
                "columns.parquet",
            ),
            write_columns(&[]).expect("serialize legacy columns"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("write legacy columns snapshot");

    let tier1 = Tier1Writer::new(storage.clone());
    let guard = tier1
        .acquire_lock(Duration::from_secs(30), 1)
        .await
        .expect("catalog lock");
    tier1
        .update_locked(&guard, |manifest| {
            manifest.snapshot_version = snapshot_version;
            manifest.snapshot_path = snapshot_dir.clone();
            manifest.snapshot = None;
            manifest.updated_at = Utc::now();
            Ok(())
        })
        .await
        .expect("publish legacy snapshot head");
    guard.release().await.expect("release catalog lock");
}

#[tokio::test]
async fn ordinary_catalog_reads_never_list_storage() {
    let inner: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let spy = Arc::new(SpyBackend::new(inner));
    let storage = scoped_storage(spy.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    writer
        .create_namespace("analytics", None, WriteOptions::default())
        .await
        .expect("create namespace");
    let table = writer
        .register_table(
            RegisterTableRequest {
                namespace: "analytics".to_string(),
                name: "events".to_string(),
                description: None,
                location: None,
                format: None,
                columns: vec![test_column("event_id")],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register table");

    let reader = CatalogReader::new(storage);
    spy.clear_ops();
    spy.set_fail_on_list(true);

    let namespaces = reader.list_namespaces().await.expect("list namespaces");
    assert_eq!(namespaces.len(), 1);
    assert!(
        reader
            .get_namespace("analytics")
            .await
            .expect("get namespace")
            .is_some()
    );
    let tables = reader.list_tables("analytics").await.expect("list tables");
    assert_eq!(tables.len(), 1);
    assert!(
        reader
            .get_table("analytics", "events")
            .await
            .expect("get table")
            .is_some()
    );
    assert!(
        reader
            .get_table_by_id(&table.id)
            .await
            .expect("get table by id")
            .is_some()
    );
    let columns = reader.get_columns(&table.id).await.expect("get columns");
    assert_eq!(columns.len(), 1);
    reader
        .get_freshness(CatalogDomain::Catalog)
        .await
        .expect("get freshness");

    assert!(
        spy.ops().iter().all(|op| !matches!(op, SpyOp::List { .. })),
        "ordinary catalog reads must not call list(): {:?}",
        spy.ops()
    );
}

fn op_get_head_or_range_path(op: &SpyOp) -> Option<&str> {
    match op {
        SpyOp::Get { path, .. } | SpyOp::Head { path } | SpyOp::GetRange { path, .. } => Some(path),
        SpyOp::Put { .. } | SpyOp::Delete { .. } | SpyOp::List { .. } | SpyOp::SignedUrl { .. } => {
            None
        }
    }
}

fn is_parquet_read_path(path: &str) -> bool {
    path.ends_with(".parquet")
}

fn is_catalog_domain_read_path(path: &str) -> bool {
    path.ends_with("manifests/catalog.pointer.json")
        || path.ends_with("manifests/catalog.manifest.json")
        || path.contains("manifests/catalog/")
        || path.contains("snapshots/catalog/")
}

#[derive(Debug, Clone, Default)]
struct StorageIoStats {
    get_count: usize,
    get_bytes: usize,
    get_range_count: usize,
    get_range_bytes: usize,
    head_count: usize,
    put_count: usize,
    put_bytes: usize,
    parquet_get_count: usize,
    parquet_get_bytes: usize,
}

impl StorageIoStats {
    fn from_ops(ops: &[SpyOp]) -> Self {
        let mut stats = Self::default();
        for op in ops {
            match op {
                SpyOp::Get { path, byte_len } => {
                    stats.get_count += 1;
                    stats.get_bytes += byte_len;
                    if is_parquet_read_path(path) {
                        stats.parquet_get_count += 1;
                        stats.parquet_get_bytes += byte_len;
                    }
                }
                SpyOp::GetRange { byte_len, .. } => {
                    stats.get_range_count += 1;
                    stats.get_range_bytes += byte_len;
                }
                SpyOp::Head { .. } => {
                    stats.head_count += 1;
                }
                SpyOp::Put { byte_len, .. } => {
                    stats.put_count += 1;
                    stats.put_bytes += byte_len;
                }
                SpyOp::Delete { .. } | SpyOp::List { .. } | SpyOp::SignedUrl { .. } => {}
            }
        }
        stats
    }
}

#[derive(Debug)]
struct DdlWriteAmplificationSample {
    ddl_number: usize,
    put_count: usize,
    put_bytes: usize,
    catalog_snapshot_put_count: usize,
    catalog_snapshot_put_bytes: usize,
    commits_put_bytes: usize,
}

fn catalog_snapshot_put_bytes(ops: &[SpyOp]) -> (usize, usize, usize) {
    let mut put_count = 0;
    let mut total_bytes = 0;
    let mut commits_bytes = 0;
    for op in ops {
        if let SpyOp::Put { path, byte_len, .. } = op
            && path.contains("snapshots/catalog/")
            && path.ends_with(".parquet")
        {
            put_count += 1;
            total_bytes += byte_len;
            if path.ends_with("commits.parquet") {
                commits_bytes += byte_len;
            }
        }
    }
    (put_count, total_bytes, commits_bytes)
}

#[tokio::test]
async fn catalog_read_amplification_current_baseline() {
    let inner: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let spy = Arc::new(SpyBackend::new(inner));
    let storage = scoped_storage(spy.clone());
    let writer = catalog_writer(storage.clone());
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
        .register_table_in_schema(
            "default",
            "analytics",
            RegisterTableInSchemaRequest {
                name: "events".to_string(),
                description: None,
                location: None,
                format: Some("delta".to_string()),
                table_type: None,
                properties: None,
                columns: vec![test_column("event_id")],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register table");

    let reader = CatalogReader::new(storage.clone());
    spy.clear_ops();
    let cold = reader
        .get_table_in_schema("default", "analytics", "events")
        .await
        .expect("cold get table");
    assert!(cold.is_some());
    let cold_stats = StorageIoStats::from_ops(&spy.ops());
    eprintln!(
        "batch7 #279 cold_get_table_in_schema: get_count={} get_bytes={} parquet_get_count={} parquet_get_bytes={} get_range_count={} get_range_bytes={} head_count={}",
        cold_stats.get_count,
        cold_stats.get_bytes,
        cold_stats.parquet_get_count,
        cold_stats.parquet_get_bytes,
        cold_stats.get_range_count,
        cold_stats.get_range_bytes,
        cold_stats.head_count
    );
    assert_eq!(
        cold_stats.parquet_get_count, 4,
        "fresh catalog reads should load only the four catalog read-model Parquet files"
    );
    assert!(
        cold_stats.get_count <= 6,
        "fresh catalog reads should stay within pointer + manifest + four snapshot GETs: {cold_stats:?}"
    );

    spy.clear_ops();
    let hot = reader
        .get_table_in_schema("default", "analytics", "events")
        .await
        .expect("hot get table");
    assert!(hot.is_some());
    let hot_stats = StorageIoStats::from_ops(&spy.ops());
    eprintln!(
        "batch7 #279 hot_same_reader_get_table_in_schema: get_count={} get_bytes={} parquet_get_count={} parquet_get_bytes={} get_range_count={} get_range_bytes={} head_count={}",
        hot_stats.get_count,
        hot_stats.get_bytes,
        hot_stats.parquet_get_count,
        hot_stats.parquet_get_bytes,
        hot_stats.get_range_count,
        hot_stats.get_range_bytes,
        hot_stats.head_count
    );
    assert_eq!(
        hot_stats.parquet_get_count, 0,
        "same-process hot catalog reads must not redownload snapshot Parquet"
    );
    assert!(
        hot_stats.get_count <= 2,
        "same-process hot catalog reads should only revalidate pointer and manifest: {hot_stats:?}"
    );

    let fresh_reader = CatalogReader::new(storage);
    spy.clear_ops();
    let fresh = fresh_reader
        .get_table_in_schema("default", "analytics", "events")
        .await
        .expect("fresh reader get table");
    assert!(fresh.is_some());
    let fresh_stats = StorageIoStats::from_ops(&spy.ops());
    eprintln!(
        "batch7 #279 fresh_reader_get_table_in_schema: get_count={} get_bytes={} parquet_get_count={} parquet_get_bytes={} get_range_count={} get_range_bytes={} head_count={}",
        fresh_stats.get_count,
        fresh_stats.get_bytes,
        fresh_stats.parquet_get_count,
        fresh_stats.parquet_get_bytes,
        fresh_stats.get_range_count,
        fresh_stats.get_range_bytes,
        fresh_stats.head_count
    );
    assert_eq!(
        fresh_stats.parquet_get_count, 4,
        "new CatalogReader instances should make the cold-read cost explicit"
    );
}

#[tokio::test]
async fn tier1_catalog_write_amplification_current_baseline() {
    let inner: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let spy = Arc::new(SpyBackend::new(inner));
    let storage = scoped_storage(spy.clone());
    let writer = catalog_writer(storage);
    writer.initialize().await.expect("initialize");

    let mut samples = Vec::new();
    for ddl_number in 1..=12 {
        spy.clear_ops();
        writer
            .create_namespace(
                &format!("batch7_namespace_{ddl_number:02}"),
                None,
                WriteOptions::default(),
            )
            .await
            .expect("create namespace");
        let ops = spy.ops();
        let stats = StorageIoStats::from_ops(&ops);
        let (catalog_snapshot_put_count, catalog_snapshot_put_bytes, commits_put_bytes) =
            catalog_snapshot_put_bytes(&ops);
        samples.push(DdlWriteAmplificationSample {
            ddl_number,
            put_count: stats.put_count,
            put_bytes: stats.put_bytes,
            catalog_snapshot_put_count,
            catalog_snapshot_put_bytes,
            commits_put_bytes,
        });
    }

    eprintln!("batch7 #280 tier1 DDL write amplification samples: {samples:?}");
    let first = samples.first().expect("first sample");
    let last = samples.last().expect("last sample");
    assert!(
        samples
            .iter()
            .skip(1)
            .all(|sample| sample.catalog_snapshot_put_count == 5),
        "steady-state catalog DDLs should make the five-file snapshot rewrite explicit: {samples:?}"
    );
    assert!(
        first.catalog_snapshot_put_count >= 5,
        "the first measured DDL may include bootstrap/default-catalog work, but must include the full snapshot rewrite: {first:?}"
    );
    assert_eq!(first.ddl_number, 1);
    assert_eq!(last.ddl_number, 12);
    assert!(
        samples.iter().all(
            |sample| sample.put_count >= sample.catalog_snapshot_put_count
                && sample.put_bytes >= sample.catalog_snapshot_put_bytes
        ),
        "snapshot rewrites should be part of the total DDL write budget: {samples:?}"
    );
    let steady_state_first = samples
        .get(1)
        .expect("second sample establishes steady-state DDL baseline");
    assert!(
        last.catalog_snapshot_put_bytes > steady_state_first.catalog_snapshot_put_bytes,
        "catalog snapshot write bytes should make history growth visible: steady_state_first={steady_state_first:?} last={last:?}"
    );
    assert!(
        last.commits_put_bytes > steady_state_first.commits_put_bytes,
        "commits.parquet should make unbounded commit-history growth visible: steady_state_first={steady_state_first:?} last={last:?}"
    );
}

#[tokio::test]
async fn catalog_metadata_reads_only_catalog_domain_manifest() {
    let inner: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let spy = Arc::new(SpyBackend::new(inner));
    let storage = scoped_storage(spy.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    writer
        .create_catalog("default", None, WriteOptions::default())
        .await
        .expect("create catalog");
    let schema = writer
        .create_schema("default", "analytics", None, WriteOptions::default())
        .await
        .expect("create schema");
    let table = writer
        .register_table_in_schema(
            "default",
            "analytics",
            RegisterTableInSchemaRequest {
                name: "events".to_string(),
                description: None,
                location: None,
                format: Some("delta".to_string()),
                table_type: None,
                properties: None,
                columns: vec![test_column("event_id")],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register table");

    let reader = CatalogReader::new(storage);
    spy.clear_ops();
    spy.set_fail_on_list(true);

    let catalogs = reader.list_catalogs().await.expect("list catalogs");
    assert!(catalogs.iter().any(|catalog| catalog.name == "default"));
    let default_catalog = reader
        .get_catalog("default")
        .await
        .expect("get catalog")
        .expect("default catalog exists");
    let schemas = reader.list_schemas("default").await.expect("list schemas");
    assert!(schemas.iter().any(|candidate| candidate.id == schema.id));
    let tables_in_schema = reader
        .list_tables_in_schema("default", "analytics")
        .await
        .expect("list tables in schema");
    assert_eq!(tables_in_schema.len(), 1);
    assert_eq!(tables_in_schema[0].id, table.id);
    assert_eq!(
        reader
            .get_table_in_schema("default", "analytics", "events")
            .await
            .expect("get table in schema")
            .map(|found| found.id),
        Some(table.id.clone())
    );

    let namespaces = reader.list_namespaces().await.expect("list namespaces");
    assert_eq!(namespaces.len(), 1);
    assert_eq!(
        namespaces[0].catalog_id.as_deref(),
        Some(default_catalog.id.as_str())
    );
    assert!(
        reader
            .get_namespace("analytics")
            .await
            .expect("get namespace")
            .is_some()
    );
    let tables = reader.list_tables("analytics").await.expect("list tables");
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0].id, table.id);
    assert!(
        reader
            .get_table("analytics", "events")
            .await
            .expect("get table")
            .is_some()
    );
    assert!(
        reader
            .get_table_by_id(&table.id)
            .await
            .expect("get table by id")
            .is_some()
    );
    let columns = reader.get_columns(&table.id).await.expect("get columns");
    assert_eq!(columns.len(), 1);
    reader
        .get_freshness(CatalogDomain::Catalog)
        .await
        .expect("get catalog freshness");

    let unrelated_paths = spy
        .ops()
        .into_iter()
        .filter_map(|op| op_get_head_or_range_path(&op).map(str::to_owned))
        .filter(|path| {
            path.contains("lineage") || path.contains("executions") || path.contains("search")
        })
        .collect::<Vec<_>>();
    assert!(
        unrelated_paths.is_empty(),
        "catalog metadata reads must not fetch unrelated domain manifests: {unrelated_paths:?}"
    );
}

#[tokio::test]
async fn catalog_read_model_reuses_snapshot_bytes_for_hot_reads() {
    let inner: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let spy = Arc::new(SpyBackend::new(inner));
    let storage = scoped_storage(spy.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    writer
        .create_namespace("analytics", None, WriteOptions::default())
        .await
        .expect("create namespace");
    writer
        .register_table(
            RegisterTableRequest {
                namespace: "analytics".to_string(),
                name: "events".to_string(),
                description: None,
                location: None,
                format: None,
                columns: vec![test_column("event_id")],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register table");

    let reader = CatalogReader::new(storage);
    let warmed_tables = reader
        .list_tables("analytics")
        .await
        .expect("warm catalog read model");
    assert_eq!(warmed_tables.len(), 1);

    spy.clear_ops();

    let namespaces = reader.list_namespaces().await.expect("list namespaces");
    assert_eq!(namespaces.len(), 1);
    assert!(
        reader
            .get_namespace("analytics")
            .await
            .expect("get namespace")
            .is_some()
    );
    let tables = reader.list_tables("analytics").await.expect("list tables");
    assert_eq!(tables.len(), 1);
    assert!(
        reader
            .get_table("analytics", "events")
            .await
            .expect("get table")
            .is_some()
    );

    let parquet_reads = spy
        .ops()
        .into_iter()
        .filter_map(|op| op_get_head_or_range_path(&op).map(str::to_owned))
        .filter(|path| is_parquet_read_path(path))
        .collect::<Vec<_>>();
    assert!(
        parquet_reads.is_empty(),
        "hot catalog reads must reuse decoded snapshot bytes: {parquet_reads:?}"
    );
}

#[tokio::test]
async fn catalog_read_model_refreshes_after_pointer_moves() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    writer
        .create_namespace("analytics", None, WriteOptions::default())
        .await
        .expect("create analytics");

    let reader = CatalogReader::new(storage.clone());
    assert!(
        reader
            .get_namespace("analytics")
            .await
            .expect("lookup analytics")
            .is_some()
    );

    writer
        .create_namespace("finance", None, WriteOptions::default())
        .await
        .expect("create finance");

    assert!(
        reader
            .get_namespace("finance")
            .await
            .expect("lookup finance after pointer move")
            .is_some()
    );
}

#[tokio::test]
async fn catalog_read_model_fetches_new_snapshot_once_after_pointer_moves() {
    let inner: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let spy = Arc::new(SpyBackend::new(inner));
    let storage = scoped_storage(spy.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    writer
        .create_namespace("analytics", None, WriteOptions::default())
        .await
        .expect("create analytics");

    let reader = CatalogReader::new(storage);
    let namespaces = reader.list_namespaces().await.expect("warm read model");
    assert_eq!(namespaces.len(), 1);

    spy.clear_ops();
    let hot_namespaces = reader
        .list_namespaces()
        .await
        .expect("hot read on same snapshot");
    assert_eq!(hot_namespaces.len(), 1);
    let hot_parquet_reads = spy
        .ops()
        .into_iter()
        .filter_map(|op| op_get_head_or_range_path(&op).map(str::to_owned))
        .filter(|path| is_parquet_read_path(path))
        .collect::<Vec<_>>();
    assert!(
        hot_parquet_reads.is_empty(),
        "same-snapshot hot read must not fetch Parquet files: {hot_parquet_reads:?}"
    );

    writer
        .create_namespace("finance", None, WriteOptions::default())
        .await
        .expect("create finance");

    spy.clear_ops();
    let refreshed_namespaces = reader
        .list_namespaces()
        .await
        .expect("read after pointer move");
    assert_eq!(refreshed_namespaces.len(), 2);
    let refresh_parquet_reads = spy
        .ops()
        .into_iter()
        .filter_map(|op| op_get_head_or_range_path(&op).map(str::to_owned))
        .filter(|path| is_parquet_read_path(path))
        .collect::<Vec<_>>();
    assert!(
        !refresh_parquet_reads.is_empty(),
        "first read after pointer movement should fetch the new snapshot files"
    );

    spy.clear_ops();
    let rehot_namespaces = reader
        .list_namespaces()
        .await
        .expect("hot read on refreshed snapshot");
    assert_eq!(rehot_namespaces.len(), 2);
    let rehot_parquet_reads = spy
        .ops()
        .into_iter()
        .filter_map(|op| op_get_head_or_range_path(&op).map(str::to_owned))
        .filter(|path| is_parquet_read_path(path))
        .collect::<Vec<_>>();
    assert!(
        rehot_parquet_reads.is_empty(),
        "refreshed snapshot should be hot after one fetch: {rehot_parquet_reads:?}"
    );
}

#[tokio::test]
async fn lineage_reads_only_lineage_domain_manifest() {
    let inner: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let spy = Arc::new(SpyBackend::new(inner));
    let storage = scoped_storage(spy.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");

    let reader = CatalogReader::new(storage);
    spy.clear_ops();

    let lineage = reader.get_lineage("missing").await.expect("get lineage");
    assert!(lineage.upstream.is_empty());
    assert!(lineage.downstream.is_empty());
    reader
        .get_freshness(CatalogDomain::Lineage)
        .await
        .expect("get lineage freshness");

    let unrelated_paths = spy
        .ops()
        .into_iter()
        .filter_map(|op| op_get_head_or_range_path(&op).map(str::to_owned))
        .filter(|path| {
            is_catalog_domain_read_path(path)
                || path.contains("executions")
                || path.contains("search")
        })
        .collect::<Vec<_>>();
    assert!(
        unrelated_paths.is_empty(),
        "lineage reads must not fetch unrelated domain manifests: {unrelated_paths:?}"
    );
}

#[tokio::test]
async fn root_token_read_model_does_not_replace_moving_head_cache() {
    let inner: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let spy = Arc::new(SpyBackend::new(inner));
    let storage = scoped_storage(spy.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    writer
        .create_namespace("before_root", None, WriteOptions::default())
        .await
        .expect("create before_root");

    let (pointer, manifest, _) = current_catalog_pointer(&storage).await;
    seed_root_token_for_catalog(&storage, "01JROOTCATTOKEN000000000001", &pointer, &manifest).await;

    writer
        .create_namespace("after_root", None, WriteOptions::default())
        .await
        .expect("create after_root");

    let reader = CatalogReader::new(storage.clone());
    let warmed = reader.list_namespaces().await.expect("warm moving head");
    assert!(warmed.iter().any(|ns| ns.name == "after_root"));

    spy.clear_ops();
    let pinned = reader
        .list_namespaces_for_root_token("root:01JROOTCATTOKEN000000000001")
        .await
        .expect("pinned namespaces");
    assert!(pinned.iter().any(|ns| ns.name == "before_root"));
    assert!(!pinned.iter().any(|ns| ns.name == "after_root"));

    spy.clear_ops();
    let moving = reader.list_namespaces().await.expect("moving namespaces");
    assert!(moving.iter().any(|ns| ns.name == "after_root"));

    let parquet_reads = spy
        .ops()
        .into_iter()
        .filter_map(|op| op_get_head_or_range_path(&op).map(str::to_owned))
        .filter(|path| is_parquet_read_path(path))
        .collect::<Vec<_>>();
    assert!(
        parquet_reads.is_empty(),
        "moving-head read model must remain hot after pinned root-token read: {parquet_reads:?}"
    );
}

#[tokio::test]
async fn root_token_catalog_reads_never_list_storage() {
    let inner: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let spy = Arc::new(SpyBackend::new(inner));
    let storage = scoped_storage(spy.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    writer
        .create_namespace("bronze", None, WriteOptions::default())
        .await
        .expect("create bronze namespace");

    let (pointer, manifest, _) = current_catalog_pointer(&storage).await;
    seed_root_token_for_catalog(&storage, "01JROOTCATTOKEN000000000001", &pointer, &manifest).await;

    let reader = CatalogReader::new(storage);
    spy.clear_ops();
    spy.set_fail_on_list(true);

    let pinned = reader
        .list_namespaces_for_root_token("root:01JROOTCATTOKEN000000000001")
        .await
        .expect("pinned namespace read");
    assert_eq!(pinned.len(), 1);

    assert!(
        spy.ops().iter().all(|op| !matches!(op, SpyOp::List { .. })),
        "root-token catalog reads must not call list(): {:?}",
        spy.ops()
    );
}

#[tokio::test]
async fn tier1_writer_rejects_stale_fencing_and_leaves_visible_head_unchanged() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend.clone());
    let writer = Tier1Writer::new(storage.clone());
    writer.initialize().await.expect("initialize");

    let guard = writer
        .acquire_lock(Duration::from_secs(30), 1)
        .await
        .expect("catalog lock");

    let pointer_path = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
    let pointer_before = storage
        .get_raw(&pointer_path)
        .await
        .expect("pointer bytes before stale bump");
    let pointer_meta = storage
        .head_raw(&pointer_path)
        .await
        .expect("pointer head before stale bump")
        .expect("pointer exists");
    let mut pointer: DomainManifestPointer =
        serde_json::from_slice(&pointer_before).expect("parse pointer");
    pointer.epoch = guard.fencing_token().sequence() + 1;
    storage
        .put_raw(
            &pointer_path,
            Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer bump")),
            WritePrecondition::MatchesVersion(pointer_meta.version.clone()),
        )
        .await
        .expect("bump pointer epoch");

    let head_after_bump = storage
        .head_raw(&pointer_path)
        .await
        .expect("head after bump")
        .expect("pointer exists")
        .version;
    let bytes_after_bump = storage
        .get_raw(&pointer_path)
        .await
        .expect("pointer after bump");

    let error = writer
        .update_locked(&guard, |manifest| {
            manifest.writer_session_id = Some("stale-guard".to_string());
            Ok(())
        })
        .await
        .expect_err("stale writer guard must be rejected");
    assert!(
        error.to_string().contains("stale epoch"),
        "unexpected stale writer error: {error}"
    );

    let head_after = storage
        .head_raw(&pointer_path)
        .await
        .expect("head after stale write")
        .expect("pointer exists")
        .version;
    let bytes_after = storage
        .get_raw(&pointer_path)
        .await
        .expect("pointer bytes after stale write");
    assert_eq!(head_after, head_after_bump);
    assert_eq!(bytes_after, bytes_after_bump);
}

#[tokio::test]
async fn tier1_sync_compaction_rejects_stale_fencing_and_leaves_visible_head_unchanged() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend.clone());
    let writer = Tier1Writer::new(storage.clone());
    writer.initialize().await.expect("initialize");

    let guard = writer
        .acquire_lock(Duration::from_secs(30), 1)
        .await
        .expect("catalog lock");
    let namespace = NamespaceRecord {
        id: "018f0000-0000-7000-8000-000000000123".to_string(),
        catalog_id: None,
        name: "stale-fence".to_string(),
        description: None,
        properties_json: None,
        storage_root: None,
        created_at: 1_710_000_000_000,
        updated_at: 1_710_000_000_000,
        owner_principal_id: None,
    };
    let event_id = writer
        .append_ledger_event(
            &guard,
            CatalogDomain::Catalog,
            &arco_catalog::CatalogDdlEvent::NamespaceCreated { namespace },
            "test",
        )
        .await
        .expect("append ledger event");
    let event_path = format!("ledger/catalog/{event_id}.json");

    let pointer_path = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
    let head_before = storage
        .head_raw(&pointer_path)
        .await
        .expect("pointer head before takeover")
        .expect("pointer exists")
        .version;
    let bytes_before = storage
        .get_raw(&pointer_path)
        .await
        .expect("pointer bytes before takeover");

    let replacement = LockInfo::new(
        "new-holder",
        Duration::from_secs(30),
        guard.fencing_token().sequence() + 1,
    );
    let replacement_write = backend
        .put(
            &storage.lock(CatalogDomain::Catalog),
            Bytes::from(serde_json::to_vec(&replacement).expect("serialize replacement lock")),
            WritePrecondition::MatchesVersion(guard.version().to_string()),
        )
        .await
        .expect("replacement lock write");
    assert!(matches!(replacement_write, WriteResult::Success { .. }));

    let compactor = Tier1Compactor::new(storage.clone());
    let error = compactor
        .sync_compact(
            "catalog",
            vec![event_path],
            guard.fencing_token().sequence(),
        )
        .await
        .expect_err("stale fencing token must be rejected");
    assert!(
        error.to_string().contains("stale fencing token"),
        "unexpected sync compaction error: {error}"
    );

    let head_after = storage
        .head_raw(&pointer_path)
        .await
        .expect("pointer head after stale sync compaction")
        .expect("pointer exists")
        .version;
    let bytes_after = storage
        .get_raw(&pointer_path)
        .await
        .expect("pointer bytes after stale sync compaction");
    assert_eq!(head_after, head_before);
    assert_eq!(bytes_after, bytes_before);
}

#[tokio::test]
async fn default_catalog_rename_transaction_bridges_legacy_null_catalog_namespaces() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend);
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    seed_legacy_default_namespace_snapshot(&storage, "legacy", "old_name").await;

    writer
        .rename_table_in_schema_transaction(
            "default",
            "legacy",
            "old_name",
            "new_name",
            WriteOptions::default(),
        )
        .await
        .expect("default catalog rename should bridge legacy null catalog_id namespaces");

    let reader = CatalogReader::new(storage);
    assert!(
        reader
            .get_table("legacy", "old_name")
            .await
            .expect("lookup old table")
            .is_none()
    );
    let renamed = reader
        .get_table("legacy", "new_name")
        .await
        .expect("lookup renamed table")
        .expect("renamed table exists");
    assert_eq!(renamed.name, "new_name");
}

#[tokio::test]
async fn default_catalog_schema_patch_bridges_legacy_null_catalog_namespaces() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend);
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    seed_legacy_default_namespace_snapshot(&storage, "legacy", "old_name").await;

    writer
        .patch_schema_in_catalog(
            "default",
            "legacy",
            SchemaPatch {
                description: Some(Some("patched legacy default schema".to_string())),
                new_name: Some("gold".to_string()),
                properties: Some(Some(BTreeMap::from([(
                    "classification".to_string(),
                    "restricted".to_string(),
                )]))),
                storage_root: Some(Some("s3://bucket/schemas/gold".to_string())),
            },
            WriteOptions::default(),
        )
        .await
        .expect("default catalog schema patch should bridge legacy null catalog_id namespaces");

    let reader = CatalogReader::new(storage);
    let default_catalog = reader
        .get_catalog("default")
        .await
        .expect("get default catalog")
        .expect("default catalog exists");
    let patched = reader
        .list_schemas("default")
        .await
        .expect("list default schemas")
        .into_iter()
        .find(|schema| schema.name == "gold")
        .expect("patched schema exists");
    assert_eq!(
        patched.catalog_id.as_deref(),
        Some(default_catalog.id.as_str())
    );
    assert_eq!(
        patched.description.as_deref(),
        Some("patched legacy default schema")
    );
    assert_eq!(
        patched
            .properties
            .as_ref()
            .and_then(|properties| properties.get("classification"))
            .map(String::as_str),
        Some("restricted")
    );
    assert_eq!(
        patched.storage_root.as_deref(),
        Some("s3://bucket/schemas/gold")
    );
    assert!(
        reader
            .list_schemas("default")
            .await
            .expect("list schemas after patch")
            .into_iter()
            .all(|schema| schema.name != "legacy"),
        "old schema name must disappear after authoritative patch"
    );
}

#[tokio::test]
async fn default_catalog_transaction_helpers_publish_visible_round_trip_state() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend);
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");

    let schema_commit = writer
        .create_schema_transaction(
            "default",
            "analytics",
            Some("default schema"),
            WriteOptions::default(),
        )
        .await
        .expect("create default schema transaction");
    assert_visible_commit(&storage, &schema_commit).await;

    let reader = CatalogReader::new(storage.clone());
    let default_catalog = reader
        .get_catalog("default")
        .await
        .expect("get default catalog")
        .expect("default catalog exists");
    let namespace = reader
        .get_namespace("analytics")
        .await
        .expect("get default namespace")
        .expect("default namespace exists");
    assert_eq!(
        namespace.catalog_id.as_deref(),
        Some(default_catalog.id.as_str())
    );

    let register_commit = writer
        .register_table_in_schema_transaction(
            "default",
            "analytics",
            RegisterTableInSchemaRequest {
                name: "events".to_string(),
                description: Some("event log".to_string()),
                location: None,
                format: Some("iceberg".to_string()),
                table_type: None,
                properties: None,
                columns: vec![test_column("event_id")],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register default table transaction");
    assert_visible_commit(&storage, &register_commit).await;

    let table = reader
        .get_table("analytics", "events")
        .await
        .expect("get default table")
        .expect("default table exists");
    assert_eq!(table.description.as_deref(), Some("event log"));
    assert_eq!(
        reader
            .get_table_in_schema("default", "analytics", "events")
            .await
            .expect("get table through uc-like reader")
            .map(|table| table.id),
        Some(table.id.clone())
    );
    let columns = reader
        .get_columns(&table.id)
        .await
        .expect("get default table columns");
    assert_eq!(columns.len(), 1);
    assert_eq!(columns[0].name, "event_id");

    let update_commit = writer
        .update_table_in_schema_transaction(
            "default",
            "analytics",
            "events",
            TablePatch {
                description: Some(Some("patched default table".to_string())),
                ..TablePatch::default()
            },
            WriteOptions::default(),
        )
        .await
        .expect("update default table transaction");
    assert_visible_commit(&storage, &update_commit).await;

    let updated = reader
        .get_table("analytics", "events")
        .await
        .expect("get updated default table")
        .expect("updated default table exists");
    assert_eq!(
        updated.description.as_deref(),
        Some("patched default table")
    );

    let rename_commit = writer
        .rename_table_in_schema_transaction(
            "default",
            "analytics",
            "events",
            "events_v2",
            WriteOptions::default(),
        )
        .await
        .expect("rename default table transaction");
    assert_visible_commit(&storage, &rename_commit).await;

    assert!(
        reader
            .get_table("analytics", "events")
            .await
            .expect("lookup old default table")
            .is_none()
    );
    let renamed = reader
        .get_table("analytics", "events_v2")
        .await
        .expect("lookup renamed default table")
        .expect("renamed default table exists");
    assert_eq!(renamed.name, "events_v2");

    let drop_commit = writer
        .drop_table_in_schema_transaction(
            "default",
            "analytics",
            "events_v2",
            WriteOptions::default(),
        )
        .await
        .expect("drop default table transaction");
    assert_visible_commit(&storage, &drop_commit).await;
    assert!(
        reader
            .get_table("analytics", "events_v2")
            .await
            .expect("lookup dropped default table")
            .is_none()
    );
}

#[tokio::test]
async fn named_catalog_transaction_helpers_round_trip_and_preserve_catalog_scope() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend);
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");

    let default_schema_commit = writer
        .create_schema_transaction("default", "analytics", None, WriteOptions::default())
        .await
        .expect("create default analytics schema");
    assert_visible_commit(&storage, &default_schema_commit).await;

    let default_register_commit = writer
        .register_table_in_schema_transaction(
            "default",
            "analytics",
            RegisterTableInSchemaRequest {
                name: "events".to_string(),
                description: Some("default events".to_string()),
                location: None,
                format: Some("iceberg".to_string()),
                table_type: None,
                properties: None,
                columns: vec![test_column("event_id")],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register default analytics table");
    assert_visible_commit(&storage, &default_register_commit).await;

    let catalog_commit = writer
        .create_catalog_transaction("warehouse", Some("named catalog"), WriteOptions::default())
        .await
        .expect("create named catalog transaction");
    assert_visible_commit(&storage, &catalog_commit).await;

    let schema_commit = writer
        .create_schema_transaction(
            "warehouse",
            "analytics",
            Some("warehouse analytics schema"),
            WriteOptions::default(),
        )
        .await
        .expect("create named catalog schema transaction");
    assert_visible_commit(&storage, &schema_commit).await;

    let register_commit = writer
        .register_table_in_schema_transaction(
            "warehouse",
            "analytics",
            RegisterTableInSchemaRequest {
                name: "events".to_string(),
                description: Some("warehouse events".to_string()),
                location: None,
                format: Some("iceberg".to_string()),
                table_type: None,
                properties: None,
                columns: vec![test_column("warehouse_event_id")],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register named catalog table transaction");
    assert_visible_commit(&storage, &register_commit).await;

    let reader = CatalogReader::new(storage.clone());
    let warehouse_catalog = reader
        .get_catalog("warehouse")
        .await
        .expect("get warehouse catalog")
        .expect("warehouse catalog exists");
    let warehouse_schema = reader
        .list_schemas("warehouse")
        .await
        .expect("list warehouse schemas")
        .into_iter()
        .find(|namespace| namespace.name == "analytics")
        .expect("warehouse analytics schema exists");
    assert_eq!(
        warehouse_schema.catalog_id.as_deref(),
        Some(warehouse_catalog.id.as_str())
    );

    let default_table = reader
        .get_table_in_schema("default", "analytics", "events")
        .await
        .expect("get default scoped table")
        .expect("default scoped table exists");
    let warehouse_table = reader
        .get_table_in_schema("warehouse", "analytics", "events")
        .await
        .expect("get warehouse scoped table")
        .expect("warehouse scoped table exists");
    assert_ne!(default_table.id, warehouse_table.id);
    assert_eq!(default_table.description.as_deref(), Some("default events"));
    assert_eq!(
        warehouse_table.description.as_deref(),
        Some("warehouse events")
    );

    let update_commit = writer
        .update_table_in_schema_transaction(
            "warehouse",
            "analytics",
            "events",
            TablePatch {
                description: Some(Some("warehouse events patched".to_string())),
                ..TablePatch::default()
            },
            WriteOptions::default(),
        )
        .await
        .expect("update named catalog table transaction");
    assert_visible_commit(&storage, &update_commit).await;
    assert_eq!(
        reader
            .get_table_in_schema("warehouse", "analytics", "events")
            .await
            .expect("get patched warehouse table")
            .expect("patched warehouse table exists")
            .description
            .as_deref(),
        Some("warehouse events patched")
    );
    assert_eq!(
        reader
            .get_table_in_schema("default", "analytics", "events")
            .await
            .expect("re-read default scoped table")
            .expect("default scoped table still exists")
            .description
            .as_deref(),
        Some("default events")
    );

    let rename_commit = writer
        .rename_table_in_schema_transaction(
            "warehouse",
            "analytics",
            "events",
            "events_curated",
            WriteOptions::default(),
        )
        .await
        .expect("rename named catalog table transaction");
    assert_visible_commit(&storage, &rename_commit).await;
    assert!(
        reader
            .get_table_in_schema("warehouse", "analytics", "events")
            .await
            .expect("lookup old warehouse table")
            .is_none()
    );
    assert!(
        reader
            .get_table_in_schema("default", "analytics", "events")
            .await
            .expect("lookup default table after warehouse rename")
            .is_some()
    );

    let drop_commit = writer
        .drop_table_in_schema_transaction(
            "warehouse",
            "analytics",
            "events_curated",
            WriteOptions::default(),
        )
        .await
        .expect("drop named catalog table transaction");
    assert_visible_commit(&storage, &drop_commit).await;
    assert!(
        reader
            .get_table_in_schema("warehouse", "analytics", "events_curated")
            .await
            .expect("lookup dropped warehouse table")
            .is_none()
    );
    assert!(
        reader
            .get_table_in_schema("default", "analytics", "events")
            .await
            .expect("default table after warehouse drop")
            .is_some()
    );
}

#[tokio::test]
async fn catalog_reader_fails_closed_when_visible_catalog_snapshot_file_is_missing() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend);
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");

    writer
        .create_catalog(
            "broken_visible",
            Some("visible pointer with missing catalogs snapshot"),
            WriteOptions::default(),
        )
        .await
        .expect("create visible catalog");

    let (_pointer, manifest, _pointer_version) = current_catalog_pointer(&storage).await;
    let catalogs_path = StateKey::snapshot_file_in_dir(&manifest.snapshot_path, "catalogs.parquet");
    storage
        .delete(catalogs_path.as_ref())
        .await
        .expect("delete visible catalogs snapshot file");

    let error = CatalogReader::new(storage)
        .list_catalogs()
        .await
        .expect_err("reader must fail closed when visible snapshot file is missing");
    let message = error.to_string();
    assert!(
        message.contains("catalogs.parquet") || message.contains("not found"),
        "missing visible snapshot should surface a storage error, got: {message}"
    );
}

#[tokio::test]
async fn default_catalog_transaction_validation_failure_does_not_publish_repair_catalog() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend);
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");

    let pointer_path = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
    let pointer_version_before = storage
        .head_raw(&pointer_path)
        .await
        .expect("pointer head before failed default transaction")
        .expect("catalog pointer exists")
        .version;

    let error = writer
        .register_table_in_schema_transaction(
            "default",
            "missing_schema",
            RegisterTableInSchemaRequest {
                name: "events".to_string(),
                description: None,
                location: None,
                format: None,
                table_type: Some("EXTERNAL".to_string()),
                properties: Some(BTreeMap::from([(
                    "delta.appendOnly".to_string(),
                    "true".to_string(),
                )])),
                columns: vec![test_column("event_id")],
            },
            WriteOptions::default(),
        )
        .await
        .expect_err("missing schema must reject default scoped table transaction");
    assert!(
        error.to_string().contains("missing_schema"),
        "unexpected validation error: {error}"
    );

    let catalogs = CatalogReader::new(storage.clone())
        .list_catalogs()
        .await
        .expect("list catalogs after failed default transaction");
    assert!(
        catalogs.iter().all(|catalog| catalog.name != "default"),
        "failed default-scoped validation must not publish the repair default catalog"
    );
    let pointer_version_after = storage
        .head_raw(&pointer_path)
        .await
        .expect("pointer head after failed default transaction")
        .expect("catalog pointer exists")
        .version;
    assert_eq!(pointer_version_after, pointer_version_before);
}

#[tokio::test]
async fn stale_update_event_replay_does_not_rollback_table_metadata() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend);
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");

    writer
        .create_schema_transaction("default", "replay", None, WriteOptions::default())
        .await
        .expect("create replay schema");
    writer
        .register_table_in_schema_transaction(
            "default",
            "replay",
            RegisterTableInSchemaRequest {
                name: "events".to_string(),
                description: Some("initial".to_string()),
                location: None,
                format: None,
                table_type: None,
                properties: None,
                columns: vec![test_column("event_id")],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register replay table");

    let first_update = writer
        .update_table_in_schema_transaction(
            "default",
            "replay",
            "events",
            TablePatch {
                description: Some(Some("first update".to_string())),
                ..TablePatch::default()
            },
            WriteOptions::default(),
        )
        .await
        .expect("first table update");
    writer
        .update_table_in_schema_transaction(
            "default",
            "replay",
            "events",
            TablePatch {
                description: Some(Some("second update".to_string())),
                ..TablePatch::default()
            },
            WriteOptions::default(),
        )
        .await
        .expect("second table update");

    let pointer_path = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
    let pointer_version_before = storage
        .head_raw(&pointer_path)
        .await
        .expect("pointer head before stale replay")
        .expect("catalog pointer exists")
        .version;
    let stale_event_path =
        CatalogPaths::ledger_event(CatalogDomain::Catalog, &first_update.event_id);
    let tier1 = Tier1Writer::new(storage.clone());
    let guard = tier1
        .acquire_lock(Duration::from_secs(30), 1)
        .await
        .expect("catalog replay lock");
    let result = Tier1Compactor::new(storage.clone())
        .sync_compact(
            "catalog",
            vec![stale_event_path],
            guard.fencing_token().sequence(),
        )
        .await
        .expect("stale event replay should be a no-op");
    guard.release().await.expect("release replay lock");
    assert_eq!(result.events_processed, 0);

    let pointer_version_after = storage
        .head_raw(&pointer_path)
        .await
        .expect("pointer head after stale replay")
        .expect("catalog pointer exists")
        .version;
    assert_eq!(pointer_version_after, pointer_version_before);

    let table = CatalogReader::new(storage)
        .get_table_in_schema("default", "replay", "events")
        .await
        .expect("read replay table")
        .expect("replay table exists");
    assert_eq!(table.description.as_deref(), Some("second update"));
}

#[tokio::test]
async fn create_catalog_returns_success_when_lock_release_fails_after_visible_publish() {
    let backend = Arc::new(ScriptedBackend::new());
    let storage = scoped_storage(backend.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    backend.add_rule(ScriptedRule::put_after(
        format!(
            "tenant={TENANT}/workspace={WORKSPACE}/{}",
            CatalogPaths::domain_lock(CatalogDomain::Catalog)
        ),
        PreconditionMatcher::MatchesVersion,
        1,
        1,
        ScriptedEffect::Error("injected post-publish lock release failure".to_string()),
    ));

    let catalog = writer
        .create_catalog(
            "release_visible_catalog",
            Some("release failure should not hide visible catalog"),
            WriteOptions::with_idempotency("018f0f87-8e78-7c21-8e91-5370f332bb01"),
        )
        .await
        .expect("visible create_catalog should survive lock release failure");
    assert_eq!(catalog.name, "release_visible_catalog");

    let replay = writer
        .create_catalog(
            "release_visible_catalog",
            Some("release failure should not hide visible catalog"),
            WriteOptions::with_idempotency("018f0f87-8e78-7c21-8e91-5370f332bb01"),
        )
        .await
        .expect("idempotent replay should return visible catalog");
    assert_eq!(replay.id, catalog.id);
}

#[tokio::test]
async fn catalog_transaction_helper_returns_commit_when_lock_release_fails_after_publish() {
    let backend = Arc::new(ScriptedBackend::new());
    let storage = scoped_storage(backend.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    writer
        .create_schema_transaction(
            "default",
            "release_failure_seed",
            Some("seed default catalog before injecting release failure"),
            WriteOptions::default(),
        )
        .await
        .expect("seed default catalog");
    backend.add_rule(ScriptedRule::put_after(
        format!(
            "tenant={TENANT}/workspace={WORKSPACE}/{}",
            CatalogPaths::domain_lock(CatalogDomain::Catalog)
        ),
        PreconditionMatcher::MatchesVersion,
        1,
        1,
        ScriptedEffect::Error("injected post-publish lock release failure".to_string()),
    ));

    let commit = writer
        .create_schema_transaction(
            "default",
            "release_failure",
            Some("release failure should not hide the visible commit"),
            WriteOptions::default(),
        )
        .await
        .expect("visible catalog transaction should survive lock release failure");

    assert_visible_commit(&storage, &commit).await;
    let schema = CatalogReader::new(storage)
        .get_namespace("release_failure")
        .await
        .expect("read namespace")
        .expect("namespace published despite release failure");
    assert_eq!(schema.name, "release_failure");
}

#[tokio::test]
async fn transient_catalog_publish_conflict_keeps_idempotency_marker_retryable() {
    let backend = Arc::new(ScriptedBackend::new());
    let storage = scoped_storage(backend.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");
    backend.add_rule(ScriptedRule::put(
        format!(
            "tenant={TENANT}/workspace={WORKSPACE}/{}",
            CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog)
        ),
        PreconditionMatcher::MatchesVersion,
        5,
        ScriptedEffect::PreconditionFailed {
            current_version: "injected-pointer-conflict".to_string(),
        },
    ));

    let key = "018f0f87-8e78-7c21-8e91-5370f332bb65";
    let error = writer
        .create_catalog(
            "transient_publish_conflict",
            Some("transient publish conflict"),
            WriteOptions::with_idempotency(key),
        )
        .await
        .expect_err("transient publish conflict must fail the current attempt");
    assert!(
        matches!(error, arco_catalog::CatalogError::CasFailed { .. }),
        "unexpected transient publish error: {error:?}"
    );

    let marker = load_idempotency_marker(&storage, CatalogOperation::CreateCatalog, key).await;
    assert_eq!(marker.status, IdempotencyStatus::InProgress);
    assert_eq!(marker.error_http_status, None);
    assert_eq!(marker.error_message, None);
    assert!(marker.entity_id.is_some());
    assert_eq!(
        marker.entity_name.as_deref(),
        Some("transient_publish_conflict")
    );

    let retry = writer
        .create_catalog(
            "transient_publish_conflict",
            Some("transient publish conflict"),
            WriteOptions::with_idempotency(key),
        )
        .await
        .expect_err("fresh in-progress marker should not replay a cached failure");
    assert!(
        retry.to_string().contains("still in progress"),
        "unexpected retry error: {retry}"
    );
}

#[tokio::test]
async fn stale_create_catalog_marker_does_not_recover_unowned_visible_catalog() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend);
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");

    let name = "stale_marker_visible_catalog";
    let description = Some("visible before idempotency marker finalized");
    let catalog = writer
        .create_catalog(name, description, WriteOptions::default())
        .await
        .expect("seed visible catalog");

    let key = "018f0f87-8e78-7c21-8e91-5370f332bb66";
    seed_stale_create_catalog_marker(&storage, key, name, description).await;

    let error = writer
        .create_catalog(name, description, WriteOptions::with_idempotency(key))
        .await
        .expect_err("stale marker must not recover a catalog created without this idempotency key");
    assert!(
        matches!(error, arco_catalog::CatalogError::AlreadyExists { .. }),
        "unexpected stale marker error: {error:?}"
    );

    let marker = load_idempotency_marker(&storage, CatalogOperation::CreateCatalog, key).await;
    assert_ne!(marker.status, IdempotencyStatus::Committed);
    assert_ne!(marker.entity_id.as_deref(), Some(catalog.id.as_str()));
    assert_ne!(marker.entity_name.as_deref(), Some(name));

    let replayed_error = writer
        .create_catalog(name, description, WriteOptions::with_idempotency(key))
        .await
        .expect_err("finalized marker must not replay an unrelated visible catalog");
    assert!(
        replayed_error
            .to_string()
            .contains("already exists: catalog stale_marker_visible_catalog"),
        "unexpected replay error: {replayed_error}"
    );
}

#[tokio::test]
async fn stale_create_catalog_marker_with_reserved_visible_catalog_recovers_committed_success() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend);
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");

    let name = "reserved_stale_marker_visible_catalog";
    let description = Some("visible before idempotency marker finalized");
    let catalog = writer
        .create_catalog(name, description, WriteOptions::default())
        .await
        .expect("seed visible catalog");

    let key = "018f0f87-8e78-7c21-8e91-5370f332bb67";
    seed_stale_create_catalog_marker_with_reserved_entity(
        &storage,
        key,
        name,
        description,
        Some(&catalog.id),
    )
    .await;

    let recovered = writer
        .create_catalog(name, description, WriteOptions::with_idempotency(key))
        .await
        .expect("stale marker with reserved visible identity should recover");
    assert_eq!(recovered.id, catalog.id);
    assert_eq!(recovered.name, catalog.name);

    let marker = load_idempotency_marker(&storage, CatalogOperation::CreateCatalog, key).await;
    assert_eq!(marker.status, IdempotencyStatus::Committed);
    assert_eq!(marker.entity_id.as_deref(), Some(catalog.id.as_str()));
    assert_eq!(marker.entity_name.as_deref(), Some(name));
}

#[tokio::test]
async fn pointer_cas_loss_leaves_visible_head_unchanged_even_if_new_snapshot_persists() {
    let backend = Arc::new(ScriptedBackend::new());
    let storage = scoped_storage(backend.clone());
    let writer = Tier1Writer::new(storage.clone()).with_cas_retries(1);
    writer.initialize().await.expect("initialize");

    let guard = writer
        .acquire_lock(Duration::from_secs(30), 1)
        .await
        .expect("catalog lock");
    let (_pointer_before, _manifest_before, pointer_version_before) =
        current_catalog_pointer(&storage).await;

    backend.add_rule(ScriptedRule::put(
        format!(
            "tenant={TENANT}/workspace={WORKSPACE}/{}",
            "manifests/catalog.pointer.json"
        ),
        PreconditionMatcher::MatchesVersion,
        1,
        ScriptedEffect::PreconditionFailed {
            current_version: pointer_version_before.clone(),
        },
    ));

    let error = writer
        .update_locked(&guard, |manifest| {
            manifest.writer_session_id = Some("cas-loss".to_string());
            Ok(())
        })
        .await
        .expect_err("pointer CAS loss must fail the write");
    assert!(
        error.to_string().contains("lost CAS race"),
        "unexpected pointer CAS loss error: {error}"
    );

    let (_pointer_after, _manifest_after, pointer_version_after) =
        current_catalog_pointer(&storage).await;
    assert_eq!(pointer_version_after, pointer_version_before);

    let immutable_manifests = storage
        .list("manifests/catalog/")
        .await
        .expect("list immutable manifests");
    assert!(
        immutable_manifests.len() >= 2,
        "losing snapshot publish may persist an immutable manifest artifact"
    );
}

#[tokio::test]
async fn snapshot_file_collision_fails_publication_instead_of_reusing_existing_bytes() {
    let backend = Arc::new(ScriptedBackend::new());
    let storage = scoped_storage(backend.clone());
    let writer = catalog_writer(storage.clone());
    writer.initialize().await.expect("initialize");

    backend.add_rule(ScriptedRule::put(
        format!(
            "tenant={TENANT}/workspace={WORKSPACE}/{}",
            CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 1)
        ),
        PreconditionMatcher::DoesNotExist,
        1,
        ScriptedEffect::PreconditionFailed {
            current_version: "existing-stale-snapshot-file".to_string(),
        },
    ));

    let error = writer
        .create_schema_transaction(
            "default",
            "snapshot_collision",
            Some("snapshot collision must fail publication"),
            WriteOptions::default(),
        )
        .await
        .expect_err("snapshot file collision must fail publication");

    assert!(
        error.to_string().contains("snapshot file already exists"),
        "unexpected snapshot collision error: {error}"
    );
}
