use std::ops::Range;
use std::sync::Mutex;
use std::time::Duration;

use arco_catalog::managed_delta::{CATALOG, ManagedDeltaAllocation, SCHEMA, TABLE};
use arco_catalog::managed_delta_snapshot::retain_verified_snapshot;
use arco_catalog::storage_governance::managed_roots::create_managed_root;
use arco_catalog::{CatalogWriter, Tier1Compactor, Tier1Writer, WriteOptions};
use arco_core::canonical_json::to_canonical_bytes;
use arco_core::managed_delta_snapshot::ManagedDeltaSnapshotObject;
use arco_core::storage::{ListPage, MemoryBackend, ObjectMeta, WritePrecondition, WriteResult};
use arco_core::{DeltaPaths, Error};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::*;
use crate::config::{ControlV1CatalogRootConfig, ControlV1CursorKeyConfig};

const BUCKET: &str = "s3://catalog";
const ROOT: &str = "s3://analytics/managed";
const SCOPE: &str = "tenant=tenant/workspace=workspace/";
const ANALYTICAL_OBJECT: &str =
    "managed/tenant=tenant/workspace=workspace/tables/retired/_delta_log/0.json";
const SENTINEL: &str = "sentinel-9f2c";
const OWNER: &str = "original-owner";

/// Reads the fixture and fails the test on mutation, vending or analytical I/O.
struct ReadOnly {
    inner: Arc<MemoryBackend>,
    reads: Mutex<Vec<String>>,
}

impl ReadOnly {
    fn new(inner: Arc<MemoryBackend>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            reads: Mutex::default(),
        })
    }

    fn record(&self, path: &str) {
        assert!(
            !path.contains("/tables/") && !path.contains("_delta_log"),
            "analytical read of {path}"
        );
        self.reads.lock().unwrap().push(path.to_owned());
    }

    fn reads(&self) -> Vec<String> {
        self.reads.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl StorageBackend for ReadOnly {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.record(path);
        self.inner.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.record(path);
        self.inner.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.record(path);
        self.inner.get_range(path, range).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.record(path);
        self.inner.head(path).await
    }

    async fn list(&self, path: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.record(path);
        self.inner.list(path).await
    }

    async fn list_page(
        &self,
        path: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.record(path);
        self.inner.list_page(path, cursor, limit).await
    }

    async fn put(
        &self,
        path: &str,
        _: Bytes,
        _: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        panic!("evidence command wrote {path}");
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        panic!("evidence command deleted {path}");
    }

    async fn signed_url(&self, path: &str, _: Duration) -> arco_core::Result<String> {
        panic!("evidence command vended {path}");
    }
}

struct Fixture {
    backend: Arc<MemoryBackend>,
    analytics: Arc<MemoryBackend>,
    catalog: ScopedStorage,
    root: ManagedDeltaStorage,
    writer: CatalogWriter,
}

impl Fixture {
    /// Deployment shape: the catalog and the managed root use different backends throughout.
    async fn deployed(prefix: Option<&str>) -> Self {
        let analytics = Arc::new(MemoryBackend::new());
        analytics
            .put(
                ANALYTICAL_OBJECT,
                Bytes::from_static(b"log"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        Self::new(Arc::new(MemoryBackend::new()), analytics, prefix).await
    }

    /// Embedder shape: one adapter holds both the catalog and the managed root.
    async fn colocated(prefix: &str) -> Self {
        let backend = Arc::new(MemoryBackend::new());
        Self::new(backend.clone(), backend, Some(prefix)).await
    }

    async fn new(
        backend: Arc<MemoryBackend>,
        analytics: Arc<MemoryBackend>,
        prefix: Option<&str>,
    ) -> Self {
        let catalog = scoped(backend.clone(), prefix);
        let root = ManagedDeltaStorage::open(ROOT, |_| Ok(analytics.clone())).unwrap();
        let writer = CatalogWriter::new(catalog.clone())
            .with_sync_compactor(Arc::new(Tier1Compactor::new(catalog.clone())));
        writer.initialize().await.unwrap();
        writer
            .create_catalog(CATALOG, None, WriteOptions::default())
            .await
            .unwrap();
        writer
            .create_schema(CATALOG, SCHEMA, None, WriteOptions::default())
            .await
            .unwrap();
        create_managed_root(&catalog, Some(&root), &Uuid::now_v7().to_string(), OWNER)
            .await
            .unwrap();
        Self {
            backend,
            analytics,
            catalog,
            root,
            writer,
        }
    }

    async fn allocate(&self) -> Uuid {
        let allocation = ManagedDeltaAllocation {
            operation_id: Uuid::now_v7(),
            owner: OWNER.into(),
            provisioning_fingerprint: "fixture".into(),
        };
        self.writer
            .allocate_managed_delta(&self.root, &allocation, WriteOptions::default())
            .await
            .unwrap()
            .table_id
    }

    async fn drop_table(&self) -> EventId {
        self.writer
            .drop_table_in_schema_transaction(CATALOG, SCHEMA, TABLE, WriteOptions::default())
            .await
            .unwrap();
        Tier1Writer::new(self.catalog.clone())
            .read_manifest()
            .await
            .unwrap()
            .catalog
            .watermark_event_id
            .unwrap()
            .parse()
            .unwrap()
    }

    /// Read-only views of the two deployed backends.
    fn deployment(&self) -> Deployment {
        Deployment {
            catalog: ReadOnly::new(self.backend.clone()),
            analytics: ReadOnly::new(self.analytics.clone()),
        }
    }

    /// Inputs sharing one adapter, as only an embedder can bind them.
    fn embedded_inputs(&self, prefix: &str) -> Inputs {
        let reads = ReadOnly::new(self.backend.clone());
        Inputs {
            bindings: CatalogAuthorityBindings::default(),
            catalog: scoped(reads.clone(), Some(prefix)),
            root: ManagedDeltaStorage::open(ROOT, |_| Ok(reads)).unwrap(),
        }
    }
}

fn scoped(backend: Arc<dyn StorageBackend>, prefix: Option<&str>) -> ScopedStorage {
    let storage = ScopedStorage::new(backend, "tenant", "workspace").unwrap();
    match prefix {
        Some(prefix) => storage.with_storage_prefix(prefix).unwrap(),
        None => storage,
    }
}

fn config() -> Config {
    let mut config = Config {
        debug: false,
        ..Config::default()
    };
    config.storage.bucket = Some(BUCKET.into());
    config.storage.managed_delta_root = Some(ROOT.into());
    config
}

type Opener = dyn Fn(&str) -> arco_core::Result<Arc<dyn StorageBackend>>;

struct Deployment {
    catalog: Arc<ReadOnly>,
    analytics: Arc<ReadOnly>,
}

impl Deployment {
    /// Runs the configured path from storage initialization to the serialized report.
    async fn collect(&self, config: &Config, event: EventId) -> Result<Value> {
        let inputs = open(config, "tenant", "workspace", |bucket| match bucket {
            BUCKET => Ok(self.catalog.clone()),
            "s3://analytics" => Ok(self.analytics.clone()),
            other => Err(Error::InvalidInput(format!("unexpected bucket {other}"))),
        })?;
        Ok(serde_json::from_slice(
            &report(&inputs, event, Utc::now()).await?,
        )?)
    }

    /// Requires catalog reads inside the workspace and no analytical I/O of any kind.
    fn assert_only_catalog_reads(&self, scope: &str) {
        let reads = self.catalog.reads();
        assert!(!reads.is_empty());
        assert!(
            reads.iter().all(|path| path.starts_with(scope)),
            "{reads:?}"
        );
        assert!(self.analytics.reads().is_empty());
    }
}

#[tokio::test]
async fn reports_the_exact_retired_table_after_same_name_recreation() {
    let fixture = Fixture::deployed(None).await;
    let retired = fixture.allocate().await;
    let event = fixture.drop_table().await;
    let replacement = fixture.allocate().await;
    let deployment = fixture.deployment();

    let value = deployment.collect(&config(), event).await.unwrap();
    assert_eq!(value["report"], "managed_delta_retirement_evidence");
    assert_eq!(value["report_version"], 1);
    assert_eq!(value["retirement_eligibility"], "not_assessed");
    assert_eq!(value["tenant_id"], "tenant");
    assert_eq!(value["workspace_id"], "workspace");
    assert_eq!(value["drop"]["event_id"], event.to_string());
    assert_eq!(value["recorded_placement"]["table_id"], retired.to_string());
    assert_eq!(value["recorded_placement"]["allocation"]["owner"], OWNER);
    assert_eq!(value["managed_root"]["observed_state"], "active");
    assert_eq!(value["holds"], json!({"status": "separate_storage"}));
    assert_eq!(
        value["unresolved"],
        json!([
            "analytical_readers_and_writers_not_drained",
            "outstanding_vended_access_not_accounted_for",
            "rollback_and_restore_protection_not_established",
            "no_deletion_authority",
        ])
    );
    assert!(!value.to_string().contains(&replacement.to_string()));

    deployment.assert_only_catalog_reads(SCOPE);
}

#[tokio::test]
async fn uses_the_pilot_storage_prefix_of_the_deployment() {
    let fixture = Fixture::deployed(Some("pilot")).await;
    let retired = fixture.allocate().await;
    let event = fixture.drop_table().await;
    let deployment = fixture.deployment();
    let mut file = tempfile::NamedTempFile::new().unwrap();
    write!(
        file,
        "{}",
        json!({
            "tenant": "tenant", "workspace": "workspace", "storagePrefix": "pilot",
            "host": {
                "permits": 2, "callbackBaseUrl": "http://127.0.0.1:8011/worker-pull",
                "claimKey": vec![10_u8; 32], "controlToken": "synthetic-api-pilot-controller-32",
                "sessions": {"first": "synthetic-api-pilot-session-key-32"},
            }
        })
    )
    .unwrap();
    let mut config = config();
    config.worker_pull_pilot_path = Some(file.path().to_path_buf());

    let value = deployment.collect(&config, event).await.unwrap();
    assert_eq!(value["recorded_placement"]["table_id"], retired.to_string());
    deployment.assert_only_catalog_reads(&format!("pilot/{SCOPE}"));
}

#[tokio::test]
async fn distinguishes_incomplete_holds_from_an_empty_observation() {
    let fixture = Fixture::colocated("managed").await;
    let table = fixture.allocate().await;
    let event = fixture.drop_table().await;
    let inputs = fixture.embedded_inputs("managed");
    let holds = async |at| -> Value {
        let bytes = report(&inputs, event, at).await.unwrap();
        serde_json::from_slice::<Value>(&bytes).unwrap()["holds"].clone()
    };
    assert_eq!(holds(Utc::now()).await, json!({"status": "incomplete"}));

    let pin = hold(&fixture.catalog, table).await;
    let observed = holds(Utc::now()).await;
    assert_eq!(observed["status"], "observed_at_retention_revision");
    assert!(observed["retention_revision"].is_string());
    assert_eq!(observed["active"][0]["pin_id"], pin);
    let until = observed["active"][0]["observed_retained_until"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        holds(until).await,
        json!({
            "status": "observed_at_retention_revision",
            "retention_revision": observed["retention_revision"],
            "active": [],
        })
    );
}

async fn hold(storage: &ScopedStorage, table_id: Uuid) -> String {
    let path = "_delta_log/00000000000000000000.json";
    let bytes = Bytes::from_static(b"log");
    let objects = vec![ManagedDeltaSnapshotObject {
        path: path.into(),
        byte_size: bytes.len() as u64,
        sha256: hex::encode(Sha256::digest(&bytes)),
    }];
    storage
        .put_raw(
            &format!("{}/{path}", DeltaPaths::legacy(table_id).table_root()),
            bytes,
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let manifest = hex::encode(Sha256::digest(to_canonical_bytes(&objects).unwrap()));
    let mut identity = json!({
        "tenant": storage.tenant_id(), "workspace": storage.workspace_id(),
        "table_id": table_id, "format": "delta", "bundle_version": 1, "delta_version": 0,
        "byte_size": 3, "manifest_sha256": manifest,
    });
    let snapshot_id = hex::encode(Sha256::digest(to_canonical_bytes(&identity).unwrap()));
    identity["snapshot_id"] = json!(snapshot_id);
    retain_verified_snapshot(
        storage,
        "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        Uuid::now_v7(),
        identity,
        objects,
        None,
    )
    .await
    .unwrap()
    .1
}

#[tokio::test]
async fn refuses_missing_evidence_without_disclosing_storage_keys() {
    let fixture = Fixture::deployed(None).await;
    let table = fixture.allocate().await;
    let event = fixture.drop_table().await;
    let deployment = fixture.deployment();

    let unknown = EventId::generate();
    let error = deployment.collect(&config(), unknown).await.unwrap_err();
    let error = format!("{error:#}");
    assert!(
        error.contains("selected drop witness unavailable (not found)"),
        "{error}"
    );
    assert!(
        !error.contains("tenant=") && !error.contains(".json"),
        "{error}"
    );

    fixture
        .catalog
        .delete(&format!("delta/placements/{table}.json"))
        .await
        .unwrap();
    let error = deployment.collect(&config(), event).await.unwrap_err();
    assert!(
        error.to_string().contains("no immutable placement"),
        "{error}"
    );
    deployment.assert_only_catalog_reads(SCOPE);
}

#[test]
fn refuses_unsupported_deployments_before_opening_storage() {
    let refuse = |config: &Config, expected: &str| {
        let error = open(config, "tenant", "workspace", |bucket| {
            panic!("opened {bucket}");
        })
        .err()
        .unwrap()
        .to_string();
        assert!(error.contains(expected), "{error}");
    };
    let mut control = config();
    control.catalog_control_v1_root = Some(ControlV1CatalogRootConfig {
        tenant_id: "tenant".into(),
        workspace_id: "workspace".into(),
    });
    control.catalog_control_v1_cursor_key =
        Some(ControlV1CursorKeyConfig::new(STANDARD.encode([7_u8; 32])));
    refuse(&control, "requires Legacy workspace catalog authority");
    let mut missing = config();
    missing.storage.managed_delta_root = None;
    refuse(&missing, "ARCO_MANAGED_DELTA_ROOT");
    let mut missing = config();
    missing.storage.bucket = None;
    refuse(&missing, "ARCO_STORAGE_BUCKET");
}

#[tokio::test]
async fn refuses_a_changed_root_prefix_in_the_same_analytical_bucket() {
    let fixture = Fixture::deployed(None).await;
    fixture.allocate().await;
    let event = fixture.drop_table().await;
    let deployment = fixture.deployment();
    let mut moved = config();
    moved.storage.managed_delta_root = Some("s3://analytics/other".into());

    let error = deployment.collect(&moved, event).await.unwrap_err();
    let error = format!("{error:#}");
    assert!(
        error.contains("placement is corrupt, changed or out of scope"),
        "{error}"
    );
    assert!(!error.contains("s3://"), "{error}");
    deployment.assert_only_catalog_reads(SCOPE);
}

/// Every initialization failure names its stage and withholds the underlying error.
#[test]
fn withholds_initialization_errors_and_checks_references_before_opening() {
    let refuse = |config: &Config, tenant: &str, stage: &str, opener: &Opener| {
        let error = open(config, tenant, "workspace", opener).err().unwrap();
        for output in [format!("{error:#}"), format!("{error:?}")] {
            assert!(output.contains(stage), "{output}");
            assert!(output.contains("details withheld"), "{output}");
            assert!(!output.contains(SENTINEL), "{output}");
        }
    };
    let unopened: &Opener = &|bucket| panic!("opened {bucket}");
    let failing = |failed: &'static str| {
        move |bucket: &str| -> arco_core::Result<Arc<dyn StorageBackend>> {
            if bucket == failed {
                return Err(Error::InvalidInput(format!("{SENTINEL} at {bucket}")));
            }
            Ok(Arc::new(MemoryBackend::new()))
        }
    };

    let mut control = config();
    control.catalog_control_v1_root = Some(ControlV1CatalogRootConfig {
        tenant_id: format!("{SENTINEL}/../other"),
        workspace_id: "workspace".into(),
    });
    control.catalog_control_v1_cursor_key =
        Some(ControlV1CursorKeyConfig::new(STANDARD.encode([7_u8; 32])));
    refuse(&control, "tenant", "catalog authority binding", unopened);
    refuse(
        &config(),
        &format!("{SENTINEL}/../other"),
        "TENANT and WORKSPACE scope",
        unopened,
    );

    let mut bucket = config();
    bucket.storage.bucket = Some(format!("{SENTINEL}://catalog"));
    refuse(&bucket, "tenant", "ARCO_STORAGE_BUCKET", unopened);
    let mut root = config();
    root.storage.managed_delta_root = Some(format!("s3://{SENTINEL}"));
    refuse(&root, "tenant", "ARCO_MANAGED_DELTA_ROOT", unopened);
    refuse(
        &config(),
        "tenant",
        "ARCO_MANAGED_DELTA_ROOT",
        &failing("s3://analytics"),
    );
    refuse(&config(), "tenant", "ARCO_STORAGE_BUCKET", &failing(BUCKET));

    let mut pilot = config();
    pilot.worker_pull_pilot_path = Some(format!("/{SENTINEL}/pilot.json").into());
    refuse(&pilot, "tenant", "worker-pull pilot", &failing("none"));
}
