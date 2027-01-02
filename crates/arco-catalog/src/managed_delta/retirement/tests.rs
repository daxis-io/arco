#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test fixture and assertions"
)]

use std::ops::Range;
use std::sync::{Arc, Mutex};

use arco_core::canonical_json::to_canonical_bytes;
use arco_core::managed_delta_snapshot::ManagedDeltaSnapshotObject;
use arco_core::storage::{
    ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::storage_keys::LedgerKey;
use arco_core::sync_compact::{SyncCompactRequest, SyncCompactResponse};
use bytes::Bytes;
use serde_json::json;
use tokio::sync::Notify;

use super::*;
use crate::managed_delta::{CATALOG, ManagedDeltaAllocation, SCHEMA, TABLE};
use crate::storage_governance::managed_roots::{create_managed_root, revoke_managed_root};
use crate::sync_compactor::SyncCompactor;
use crate::{CatalogAuthorityBinding, CatalogWriter, Tier1Compactor, WriteOptions};

const ROOT: &str = "s3://analytics/managed";

struct CaptureCompactor {
    inner: Tier1Compactor,
    selected: Mutex<Vec<EventId>>,
}

#[async_trait::async_trait]
impl SyncCompactor for CaptureCompactor {
    async fn sync_compact(
        &self,
        request: SyncCompactRequest,
    ) -> crate::Result<SyncCompactResponse> {
        let events = request
            .event_paths
            .iter()
            .map(|path| {
                path.rsplit('/')
                    .next()
                    .unwrap()
                    .strip_suffix(".json")
                    .unwrap()
                    .parse()
                    .unwrap()
            })
            .collect();
        let result = SyncCompactor::sync_compact(&self.inner, request).await?;
        *self.selected.lock().unwrap() = events;
        Ok(result)
    }
}

struct Fixture {
    backend: Arc<MemoryBackend>,
    storage: ScopedStorage,
    root: ManagedDeltaStorage,
    writer: CatalogWriter,
    compactor: Arc<CaptureCompactor>,
    root_id: String,
    bindings: CatalogAuthorityBindings,
}

impl Fixture {
    async fn new() -> Self {
        let backend = Arc::new(MemoryBackend::new());
        let storage = scoped(backend.clone());
        let root = managed_root(backend.clone());
        let compactor = Arc::new(CaptureCompactor {
            inner: Tier1Compactor::new(storage.clone()),
            selected: Mutex::new(Vec::new()),
        });
        let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor.clone());
        writer.initialize().await.unwrap();
        writer
            .create_catalog(CATALOG, None, WriteOptions::default())
            .await
            .unwrap();
        writer
            .create_schema(CATALOG, SCHEMA, None, WriteOptions::default())
            .await
            .unwrap();
        let root_id = Uuid::now_v7().to_string();
        create_managed_root(&storage, Some(&root), &root_id, "reader")
            .await
            .unwrap();
        Self {
            backend,
            storage,
            root,
            writer,
            compactor,
            root_id,
            bindings: CatalogAuthorityBindings::default(),
        }
    }

    async fn allocate(&self) -> ManagedDeltaPlacement {
        self.writer
            .allocate_managed_delta(
                &self.root,
                &ManagedDeltaAllocation {
                    operation_id: Uuid::now_v7(),
                    owner: "reader".into(),
                    provisioning_fingerprint: "fixture".into(),
                },
                WriteOptions::default(),
            )
            .await
            .unwrap()
    }

    fn events(&self) -> Vec<EventId> {
        self.compactor.selected.lock().unwrap().clone()
    }

    async fn drop_table(&self) -> EventId {
        self.writer
            .drop_table_in_schema_transaction(CATALOG, SCHEMA, TABLE, WriteOptions::default())
            .await
            .unwrap();
        *self.events().last().unwrap()
    }

    async fn observe(&self, event: EventId) -> Result<RetirementEvidence, RetirementEvidenceError> {
        collect_retirement_evidence(&self.bindings, &self.storage, &self.root, event, Utc::now())
            .await
    }
}

fn scoped(backend: Arc<dyn StorageBackend>) -> ScopedStorage {
    ScopedStorage::new(backend, "tenant", "workspace")
        .unwrap()
        .with_storage_prefix("managed")
        .unwrap()
}

fn managed_root(backend: Arc<dyn StorageBackend>) -> ManagedDeltaStorage {
    ManagedDeltaStorage::open(ROOT, |_| Ok(backend)).unwrap()
}

fn event_path(event: EventId) -> LedgerKey {
    LedgerKey::event(CatalogDomain::Catalog, &event.to_string())
}

#[tokio::test]
async fn retirement_evidence_replays_old_identity_after_same_name_recreation() {
    let fixture = Fixture::new().await;
    let old = fixture.allocate().await;
    let drop = fixture.drop_table().await;
    let replacement = fixture.allocate().await;
    assert_ne!(old.table_id, replacement.table_id);

    let recording = Arc::new(RecordingReads::new(fixture.backend.clone()));
    let storage = scoped(recording.clone());
    let root = managed_root(recording.clone());
    let at = Utc::now();
    let collect = || collect_retirement_evidence(&fixture.bindings, &storage, &root, drop, at);
    let evidence = collect().await.unwrap();
    assert_eq!(evidence.placement, old);
    assert!(evidence.catalog_snapshot_version > evidence.drop_snapshot_version);
    assert_eq!(evidence.root_state, LifecycleState::Active);
    assert_eq!(evidence.holds, HoldObservations::Incomplete);
    assert_eq!(evidence, collect().await.unwrap());
    assert!(
        recording
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|(op, path)| { *op == "range" && path.ends_with(&placement_path(old.table_id)) })
    );
    assert!(
        !recording
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|(_, path)| { path.ends_with(&placement_path(replacement.table_id)) })
    );

    let separate = managed_root(Arc::new(RecordingReads::new(
        Arc::new(MemoryBackend::new()),
    )));
    let evidence = collect_retirement_evidence(&fixture.bindings, &storage, &separate, drop, at)
        .await
        .unwrap();
    assert_eq!(evidence.holds, HoldObservations::SeparateStorage);
}

#[tokio::test]
async fn retirement_evidence_selects_cascade_table_witness_and_reports_revoked_root() {
    let fixture = Fixture::new().await;
    let placement = fixture.allocate().await;
    fixture
        .writer
        .delete_schema_in_catalog(CATALOG, SCHEMA, true, WriteOptions::default())
        .await
        .unwrap();
    let events = fixture.events();
    let [drop, delete_schema] = events.as_slice() else {
        panic!("expected table and schema witnesses");
    };
    revoke_managed_root(&fixture.storage, &fixture.root_id, None)
        .await
        .unwrap();
    let evidence = fixture.observe(*drop).await.unwrap();
    assert_eq!(evidence.placement, placement);
    assert_eq!(evidence.root_state, LifecycleState::Deleted);
    assert_eq!(evidence.unresolved().len(), 4);
    assert!(matches!(
        fixture.observe(*delete_schema).await,
        Err(RetirementEvidenceError::NotTableDrop)
    ));
    create_managed_root(
        &fixture.storage,
        Some(&fixture.root),
        &Uuid::now_v7().to_string(),
        "reader",
    )
    .await
    .unwrap();
    assert!(matches!(
        fixture.observe(*drop).await,
        Err(RetirementEvidenceError::RootBindingMismatch)
    ));
}

#[tokio::test]
async fn retirement_evidence_refuses_unknown_unselected_stale_and_corrupt_witnesses() {
    use RetirementEvidenceError as Refusal;

    let fixture = Fixture::new().await;
    fixture.allocate().await;
    let registered = *fixture.events().last().unwrap();
    assert!(matches!(
        fixture.observe(registered).await,
        Err(Refusal::NotTableDrop)
    ));
    let drop = fixture.drop_table().await;
    let unknown = EventId::generate();
    assert!(matches!(
        fixture.observe(unknown).await,
        Err(Refusal::WitnessUnavailable(CatalogError::NotFound { .. }))
    ));

    let bytes = fixture
        .storage
        .get_raw(event_path(drop).as_ref())
        .await
        .unwrap();
    fixture
        .storage
        .put_raw(
            event_path(unknown).as_ref(),
            bytes,
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(matches!(
        fixture.observe(unknown).await,
        Err(Refusal::WitnessUnavailable(
            CatalogError::PreconditionFailed { .. }
        ))
    ));

    let foreign = ScopedStorage::new(fixture.backend.clone(), "tenant", "other").unwrap();
    let control =
        CatalogAuthorityBindings::new([CatalogAuthorityBinding::control_v1("tenant", "workspace")])
            .unwrap();
    let at = Utc::now();
    assert!(matches!(
        collect_retirement_evidence(&control, &fixture.storage, &fixture.root, drop, at).await,
        Err(Refusal::UnsupportedAuthority)
    ));
    assert!(
        collect_retirement_evidence(&fixture.bindings, &foreign, &fixture.root, drop, at)
            .await
            .is_err()
    );

    fixture
        .storage
        .put_raw(
            event_path(drop).as_ref(),
            Bytes::from_static(b"{"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(matches!(
        fixture.observe(drop).await,
        Err(Refusal::WitnessUnavailable(
            CatalogError::InvariantViolation { .. }
        ))
    ));
}

#[tokio::test]
async fn retirement_evidence_refuses_missing_and_mismatched_placements() {
    use RetirementEvidenceError as Refusal;

    let fixture = Fixture::new().await;
    let placement = fixture.allocate().await;
    let drop = fixture.drop_table().await;
    let at = Utc::now();
    let recording = Arc::new(RecordingReads::new(fixture.backend.clone()));
    let storage = scoped(recording.clone());
    let root = managed_root(recording.clone());
    let collect = || collect_retirement_evidence(&fixture.bindings, &storage, &root, drop, at);
    *recording.hidden.lock().unwrap() = Some(event_path(drop).as_ref().into());
    assert!(matches!(
        collect().await,
        Err(Refusal::WitnessUnavailable(CatalogError::NotFound { .. }))
    ));
    *recording.hidden.lock().unwrap() = Some(placement_path(placement.table_id));
    assert!(matches!(collect().await, Err(Refusal::MissingPlacement)));

    let wrong_root =
        ManagedDeltaStorage::open("s3://analytics/other", |_| Ok(fixture.backend.clone())).unwrap();
    assert!(matches!(
        collect_retirement_evidence(&fixture.bindings, &fixture.storage, &wrong_root, drop, at)
            .await,
        Err(Refusal::InvalidPlacement)
    ));
    fixture
        .storage
        .put_raw(
            &placement_path(placement.table_id),
            Bytes::from_static(b"{"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(matches!(
        fixture.observe(drop).await,
        Err(Refusal::InvalidPlacement)
    ));
}

#[tokio::test]
async fn retirement_evidence_refuses_catalog_change_during_collection() {
    let fixture = Fixture::new().await;
    fixture.allocate().await;
    let drop = fixture.drop_table().await;
    let mut recording = RecordingReads::new(fixture.backend.clone());
    let pause = Arc::new((Notify::new(), Notify::new()));
    recording.pause = Some(pause.clone());
    let recording = Arc::new(recording);
    let storage = scoped(recording.clone());
    let root = managed_root(recording);
    let mut read = std::pin::pin!(collect_retirement_evidence(
        &fixture.bindings,
        &storage,
        &root,
        drop,
        Utc::now(),
    ));
    tokio::select! {
        result = &mut read => panic!("collection finished before the placement read: {result:?}"),
        () = pause.0.notified() => {},
    }
    fixture
        .writer
        .create_schema(CATALOG, "new", None, WriteOptions::default())
        .await
        .unwrap();
    pause.1.notify_one();
    assert!(matches!(
        read.await,
        Err(RetirementEvidenceError::CatalogChanged)
    ));
}

#[tokio::test]
async fn retirement_evidence_refuses_expired_predecessor_and_a_live_witnessed_id() {
    use RetirementEvidenceError as Refusal;

    let fixture = Fixture::new().await;
    fixture.allocate().await;
    let before = Tier1Writer::new(fixture.storage.clone())
        .read_manifest()
        .await
        .unwrap()
        .catalog;
    let drop = fixture.drop_table().await;
    let recording = Arc::new(RecordingReads::new(fixture.backend.clone()));
    let storage = scoped(recording.clone());
    let root = managed_root(recording.clone());
    *recording.hidden.lock().unwrap() = Some(CatalogPaths::domain_manifest_snapshot(
        CatalogDomain::Catalog,
        &before.manifest_id,
    ));
    assert!(matches!(
        collect_retirement_evidence(&fixture.bindings, &storage, &root, drop, Utc::now()).await,
        Err(Refusal::PriorSnapshot(CatalogError::NotFound { .. }))
    ));

    // Model a selected cut in which recovery restored the old table row. Preserve
    // the drop publication and its commit witness in history.
    fixture
        .writer
        .create_schema(CATALOG, "new", None, WriteOptions::default())
        .await
        .unwrap();
    let mut current = Tier1Writer::new(fixture.storage.clone())
        .read_manifest()
        .await
        .unwrap()
        .catalog;
    let table_file = |manifest: &CatalogDomainManifest| {
        StateKey::snapshot_file_in_dir(&manifest.snapshot_path, "tables.parquet")
    };
    let restored = fixture
        .storage
        .get_raw(table_file(&before).as_ref())
        .await
        .unwrap();
    fixture
        .storage
        .put_raw(
            table_file(&current).as_ref(),
            restored,
            WritePrecondition::None,
        )
        .await
        .unwrap();
    let old_file = before
        .snapshot
        .unwrap()
        .files
        .into_iter()
        .find(|file| file.path == "tables.parquet")
        .unwrap();
    let current_file = current
        .snapshot
        .as_mut()
        .unwrap()
        .files
        .iter_mut()
        .find(|file| file.path == "tables.parquet")
        .unwrap();
    *current_file = old_file;
    let manifest_path =
        CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, &current.manifest_id);
    fixture
        .storage
        .put_raw(
            &manifest_path,
            serde_json::to_vec(&current).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(matches!(
        fixture.observe(drop).await,
        Err(Refusal::TableStillRegistered)
    ));
}

#[tokio::test]
async fn retirement_evidence_refuses_a_same_version_manifest_outside_the_witness_chain() {
    let fixture = Fixture::new().await;
    fixture.allocate().await;
    let drop = fixture.drop_table().await;
    let mut fork = Tier1Writer::new(fixture.storage.clone())
        .read_manifest()
        .await
        .unwrap()
        .catalog;
    fork.manifest_id = crate::next_manifest_id(&fork.manifest_id).unwrap();
    let manifest_path =
        CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, &fork.manifest_id);
    let pointer = DomainManifestPointer {
        manifest_id: fork.manifest_id.clone(),
        manifest_path: manifest_path.clone(),
        epoch: fork.epoch,
        parent_pointer_hash: None,
        updated_at: fork.updated_at,
    };
    fixture
        .storage
        .put_raw(
            &manifest_path,
            serde_json::to_vec(&fork).unwrap().into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    fixture
        .storage
        .put_raw(
            &CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog),
            serde_json::to_vec(&pointer).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();

    // The witness still validates against the original immutable publication.
    assert!(
        Tier1Writer::new(fixture.storage.clone())
            .selected_table_ddl(drop)
            .await
            .is_ok()
    );
    assert!(matches!(
        fixture.observe(drop).await,
        Err(RetirementEvidenceError::PriorSnapshot(_))
    ));
}

async fn hold(storage: &ScopedStorage, table_id: Uuid) -> String {
    let path = "_delta_log/00000000000000000000.json";
    let delta_path = format!("{}/{path}", DeltaPaths::legacy(table_id).table_root());
    let bytes = Bytes::from_static(b"log");
    let objects = vec![ManagedDeltaSnapshotObject {
        path: path.into(),
        byte_size: bytes.len() as u64,
        sha256: hex::encode(Sha256::digest(&bytes)),
    }];
    storage
        .put_raw(&delta_path, bytes, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    let mut identity = json!({
        "tenant": storage.tenant_id(), "workspace": storage.workspace_id(),
        "table_id": table_id, "format": "delta", "bundle_version": 1, "delta_version": 0,
        "byte_size": 3, "manifest_sha256": hex::encode(Sha256::digest(to_canonical_bytes(&objects).unwrap())),
    });
    let snapshot_id = hex::encode(Sha256::digest(to_canonical_bytes(&identity).unwrap()));
    identity
        .as_object_mut()
        .unwrap()
        .insert("snapshot_id".into(), json!(snapshot_id));
    managed_delta_snapshot::retain_verified_snapshot(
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
async fn retirement_evidence_observes_only_matching_active_holds_at_a_separate_revision() {
    let fixture = Fixture::new().await;
    let placement = fixture.allocate().await;
    let pin = hold(&fixture.storage, placement.table_id).await;
    hold(&fixture.storage, Uuid::now_v7()).await;
    let drop = fixture.drop_table().await;
    let recording = Arc::new(RecordingReads::new(fixture.backend.clone()));
    let storage = scoped(recording.clone());
    let root = managed_root(recording.clone());
    let collect = |at| collect_retirement_evidence(&fixture.bindings, &storage, &root, drop, at);
    let evidence = collect(Utc::now()).await.unwrap();
    let HoldObservations::AtRetentionRevision {
        revision, active, ..
    } = evidence.holds
    else {
        panic!("expected fenced observations: {:?}", evidence.holds);
    };
    let [observed] = active.as_slice() else {
        panic!("expected one hold");
    };
    assert_eq!(observed.pin_id, pin);
    let expired = collect(observed.retained_until).await.unwrap();
    assert_eq!(
        expired.holds,
        HoldObservations::AtRetentionRevision {
            revision,
            active: vec![],
            hold_set_generation: None
        }
    );
    assert!(
        expired
            .unresolved()
            .contains(&UnresolvedRetirementEvidence::AnalyticalReadersAndWriters)
    );

    *recording.hidden.lock().unwrap() = Some(retention_pin_latest_path(&pin).unwrap());
    assert_eq!(
        collect(Utc::now()).await.unwrap().holds,
        HoldObservations::Incomplete
    );
}

/// Records every allowed operation and fails the test on any write, delete, URL or analytical I/O.
struct RecordingReads {
    inner: Arc<MemoryBackend>,
    calls: Mutex<Vec<(&'static str, String)>>,
    hidden: Mutex<Option<String>>,
    pause: Option<Arc<(Notify, Notify)>>,
}

impl RecordingReads {
    fn new(inner: Arc<MemoryBackend>) -> Self {
        Self {
            inner,
            calls: Mutex::default(),
            hidden: Mutex::default(),
            pause: None,
        }
    }

    fn record(&self, operation: &'static str, path: &str) -> bool {
        assert!(
            !path.contains("/tables/") && !path.contains("/_delta_log/"),
            "analytical {operation} at {path}"
        );
        self.calls.lock().unwrap().push((operation, path.into()));
        self.hidden
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|suffix| path.ends_with(suffix))
    }
}

#[async_trait::async_trait]
impl StorageBackend for RecordingReads {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        if self.record("get", path) {
            return Err(arco_core::Error::NotFound(path.into()));
        }
        self.inner.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        if self.record("bounded", path) {
            return Err(arco_core::Error::NotFound(path.into()));
        }
        self.inner.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.record("range", path);
        if let Some(pause) = &self.pause
            && path.contains("/delta/placements/")
        {
            pause.0.notify_one();
            pause.1.notified().await;
        }
        self.inner.get_range(path, range).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        if self.record("head", path) {
            return Ok(None);
        }
        self.inner.head(path).await
    }

    async fn list(&self, path: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.record("list", path);
        self.inner.list(path).await
    }

    async fn list_page(
        &self,
        path: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.record("list_page", path);
        self.inner.list_page(path, cursor, limit).await
    }

    async fn put(
        &self,
        path: &str,
        _: Bytes,
        _: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        panic!("evidence attempted write to {path}");
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        panic!("evidence attempted delete of {path}");
    }

    async fn signed_url(&self, path: &str, _: std::time::Duration) -> arco_core::Result<String> {
        panic!("evidence attempted access vending for {path}");
    }
}

/// Holds of the new set, beside the pins. Without a clock every stored hold is live.
#[tokio::test]
async fn retirement_evidence_includes_the_holds_of_the_table() {
    use crate::managed_delta_holds::tests::workspace::{
        enrolled, root_vector, set_with, store_version,
    };
    let fixture = Fixture::new().await;
    let placement = fixture.allocate().await;
    let drop = fixture.drop_table().await;
    let storage = &fixture.storage;
    let holds = |evidence: RetirementEvidence| match evidence.holds {
        HoldObservations::AtRetentionRevision {
            active,
            hold_set_generation,
            ..
        } => (active, hold_set_generation),
        other => panic!("expected fenced observations: {other:?}"),
    };

    // Before enrollment there is no generation, and an empty set still reports its own.
    let pin = hold(storage, placement.table_id).await;
    let (active, generation) = holds(fixture.observe(drop).await.unwrap());
    assert_eq!((active.len(), generation), (1, None));
    enrolled(root_vector("01-genesis.json"))
        .install(storage)
        .await;
    let (active, generation) = holds(fixture.observe(drop).await.unwrap());
    assert_eq!((active.len(), generation), (1, Some(1)));

    let table = placement.table_id.as_u128();
    let own = store_version(storage, table, 1).await;
    let other = store_version(storage, 77, 1).await;
    enrolled(set_with(storage, &[&own, &other, &own]))
        .install(storage)
        .await;
    let (active, generation) = holds(fixture.observe(drop).await.unwrap());
    assert_eq!(generation, Some(2));
    let ids = active.iter().map(|hold| hold.pin_id.as_str());
    let ids = ids.collect::<Vec<_>>();
    assert_eq!(ids.len(), 3, "{ids:?}");
    assert!(ids.contains(&pin.as_str()));
    assert!(ids.is_sorted());
    let new = active
        .iter()
        .filter(|hold| hold.pin_id.starts_with("hold_"));
    let deadlines = new.map(|hold| hold.retained_until.timestamp_millis());
    assert_eq!(deadlines.collect::<Vec<_>>(), [1_800_003_660_000; 2]);
}

#[tokio::test]
async fn retirement_evidence_is_incomplete_in_every_block_state() {
    let fixture = Fixture::new().await;
    let placement = fixture.allocate().await;
    let drop = fixture.drop_table().await;
    hold(&fixture.storage, placement.table_id).await;
    for state in crate::managed_delta_holds::tests::workspace::block_states() {
        state.install(&fixture.storage).await;
        let evidence = fixture.observe(drop).await.unwrap();
        assert_eq!(
            evidence.holds,
            HoldObservations::Incomplete,
            "{}",
            state.name
        );
    }
}
