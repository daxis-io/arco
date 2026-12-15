//! Failure boundaries for selected-history restore.

#![allow(clippy::expect_used, clippy::indexing_slicing, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arco_core::{
    DistributedLock, ScopedStorage, WritePrecondition,
    storage::{MemoryBackend, ObjectMeta, StorageBackend, WriteResult},
};
use arco_flow::error::Result;
use arco_flow::orchestration::accepted_plan::AcceptedRunPlan;
use arco_flow::orchestration::compactor::{
    CompactionVisibility, DurabilityMode, LedgerRebuildManifest, MicroCompactor,
    OrchestrationManifest, PublicationOrigin,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, TaskDef, TriggerInfo,
};
use arco_flow::orchestration::ledger::LedgerWriter;
use arco_flow::orchestration::state::validate_selected_orchestration_publication;
use arco_flow::orchestration::worker_pull::{WorkerPull, WorkerPullConfig};
use arco_flow::orchestration_compaction_lock_path;
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::Utc;

const TENANT: &str = "restore-failure-tenant";
const WORKSPACE: &str = "restore-failure-workspace";
const POINTER_PATH: &str = "state/orchestration/manifest.pointer.json";

#[derive(Debug, Clone, Copy)]
enum Fault {
    LosePointerReply,
    RejectPointerCas,
    FailSecondEvent,
    /// Injects nothing; only records mutations for inventory assertions.
    Observe,
}

#[derive(Debug)]
struct FaultBackend {
    inner: MemoryBackend,
    fault: Fault,
    matching_puts: AtomicUsize,
    /// Every attempted `put` and `delete`, in order, including short-lived lock objects.
    mutations: std::sync::Mutex<Vec<String>>,
}

impl FaultBackend {
    fn new(fault: Fault) -> Self {
        Self {
            inner: MemoryBackend::new(),
            fault,
            matching_puts: AtomicUsize::new(0),
            mutations: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn record(&self, mutation: String) {
        self.mutations.lock().expect("mutation log").push(mutation);
    }

    fn mutations(&self) -> Vec<String> {
        self.mutations.lock().expect("mutation log").clone()
    }

    fn clear_mutations(&self) {
        self.mutations.lock().expect("mutation log").clear();
    }
}

#[async_trait]
impl StorageBackend for FaultBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }
    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }
    async fn put(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.record(format!("put {path}"));
        match self.fault {
            Fault::FailSecondEvent
                if path.contains("ledger/orchestration")
                    && self.matching_puts.fetch_add(1, Ordering::SeqCst) == 1 =>
            {
                Err(arco_core::Error::storage(
                    "injected second event PUT failure",
                ))
            }
            Fault::RejectPointerCas
                if path.ends_with(POINTER_PATH)
                    && serde_json::from_slice::<
                        arco_flow::orchestration::compactor::OrchestrationManifestPointer,
                    >(&data)
                    .is_ok()
                    && self.matching_puts.fetch_add(1, Ordering::SeqCst) == 0 =>
            {
                Ok(WriteResult::PreconditionFailed {
                    current_version: String::new(),
                })
            }
            Fault::LosePointerReply
                if path.ends_with(POINTER_PATH)
                    && serde_json::from_slice::<
                        arco_flow::orchestration::compactor::OrchestrationManifestPointer,
                    >(&data)
                    .is_ok()
                    && self.matching_puts.fetch_add(1, Ordering::SeqCst) == 0 =>
            {
                assert!(matches!(
                    self.inner.put(path, data, condition).await?,
                    WriteResult::Success { .. }
                ));
                Err(arco_core::Error::storage(
                    "injected lost reply after pointer CAS",
                ))
            }
            _ => self.inner.put(path, data, condition).await,
        }
    }
    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.record(format!("delete {path}"));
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

fn source_event() -> OrchestrationEvent {
    OrchestrationEvent::new_with_timestamp(
        TENANT,
        WORKSPACE,
        OrchestrationEventData::RunTriggered {
            run_id: "restore-failure-run".into(),
            plan_id: "restore-failure-plan".into(),
            trigger: TriggerInfo::Manual {
                user_id: "restore-test".into(),
            },
            root_assets: Vec::new(),
            run_key: None,
            labels: std::collections::HashMap::new(),
            code_version: None,
        },
        Utc::now(),
    )
}

async fn populated_source() -> Result<(MicroCompactor, ScopedStorage, Vec<u8>)> {
    populated_source_on(Arc::new(MemoryBackend::new())).await
}

async fn populated_source_on(
    backend: Arc<dyn StorageBackend>,
) -> Result<(MicroCompactor, ScopedStorage, Vec<u8>)> {
    let storage = ScopedStorage::new(backend, TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&storage).await?;
    let compactor = MicroCompactor::new(storage.clone());
    let event = source_event();
    let path = LedgerWriter::event_path(&event);
    storage
        .put_raw(
            &path,
            Bytes::from(serde_json::to_vec(&event).expect("event serializes")),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    compactor.compact_events(vec![path]).await?;
    let cut = compactor.export_selected_cut().await?;
    Ok((compactor, storage, cut))
}

fn empty_destination() -> Result<(MicroCompactor, ScopedStorage)> {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)?;
    Ok((MicroCompactor::new(storage.clone()), storage))
}

fn lost_reply_destination() -> Result<(MicroCompactor, ScopedStorage)> {
    let storage = ScopedStorage::new(
        Arc::new(FaultBackend::new(Fault::LosePointerReply)),
        TENANT,
        WORKSPACE,
    )?;
    Ok((MicroCompactor::new(storage.clone()), storage))
}

fn cas_loser_destination() -> Result<(MicroCompactor, ScopedStorage)> {
    let storage = ScopedStorage::new(
        Arc::new(FaultBackend::new(Fault::RejectPointerCas)),
        TENANT,
        WORKSPACE,
    )?;
    Ok((MicroCompactor::new(storage.clone()), storage))
}

async fn worker_pull_compactor() -> (MicroCompactor, ScopedStorage) {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)
        .expect("worker-pull scope is valid");
    MicroCompactor::provision_workspace(&storage).await.unwrap();
    let pull = WorkerPull::new(
        storage.clone(),
        WorkerPullConfig {
            permits: 1,
            callback_base_url: "http://127.0.0.1:8090".into(),
            claim_key: [42; 32].into(),
            control_token: "restore-test-control-token-0123456789".into(),
            sessions: BTreeMap::from([(
                "worker".into(),
                "restore-test-session-token-0123456789".into(),
            )]),
        },
    )
    .expect("worker-pull configuration is valid");
    let mut run_event = source_event();
    run_event.event_id = "01J00000000000000000000001".into();
    let mut plan_event = OrchestrationEvent::new_with_timestamp(
        TENANT,
        WORKSPACE,
        OrchestrationEventData::PlanCreated {
            run_id: "restore-failure-run".into(),
            plan_id: "restore-failure-plan".into(),
            tasks: vec![TaskDef {
                key: "task".into(),
                depends_on: Vec::new(),
                asset_key: None,
                partition_key: None,
                max_attempts: 1,
                heartbeat_timeout_sec: 30,
                requires_visible_output: false,
            }],
        },
        Utc::now(),
    );
    plan_event.event_id = "01J00000000000000000000002".into();
    let plan = AcceptedRunPlan {
        version: 1,
        manifest: None,
        native_delta: None,
        events: vec![run_event, plan_event],
        task_payloads: BTreeMap::from([("task".into(), serde_json::json!({}))]),
    };
    pull.accept_plan(&plan)
        .await
        .expect("worker-pull plan is accepted");
    (MicroCompactor::new(storage.clone()), storage)
}

async fn restore_fenced(
    destination: &MicroCompactor,
    storage: &ScopedStorage,
    cut: &[u8],
    expected_pointer_version: Option<&str>,
) -> Result<()> {
    let lock = DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );
    let guard = lock.acquire(Duration::from_secs(30), 1).await?;
    let result = destination
        .restore_selected_cut(
            cut,
            expected_pointer_version,
            guard.fencing_token().sequence(),
            orchestration_compaction_lock_path(),
        )
        .await;
    guard.release().await?;
    result.map(|_| ())
}

async fn publish_empty_boundary(compactor: &MicroCompactor, storage: &ScopedStorage) -> Result<()> {
    let lock = DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );
    let guard = lock.acquire(Duration::from_secs(30), 1).await?;
    let result = compactor
        .compact_events_fenced(
            Vec::new(),
            guard.fencing_token().sequence(),
            orchestration_compaction_lock_path(),
        )
        .await;
    guard.release().await?;
    result.map(|_| ())
}

fn head_manifest(cut: &serde_json::Value) -> (serde_json::Value, String) {
    let pointer = STANDARD
        .decode(cut["pointer"].as_str().expect("cut has pointer"))
        .expect("pointer is base64");
    let pointer: serde_json::Value = serde_json::from_slice(&pointer).expect("pointer is JSON");
    let path = pointer["manifest_path"]
        .as_str()
        .expect("pointer has manifest path")
        .to_string();
    let objects = cut["objects"].as_object().expect("cut has objects");
    let encoded = objects
        .get(&path)
        .and_then(serde_json::Value::as_str)
        .expect("cut contains head manifest");
    let manifest: serde_json::Value =
        serde_json::from_slice(&STANDARD.decode(encoded).expect("manifest is base64"))
            .expect("manifest is JSON");
    (manifest, path)
}

fn replace_head_manifest(cut: &mut serde_json::Value, manifest: &serde_json::Value, path: &str) {
    cut["objects"]
        .as_object_mut()
        .expect("cut has objects")
        .insert(
            path.into(),
            STANDARD
                .encode(serde_json::to_vec(manifest).expect("manifest serializes"))
                .into(),
        );
}

#[tokio::test]
async fn selected_publication_witness_refuses_a_missing_pointer() -> Result<()> {
    use arco_flow::error::{Error, MissingPointerReason};

    let (compactor, storage, _) = populated_source().await?;
    let manifest = compactor.load_current_manifest_only().await?;
    storage.delete(POINTER_PATH).await?;
    let error = validate_selected_orchestration_publication(
        &storage,
        &manifest.manifest_id,
        &manifest.revision_ulid,
        manifest.epoch,
        None,
        manifest
            .publication_witness
            .as_ref()
            .expect("selected witness"),
    )
    .await
    .expect_err("missing selected authority");
    assert!(matches!(error, Error::MissingManifestPointer {
        reason: MissingPointerReason::CanonicalSnapshots(keys)
    } if keys == [format!("state/orchestration/manifests/{}.json", manifest.manifest_id)]));
    Ok(())
}

#[tokio::test]
async fn restore_replays_selected_capability_barriers_across_readiness_changes() -> Result<()> {
    use arco_flow::orchestration::fold_capabilities::{
        DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1, LEASE_EXPIRY_V1,
    };

    let (source, source_storage) = empty_destination()?;
    MicroCompactor::provision_workspace(&source_storage).await?;
    let source = source.with_lease_expiry_fold_support(false);
    let event = source_event();
    let path = LedgerWriter::event_path(&event);
    LedgerWriter::new(source_storage).append(event).await?;
    source.compact_events(vec![path]).await?;
    let prefix = source.export_selected_cut().await?;

    let verified_output = BTreeSet::from([DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_owned()]);
    source.require_fold_capabilities(&verified_output).await?;
    let verified_barrier = source.export_selected_cut().await?;
    let lease = BTreeSet::from([LEASE_EXPIRY_V1.to_owned()]);
    let source = source.with_lease_expiry_fold_support(true);
    source.require_fold_capabilities(&lease).await?;
    let lease_barrier = source.export_selected_cut().await?;
    let both = &verified_output | &lease;
    let boundaries = [
        (&prefix, BTreeSet::new(), 1),
        (&verified_barrier, verified_output, 0),
        (&lease_barrier, both, 0),
    ];

    for ready in [true, false] {
        let (destination, storage) = empty_destination()?;
        let destination = destination.with_lease_expiry_fold_support(ready);
        for (cut, expected, event_count) in &boundaries {
            let previous = storage.head_raw(POINTER_PATH).await?;
            restore_fenced(
                &destination,
                &storage,
                cut,
                previous.as_ref().map(|meta| meta.version.as_str()),
            )
            .await?;
            let selected = destination
                .visible_manifest()
                .await?
                .expect("selected manifest");
            assert_eq!(&selected.fold_capabilities, expected);
            assert_eq!(
                selected
                    .publication_witness
                    .expect("witnessed boundary")
                    .events
                    .len(),
                *event_count
            );
        }
    }

    let mut unknown: serde_json::Value = serde_json::from_slice(&lease_barrier).expect("cut JSON");
    let (mut head, path) = head_manifest(&unknown);
    head["fold_capabilities"]
        .as_array_mut()
        .expect("recorded capabilities")
        .push("future.fold.v9".into());
    replace_head_manifest(&mut unknown, &head, &path);
    let unknown = serde_json::to_vec(&unknown).expect("cut serializes");
    for install_prefix in [false, true] {
        let (destination, storage) = empty_destination()?;
        if install_prefix {
            restore_fenced(&destination, &storage, &prefix, None).await?;
        }
        let before = scoped_object_versions(&storage).await?;
        let error = restore_fenced(
            &destination.with_partition_materialization_order_ready(true),
            &storage,
            &unknown,
            before.get(POINTER_PATH).map(String::as_str),
        )
        .await
        .expect_err("unimplemented recorded capability must reject the cut");
        assert!(
            error
                .to_string()
                .contains("unsupported fold capability 'future.fold.v9'"),
            "{error}"
        );
        assert_eq!(scoped_object_versions(&storage).await?, before);
    }
    Ok(())
}

async fn scoped_object_versions(storage: &ScopedStorage) -> Result<BTreeMap<String, String>> {
    Ok(storage
        .list_meta("")
        .await?
        .into_iter()
        .map(|object| (object.path.to_string(), object.version))
        .collect())
}

#[tokio::test]
async fn fenced_cut_restores_lost_pointer_with_surviving_reservation() -> Result<()> {
    let (compactor, storage, cut) = populated_source().await?;
    let selected = storage.get_raw(POINTER_PATH).await?;
    let reservation_path = "state/orchestration/bootstrap-reservation.v1";
    let reservation = storage
        .head_raw(reservation_path)
        .await?
        .expect("provisioned scope");
    storage.delete(POINTER_PATH).await?;
    assert!(matches!(
        compactor.compact_events(vec![]).await,
        Err(arco_flow::error::Error::MissingManifestPointer { .. })
    ));

    restore_fenced(&compactor, &storage, &cut, None).await?;
    assert_eq!(storage.get_raw(POINTER_PATH).await?, selected);
    assert_eq!(
        storage
            .head_raw(reservation_path)
            .await?
            .expect("retained reservation")
            .version,
        reservation.version
    );
    assert!(
        compactor
            .load_state()
            .await?
            .1
            .runs
            .contains_key("restore-failure-run")
    );
    Ok(())
}

/// Checks the restore's non-lock writes: six replay attempts by kind, with the pointer put last.
fn assert_replay_shape(replayed: &[String], pointer_put: &str) {
    assert_eq!(replayed.last().map(String::as_str), Some(pointer_put));
    let count_kind = |needle: &str| replayed.iter().filter(|m| m.contains(needle)).count();
    assert_eq!(count_kind("/bootstrap-reservation.v1"), 1);
    assert_eq!(count_kind("/ledger/orchestration/"), 1);
    assert_eq!(count_kind("/state/orchestration/l0/"), 2);
    assert_eq!(count_kind("/state/orchestration/manifests/"), 1);
    assert_eq!(replayed.len(), 6, "unexpected data writes: {replayed:?}");
}

#[tokio::test]
async fn lost_selected_pointer_refuses_claims_then_fenced_restore_preserves_authoritative_versions()
-> Result<()> {
    let backend = Arc::new(FaultBackend::new(Fault::Observe));
    let (compactor, storage, cut) = populated_source_on(backend.clone()).await?;
    let lock = orchestration_compaction_lock_path();
    // ScopedStorage prefixes logical keys; the backend records the physical key.
    let physical_pointer = format!("tenant={TENANT}/workspace={WORKSPACE}/{POINTER_PATH}");
    let pointer_delete = format!("delete {physical_pointer}");
    let deleted = std::slice::from_ref(&pointer_delete);

    // Pre-loss witness: the cold selected pointer names the head manifest, and the state loaded
    // through it contains the run that the sealed cut must reproduce.
    let selected = storage.get_raw(POINTER_PATH).await?;
    let pointer: serde_json::Value = serde_json::from_slice(&selected).expect("pointer is JSON");
    let (manifest, state) = compactor.load_state().await?;
    assert_eq!(
        pointer["manifest_path"].as_str(),
        Some(
            format!(
                "state/orchestration/manifests/{}.json",
                manifest.manifest_id
            )
            .as_str()
        )
    );
    assert!(state.runs.contains_key("restore-failure-run"));
    let before = scoped_object_versions(&storage).await?;
    assert!(before.contains_key(POINTER_PATH));
    backend.clear_mutations();

    // Data writes are every attempted mutation outside the compaction lock object. Lock writes are
    // the only other mutations allowed, and each must target the lock path exactly.
    let is_lock = |mutation: &str| {
        mutation
            .split_once(' ')
            .is_some_and(|(_, path)| path == lock)
    };
    let data_writes = |log: &[String]| -> Vec<String> {
        log.iter()
            .filter(|m| !is_lock(m.as_str()))
            .cloned()
            .collect()
    };

    // Loss: the only attempted data write is the selection delete. Inventory is asserted directly.
    storage.delete(POINTER_PATH).await?;
    let mut without_pointer = before.clone();
    without_pointer.remove(POINTER_PATH);
    assert_eq!(backend.mutations(), deleted);
    assert_eq!(scoped_object_versions(&storage).await?, without_pointer);

    // Unfenced bootstrap refuses from the selected-pointer load: no data writes and no lock writes.
    let bootstrap = compactor
        .compact_events(vec![])
        .await
        .expect_err("bootstrap must refuse a missing selected pointer");
    assert!(matches!(
        bootstrap,
        arco_flow::error::Error::MissingManifestPointer { .. }
    ));
    assert!(bootstrap.to_string().contains("bootstrap refused"));
    let log = backend.mutations();
    assert_eq!(data_writes(log.as_slice()), deleted);
    assert!(
        log.iter()
            .all(|m| *m == pointer_delete || is_lock(m.as_str()))
    );
    assert_eq!(scoped_object_versions(&storage).await?, without_pointer);

    // Fenced publication (`compact_events_fenced`, live mode; not a worker claim) takes the
    // compaction lock, refuses on the same selected-pointer load, and releases the lock. Only
    // lock writes may appear beside the earlier data write.
    let publication = publish_empty_boundary(&compactor, &storage)
        .await
        .expect_err("fenced publication must refuse a missing selected pointer");
    assert!(matches!(
        publication,
        arco_flow::error::Error::MissingManifestPointer { .. }
    ));
    assert!(publication.to_string().contains("bootstrap refused"));
    let log = backend.mutations();
    assert_eq!(data_writes(log.as_slice()), deleted);
    assert!(
        log.iter()
            .all(|m| *m == pointer_delete || is_lock(m.as_str()))
    );
    assert_eq!(scoped_object_versions(&storage).await?, without_pointer);

    // The sealed push cut restores under the fence. It replays the selected history before the
    // selection: attempted puts to the reservation, one ledger event, two L0 parquet files and the
    // head manifest, then the pointer. These are attempts; the version assertions below prove that
    // the existing objects are unchanged. Paths carry runtime ULIDs, so classify them by kind.
    backend.clear_mutations();
    restore_fenced(&compactor, &storage, &cut, None).await?;
    let restore_pointer_put = format!("put {physical_pointer}");
    let log = backend.mutations();
    assert_replay_shape(&data_writes(log.as_slice()), &restore_pointer_put);
    assert_eq!(storage.get_raw(POINTER_PATH).await?, selected);
    let after = scoped_object_versions(&storage).await?;
    assert!(
        after.keys().eq(before.keys()),
        "restore changed the inventory"
    );
    for (path, version) in &without_pointer {
        assert_eq!(
            after.get(path),
            Some(version),
            "authoritative object {path} changed version during restore"
        );
    }
    assert!(
        compactor
            .load_state()
            .await?
            .1
            .runs
            .contains_key("restore-failure-run")
    );
    Ok(())
}

#[tokio::test]
async fn restore_rejects_changed_destination_head_before_install() -> Result<()> {
    let (_source, _source_storage, cut) = populated_source().await?;
    let (destination, storage) = empty_destination()?;

    let error = restore_fenced(&destination, &storage, &cut, Some("obsolete-version"))
        .await
        .expect_err("an unexpected destination pointer version must reject the install");
    assert!(error.to_string().contains("destination"));
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn restore_rejects_corrupt_event_before_install() -> Result<()> {
    let (_source, _source_storage, cut) = populated_source().await?;
    let mut cut: serde_json::Value = serde_json::from_slice(&cut).expect("cut is JSON");
    let objects = cut["objects"].as_object_mut().expect("cut has objects");
    let event_path = objects
        .keys()
        .find(|path| path.contains("ledger/orchestration"))
        .cloned()
        .expect("cut contains witnessed event");
    objects.insert(
        event_path.clone(),
        STANDARD.encode(b"not an orchestration event").into(),
    );
    let (destination, storage) = empty_destination()?;

    let error = restore_fenced(
        &destination,
        &storage,
        &serde_json::to_vec(&cut).expect("cut serializes"),
        None,
    )
    .await
    .expect_err("corrupt event must reject the selected cut");
    assert!(error.to_string().contains(&event_path));
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn restore_rejects_wrong_scope_before_install() -> Result<()> {
    let (_source, _source_storage, cut) = populated_source().await?;
    let mut cut: serde_json::Value = serde_json::from_slice(&cut).expect("cut is JSON");
    cut["tenant_id"] = "other-tenant".into();
    let (destination, storage) = empty_destination()?;

    let error = restore_fenced(
        &destination,
        &storage,
        &serde_json::to_vec(&cut).expect("cut serializes"),
        None,
    )
    .await
    .expect_err("cut for another tenant must be rejected");
    assert!(error.to_string().contains("scope"));
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn restore_rejects_missing_selection_before_install() -> Result<()> {
    let (_source, _source_storage, cut) = populated_source().await?;
    let mut cut: serde_json::Value = serde_json::from_slice(&cut).expect("cut is JSON");
    cut["pointer"] = serde_json::Value::Null;
    let (destination, storage) = empty_destination()?;

    restore_fenced(
        &destination,
        &storage,
        &serde_json::to_vec(&cut).expect("cut serializes"),
        None,
    )
    .await
    .expect_err("a cut without selected authority must be rejected");
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn export_rejects_primary_selection_loss() -> Result<()> {
    let (source, storage, _cut) = populated_source().await?;
    storage.delete(POINTER_PATH).await?;

    source
        .export_selected_cut()
        .await
        .expect_err("export without the primary selection must fail closed");
    Ok(())
}

#[tokio::test]
async fn sealed_cut_restores_after_primary_selection_loss_but_not_without_authority() -> Result<()>
{
    let (source, source_storage, sealed_cut) = populated_source().await?;
    source_storage.delete(POINTER_PATH).await?;
    source
        .export_selected_cut()
        .await
        .expect_err("primary selection loss without the sealed cut must fail closed");

    let (destination, destination_storage) = empty_destination()?;
    restore_fenced(&destination, &destination_storage, &sealed_cut, None).await?;
    let (_manifest, state) = destination.load_state().await?;
    assert!(state.runs.contains_key("restore-failure-run"));
    Ok(())
}

#[tokio::test]
async fn push_recovery_refuses_worker_pull_authority() -> Result<()> {
    let (worker_pull, _storage) = worker_pull_compactor().await;
    let error = worker_pull
        .export_selected_cut()
        .await
        .expect_err("push restore must refuse worker-pull authority");
    assert!(error.to_string().contains("worker pull owns"));
    Ok(())
}

#[tokio::test]
async fn restore_rejects_pull_authority_even_for_an_empty_destination() -> Result<()> {
    let (_source, _source_storage, cut) = populated_source().await?;
    let (_worker_pull, pull_storage) = worker_pull_compactor().await;
    let mut substituted: serde_json::Value = serde_json::from_slice(&cut).expect("cut is JSON");
    let pointer = pull_storage.get_raw(POINTER_PATH).await?;
    let pointer_json: serde_json::Value =
        serde_json::from_slice(&pointer).expect("pointer is JSON");
    let manifest_path = pointer_json["manifest_path"]
        .as_str()
        .expect("pointer has manifest path");
    let manifest = pull_storage.get_raw(manifest_path).await?;
    substituted["pointer"] = STANDARD.encode(pointer).into();
    substituted["objects"]
        .as_object_mut()
        .expect("cut has objects")
        .insert(manifest_path.into(), STANDARD.encode(manifest).into());
    let (destination, storage) = empty_destination()?;
    let error = restore_fenced(
        &destination,
        &storage,
        &serde_json::to_vec(&substituted).expect("cut serializes"),
        None,
    )
    .await
    .expect_err("push restore must refuse a substituted pull authority");
    assert!(error.to_string().contains("worker pull owns"));
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn restore_same_fence_retry_succeeds_after_lost_pointer_reply() -> Result<()> {
    let (_source, _source_storage, cut) = populated_source().await?;
    let (destination, storage) = lost_reply_destination()?;
    let lock = DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );
    let guard = lock.acquire(Duration::from_secs(30), 1).await?;
    let fence = guard.fencing_token().sequence();

    destination
        .restore_selected_cut(&cut, None, fence, orchestration_compaction_lock_path())
        .await
        .expect_err("injected pointer reply loss must reach the caller");
    assert!(storage.head_raw(POINTER_PATH).await?.is_some());

    let retry = destination
        .restore_selected_cut(&cut, None, fence, orchestration_compaction_lock_path())
        .await;
    guard.release().await?;
    retry?;
    let (_manifest, state) = destination.load_state().await?;
    assert!(state.runs.contains_key("restore-failure-run"));
    Ok(())
}

#[tokio::test]
async fn export_refuses_salvage_ancestors_from_both_entry_points() -> Result<()> {
    for fenced in [false, true] {
        let (source, storage) = empty_destination()?;
        MicroCompactor::provision_workspace(&storage).await?;
        let event = source_event();
        let salvage = LedgerRebuildManifest {
            event_paths: vec![LedgerWriter::event_path(&event)],
        };
        LedgerWriter::new(storage.clone()).append(event).await?;
        if fenced {
            let path = orchestration_compaction_lock_path();
            let guard = DistributedLock::new(storage.backend().clone(), path)
                .acquire(Duration::from_secs(30), 1)
                .await?;
            source
                .salvage_from_ledger_manifest_fenced(
                    salvage,
                    guard.fencing_token().sequence(),
                    path,
                )
                .await?;
            guard.release().await?;
        } else {
            source.salvage_from_ledger_manifest(salvage).await?;
        }
        let (salvaged, _) = source.load_state().await?;
        assert_eq!(
            salvaged.replay.as_ref().unwrap().origin,
            Some(PublicationOrigin::LedgerSalvage)
        );
        publish_empty_boundary(&source, &storage).await?;
        let (successor, _) = source.load_state().await?;
        assert_eq!(
            successor.replay.as_ref().unwrap().origin,
            Some(PublicationOrigin::Live)
        );
        let error = source
            .export_selected_cut()
            .await
            .expect_err("a live successor cannot certify salvaged ancestry");
        assert!(
            error.to_string().contains("legacy salvage publication"),
            "{error}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn persisted_cas_loser_has_no_selected_cut_to_restore() -> Result<()> {
    let (source, storage) = cas_loser_destination()?;
    MicroCompactor::provision_workspace(&storage).await?;
    let source = source.with_durability_mode(DurabilityMode::Persisted);
    let event = source_event();
    let path = LedgerWriter::event_path(&event);
    LedgerWriter::new(storage.clone()).append(event).await?;
    let result = source.compact_events(vec![path]).await?;
    assert_eq!(
        result.visibility_status,
        CompactionVisibility::PersistedNotVisible
    );
    assert!(source.visible_manifest().await?.is_none());
    source
        .export_selected_cut()
        .await
        .expect_err("unselected snapshot cannot be exported");
    Ok(())
}

#[tokio::test]
async fn restore_cas_loser_leaves_destination_unpublished() -> Result<()> {
    let (_source, _source_storage, cut) = populated_source().await?;
    let (destination, storage) = cas_loser_destination()?;

    restore_fenced(&destination, &storage, &cut, None)
        .await
        .expect_err("a restore CAS loser must not report success");
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn crash_after_all_event_puts_and_snapshot_before_cas_stays_unselected() -> Result<()> {
    let storage = ScopedStorage::new(
        Arc::new(FaultBackend::new(Fault::RejectPointerCas)),
        TENANT,
        WORKSPACE,
    )?;
    MicroCompactor::provision_workspace(&storage).await?;
    let compactor = MicroCompactor::new(storage.clone());
    let event = source_event();
    let path = LedgerWriter::event_path(&event);
    storage
        .put_raw(
            &path,
            Bytes::from(serde_json::to_vec(&event).expect("event serializes")),
            WritePrecondition::DoesNotExist,
        )
        .await?;

    compactor
        .compact_events(vec![path])
        .await
        .expect_err("injected CAS loss must fail after the immutable snapshot write");
    assert!(compactor.visible_manifest().await?.is_none());
    assert!(
        storage
            .head_raw("state/orchestration/manifests/00000000000000000001.json")
            .await?
            .is_some(),
        "the immutable snapshot exists but remains unselected"
    );
    Ok(())
}

#[tokio::test]
async fn empty_repair_skips_occupied_id_and_restores_only_linked_ancestors() -> Result<()> {
    let (source, storage, _) = populated_source().await?;
    let abandoned = "state/orchestration/manifests/00000000000000000002.json";
    storage
        .put_raw(
            abandoned,
            Bytes::from_static(b"abandoned proposal"),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    publish_empty_boundary(&source, &storage).await?;
    let sealed = source.export_selected_cut().await?;
    let (dest, target) = empty_destination()?;
    restore_fenced(&dest, &target, &sealed, None).await?;
    let (m, state) = dest.load_state().await?;
    assert_eq!(m.manifest_id, "00000000000000000003");
    assert_eq!(
        m.previous_manifest_path.as_deref(),
        Some("state/orchestration/manifests/00000000000000000001.json")
    );
    assert!(state.runs.contains_key("restore-failure-run"));
    assert!(target.head_raw(abandoned).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn selected_source_survives_lost_publication_reply() -> Result<()> {
    let (source, storage) = lost_reply_destination()?;
    MicroCompactor::provision_workspace(&storage).await?;
    let ledger = LedgerWriter::new(storage.clone());
    let event = source_event();
    let path = LedgerWriter::event_path(&event);
    ledger.append(event).await?;
    source
        .compact_events(vec![path])
        .await
        .expect_err("publication reply lost");
    let sealed = source.export_selected_cut().await?;
    let (dest, target) = empty_destination()?;
    restore_fenced(&dest, &target, &sealed, None).await?;
    assert!(
        dest.load_state()
            .await?
            .1
            .runs
            .contains_key("restore-failure-run")
    );
    Ok(())
}

#[tokio::test]
async fn failure_after_first_of_two_event_puts_creates_no_selected_history() -> Result<()> {
    let storage = ScopedStorage::new(
        Arc::new(FaultBackend::new(Fault::FailSecondEvent)),
        TENANT,
        WORKSPACE,
    )?;
    let first = source_event();
    let mut second = source_event();
    second.event_id = "01J00000000000000000000005".into();
    let OrchestrationEventData::RunTriggered {
        run_id, plan_id, ..
    } = &mut second.data
    else {
        unreachable!("source event is a run trigger");
    };
    *run_id = "failed-second-put-run".into();
    *plan_id = "failed-second-put-plan".into();
    second.idempotency_key = second.data.idempotency_key();
    let first_path = LedgerWriter::event_path(&first);
    let second_path = LedgerWriter::event_path(&second);
    storage
        .put_raw(
            &first_path,
            Bytes::from(serde_json::to_vec(&first).expect("event serializes")),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    storage
        .put_raw(
            &second_path,
            Bytes::from(serde_json::to_vec(&second).expect("event serializes")),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect_err("second event PUT must fail");
    assert!(storage.head_raw(&first_path).await?.is_some());
    assert!(storage.head_raw(&second_path).await?.is_none());
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());
    let source = MicroCompactor::new(storage.clone());
    MicroCompactor::provision_workspace(&storage).await?;
    publish_empty_boundary(&source, &storage).await?;
    let (destination, target) = empty_destination()?;
    restore_fenced(
        &destination,
        &target,
        &source.export_selected_cut().await?,
        None,
    )
    .await?;
    assert!(target.head_raw(&first_path).await?.is_none());
    assert!(destination.load_state().await?.1.runs.is_empty());
    Ok(())
}

#[tokio::test]
async fn crash_after_both_event_puts_before_compaction_keeps_them_out_of_empty_repair() -> Result<()>
{
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&storage).await?;
    let compactor = MicroCompactor::new(storage.clone());
    let first = source_event();
    let mut second = source_event();
    second.event_id = "01J00000000000000000000006".into();
    let OrchestrationEventData::RunTriggered {
        run_id, plan_id, ..
    } = &mut second.data
    else {
        unreachable!("source event is a run trigger");
    };
    *run_id = "uncompacted-second-run".into();
    *plan_id = "uncompacted-second-plan".into();
    second.idempotency_key = second.data.idempotency_key();
    for event in [&first, &second] {
        storage
            .put_raw(
                &LedgerWriter::event_path(event),
                Bytes::from(serde_json::to_vec(event).expect("event serializes")),
                WritePrecondition::DoesNotExist,
            )
            .await?;
    }
    assert!(compactor.visible_manifest().await?.is_none());
    publish_empty_boundary(&compactor, &storage).await?;
    let sealed_cut = compactor.export_selected_cut().await?;
    let (destination, destination_storage) = empty_destination()?;
    restore_fenced(&destination, &destination_storage, &sealed_cut, None).await?;
    let (_manifest, state) = destination.load_state().await?;
    assert!(!state.runs.contains_key("restore-failure-run"));
    assert!(!state.runs.contains_key("uncompacted-second-run"));
    Ok(())
}

#[tokio::test]
async fn restore_ignores_partial_append_before_later_empty_repair() -> Result<()> {
    let (source, source_storage, _cut) = populated_source().await?;
    let mut unselected = source_event();
    unselected.event_id = "01J00000000000000000000003".into();
    let OrchestrationEventData::RunTriggered {
        run_id, plan_id, ..
    } = &mut unselected.data
    else {
        unreachable!("source event is a run trigger");
    };
    *run_id = "unselected-partial-run".into();
    *plan_id = "unselected-partial-plan".into();
    unselected.idempotency_key = unselected.data.idempotency_key();
    let path = LedgerWriter::event_path(&unselected);
    source_storage
        .put_raw(
            &path,
            Bytes::from(serde_json::to_vec(&unselected).expect("event serializes")),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    publish_empty_boundary(&source, &source_storage).await?;
    let cut = source.export_selected_cut().await?;

    let (destination, storage) = empty_destination()?;
    restore_fenced(&destination, &storage, &cut, None).await?;
    let (_manifest, state) = destination.load_state().await?;
    assert!(state.runs.contains_key("restore-failure-run"));
    assert!(!state.runs.contains_key("unselected-partial-run"));
    Ok(())
}

#[tokio::test]
async fn restore_rejects_missing_witness_and_unknown_policy_before_install() -> Result<()> {
    let (_source, _source_storage, cut) = populated_source().await?;
    let mut missing_witness: serde_json::Value = serde_json::from_slice(&cut).expect("cut is JSON");
    let (mut manifest, path) = head_manifest(&missing_witness);
    manifest
        .as_object_mut()
        .expect("manifest is object")
        .remove("publication_witness");
    replace_head_manifest(&mut missing_witness, &manifest, &path);
    let (destination, storage) = empty_destination()?;
    let error = restore_fenced(
        &destination,
        &storage,
        &serde_json::to_vec(&missing_witness).expect("cut serializes"),
        None,
    )
    .await
    .expect_err("missing witness must reject the cut");
    assert!(
        error.to_string().contains("missing publication witness"),
        "{error}"
    );
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());

    let mut unknown_origin: serde_json::Value = serde_json::from_slice(&cut).unwrap();
    let (mut manifest, path) = head_manifest(&unknown_origin);
    manifest["replay"].as_object_mut().unwrap().remove("origin");
    replace_head_manifest(&mut unknown_origin, &manifest, &path);
    let error = restore_fenced(
        &destination,
        &storage,
        &serde_json::to_vec(&unknown_origin).unwrap(),
        None,
    )
    .await
    .expect_err("unmarked live and salvaged inputs cannot be distinguished");
    assert!(
        error.to_string().contains("publication origin is unknown"),
        "{error}"
    );
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());

    let mut unknown_policy: serde_json::Value = serde_json::from_slice(&cut).expect("cut is JSON");
    let (mut manifest, path) = head_manifest(&unknown_policy);
    manifest["replay"]["fold_version"] = 99.into();
    replace_head_manifest(&mut unknown_policy, &manifest, &path);
    let error = restore_fenced(
        &destination,
        &storage,
        &serde_json::to_vec(&unknown_policy).expect("cut serializes"),
        None,
    )
    .await
    .expect_err("unknown replay policy must reject the cut");
    assert!(
        error.to_string().contains("unsupported replay policy"),
        "{error}"
    );
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn restore_rejects_missing_event_broken_parent_and_occupied_snapshot() -> Result<()> {
    let (source, source_storage, _) = populated_source().await?;
    publish_empty_boundary(&source, &source_storage).await?;
    let cut = source.export_selected_cut().await?;
    let mut missing_event: serde_json::Value = serde_json::from_slice(&cut).expect("cut is JSON");
    let event_path = missing_event["objects"]
        .as_object()
        .expect("cut has objects")
        .keys()
        .find(|path| path.contains("ledger/orchestration"))
        .cloned()
        .expect("cut contains event");
    missing_event["objects"]
        .as_object_mut()
        .expect("cut has objects")
        .remove(&event_path);
    let (destination, storage) = empty_destination()?;
    restore_fenced(
        &destination,
        &storage,
        &serde_json::to_vec(&missing_event).expect("cut serializes"),
        None,
    )
    .await
    .expect_err("missing selected event must reject the cut");
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());

    let mut broken_parent: serde_json::Value = serde_json::from_slice(&cut).expect("cut is JSON");
    let (mut manifest, path) = head_manifest(&broken_parent);
    assert_eq!(manifest["replay"]["from_genesis"], false);
    let missing_parent = "state/orchestration/manifests/00000000000000000000.json";
    assert!(broken_parent["objects"].get(missing_parent).is_none());
    manifest["previous_manifest_path"] = missing_parent.into();
    replace_head_manifest(&mut broken_parent, &manifest, &path);
    let error = restore_fenced(
        &destination,
        &storage,
        &serde_json::to_vec(&broken_parent).expect("cut serializes"),
        None,
    )
    .await
    .expect_err("broken selected parent must reject the cut");
    assert!(error.to_string().contains(missing_parent), "{error}");
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());

    let (_manifest, path) = head_manifest(&serde_json::from_slice(&cut).expect("cut is JSON"));
    let (occupied_destination, occupied_storage) = empty_destination()?;
    occupied_storage
        .put_raw(
            &path,
            Bytes::from_static(b"different immutable snapshot"),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    restore_fenced(&occupied_destination, &occupied_storage, &cut, None)
        .await
        .expect_err("occupied snapshot path with different bytes must reject install");
    assert!(occupied_storage.head_raw(POINTER_PATH).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn restore_accepts_an_ancestor_prefix_and_refuses_a_sibling_cursor() -> Result<()> {
    let (source, source_storage, first_cut) = populated_source().await?;
    let mut second = source_event();
    second.event_id = "01J00000000000000000000004".into();
    let OrchestrationEventData::RunTriggered {
        run_id, plan_id, ..
    } = &mut second.data
    else {
        unreachable!("source event is a run trigger");
    };
    *run_id = "incremental-run".into();
    *plan_id = "incremental-plan".into();
    second.idempotency_key = second.data.idempotency_key();
    let path = LedgerWriter::event_path(&second);
    source_storage
        .put_raw(
            &path,
            Bytes::from(serde_json::to_vec(&second).expect("event serializes")),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    source.compact_events(vec![path]).await?;
    let second_cut = source.export_selected_cut().await?;

    let (destination, storage) = empty_destination()?;
    restore_fenced(&destination, &storage, &first_cut, None).await?;
    let expected = storage
        .head_raw(POINTER_PATH)
        .await?
        .expect("first cut installed")
        .version;
    let result = {
        let lock = DistributedLock::new(
            storage.backend().clone(),
            orchestration_compaction_lock_path(),
        );
        let guard = lock.acquire(Duration::from_secs(30), 1).await?;
        let result = destination
            .restore_selected_cut(
                &second_cut,
                Some(&expected),
                guard.fencing_token().sequence(),
                orchestration_compaction_lock_path(),
            )
            .await;
        guard.release().await?;
        result?
    };
    assert_eq!(result.events_processed, 1, "only the suffix is replayed");
    let (_manifest, state) = destination.load_state().await?;
    assert!(state.runs.contains_key("restore-failure-run"));
    assert!(state.runs.contains_key("incremental-run"));
    let (prefix_json, _) = head_manifest(&serde_json::from_slice(&first_cut).expect("cut is JSON"));
    let prefix: OrchestrationManifest =
        serde_json::from_value(prefix_json).expect("cut head is a manifest");
    validate_selected_orchestration_publication(
        &storage,
        &prefix.manifest_id,
        &prefix.revision_ulid,
        prefix.epoch,
        prefix.l0_deltas.last().map(|delta| delta.delta_id.as_str()),
        prefix
            .publication_witness
            .as_ref()
            .expect("prefix carries witness"),
    )
    .await?;

    let (sibling, sibling_storage) = empty_destination()?;
    MicroCompactor::provision_workspace(&sibling_storage).await?;
    let sibling_event = source_event();
    let sibling_path = LedgerWriter::event_path(&sibling_event);
    sibling_storage
        .put_raw(
            &sibling_path,
            Bytes::from(serde_json::to_vec(&sibling_event).expect("event serializes")),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    sibling.compact_events(vec![sibling_path]).await?;
    let sibling_version = sibling_storage
        .head_raw(POINTER_PATH)
        .await?
        .expect("sibling head exists")
        .version;
    let error = restore_fenced(
        &sibling,
        &sibling_storage,
        &second_cut,
        Some(&sibling_version),
    )
    .await
    .expect_err("sibling destination cursor must not be replayed over");
    assert!(
        error.to_string().contains("destination prefix diverges"),
        "{error}"
    );
    Ok(())
}

#[tokio::test]
async fn restore_requires_a_fence_at_least_as_high_as_the_selected_epoch() -> Result<()> {
    let (source, source_storage, _) = populated_source().await?;
    publish_empty_boundary(&source, &source_storage).await?;
    publish_empty_boundary(&source, &source_storage).await?;
    let (head, _) = source.load_state().await?;
    assert_eq!(head.epoch, 2);
    let cut = source.export_selected_cut().await?;
    let (destination, storage) = empty_destination()?;
    let err = restore_fenced(&destination, &storage, &cut, None)
        .await
        .expect_err("a current lock can still be behind the source");
    assert!(
        err.to_string()
            .contains("destination fence 1 is behind selected epoch 2"),
        "{err}"
    );
    assert!(storage.list_meta("state/orchestration/").await?.is_empty());
    assert!(storage.list_meta("ledger/orchestration/").await?.is_empty());

    // Acquisition two equals the cut epoch. Acquisition three must publish its successor.
    restore_fenced(&destination, &storage, &cut, None).await?;
    assert_eq!(
        storage.get_raw(POINTER_PATH).await?,
        source_storage.get_raw(POINTER_PATH).await?
    );
    publish_empty_boundary(&destination, &storage).await?;
    let (child, _) = destination.load_state().await?;
    assert_eq!(child.epoch, 3);
    assert!(child.validate_succession(&head).is_ok());
    assert_eq!(
        child.previous_manifest_path,
        Some(format!(
            "state/orchestration/manifests/{}.json",
            head.manifest_id
        ))
    );
    destination.export_selected_cut().await?;
    Ok(())
}

#[tokio::test]
async fn semantic_replay_and_sealed_digest_have_independent_rejection_paths() -> Result<()> {
    let (_, _, bytes) = populated_source().await?;
    let cut: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let (mut head, path) = head_manifest(&cut);
    let id = head["manifest_id"].as_str().unwrap().to_owned();
    assert_eq!(head["replay"]["visible_durability"], true);
    assert!(head["watermarks"]["last_visible_event_id"].is_string());
    head["replay"]["visible_durability"] = false.into();
    let mut divergent = cut.clone();
    replace_head_manifest(&mut divergent, &head, &path);
    let mut bad_digest = cut;
    bad_digest["projection_sha256"] = format!("sha256:{}", "0".repeat(64)).into();
    let (destination, storage) = empty_destination()?;
    for (cut, expected) in [
        (divergent, format!("replay diverged at manifest {id}")),
        (bad_digest, "sealed projection digest mismatch".into()),
    ] {
        let error = restore_fenced(
            &destination,
            &storage,
            &serde_json::to_vec(&cut).unwrap(),
            None,
        )
        .await
        .expect_err("altered cut must be rejected before publication");
        assert!(error.to_string().contains(&expected), "{error}");
        assert!(storage.head_raw(POINTER_PATH).await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn restore_rejects_stale_fence_before_writing_destination() -> Result<()> {
    let (_source, _source_storage, cut) = populated_source().await?;
    let (destination, storage) = empty_destination()?;
    let lock = DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );
    let guard = lock.acquire(Duration::from_secs(30), 1).await?;
    let stale = guard.fencing_token().sequence().saturating_sub(1);
    let result = destination
        .restore_selected_cut(&cut, None, stale, orchestration_compaction_lock_path())
        .await;
    guard.release().await?;
    result.expect_err("stale fence must reject restore");
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());
    Ok(())
}
