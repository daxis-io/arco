//! What a component in protected mode does with protected and other workspaces,
//! and what an ordinary component does with a protected one.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arco_core::lock::{DEFAULT_LOCK_TTL, DistributedLock, LockGuard};
use arco_core::{FlowPaths, MemoryBackend, StorageBackend, VisibilityStatus};
use bytes::Bytes;
use serde_json::json;
use sha2::{Digest, Sha256};

use super::fixtures::{
    RESERVATION_PATH, activate, overwrite, protected_component, reservation, stored_ids,
};
use super::*;
use crate::orchestration::LedgerWriter;
use crate::orchestration::compactor::manifest::{
    LedgerRebuildManifest, MANIFEST_SCHEMA_VERSION_WORKER_PULL, manifest_supports,
};
use crate::orchestration::compactor::service::DeltaTombstoneMode;
use crate::orchestration::compactor::{CompactionResult, MicroCompactor};
use crate::orchestration::events::{OrchestrationEvent, OrchestrationEventData, TriggerInfo};
use crate::orchestration::flow_service::test_support::ListDeniedBackend;
use crate::orchestration::flow_service::{
    admit_workspace, append_events_and_compact, append_events_at_epoch,
    establish_fold_capability_barrier, fence_earlier_publishers, publish_lease_expiry_marker,
    publish_unless_hiding,
};
use crate::orchestration::fold_capabilities::test_admission::admit_completion_record;
use crate::orchestration::state::{
    CancelRunDisposition, CancelRunRequest, OrchestrationStateService, StateServiceError,
};
use crate::paths::{orchestration_compaction_lock_path, orchestration_manifest_pointer_path};

fn memory() -> ScopedStorage {
    ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap()
}

fn triggered(run_id: &str) -> OrchestrationEvent {
    triggered_in("workspace", run_id)
}

fn triggered_in(workspace: &str, run_id: &str) -> OrchestrationEvent {
    OrchestrationEvent::new(
        "tenant",
        workspace,
        OrchestrationEventData::RunTriggered {
            run_id: run_id.into(),
            plan_id: format!("plan_{run_id}"),
            trigger: TriggerInfo::Manual {
                user_id: "tester".into(),
            },
            root_assets: Vec::new(),
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
        },
    )
}

fn lock(storage: &ScopedStorage) -> DistributedLock<dyn StorageBackend> {
    DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    )
}

async fn hold(storage: &ScopedStorage) -> LockGuard<dyn StorageBackend> {
    lock(storage).acquire(DEFAULT_LOCK_TTL, 1).await.unwrap()
}

async fn pointer_bytes(storage: &ScopedStorage) -> Bytes {
    storage
        .get_raw(orchestration_manifest_pointer_path())
        .await
        .unwrap()
}

async fn ledger_len(storage: &ScopedStorage) -> usize {
    let prefix = FlowPaths::ORCHESTRATION_LEDGER_PREFIX;
    storage.list(prefix).await.unwrap().len()
}

/// Every object of the bucket, with its version.
async fn inventory(storage: &ScopedStorage) -> BTreeMap<String, String> {
    let objects = storage.backend().list("").await.unwrap();
    objects
        .into_iter()
        .map(|object| (object.path, object.version))
        .collect()
}

/// Compacts nothing under a fresh lock, with exactly these capabilities named.
async fn compact_naming(
    storage: &ScopedStorage,
    compactor: &MicroCompactor,
    named: &[&str],
) -> Result<CompactionResult> {
    let named = named.iter().map(|name| (*name).to_owned()).collect();
    let guard = hold(storage).await;
    let result = compactor
        .compact_events_fenced_requiring(
            Vec::new(),
            &named,
            guard.fencing_token().sequence(),
            orchestration_compaction_lock_path(),
        )
        .await;
    guard.release().await.unwrap();
    result
}

/// What a refusal tells the operator to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Advice {
    /// The workspace was never protected.
    Recreate,
    /// It is protected and something is wrong, and recovery may be possible.
    CheckRecovery,
}

fn refusal<T>(result: Result<T>) -> (Advice, String) {
    let Err(error) = result else {
        panic!("the workspace was admitted");
    };
    let (advice, start) = match &error {
        Error::WorkspaceRequiresRecreation { .. } => {
            (Advice::Recreate, WORKSPACE_REQUIRES_RECREATION)
        }
        Error::ProtectedWorkspaceDamaged { .. } => (Advice::CheckRecovery, PROTECTED_STATE_DAMAGED),
        other => panic!("another refusal: {other:?}"),
    };
    assert!(error.refuses_legacy_pointer_effects());
    let message = error.workspace_refusal_message().unwrap();
    assert!(message.starts_with(start), "{message}");
    assert_eq!(
        message.contains("recreation"),
        advice == Advice::Recreate,
        "{message}"
    );
    (advice, message)
}

/// Changes the manifest that the stored protected pointer selects.
async fn edit_selected_manifest(storage: &ScopedStorage, edit: impl FnOnce(&mut Value)) {
    let pointer = ProtectedPointer::decode(&pointer_bytes(storage).await).unwrap();
    let path = pointer.pointer.manifest_path;
    let mut stored = serde_json::from_slice(&storage.get_raw(&path).await.unwrap()).unwrap();
    edit(&mut stored);
    overwrite(storage, &path, serde_json::to_vec(&stored).unwrap()).await;
}

/// Puts another value of a field that the selected manifest has in front of it.
/// A lenient parser keeps the last one and accepts the manifest as it was.
async fn contradict_manifest(storage: &ScopedStorage, field: &str, other: &Value) {
    let pointer = ProtectedPointer::decode(&pointer_bytes(storage).await).unwrap();
    let path = pointer.pointer.manifest_path;
    let stored = storage.get_raw(&path).await.unwrap();
    let lenient: Value = serde_json::from_slice(&stored).unwrap();
    assert_ne!(lenient.get(field).expect("a stored field"), other);
    let fields = std::str::from_utf8(&stored).unwrap().trim_start();
    let fields = fields.strip_prefix('{').unwrap();
    let twice = format!(r#"{{"{field}":{other},{fields}"#);
    assert_eq!(serde_json::from_str::<Value>(&twice).unwrap(), lenient);
    overwrite(storage, &path, twice).await;
}

#[tokio::test]
async fn every_publication_keeps_the_ids_and_both_capabilities() {
    let _admission = admit_completion_record();
    let storage = memory();
    let ids = activate(&storage).await;
    let (compactor, ledger) = protected_component(&storage);
    let mut merged = false;
    for run in 0..50 {
        let before = pointer_bytes(&storage).await;
        append_events_and_compact(&ledger, None, vec![triggered(&format!("run_{run:02}"))])
            .await
            .unwrap();

        let stored = ProtectedPointer::decode(&pointer_bytes(&storage).await).unwrap();
        assert_eq!(stored.ids(), ids);
        // The first publication has no selected predecessor.
        let parent = (run > 0).then(|| format!("sha256:{:x}", Sha256::digest(&before)));
        assert_eq!(stored.pointer.parent_pointer_hash, parent);
        let manifest = compactor.load_current_manifest_only().await.unwrap();
        assert_eq!(manifest.protected_origin_id, Some(ids.origin_id));
        for capability in protected_capabilities() {
            assert!(manifest_supports(&manifest, &capability), "{capability}");
        }
        merged |= manifest.base_snapshot.snapshot_id.is_some();
    }
    assert!(merged, "no publication merged the deltas");
    let (_, state) = compactor.load_state_for_legacy_effects().await.unwrap();
    assert_eq!(state.runs.len(), 50);
}

/// Each of these stands for a workspace that was not protected from its start,
/// or whose stored forms do not agree.
#[derive(Debug, Clone, Copy)]
enum Broken {
    OrdinaryPending,
    /// It ran without protection and then recorded both capabilities.
    OrdinarySelected,
    OrdinaryPointerPutBack,
    ReservationMissing,
    ReservationOrdinary,
    ReservationOfAnotherOrigin,
    ReservationOfAnotherWorkspace,
    PendingWithLegacyManifest,
    ManifestWithoutOrigin,
    ManifestOfAnotherOrigin,
    ManifestWithoutCapability,
    ManifestOfAnotherId,
    /// The last of two origins is the right one, which a lenient parser keeps.
    ManifestWithTwoOrigins,
    /// The same for what admission decides on: the last one is the right one.
    ManifestWithTwoCapabilityLists,
    ManifestWithTwoSchemas,
    ManifestWithTwoBaseSchemas,
    PointerDamaged,
    PointerOfUnknownVersion,
}

impl Broken {
    const ALL: [(Self, Advice, &'static str); 18] = [
        (
            Self::OrdinaryPending,
            Advice::Recreate,
            "its pointer is an ordinary one",
        ),
        (
            Self::OrdinarySelected,
            Advice::Recreate,
            "its pointer is an ordinary one",
        ),
        (
            Self::OrdinaryPointerPutBack,
            Advice::CheckRecovery,
            "its pointer is an ordinary one, but its reservation is not",
        ),
        (
            Self::ReservationMissing,
            Advice::CheckRecovery,
            "its reservation is missing",
        ),
        (
            Self::ReservationOrdinary,
            Advice::Recreate,
            "its reservation is an ordinary one",
        ),
        (
            Self::ReservationOfAnotherOrigin,
            Advice::CheckRecovery,
            "its pointer does not have the origin of its reservation",
        ),
        (
            Self::ReservationOfAnotherWorkspace,
            Advice::CheckRecovery,
            "another workspace",
        ),
        (
            Self::PendingWithLegacyManifest,
            Advice::Recreate,
            "legacy manifest",
        ),
        (
            Self::ManifestWithoutOrigin,
            Advice::CheckRecovery,
            "does not have the origin",
        ),
        (
            Self::ManifestOfAnotherOrigin,
            Advice::CheckRecovery,
            "does not have the origin",
        ),
        (
            Self::ManifestWithoutCapability,
            Advice::CheckRecovery,
            "does not record 'completion_record.v1'",
        ),
        (
            Self::ManifestOfAnotherId,
            Advice::CheckRecovery,
            "does not have the ID",
        ),
        (
            Self::ManifestWithTwoOrigins,
            Advice::CheckRecovery,
            "more than once: protected_origin_id",
        ),
        (
            Self::ManifestWithTwoCapabilityLists,
            Advice::CheckRecovery,
            "more than once: fold_capabilities",
        ),
        (
            Self::ManifestWithTwoSchemas,
            Advice::CheckRecovery,
            "more than once: schema_version",
        ),
        (
            Self::ManifestWithTwoBaseSchemas,
            Advice::CheckRecovery,
            "more than once: fold_capability_base_schema_version",
        ),
        (
            Self::PointerDamaged,
            Advice::CheckRecovery,
            "its pointer is refused, it is damaged",
        ),
        (
            Self::PointerOfUnknownVersion,
            Advice::CheckRecovery,
            "its format version is unknown",
        ),
    ];

    #[allow(clippy::too_many_lines)]
    async fn build(self) -> ScopedStorage {
        let storage = memory();
        match self {
            Self::OrdinaryPending => {
                MicroCompactor::provision_workspace(&storage).await.unwrap();
                return storage;
            }
            Self::OrdinarySelected => {
                MicroCompactor::provision_workspace(&storage).await.unwrap();
                let compactor =
                    MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(true);
                let ledger = LedgerWriter::new(storage.clone());
                append_events_and_compact(&ledger, None, vec![triggered("unprotected")])
                    .await
                    .unwrap();
                compact_naming(
                    &storage,
                    &compactor,
                    &[COMPLETION_RECORD_V1, LEASE_EXPIRY_V1],
                )
                .await
                .unwrap();
                return storage;
            }
            _ => {}
        }
        activate(&storage).await;
        if matches!(self, Self::PendingWithLegacyManifest) {
            let path = FlowPaths::orchestration_manifest_path();
            let legacy = OrchestrationManifest::new(Ulid::new().to_string());
            overwrite(&storage, path, serde_json::to_vec(&legacy).unwrap()).await;
            return storage;
        }
        let (_, ledger) = protected_component(&storage);
        append_events_and_compact(&ledger, None, vec![triggered("protected")])
            .await
            .unwrap();
        match self {
            Self::OrdinaryPointerPutBack => {
                let stored = ProtectedPointer::decode(&pointer_bytes(&storage).await).unwrap();
                let ordinary = serde_json::to_vec_pretty(&stored.pointer).unwrap();
                overwrite(&storage, orchestration_manifest_pointer_path(), ordinary).await;
            }
            Self::ReservationMissing => storage.delete(RESERVATION_PATH).await.unwrap(),
            Self::ReservationOrdinary => {
                overwrite(&storage, RESERVATION_PATH, ORDINARY_RESERVATION).await;
            }
            Self::ReservationOfAnotherOrigin => {
                let other = reservation(&storage, Ulid::new());
                overwrite(&storage, RESERVATION_PATH, other).await;
            }
            Self::ReservationOfAnotherWorkspace => {
                let ids = stored_ids(&storage).await.unwrap();
                let other = ScopedStorage::new(storage.backend().clone(), "tenant", "other");
                let other = reservation(&other.unwrap(), ids.origin_id);
                overwrite(&storage, RESERVATION_PATH, other).await;
            }
            Self::ManifestWithoutOrigin => {
                edit_selected_manifest(&storage, |stored| {
                    let fields = stored.as_object_mut().unwrap();
                    fields.remove("protected_origin_id").unwrap();
                })
                .await;
            }
            Self::ManifestOfAnotherOrigin => {
                edit_selected_manifest(&storage, |stored| {
                    stored["protected_origin_id"] = json!(Ulid::new().to_string());
                })
                .await;
            }
            Self::ManifestWithoutCapability => {
                edit_selected_manifest(&storage, |stored| {
                    stored["fold_capabilities"] = json!([LEASE_EXPIRY_V1]);
                })
                .await;
            }
            Self::ManifestOfAnotherId => {
                edit_selected_manifest(&storage, |stored| {
                    stored["manifest_id"] = json!("00000000000000009999");
                })
                .await;
            }
            Self::ManifestWithTwoOrigins => {
                let other = json!(Ulid::new().to_string());
                contradict_manifest(&storage, "protected_origin_id", &other).await;
            }
            Self::ManifestWithTwoCapabilityLists => {
                contradict_manifest(&storage, "fold_capabilities", &json!([])).await;
            }
            Self::ManifestWithTwoSchemas => {
                contradict_manifest(&storage, "schema_version", &json!(1)).await;
            }
            Self::ManifestWithTwoBaseSchemas => {
                let worker_pull = json!(MANIFEST_SCHEMA_VERSION_WORKER_PULL);
                let field = "fold_capability_base_schema_version";
                contradict_manifest(&storage, field, &worker_pull).await;
            }
            Self::PointerDamaged | Self::PointerOfUnknownVersion => {
                let mut stored: Value =
                    serde_json::from_slice(&pointer_bytes(&storage).await).unwrap();
                if matches!(self, Self::PointerDamaged) {
                    stored["history_id"] = json!("not a ULID");
                } else {
                    stored["protected_pointer_version"] = json!(2);
                }
                let stored = to_canonical_bytes(&stored).unwrap();
                overwrite(&storage, orchestration_manifest_pointer_path(), stored).await;
            }
            _ => unreachable!("built above"),
        }
        storage
    }
}

#[tokio::test]
async fn a_workspace_that_is_not_protected_throughout_gets_no_effect() {
    let _admission = admit_completion_record();
    for (broken, expected, why) in Broken::ALL {
        let storage = broken.build().await;
        let (compactor, ledger) = protected_component(&storage);
        let (pointer, events) = (pointer_bytes(&storage).await, ledger_len(&storage).await);
        let check = |result: Result<()>, path: &str| {
            let (advice, message) = refusal(result);
            assert_eq!(advice, expected, "{broken:?}, {path}: {message}");
            assert!(message.contains(why), "{broken:?}, {path}: {message}");
        };

        let loaded = compactor.load_state_for_legacy_effects().await;
        check(loaded.map(drop), "load for effects");
        check(compactor.admit_effects().await.map(drop), "admission");
        let event = || vec![triggered("refused")];
        check(
            append_events_and_compact(&ledger, None, event()).await,
            "append",
        );
        let guarded = publish_unless_hiding(&compactor, None, event(), event(), |_| true).await;
        check(guarded.map(drop), "guarded append");
        let none = BTreeSet::new();
        check(
            establish_fold_capability_barrier(&storage, &compactor, None, &none).await,
            "barrier",
        );
        let marker = publish_lease_expiry_marker(&storage, &compactor).await;
        check(marker.map_err(|(_, error)| error), "marker");
        let named = [COMPLETION_RECORD_V1, LEASE_EXPIRY_V1];
        let compacted = compact_naming(&storage, &compactor, &named).await;
        check(compacted.map(drop), "compaction");
        // Every refusal above released the lock.
        let sequence = lock(&storage).read_lock_info().await.unwrap().unwrap();
        let sequence = sequence.sequence_number;
        let at_epoch = append_events_at_epoch(&ledger, None, event(), sequence).await;
        check(at_epoch.map(drop), "append at an epoch");

        assert_eq!(pointer_bytes(&storage).await, pointer, "{broken:?}");
        assert_eq!(ledger_len(&storage).await, events, "{broken:?}");
    }
}

/// Admission also reads fields inside the deltas and the base snapshot. A stripped
/// delete channel must not pass because the right value comes after the wrong one.
#[tokio::test]
async fn a_manifest_that_contradicts_its_delete_channel_is_damaged() {
    let _admission = admit_completion_record();
    let storage = memory();
    activate(&storage).await;
    let (compactor, _) = protected_component(&storage);
    let compactor = compactor.with_delta_tombstones(DeltaTombstoneMode::Emit);
    // Go on until the manifest has a base snapshot and a later delta.
    let mut ready = false;
    for run in 0..50 {
        let event = vec![triggered(&format!("run_{run:02}"))];
        let published = publish_unless_hiding(&compactor, None, event, Vec::new(), |_| true);
        assert!(published.await.unwrap());
        let manifest = compactor.load_current_manifest_only().await.unwrap();
        assert_eq!(manifest.fold_capability_base_schema_version, Some(2));
        ready = manifest.base_snapshot.snapshot_id.is_some() && !manifest.l0_deltas.is_empty();
        if ready {
            break;
        }
    }
    assert!(ready, "no publication followed a merge");
    let _ = compactor.admit_effects().await.unwrap();

    let pointer = ProtectedPointer::decode(&pointer_bytes(&storage).await).unwrap();
    let path = pointer.pointer.manifest_path;
    let healthy = storage.get_raw(&path).await.unwrap();
    let healthy = std::str::from_utf8(&healthy).unwrap();
    let lenient: Value = serde_json::from_str(healthy).unwrap();
    for (field, stripped) in [("deletions", "null"), ("delete_channel_version", "0")] {
        let stored = format!(r#""{field}":"#);
        let twice = healthy.replacen(&stored, &format!("{stored}{stripped},{stored}"), 1);
        assert_ne!(twice, healthy);
        // A lenient parser would still admit it.
        assert_eq!(serde_json::from_str::<Value>(&twice).unwrap(), lenient);
        overwrite(&storage, &path, twice).await;
        let before = inventory(&storage).await;
        let (advice, message) = refusal(compactor.admit_effects().await.map(drop));
        assert_eq!(advice, Advice::CheckRecovery);
        assert!(
            message.ends_with(&format!("more than once: {field}")),
            "{message}"
        );
        assert_eq!(inventory(&storage).await, before);
    }
    overwrite(&storage, &path, healthy.to_owned()).await;
    let _ = compactor.admit_effects().await.unwrap();
}

/// The history stays readable, because it must outlive the cutover.
#[tokio::test]
async fn protected_mode_still_reads_an_ordinary_workspace() {
    let _admission = admit_completion_record();
    let storage = Broken::OrdinarySelected.build().await;
    let (compactor, _) = protected_component(&storage);
    let (_, state) = compactor.load_state().await.unwrap();
    assert!(state.runs.contains_key("unprotected"));
}

#[tokio::test]
async fn a_pointer_replaced_before_the_lock_is_refused_under_it() {
    let _admission = admit_completion_record();
    let backend = Arc::new(ListDeniedBackend::default());
    let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
    let inspection = ScopedStorage::new(backend.full_access(), "tenant", "workspace").unwrap();
    activate(&inspection).await;
    let (compactor, ledger) = protected_component(&storage);
    append_events_and_compact(&ledger, None, vec![triggered("first")])
        .await
        .unwrap();
    let _ = compactor.load_state_for_legacy_effects().await.unwrap();
    let events = ledger_len(&inspection).await;

    let (reached, release) = backend.pause_next_lock_read();
    let (appended, ()) = tokio::join!(
        append_events_and_compact(&ledger, None, vec![triggered("second")]),
        async {
            reached.notified().await;
            let stored = ProtectedPointer::decode(&pointer_bytes(&inspection).await).unwrap();
            let ordinary = serde_json::to_vec_pretty(&stored.pointer).unwrap();
            overwrite(&inspection, orchestration_manifest_pointer_path(), ordinary).await;
            release.notify_one();
        }
    );
    let (advice, message) = refusal(appended);
    assert_eq!(advice, Advice::CheckRecovery);
    assert!(message.contains("its pointer is an ordinary one"));
    assert_eq!(ledger_len(&inspection).await, events);
}

#[tokio::test]
async fn nothing_is_appended_or_selected_before_the_reservation_is_read() {
    let _admission = admit_completion_record();
    let backend = Arc::new(ListDeniedBackend::default());
    let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
    activate(&storage).await;
    let (compactor, ledger) = protected_component(&storage);
    for operation in ["append", "guarded append", "marker"] {
        backend.take_operations();
        match operation {
            "append" => append_events_and_compact(&ledger, None, vec![triggered("one")])
                .await
                .unwrap(),
            "marker" => publish_lease_expiry_marker(&storage, &compactor)
                .await
                .map_err(|(_, error)| error)
                .unwrap(),
            _ => {
                let event = vec![triggered("two")];
                let admitted = publish_unless_hiding(&compactor, None, event, Vec::new(), |_| true);
                assert!(admitted.await.unwrap());
            }
        }
        let operations = backend.take_operations();
        let first = |found: &dyn Fn(&str) -> bool| operations.iter().position(|op| found(op));
        let read = first(&|op| op.starts_with("get ") && op.ends_with(RESERVATION_PATH)).unwrap();
        let written = first(&|op| {
            op.starts_with("put ")
                && (op.contains(FlowPaths::ORCHESTRATION_LEDGER_PREFIX)
                    || op.ends_with(orchestration_manifest_pointer_path()))
        })
        .unwrap();
        assert!(read < written, "{operation}: {operations:?}");
    }
}

#[tokio::test]
async fn a_compaction_request_must_name_the_protection() {
    let _admission = admit_completion_record();
    let storage = memory();
    let ids = activate(&storage).await;
    let (compactor, _) = protected_component(&storage);
    let refused = |result: Result<CompactionResult>, missing: &str| {
        let error = result.expect_err("an incomplete request");
        assert!(
            matches!(&error, Error::Core(arco_core::Error::Validation { message })
                if message.contains(missing)),
            "{error:?}"
        );
    };

    // The first publication needs both, and the empty one has no exception.
    let pending = pointer_bytes(&storage).await;
    let both = [COMPLETION_RECORD_V1, LEASE_EXPIRY_V1];
    for (named, missing) in [
        (&[][..], COMPLETION_RECORD_V1),
        (&both[..1], LEASE_EXPIRY_V1),
        (&both[1..], COMPLETION_RECORD_V1),
    ] {
        refused(compact_naming(&storage, &compactor, named).await, missing);
    }
    assert_eq!(pointer_bytes(&storage).await, pending);

    compact_naming(&storage, &compactor, &both).await.unwrap();
    assert_eq!(stored_ids(&storage).await, Some(ids));
    let selected = pointer_bytes(&storage).await;
    for named in [&[][..], &both[1..]] {
        let result = compact_naming(&storage, &compactor, named).await;
        refused(result, COMPLETION_RECORD_V1);
    }
    assert_eq!(pointer_bytes(&storage).await, selected);
    compact_naming(&storage, &compactor, &both[..1])
        .await
        .unwrap();
}

/// Naming the protection is not enough. Without a fence, two publishers could
/// both decide on the same workspace.
#[tokio::test]
async fn nothing_is_published_without_the_compaction_lock() {
    let _admission = admit_completion_record();
    let storage = memory();
    activate(&storage).await;
    let (compactor, ledger) = protected_component(&storage);
    let named = protected_capabilities();
    for selected in [false, true] {
        if selected {
            append_events_and_compact(&ledger, None, vec![triggered("run")])
                .await
                .unwrap();
        }
        let mut before = inventory(&storage).await;
        for (name, result) in [
            (
                "capabilities",
                compactor.require_fold_capabilities(&named).await,
            ),
            (
                "no capabilities",
                compactor.require_fold_capabilities(&BTreeSet::new()).await,
            ),
            ("events", compactor.compact_events(Vec::new()).await),
        ] {
            let error = result.expect_err(name);
            assert!(
                matches!(&error, Error::Core(arco_core::Error::Validation { message })
                    if message.contains("requires the compaction lock")),
                "{name}, selected {selected}: {error:?}"
            );
        }
        // A fence of an acquisition that is over does not help either.
        let guard = hold(&storage).await;
        let stale = guard.fencing_token().sequence();
        guard.release().await.unwrap();
        let path = orchestration_compaction_lock_path();
        let fenced = compactor.require_fold_capabilities_fenced(&named, stale, path);
        assert!(
            matches!(fenced.await, Err(Error::FencingLockUnavailable { .. })),
            "selected {selected}"
        );
        let mut after = inventory(&storage).await;
        before.remove(path);
        after.remove(path);
        assert_eq!(after, before, "selected {selected}");
    }

    // An ordinary component still may publish without the lock.
    let ordinary = memory();
    MicroCompactor::provision_workspace(&ordinary)
        .await
        .unwrap();
    let compactor = MicroCompactor::new(ordinary).with_lease_expiry_fold_support(true);
    let marker = BTreeSet::from([LEASE_EXPIRY_V1.to_owned()]);
    compactor.require_fold_capabilities(&marker).await.unwrap();
}

/// No production build lists the capability, so protected mode is unusable there
/// even if something could select it.
#[tokio::test]
async fn a_build_without_the_capability_refuses_before_the_append() {
    let storage = memory();
    activate(&storage).await;
    let pending = pointer_bytes(&storage).await;
    let (_, ledger) = protected_component(&storage);
    let error = append_events_and_compact(&ledger, None, vec![triggered("run")])
        .await
        .expect_err("an unsupported capability");
    assert!(matches!(error, Error::Configuration { .. }), "{error:?}");
    assert!(error.to_string().contains(COMPLETION_RECORD_V1));
    assert_eq!(ledger_len(&storage).await, 0);
    assert_eq!(pointer_bytes(&storage).await, pending);
}

#[tokio::test]
async fn a_protected_ledger_writer_appends_nothing_by_itself() {
    let _admission = admit_completion_record();
    let storage = memory();
    activate(&storage).await;
    let (compactor, ledger) = protected_component(&storage);
    assert!(ledger.append(triggered("one")).await.is_err());
    assert!(ledger.append_all(vec![triggered("two")]).await.is_err());
    assert_eq!(ledger_len(&storage).await, 0);

    let admission = compactor.admit_effects().await.unwrap();
    admission.append(vec![triggered("three")]).await.unwrap();
    assert_eq!(ledger_len(&storage).await, 1);
}

/// An admission has its own destination and accepts no other. Here the other
/// workspace is protected too, and differs in the workspace ID or the bucket.
#[tokio::test]
async fn an_admission_appends_only_to_the_workspace_it_judged() {
    let _admission = admit_completion_record();
    let admitted = memory();
    let sibling = ScopedStorage::new(admitted.backend().clone(), "tenant", "sibling").unwrap();
    let other_bucket = memory();
    for storage in [&admitted, &sibling, &other_bucket] {
        activate(storage).await;
    }
    let (compactor, _) = protected_component(&admitted);
    let admission = compactor.admit_effects().await.unwrap();
    for other in [&sibling, &other_bucket] {
        let before = (pointer_bytes(other).await, ledger_len(&admitted).await);
        admission.append(vec![triggered("run")]).await.unwrap();
        assert_eq!(ledger_len(&admitted).await, before.1 + 1);
        assert_eq!(ledger_len(other).await, 0);
        assert_eq!(pointer_bytes(other).await, before.0);
    }
    // The guarded append has one destination as well: lock, events and pointer.
    let before = ledger_len(&admitted).await;
    let pointer = pointer_bytes(&admitted).await;
    let guarded = vec![triggered_in("sibling", "guarded")];
    let (other, _) = protected_component(&sibling);
    let published = publish_unless_hiding(&other, None, guarded, Vec::new(), |_| true);
    assert!(published.await.unwrap());
    assert_eq!(ledger_len(&sibling).await, 1);
    assert_ne!(stored_ids(&sibling).await, stored_ids(&admitted).await);
    assert_eq!(ledger_len(&admitted).await, before);
    assert_eq!(pointer_bytes(&admitted).await, pointer);
}

/// The configuration of every released build. It reads no pointer before its
/// append, so the event stays in the ledger, but nothing ever selects it.
#[tokio::test]
async fn an_ordinary_component_never_publishes_into_a_protected_workspace() {
    let _admission = admit_completion_record();
    for selected in [false, true] {
        let storage = memory();
        activate(&storage).await;
        if selected {
            let (_, ledger) = protected_component(&storage);
            let seed = vec![triggered("seed")];
            append_events_and_compact(&ledger, None, seed)
                .await
                .unwrap();
        }
        let pointer = pointer_bytes(&storage).await;
        let compactor = MicroCompactor::new(storage.clone());
        let ledger = LedgerWriter::new(storage.clone());
        let both = [COMPLETION_RECORD_V1, LEASE_EXPIRY_V1];
        for result in [
            compactor.load_state_for_legacy_effects().await.map(drop),
            append_events_and_compact(&ledger, None, vec![triggered("run")]).await,
            compact_naming(&storage, &compactor, &both).await.map(drop),
        ] {
            assert!(
                matches!(result, Err(Error::ProtectedWorkspace { .. })),
                "{result:?}"
            );
        }
        assert_eq!(pointer_bytes(&storage).await, pointer);
    }
}

fn cancellation(run_id: &str) -> CancelRunRequest {
    CancelRunRequest {
        run_id: run_id.into(),
        reason: None,
        requested_by: "tester".into(),
    }
}

/// An ordinary fence and an ordinary cancellation refuse a protected workspace
/// before they append or publish.
#[tokio::test]
async fn an_ordinary_fence_and_cancellation_refuse_a_protected_workspace() {
    let _admission = admit_completion_record();
    let storage = memory();
    activate(&storage).await;
    let (_, ledger) = protected_component(&storage);
    append_events_and_compact(&ledger, None, vec![triggered("run")])
        .await
        .unwrap();
    let (pointer, events) = (pointer_bytes(&storage).await, ledger_len(&storage).await);

    let guard = hold(&storage).await;
    let ordinary = MicroCompactor::new(storage.clone());
    let fenced = fence_earlier_publishers(&ordinary, None, guard.fencing_token().sequence()).await;
    guard.release().await.unwrap();
    assert!(
        matches!(fenced, Err(Error::ProtectedWorkspace { .. })),
        "{fenced:?}"
    );
    let cancelled = OrchestrationStateService::new(storage.clone())
        .cancel_run(cancellation("run"))
        .await
        .expect_err("a cancellation");
    assert!(
        matches!(
            cancelled,
            StateServiceError::Flow(Error::ProtectedWorkspace { .. })
        ),
        "{cancelled:?}"
    );

    assert_eq!(pointer_bytes(&storage).await, pointer);
    assert_eq!(ledger_len(&storage).await, events);
}

/// A caller that holds the lock itself, as the API does, is admitted under each
/// lock. A workspace that is refused gets no event, no fence and no cancellation.
#[tokio::test]
async fn a_refused_workspace_gets_nothing_from_a_caller_that_holds_the_lock() {
    let _admission = admit_completion_record();
    for (broken, expected, why) in Broken::ALL {
        let storage = broken.build().await;
        let (compactor, _) = protected_component(&storage);
        let (pointer, events) = (pointer_bytes(&storage).await, ledger_len(&storage).await);
        let check = |result: Result<()>, path: &str| {
            let (advice, message) = refusal(result);
            assert_eq!(advice, expected, "{broken:?}, {path}: {message}");
            assert!(message.contains(why), "{broken:?}, {path}: {message}");
        };

        let guard = hold(&storage).await;
        check(admit_workspace(&compactor).await.map(drop), "admission");
        // The request would fail if it were sent: nothing listens there.
        for url in [None, Some("http://127.0.0.1:1")] {
            let sequence = guard.fencing_token().sequence();
            let fenced = fence_earlier_publishers(&compactor, url, sequence).await;
            check(fenced.map(drop), "fence");
        }
        guard.release().await.unwrap();
        let cancelled = protected_state_service(&storage)
            .cancel_run(cancellation("run"))
            .await;
        match cancelled {
            Err(StateServiceError::Flow(error)) => check(Err(error), "cancellation"),
            other => panic!("{broken:?}: {other:?}"),
        }

        assert_eq!(pointer_bytes(&storage).await, pointer, "{broken:?}");
        assert_eq!(ledger_len(&storage).await, events, "{broken:?}");
    }
}

fn protected_state_service(storage: &ScopedStorage) -> OrchestrationStateService {
    OrchestrationStateService::new(storage.clone()).with_workspace_mode(WorkspaceMode::PROTECTED)
}

/// The steps of an API append: lock, fence, admission, append, compaction. Then
/// the steps of a transaction repair: an earlier caller appended and published
/// nothing, and another one compacts the same paths under a new lock.
async fn append_then_repair(storage: &ScopedStorage, url: Option<&str>, prefix: &str) {
    let (compactor, _) = protected_component(storage);
    let ids = stored_ids(storage).await;
    let none = BTreeSet::new();
    let appended = format!("{prefix}_appended");
    let repaired = format!("{prefix}_repaired");

    let guard = hold(storage).await;
    let sequence = guard.fencing_token().sequence();
    assert!(
        fence_earlier_publishers(&compactor, url, sequence)
            .await
            .unwrap()
    );
    let workspace = admit_workspace(&compactor).await.unwrap();
    let event = triggered(&appended);
    let paths = vec![LedgerWriter::event_path(&event)];
    workspace.append(vec![event]).await.unwrap();
    let compacted = workspace
        .compact_fenced(url, paths, &none, sequence, None)
        .await
        .unwrap();
    assert!(compacted.published);
    // This one stays in the ledger only.
    let event = triggered(&repaired);
    let lost = vec![LedgerWriter::event_path(&event)];
    workspace.append(vec![event]).await.unwrap();
    guard.release().await.unwrap();
    let (_, state) = compactor.load_state_for_legacy_effects().await.unwrap();
    assert!(state.runs.contains_key(&appended));
    assert!(!state.runs.contains_key(&repaired));

    let events = ledger_len(storage).await;
    let guard = hold(storage).await;
    let sequence = guard.fencing_token().sequence();
    let workspace = admit_workspace(&compactor).await.unwrap();
    let result = workspace
        .compact_fenced(url, lost, &none, sequence, Some("repair"))
        .await
        .unwrap();
    guard.release().await.unwrap();
    assert!(result.published);
    assert_eq!(result.visibility_status, VisibilityStatus::Visible);
    assert_eq!(ledger_len(storage).await, events);
    let (manifest, state) = compactor.load_state_for_legacy_effects().await.unwrap();
    assert!(state.runs.contains_key(&repaired));
    assert_eq!(manifest.manifest_id, result.manifest_id);
    assert_eq!(manifest.epoch, sequence);
    assert_eq!(stored_ids(storage).await, ids);
}

async fn cancel_twice(storage: &ScopedStorage, url: Option<&str>, run_id: &str) {
    let ids = stored_ids(storage).await;
    let mut service = protected_state_service(storage);
    if let Some(url) = url {
        service = service.with_orchestration_compactor_url(url.to_owned());
    }
    let events = ledger_len(storage).await;
    for expected in [
        CancelRunDisposition::Requested,
        CancelRunDisposition::AlreadyRequested,
    ] {
        let outcome = service.cancel_run(cancellation(run_id)).await.unwrap();
        assert_eq!(outcome.disposition, expected);
        assert_eq!(ledger_len(storage).await, events + 1);
    }
    let (compactor, _) = protected_component(storage);
    let (_, state) = compactor.load_state_for_legacy_effects().await.unwrap();
    assert!(state.runs.get(run_id).unwrap().cancel_requested);
    assert_eq!(stored_ids(storage).await, ids);
}

#[tokio::test]
async fn a_caller_with_its_own_lock_serves_a_protected_workspace_in_process() {
    let _admission = admit_completion_record();
    let storage = memory();
    activate(&storage).await;
    Box::pin(append_then_repair(&storage, None, "local")).await;
    Box::pin(cancel_twice(&storage, None, "local_appended")).await;
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
#[tokio::test]
async fn a_caller_with_its_own_lock_serves_a_protected_workspace_remotely() {
    let _admission = admit_completion_record();
    let storage = memory();
    activate(&storage).await;
    let (compactor, _) = protected_component(&storage);
    let (url, server) = serve_protected(compactor).await;
    Box::pin(append_then_repair(&storage, Some(&url), "remote")).await;
    Box::pin(cancel_twice(&storage, Some(&url), "remote_appended")).await;
    server.abort();
}

/// Protected mode does not have these operations yet, or never will. They refuse
/// before they read the workspace, so an ordinary workspace cannot pass either.
#[tokio::test]
#[allow(clippy::too_many_lines)] // One row for each operation.
async fn operations_outside_this_mode_refuse_every_workspace() {
    let _admission = admit_completion_record();
    for protected in [false, true] {
        let storage = memory();
        if protected {
            activate(&storage).await;
        } else {
            MicroCompactor::provision_workspace(&storage).await.unwrap();
        }
        let pointer = pointer_bytes(&storage).await;
        let (compactor, _) = protected_component(&storage);
        let none = BTreeSet::new();
        let path = orchestration_compaction_lock_path();
        let rebuild = LedgerRebuildManifest::default;
        let claim = || async {
            lock(&storage)
                .with_acquisition_identity()
                .acquire(DEFAULT_LOCK_TTL, 1)
                .await
                .unwrap()
        };
        let guard = claim().await;
        let claimed = compactor
            .compact_events_claimed_requiring(Vec::new(), &none, &guard)
            .await;
        guard.release().await.unwrap();
        // These two release the lease themselves.
        let guard = claim().await;
        let renewing = compactor
            .compact_events_claimed_renewing_requiring(Vec::new(), &none, guard)
            .await;
        let guard = claim().await;
        let recovering = compactor
            .compact_events_claimed_recovering_requiring(Vec::new(), &none, guard)
            .await;
        let operation = Ulid::new();
        let started = compactor
            .start_durable_claimed_push(operation, Vec::new(), &none)
            .await;
        for (name, result) in [
            (
                "lease",
                compactor.acquire_push_compaction_lease().await.map(drop),
            ),
            ("claimed", claimed.map(drop)),
            ("renewing", renewing.map(drop)),
            ("recovering", recovering.map(drop)),
            ("durable start", started.map(drop)),
            (
                "durable recovery",
                Box::pin(compactor.recover_durable_claimed_push(operation))
                    .await
                    .map(drop),
            ),
            (
                "durable abandonment",
                compactor.abandon_durable_claimed_push(operation).await,
            ),
            (
                "salvage",
                compactor
                    .salvage_from_ledger_manifest(rebuild())
                    .await
                    .map(drop),
            ),
            (
                "fenced salvage",
                compactor
                    .salvage_from_ledger_manifest_fenced(rebuild(), 1, path)
                    .await
                    .map(drop),
            ),
            (
                "salvage by path",
                compactor
                    .salvage_from_ledger_manifest_path("missing.json")
                    .await
                    .map(drop),
            ),
            (
                "fenced salvage by path",
                compactor
                    .salvage_from_ledger_manifest_path_fenced("missing.json", 1, path)
                    .await
                    .map(drop),
            ),
            (
                "restore",
                compactor
                    .restore_selected_cut(b"{}", None, 1, path)
                    .await
                    .map(drop),
            ),
        ] {
            assert!(
                matches!(&result, Err(Error::ProtectedWorkspace { message })
                    if message.contains("refused")),
                "{name}: {result:?}"
            );
        }
        assert_eq!(pointer_bytes(&storage).await, pointer);
    }
}

/// A remote compactor in protected mode. Each request must name the protection.
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
async fn serve_protected(compactor: MicroCompactor) -> (String, tokio::task::JoinHandle<()>) {
    use arco_core::{OrchestrationCompactRequest, OrchestrationCompactionResponse};
    use axum::{Json, Router, routing::post};

    let route = post(move |Json(request): Json<OrchestrationCompactRequest>| {
        let remote = compactor.clone();
        async move {
            let named: BTreeSet<_> = request.required_fold_capabilities.into_iter().collect();
            assert_eq!(named, protected_capabilities());
            let result = remote
                .compact_events_fenced_requiring(
                    request.event_paths,
                    &named,
                    request.fencing_token,
                    &request.lock_path,
                )
                .await
                .unwrap();
            Json(OrchestrationCompactionResponse {
                events_processed: result.events_processed,
                delta_id: result.delta_id,
                manifest_id: result.manifest_id,
                manifest_revision: result.manifest_revision,
                pointer_version: result.pointer_version,
                visibility_status: result.visibility_status.into(),
                repair_pending: result.repair_pending,
                published: result.published,
            })
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().route("/compact", route);
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, server)
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
#[tokio::test]
async fn a_remote_compactor_gives_the_same_protected_result() {
    let _admission = admit_completion_record();
    let storage = memory();
    let ids = activate(&storage).await;
    let (compactor, ledger) = protected_component(&storage);
    let (url, server) = serve_protected(compactor.clone()).await;

    for (run, url) in [
        ("remote_first", Some(&*url)),
        ("local", None),
        ("remote", Some(&*url)),
    ] {
        append_events_and_compact(&ledger, url, vec![triggered(run)])
            .await
            .unwrap();
        assert_eq!(stored_ids(&storage).await, Some(ids), "{run}");
    }
    server.abort();
    let (manifest, state) = compactor.load_state_for_legacy_effects().await.unwrap();
    assert_eq!(manifest.protected_origin_id, Some(ids.origin_id));
    assert_eq!(state.runs.len(), 3);
}

/// The code of `source` before its unit tests.
fn product_code(source: &str) -> &str {
    source.split("\nmod tests {").next().unwrap()
}

/// Counts `LedgerWriter::new`, but not the constructors of types whose names end
/// with it.
fn built_writers(source: &str) -> usize {
    source
        .match_indices("LedgerWriter::new(")
        .filter(|(at, _)| !source[..*at].ends_with(|c: char| c.is_alphanumeric() || c == '_'))
        .count()
}

/// Every place that can append must be known here, with the reason why it is safe.
#[test]
fn every_product_writer_of_the_ledger_is_known() {
    // (file, writers it builds, direct appends)
    const KNOWN: &[(&str, usize, usize)] = &[
        // The admission builds its writer from the storage that it judged.
        ("arco-flow/src/orchestration/compactor/protection.rs", 1, 1),
        // These pass their writer to the functions of `flow_service`.
        ("arco-flow/src/bin/arco_flow_automation_reconciler.rs", 1, 0),
        ("arco-flow/src/bin/arco_flow_timer_ingest.rs", 1, 0),
        ("arco-flow/src/orchestration/dispatcher_service.rs", 1, 0),
        ("arco-flow/src/orchestration/sweeper_service.rs", 1, 0),
    ];
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut pending = vec![crates.join("arco-flow/src"), crates.join("arco-api/src")];
    let mut found = Vec::new();
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap();
            if name.contains("tests") || name == "fixtures.rs" {
                continue;
            }
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            // `outbox.rs` has another writer, for another ledger.
            if !name.ends_with(".rs") || name == "outbox.rs" {
                continue;
            }
            let source = std::fs::read_to_string(&path).unwrap();
            let source = product_code(&source);
            let appends = source.matches("ledger.append").count();
            let writers = built_writers(source);
            if appends + writers > 0 {
                let file = path.strip_prefix(&crates).unwrap().to_str().unwrap();
                found.push((file.replace('\\', "/"), writers, appends));
            }
        }
    }
    found.sort();
    let mut known: Vec<_> = KNOWN
        .iter()
        .map(|(file, writers, appends)| ((*file).to_owned(), *writers, *appends))
        .collect();
    known.sort();
    assert_eq!(found, known);
}
