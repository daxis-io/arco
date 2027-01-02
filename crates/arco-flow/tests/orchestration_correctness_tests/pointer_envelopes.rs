use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};
use arco_core::{DistributedLock, MemoryBackend, ScopedStorage};
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use ulid::Ulid;

use arco_flow::error::{Error, Result};
use arco_flow::orchestration::LedgerWriter;
use arco_flow::orchestration::compactor::{
    LedgerRebuildManifest, MicroCompactor, OrchestrationManifestPointer, OrchestrationReconciler,
    OrchestrationReconciliationPolicy,
};
use arco_flow::orchestration::interim_manifest_planning::DependencyRelease;
use arco_flow::orchestration::state::{
    OrchestrationPublicationWitness, require_workspace_pointer,
    validate_selected_orchestration_publication,
};
use arco_flow::{orchestration_compaction_lock_path, orchestration_manifest_pointer_path};

use super::{CountingBackend, run_triggered_event};

const PENDING: &[u8] = br#"{"bootstrap":"pending-v1"}"#;

fn envelope(bytes: &[u8], sequence: u64) -> Value {
    json!({
        "envelope_version": 1,
        "logical_pointer_base64": STANDARD.encode(bytes),
        "claim": {"lease_sequence": sequence, "acquisition_id": format!("test-{sequence}")},
    })
}

async fn set_pointer(storage: &ScopedStorage, bytes: impl Into<Bytes>) -> Result<String> {
    match storage
        .put_raw(
            orchestration_manifest_pointer_path(),
            bytes.into(),
            WritePrecondition::None,
        )
        .await?
    {
        WriteResult::Success { version } => Ok(version),
        WriteResult::PreconditionFailed { .. } => Err(Error::storage("fixture pointer write lost")),
    }
}

async fn compact_run(
    compactor: &MicroCompactor,
    storage: &ScopedStorage,
    run_id: &str,
) -> Result<OrchestrationPublicationWitness> {
    let event = run_triggered_event(run_id, "plan");
    let path = LedgerWriter::event_path(&event);
    let witness = OrchestrationPublicationWitness::for_events(std::slice::from_ref(&event))
        .map_err(Error::serialization)?;
    LedgerWriter::new(storage.clone()).append(event).await?;
    compactor.compact_events(vec![path]).await?;
    Ok(witness)
}

#[tokio::test]
async fn pointer_envelopes_preserve_lineage_and_portable_retained_bytes() -> Result<()> {
    let path = orchestration_manifest_pointer_path();
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
    let compactor = MicroCompactor::new(storage.clone());
    MicroCompactor::provision_workspace(&storage).await?;
    compact_run(&compactor, &storage, "first").await?;
    let parent = [b" \r\n".as_slice(), &storage.get_raw(path).await?, b"\t"].concat();
    set_pointer(&storage, parent.clone()).await?;
    let witness = compact_run(&compactor, &storage, "second").await?;

    let raw = storage.get_raw(path).await?;
    let pointer: OrchestrationManifestPointer =
        serde_json::from_slice(&raw).expect("legacy pointer");
    assert_eq!(
        pointer.parent_pointer_hash,
        Some(format!("sha256:{:x}", Sha256::digest(&parent)))
    );
    let logical = [b"\n".as_slice(), &raw, b" \r\n"].concat();
    let mut version = set_pointer(&storage, logical.clone()).await?;
    let visible = compactor.load_current_manifest_only().await?;
    let cut = compactor.export_selected_cut().await?;
    let reconciler = OrchestrationReconciler::new(storage.clone());
    let report = reconciler.check().await?;

    for sequence in [7, 8] {
        let next = set_pointer(&storage, envelope(&logical, sequence).to_string()).await?;
        assert_ne!(next, version);
        version = next;
        let (wrapped, fold) = compactor.load_state().await?;
        assert_eq!(wrapped.revision_ulid, visible.revision_ulid);
        assert!(fold.runs.contains_key("second"));
        assert_eq!(compactor.export_selected_cut().await?, cut);
        assert_eq!(
            reconciler.check().await?.current_manifest_path,
            report.current_manifest_path
        );
        assert_eq!(
            validate_selected_orchestration_publication(
                &compactor,
                &visible.manifest_id,
                &visible.revision_ulid,
                visible.epoch,
                None,
                &witness,
            )
            .await?,
            visible.published_at
        );
    }
    assert_claim_refusal(reconciler.repair(&report).await);
    let path_lock = orchestration_compaction_lock_path();
    let lock = DistributedLock::new(storage.backend().clone(), path_lock);
    let guard = lock.acquire(std::time::Duration::from_secs(30), 1).await?;
    let before_restore = artifact_versions(&storage).await?;
    assert_claim_refusal(
        compactor
            .restore_selected_cut(
                &cut,
                Some(&version),
                guard.fencing_token().sequence(),
                path_lock,
            )
            .await,
    );
    assert_eq!(artifact_versions(&storage).await?, before_restore);
    guard.release().await?;
    assert_eq!(
        storage.get_raw(path).await?,
        envelope(&logical, 8).to_string()
    );

    assert_retained_cut_restores(&cut, &logical).await
}

async fn assert_retained_cut_restores(cut: &[u8], logical: &[u8]) -> Result<()> {
    let path = orchestration_manifest_pointer_path();
    let path_lock = orchestration_compaction_lock_path();
    let destination = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
    MicroCompactor::provision_workspace(&destination).await?;
    let restored = MicroCompactor::new(destination.clone());
    let lock = DistributedLock::new(destination.backend().clone(), path_lock);
    let guard = lock.acquire(std::time::Duration::from_secs(30), 1).await?;
    let sequence = guard.fencing_token().sequence();
    let mut wrapped_cut: serde_json::Map<String, Value> =
        serde_json::from_slice(cut).map_err(|error| Error::serialization(error.to_string()))?;
    wrapped_cut.insert(
        "pointer".into(),
        json!(STANDARD.encode(envelope(logical, 8).to_string())),
    );
    assert_claim_refusal(
        restored
            .restore_selected_cut(
                Value::Object(wrapped_cut).to_string().as_bytes(),
                None,
                sequence,
                path_lock,
            )
            .await,
    );
    assert_eq!(destination.get_raw(path).await?.as_ref(), PENDING);

    set_pointer(&destination, envelope(PENDING, 1).to_string()).await?;
    let before_restore = artifact_versions(&destination).await?;
    assert_claim_refusal(
        restored
            .restore_selected_cut(cut, None, sequence, path_lock)
            .await,
    );
    assert_eq!(artifact_versions(&destination).await?, before_restore);

    set_pointer(&destination, Bytes::from_static(PENDING)).await?;
    restored
        .restore_selected_cut(cut, None, sequence, path_lock)
        .await?;
    guard.release().await?;
    assert_eq!(destination.get_raw(path).await?.as_ref(), logical);
    assert_eq!(restored.export_selected_cut().await?, cut);
    Ok(())
}

fn assert_claim_refusal<T>(result: Result<T>) {
    assert!(matches!(
        result,
        Err(Error::Core(arco_core::Error::PreconditionFailed { message }))
            if message.contains("claimed orchestration pointer")
    ));
}

#[tokio::test]
async fn pointer_envelopes_preserve_pending_and_refuse_corruption() -> Result<()> {
    let path = orchestration_manifest_pointer_path();
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
    let compactor = MicroCompactor::new(storage.clone());
    assert!(matches!(
        compactor.visible_manifest().await,
        Err(Error::MissingManifestPointer { .. })
    ));
    MicroCompactor::provision_workspace(&storage).await?;
    assert_eq!(storage.get_raw(path).await?.as_ref(), PENDING);
    assert!(compactor.visible_manifest().await?.is_none());
    require_workspace_pointer(&storage).await?;

    let wrapped = envelope(PENDING, 1);
    set_pointer(&storage, wrapped.to_string()).await?;
    assert!(compactor.visible_manifest().await?.is_none());
    assert_claim_refusal(require_workspace_pointer(&storage).await);
    assert_claim_refusal(compactor.compact_events(Vec::new()).await);
    assert_eq!(storage.get_raw(path).await?, wrapped.to_string());

    for (field, bad) in [
        ("envelope_version", json!(2)),
        ("extra", json!(true)),
        ("logical_pointer_base64", json!("bad base64!")),
        (
            "logical_pointer_base64",
            json!(STANDARD.encode(b" { \"bootstrap\": \"pending-v1\" } ")),
        ),
        (
            "logical_pointer_base64",
            json!(STANDARD.encode(wrapped.to_string())),
        ),
        (
            "claim",
            json!({"lease_sequence": 0, "acquisition_id": "test"}),
        ),
        ("claim", json!({"lease_sequence": 1, "acquisition_id": " "})),
        (
            "claim",
            json!({"lease_sequence": 1, "acquisition_id": "test", "extra": true}),
        ),
        ("claim", Value::Null),
    ] {
        let mut corrupt = wrapped.clone();
        corrupt[field] = bad;
        set_pointer(&storage, corrupt.to_string()).await?;
        assert!(
            matches!(
                require_workspace_pointer(&storage).await,
                Err(Error::Serialization { .. })
            ),
            "{corrupt}"
        );
        assert!(
            matches!(
                compactor.visible_manifest().await,
                Err(Error::Serialization { .. })
            ),
            "{corrupt}"
        );
        assert!(
            matches!(
                compactor.compact_events(Vec::new()).await,
                Err(Error::Serialization { .. })
            ),
            "{corrupt}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn pointer_envelopes_require_a_body_bound_backend() -> Result<()> {
    let backend = Arc::new(CountingBackend::new());
    let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace")?;
    let compactor = MicroCompactor::new(storage.clone());
    MicroCompactor::provision_workspace(&storage).await?;
    compact_run(&compactor, &storage, "raw").await?;
    drop(backend.take_pointer_requests()?);

    require_workspace_pointer(&storage).await?;
    assert_eq!(backend.take_pointer_requests()?, ["GET"]);
    assert!(compactor.visible_manifest().await?.is_some());
    assert_eq!(backend.take_pointer_requests()?, ["HEAD", "GET"]);
    assert!(!compactor.export_selected_cut().await?.is_empty());
    assert_eq!(backend.take_pointer_requests()?, ["GET"]);
    compactor.compact_events(Vec::new()).await?;
    assert_eq!(backend.take_pointer_requests()?, ["HEAD", "GET", "HEAD"]);

    backend
        .rewrite_pointer_after_get
        .store(true, Ordering::SeqCst);
    assert!(matches!(
        compactor.compact_events(Vec::new()).await,
        Err(Error::Core(arco_core::Error::PreconditionFailed { message }))
            if message.contains("pointer changed during legacy read")
    ));
    assert_eq!(
        backend.take_pointer_requests()?,
        ["HEAD", "GET", "HEAD", "GET", "HEAD", "GET", "HEAD"]
    );
    backend
        .rewrite_pointer_after_get
        .store(false, Ordering::SeqCst);

    let raw = storage
        .get_raw(orchestration_manifest_pointer_path())
        .await?;
    drop(backend.take_pointer_requests()?);
    let mut hybrid: Value = serde_json::from_slice(&raw).expect("legacy selected pointer");
    hybrid["envelope_version"] = json!(2);
    set_pointer(&storage, hybrid.to_string()).await?;
    assert!(matches!(
        require_workspace_pointer(&storage).await,
        Err(Error::Serialization { .. })
    ));
    assert_eq!(backend.take_pointer_requests()?, ["GET"]);
    assert!(matches!(
        compactor.visible_manifest().await,
        Err(Error::Serialization { .. })
    ));
    assert_eq!(backend.take_pointer_requests()?, ["HEAD", "GET"]);

    for logical in [PENDING, raw.as_ref()] {
        set_pointer(&storage, envelope(logical, 1).to_string()).await?;
        let before = artifact_versions(&storage).await?;
        assert_unsupported(&require_workspace_pointer(&storage).await);
        assert_eq!(backend.take_pointer_requests()?, ["GET"]);
        assert_unsupported(&compactor.visible_manifest().await);
        assert_eq!(backend.take_pointer_requests()?, ["HEAD", "GET"]);
        assert_unsupported(
            &DependencyRelease::preflight_push_submission(&storage, &compactor, None).await,
        );
        assert_eq!(backend.take_pointer_requests()?, ["HEAD", "GET"]);
        assert_unsupported(&compactor.export_selected_cut().await);
        assert_eq!(backend.take_pointer_requests()?, ["GET"]);
        assert_unsupported(&compactor.compact_events(Vec::new()).await);
        assert_eq!(backend.take_pointer_requests()?, ["HEAD", "GET"]);
        assert_eq!(artifact_versions(&storage).await?, before);
    }
    Ok(())
}

fn assert_unsupported<T>(result: &Result<T>) {
    assert!(matches!(
        result,
        Err(Error::Core(arco_core::Error::UnsupportedOperation {
            operation: "get_bounded_with_meta"
        }))
    ));
}

async fn artifact_versions(storage: &ScopedStorage) -> Result<BTreeMap<String, String>> {
    Ok(storage
        .list_meta("")
        .await?
        .into_iter()
        .map(|meta| (meta.path.to_string(), meta.version))
        .collect())
}

#[tokio::test]
async fn claimed_pointer_refuses_legacy_effects_before_planning_or_writing() -> Result<()> {
    for selected in [false, true] {
        let backend = Arc::new(CountingBackend {
            bound_reads: true,
            ..CountingBackend::new()
        });
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace")?;
        let compactor = MicroCompactor::new(storage.clone());
        MicroCompactor::provision_workspace(&storage).await?;
        if selected {
            compact_run(&compactor, &storage, "selected").await?;
        }
        let path = orchestration_manifest_pointer_path();
        let raw = storage.get_raw(path).await?;
        let orphan = "state/orchestration/manifests/00000000000000000090.json";
        assert!(matches!(
            storage
                .put_raw(
                    orphan,
                    Bytes::from_static(b"unselected"),
                    WritePrecondition::DoesNotExist
                )
                .await?,
            WriteResult::Success { .. }
        ));
        let reconciler = OrchestrationReconciler::with_policy(
            storage.clone(),
            OrchestrationReconciliationPolicy {
                minimum_report_age_before_delete: chrono::Duration::zero(),
            },
        );
        let report = reconciler.check().await?;
        assert!(
            report
                .orphan_manifest_snapshots
                .iter()
                .any(|path| path == orphan)
        );

        let event = run_triggered_event("rebuild", "plan");
        let event_path = LedgerWriter::event_path(&event);
        LedgerWriter::new(storage.clone()).append(event).await?;
        set_pointer(&storage, envelope(&raw, 1).to_string()).await?;
        let lock_path = orchestration_compaction_lock_path();
        let lock = DistributedLock::new(storage.backend().clone(), lock_path);
        let guard = lock.acquire(std::time::Duration::from_secs(30), 1).await?;
        let fence = guard.fencing_token().sequence();
        let before = artifact_versions(&storage).await?;
        let prior_manifest_reads = backend.manifest_reads.load(Ordering::SeqCst);
        backend.reset_ledger_reads();
        drop(backend.take_pointer_requests()?);

        // The invalid path proves the claim check precedes even rebuild input planning.
        for path in [event_path.clone(), "invalid-ledger-path".into()] {
            let rebuild = LedgerRebuildManifest {
                event_paths: vec![path],
            };
            assert_claim_refusal(
                compactor
                    .salvage_from_ledger_manifest(rebuild.clone())
                    .await,
            );
            assert_claim_refusal(
                compactor
                    .salvage_from_ledger_manifest_fenced(rebuild, fence, lock_path)
                    .await,
            );
        }
        assert_claim_refusal(compactor.compact_events(vec![event_path.clone()]).await);
        assert_eq!(artifact_versions(&storage).await?, before);
        assert_claim_refusal(
            compactor
                .compact_events_fenced(vec![event_path], fence, lock_path)
                .await,
        );
        assert_claim_refusal(reconciler.repair(&report).await);
        assert_claim_refusal(
            DependencyRelease::preflight_push_submission(&storage, &compactor, None).await,
        );
        assert_claim_refusal(DependencyRelease::preflight(&storage, &compactor, None).await);
        assert_claim_refusal(compactor.load_state_for_legacy_effects().await);
        assert_eq!(backend.take_pointer_requests()?, ["GET+metadata"; 10]);
        assert_eq!(
            backend.manifest_reads.load(Ordering::SeqCst),
            prior_manifest_reads
        );
        assert_eq!(backend.ledger_reads(), 0);
        assert_eq!(artifact_versions(&storage).await?, before);
        guard.release().await?;
    }
    Ok(())
}

/// The two protected pointer forms, which no build creates yet. The selected
/// one nests the pointer that the workspace really has.
#[allow(clippy::expect_used)] // A test helper; the fixture always parses.
fn protected_pointers(selected: &[u8]) -> [Vec<u8>; 2] {
    let ids =
        r#""history_id":"01BX5ZZKBKACTAV9WEVGEMMVRZ","origin_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV""#;
    let pointer: Value = serde_json::from_slice(selected).expect("selected pointer");
    [
        format!(r#"{{"bootstrap":"pending-v2",{ids}}}"#).into_bytes(),
        arco_core::canonical_json::to_canonical_bytes(&json!({
            "protected_pointer_version": 1,
            "origin_id": "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "history_id": "01BX5ZZKBKACTAV9WEVGEMMVRZ",
            "pointer": pointer,
        }))
        .expect("canonical pointer"),
    ]
}

#[allow(clippy::expect_used)] // A test helper: accepting is the failure.
fn assert_protected_refusal<T>(result: Result<T>) {
    let error = result.err().expect("accepted a protected workspace");
    let message = error.to_string();
    assert!(
        message.contains(
            "this build does not support protected orchestration workspaces: refused its"
        ),
        "{message}"
    );
    assert!(!message.contains("damaged"), "{message}");
    assert!(
        matches!(error, Error::ProtectedWorkspace { .. }),
        "{error:?}"
    );
    assert!(error.refuses_legacy_pointer_effects(), "{message}");
}

/// Every public way to read or change a workspace, without a write.
async fn assert_protected_workspace_is_refused(
    storage: &ScopedStorage,
    event_path: &str,
    orphan: &str,
) -> Result<()> {
    let compactor = MicroCompactor::new(storage.clone());
    let reconciler = OrchestrationReconciler::with_policy(
        storage.clone(),
        OrchestrationReconciliationPolicy {
            minimum_report_age_before_delete: chrono::Duration::zero(),
        },
    );
    let rebuild = LedgerRebuildManifest {
        event_paths: vec![event_path.to_owned()],
    };
    let lock_path = orchestration_compaction_lock_path();
    let lock = DistributedLock::new(storage.backend().clone(), lock_path);
    let guard = lock.acquire(std::time::Duration::from_secs(30), 1).await?;
    let fence = guard.fencing_token().sequence();
    let events = || vec![event_path.to_owned()];
    let before = artifact_versions(storage).await?;

    assert_protected_refusal(compactor.visible_manifest().await);
    assert_protected_refusal(compactor.load_state().await);
    assert_protected_refusal(compactor.load_current_manifest_only().await);
    assert_protected_refusal(compactor.load_state_for_legacy_effects().await);
    assert_protected_refusal(compactor.export_selected_cut().await);
    assert_protected_refusal(compactor.compact_events(events()).await);
    assert_protected_refusal(compactor.compact_events(Vec::new()).await);
    assert_protected_refusal(
        compactor
            .compact_events_fenced(events(), fence, lock_path)
            .await,
    );
    assert_protected_refusal(
        compactor
            .salvage_from_ledger_manifest(rebuild.clone())
            .await,
    );
    assert_protected_refusal(
        compactor
            .salvage_from_ledger_manifest_fenced(rebuild, fence, lock_path)
            .await,
    );
    assert_protected_refusal(
        DependencyRelease::preflight_push_submission(storage, &compactor, None).await,
    );
    assert_protected_refusal(DependencyRelease::preflight(storage, &compactor, None).await);
    assert_protected_refusal(reconciler.check().await);

    assert_eq!(artifact_versions(storage).await?, before);
    assert!(before.contains_key(orphan));
    guard.release().await?;
    assert_protected_refusal(compactor.acquire_push_compaction_lease().await);
    assert!(
        MicroCompactor::provision_workspace(storage).await.is_err(),
        "provisioned a used scope"
    );
    assert_eq!(artifact_versions(storage).await?, before);
    Ok(())
}

#[tokio::test]
async fn protected_pointers_and_manifests_are_refused_everywhere_without_a_write() -> Result<()> {
    let path = orchestration_manifest_pointer_path();
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
    let compactor = MicroCompactor::new(storage.clone());
    MicroCompactor::provision_workspace(&storage).await?;
    compact_run(&compactor, &storage, "selected").await?;
    let raw = storage.get_raw(path).await?;
    let event = run_triggered_event("later", "plan");
    let event_path = LedgerWriter::event_path(&event);
    LedgerWriter::new(storage.clone()).append(event).await?;
    let orphan = "state/orchestration/manifests/00000000000000000090.json";
    storage
        .put_raw(
            orphan,
            Bytes::from_static(b"unselected"),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    // A report from before the change must not let a later repair delete anything.
    let reconciler = OrchestrationReconciler::new(storage.clone());
    let report = reconciler.check().await?;

    for protected in protected_pointers(&raw) {
        for stored in [
            protected.clone(),
            envelope(&protected, 1).to_string().into_bytes(),
        ] {
            set_pointer(&storage, stored.clone()).await?;
            assert_protected_workspace_is_refused(&storage, &event_path, orphan).await?;
            assert_protected_refusal(require_workspace_pointer(&storage).await);
            let before = artifact_versions(&storage).await?;
            assert_protected_refusal(reconciler.repair(&report).await);
            assert_eq!(artifact_versions(&storage).await?, before);
            assert_eq!(storage.get_raw(path).await?, stored);
        }
    }

    // An ordinary pointer that selects a protected manifest is refused as well.
    let mut pointer: Value = serde_json::from_slice(&raw).expect("selected pointer");
    let selected = pointer["manifest_path"].as_str().expect("manifest path");
    let mut manifest: Value =
        serde_json::from_slice(&storage.get_raw(selected).await?).expect("selected manifest");
    let next = "state/orchestration/manifests/00000000000000000091.json";
    manifest["manifest_id"] = json!("00000000000000000091");
    manifest["protected_origin_id"] = json!("01ARZ3NDEKTSV4RRFFQ69G5FAV");
    pointer["manifest_id"] = json!("00000000000000000091");
    pointer["manifest_path"] = json!(next);
    storage
        .put_raw(
            next,
            Bytes::from(manifest.to_string()),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    set_pointer(&storage, pointer.to_string()).await?;
    assert_protected_workspace_is_refused(&storage, &event_path, orphan).await?;
    let before = artifact_versions(&storage).await?;
    assert_protected_refusal(reconciler.repair(&report).await);
    assert_eq!(artifact_versions(&storage).await?, before);

    // The ordinary pointer still works afterwards.
    set_pointer(&storage, raw).await?;
    compactor.compact_events(vec![event_path]).await?;
    assert!(compactor.load_state().await?.1.runs.contains_key("later"));
    Ok(())
}

#[tokio::test]
async fn fresh_push_preflight_preserves_the_legacy_capability_fallback() -> Result<()> {
    for bound_reads in [false, true] {
        let backend = Arc::new(CountingBackend {
            bound_reads,
            ..CountingBackend::new()
        });
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace")?;
        let compactor = MicroCompactor::new(storage.clone());
        assert!(matches!(
            DependencyRelease::preflight_push_submission(&storage, &compactor, None).await,
            Err(Error::MissingManifestPointer { .. })
        ));
        MicroCompactor::provision_workspace(&storage).await?;
        backend.fail_pointer_reads.store(true, Ordering::SeqCst);
        let before = artifact_versions(&storage).await?;
        assert!(matches!(
            DependencyRelease::preflight_push_submission(&storage, &compactor, None).await?,
            DependencyRelease::Preflight(false)
        ));
        assert_eq!(artifact_versions(&storage).await?, before);
        backend.fail_pointer_reads.store(false, Ordering::SeqCst);

        set_pointer(&storage, Bytes::from_static(b"invalid raw pointer JSON")).await?;
        let before = artifact_versions(&storage).await?;
        assert!(matches!(
            DependencyRelease::preflight_push_submission(&storage, &compactor, None).await?,
            DependencyRelease::Preflight(false)
        ));
        assert_eq!(artifact_versions(&storage).await?, before);

        let mut unknown = envelope(PENDING, 1);
        unknown["envelope_version"] = json!(2);
        set_pointer(&storage, unknown.to_string()).await?;
        let before = artifact_versions(&storage).await?;
        assert!(matches!(
            DependencyRelease::preflight_push_submission(&storage, &compactor, None).await,
            Err(error) if error.refuses_legacy_pointer_effects()
        ));
        assert_eq!(artifact_versions(&storage).await?, before);
    }
    Ok(())
}

#[tokio::test]
async fn oversized_legacy_json_preserves_extent_and_identity() -> Result<()> {
    // Keep a migration fixture above a typical metadata budget. Padding is part
    // of the existing pointer identity and cannot be trimmed to meet a future cap.
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
    let compactor = MicroCompactor::new(storage.clone());
    MicroCompactor::provision_workspace(&storage).await?;
    compact_run(&compactor, &storage, "raw").await?;
    let mut raw = vec![b' '; 1024 * 1024];
    raw.extend_from_slice(
        &storage
            .get_raw(orchestration_manifest_pointer_path())
            .await?,
    );
    set_pointer(&storage, raw.clone()).await?;
    let cut = compactor.export_selected_cut().await?;
    let exported: Value = serde_json::from_slice(&cut).expect("retained cut");
    assert_eq!(
        exported["pointer"].as_str(),
        Some(STANDARD.encode(&raw).as_str())
    );
    compact_run(&compactor, &storage, "successor").await?;
    let selected: OrchestrationManifestPointer = serde_json::from_slice(
        &storage
            .get_raw(orchestration_manifest_pointer_path())
            .await?,
    )
    .expect("raw successor");
    assert_eq!(
        selected.parent_pointer_hash,
        Some(format!("sha256:{:x}", Sha256::digest(&raw)))
    );
    Ok(())
}

#[tokio::test]
async fn durable_push_production_gate_requires_concrete_memory_backend() -> Result<()> {
    // An integration test links the production library without its cfg(test) backend exception.
    let wrapper = Arc::new(CountingBackend {
        bound_reads: true,
        ..CountingBackend::new()
    });
    assert!(wrapper.has_non_reusable_version_cas());
    let wrapped = ScopedStorage::new(wrapper, "tenant", "workspace")?;
    MicroCompactor::provision_workspace(&wrapped).await?;
    let pointer = orchestration_manifest_pointer_path();
    let before = wrapped.get_bounded_with_meta(pointer, 4096).await?;
    let operation = Ulid::new();
    let refused = MicroCompactor::new(wrapped.clone());
    for result in [
        refused
            .start_durable_claimed_push(operation, vec![], &BTreeSet::new())
            .await
            .map(|_| ()),
        refused
            .recover_durable_claimed_push(operation)
            .await
            .map(|_| ()),
        refused.abandon_durable_claimed_push(operation).await,
    ] {
        assert!(
            matches!(&result, Err(Error::Configuration { message })
            if message.contains("workspace-scoped memory CAS")),
            "{result:?}"
        );
    }
    let after = wrapped.get_bounded_with_meta(pointer, 4096).await?;
    assert_eq!(before.0, after.0);
    assert_eq!(before.1.version, after.1.version);
    assert!(
        wrapped
            .head_raw("state/orchestration/push-attempt.json")
            .await?
            .is_none()
    );

    let memory = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
    MicroCompactor::provision_workspace(&memory).await?;
    let started = MicroCompactor::new(memory.clone())
        .start_durable_claimed_push(operation, vec![], &BTreeSet::new())
        .await?;
    let recovered = MicroCompactor::new(memory)
        .recover_durable_claimed_push(operation)
        .await?;
    assert_eq!(started.manifest_revision, recovered.manifest_revision);
    assert_eq!(started.pointer_version, recovered.pointer_version);
    Ok(())
}
