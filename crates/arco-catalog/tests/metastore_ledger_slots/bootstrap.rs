//! P3b crash and input matrix. Every storage object below is an in-memory synthetic fixture.

use super::*;
use arco_catalog::authz::decision::IdentityBinding;
use arco_catalog::authz::formats::{MarkerMode, load_format_marker};
use arco_catalog::metastore::ledger::bootstrap::{
    BOOTSTRAP_RECEIPT_PATH, BOOTSTRAP_SCOPE_EVIDENCE_PATH, BootstrapScopeEvidence, BootstrapSpec,
    ORPHAN_RECOVERY_RECEIPT_PATH, OrphanRecovery,
};
use arco_catalog::metastore::publish::load_published_storage_governance;
use arco_core::audit::{DecisionAuditOutcome, DecisionAuditScope, DurableAuditSink};
use serde_json::Value;

const ACTOR: &str = "fixture-operator";
const ADMIN: &str = "fixture-admin";
const ORPHAN: &str = "fixture-reservation";
const POINTER: &str = "manifests/metastore_projection.pointer.json";

fn spec() -> BootstrapSpec {
    BootstrapSpec {
        principal: ADMIN.into(),
        break_glass: Vec::new(),
        probe_principals: Vec::new(),
        starter_grants: Vec::new(),
        identity_cut: None,
        binding: Some(IdentityBinding::new("https://fixture.invalid", "sub")),
    }
}

fn evidence(
    storage: &ScopedStorage,
    activation: &LedgerProtocolActivationV1,
    closed: bool,
) -> BootstrapScopeEvidence {
    BootstrapScopeEvidence {
        version: 1,
        evidence_id: "fixture-evidence".into(),
        scope: arco_core::BoundScope::from_authority_scope(storage.scope()).expect("fixture scope"),
        deployment_id: activation.deployment_id.clone(),
        activation_id: activation.activation_id.clone(),
        binding: spec().binding.expect("configured binding"),
        scope_closed: closed,
        privileged_apis_closed: closed,
        attested_by: "fixture-deployment-controller".into(),
        drain_statement: Some("synthetic writers drained".into()),
        drained_at_ms: Some(chrono::Utc::now().timestamp_millis()),
    }
}

fn approval(evidence: &BootstrapScopeEvidence) -> OrphanRecovery {
    OrphanRecovery {
        deployment_id: evidence.deployment_id.clone(),
        activation_id: evidence.activation_id.clone(),
        evidence_id: evidence.evidence_id.clone(),
        accept_forward_only: true,
    }
}

async fn set_evidence(storage: &ScopedStorage, evidence: &BootstrapScopeEvidence) {
    storage
        .put_raw(
            BOOTSTRAP_SCOPE_EVIDENCE_PATH,
            serde_json::to_vec(evidence)
                .expect("fixture evidence")
                .into(),
            WritePrecondition::None,
        )
        .await
        .expect("synthetic deployment authority evidence");
}

async fn orphan() -> (Fixture, OrphanRecovery) {
    let f = fixture();
    let activation = activate(&f.storage).await;
    f.storage
        .put_raw(
            &reservation_key(1),
            ORPHAN.into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("reserve fixture slot");
    let approval = install_scope_evidence(&f.storage, &activation).await;
    (f, approval)
}

async fn write_normal_marker(storage: &ScopedStorage, condition: WritePrecondition) {
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: ACTOR.into(),
            drain_attestation: "synthetic drain".into(),
            attested_at_ms: 1,
        },
    )
    .expect("fixture marker");
    storage
        .put_raw(
            FORMAT_MARKER_PATH,
            serde_json::to_vec(&marker)
                .expect("fixture marker bytes")
                .into(),
            condition,
        )
        .await
        .expect("write synthetic marker");
}

async fn install_scope_evidence(
    storage: &ScopedStorage,
    activation: &LedgerProtocolActivationV1,
) -> OrphanRecovery {
    let evidence = evidence(storage, activation, true);
    set_evidence(storage, &evidence).await;
    approval(&evidence)
}

async fn json(storage: &ScopedStorage, path: &str) -> Value {
    serde_json::from_slice(&storage.get_raw(path).await.expect("fixture bytes")).expect("json")
}

async fn stop_at(pause: &mut Paused, task: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(10), pause.arrived())
        .await
        .expect("checkpoint reached");
    task.abort();
    assert!(task.await.expect_err("crash stops task").is_cancelled());
}

async fn ordinary_crash(f: &Fixture, path: &str, contains: &str, after: bool) {
    let mut pause = f.backend.pause_matching_put(path, contains, after);
    let ledger = f.ledger.clone();
    let task = tokio::spawn(async move {
        panic!(
            "expected deterministic cut, got {:?}",
            ledger.bootstrap_metastore(&spec(), ACTOR, false).await
        );
    });
    stop_at(&mut pause, task).await;
}

async fn orphan_crash(
    f: &Fixture,
    approval: &OrphanRecovery,
    path: &str,
    contains: &str,
    after: bool,
) {
    let mut pause = f.backend.pause_matching_put(path, contains, after);
    let ledger = f.ledger.clone();
    let approval = approval.clone();
    let task = tokio::spawn(async move {
        panic!(
            "expected deterministic cut, got {:?}",
            ledger
                .recover_orphaned_metastore(&spec(), ACTOR, &approval)
                .await
        );
    });
    stop_at(&mut pause, task).await;
}

#[tokio::test]
async fn bootstrap_refuses_mixed_writers_unresolved_slot_and_changed_principal() {
    let f = fixture();
    let err = f
        .ledger
        .bootstrap_metastore(&spec(), ACTOR, false)
        .await
        .expect_err("no activation");
    assert!(err.to_string().contains(LEDGER_PROTOCOL_NOT_ACTIVE));
    assert!(f.backend.created_under("decision-audit/").is_empty());
    let (f, _) = orphan().await;
    f.storage
        .delete(BOOTSTRAP_SCOPE_EVIDENCE_PATH)
        .await
        .expect("remove synthetic closure to exercise ordinary unresolved error");
    let err = f
        .ledger
        .bootstrap_metastore(&spec(), ACTOR, false)
        .await
        .expect_err("orphan is unresolved");
    assert!(err.to_string().contains(LEDGER_RESERVATION_UNRESOLVED));
    assert!(
        f.storage
            .head_raw(BOOTSTRAP_RECEIPT_PATH)
            .await
            .expect("receipt")
            .is_none()
    );
    assert!(
        f.storage
            .head_raw(FORMAT_MARKER_PATH)
            .await
            .expect("marker")
            .is_none()
    );

    let f = fixture();
    activate(&f.storage).await;
    f.ledger
        .bootstrap_metastore(&spec(), ACTOR, false)
        .await
        .expect("bootstrap");
    let mut different = spec();
    different.principal = "other".into();
    let err = f
        .ledger
        .bootstrap_metastore(&different, ACTOR, false)
        .await
        .expect_err("exact principal");
    assert!(err.to_string().contains("bootstrap_principal_mismatch"));
}

#[tokio::test]
async fn bootstrap_resumes_each_receipt_boundary_and_projection() {
    for (path, phase, after) in [
        (BOOTSTRAP_RECEIPT_PATH, r#""phase":"prepared""#, false),
        (BOOTSTRAP_RECEIPT_PATH, r#""phase":"prepared""#, true),
        (
            BOOTSTRAP_RECEIPT_PATH,
            r#""phase":"events_committed""#,
            false,
        ),
        (
            BOOTSTRAP_RECEIPT_PATH,
            r#""phase":"events_committed""#,
            true,
        ),
        (POINTER, "", false),
        (POINTER, "", true),
        (BOOTSTRAP_RECEIPT_PATH, r#""phase":"committed""#, false),
        (BOOTSTRAP_RECEIPT_PATH, r#""phase":"committed""#, true),
    ] {
        let f = fixture();
        activate(&f.storage).await;
        ordinary_crash(&f, path, phase, after).await;
        let prior = f.ledger.load_events().await.expect("persisted prefix");
        let report = f
            .ledger
            .bootstrap_metastore(&spec(), ACTOR, false)
            .await
            .expect("resume");
        assert_eq!(report.last_event_sequence, Some(3));
        let events = f.ledger.load_events().await.expect("bootstrap events");
        assert_eq!(events.len(), 3);
        assert!(prior.iter().all(|event| events.contains(event)));
        assert!(events.iter().all(|event| !matches!(
            event.mutation,
            MetastoreMutation::PrincipalIdentityBound { .. }
        )));
        assert!(
            f.ledger
                .replay()
                .await
                .expect("state")
                .principal_bindings
                .is_empty()
        );
        let receipt = json(&f.storage, BOOTSTRAP_RECEIPT_PATH).await;
        assert_eq!(receipt["phase"], "committed");
        let outcome = DurableAuditSink::new(f.backend.clone());
        let attempt = outcome
            .load_attempt(
                &DecisionAuditScope::new(f.storage.scope()),
                receipt["attempt"].as_str().expect("attempt"),
            )
            .await
            .expect("attempt");
        assert_eq!(
            outcome.attempt_outcome(&attempt).await.expect("outcome"),
            Some(DecisionAuditOutcome::Committed)
        );
        assert_eq!(
            load_published_storage_governance(&f.storage)
                .await
                .expect("projection")
                .ledger_watermark,
            f.ledger
                .latest_watermark()
                .await
                .expect("watermark")
                .expect("present")
                .event_id
        );
        f.backend.assert_no_reservation_deletes();
    }
}

#[tokio::test]
async fn bootstrap_keeps_partial_prefix_and_replans_only_collided_suffix() {
    let f = fixture();
    activate(&f.storage).await;
    ordinary_crash(&f, BOOTSTRAP_RECEIPT_PATH, r#""applied":1"#, false).await;
    let original = json(&f.storage, BOOTSTRAP_RECEIPT_PATH).await;
    assert_eq!(f.ledger.load_events().await.expect("prefix").len(), 1);
    f.ledger
        .append_owned(&principal("fixture-other", 2, "fixture-other"))
        .await
        .expect("another event wins slot 2");
    f.ledger
        .bootstrap_metastore(&spec(), ACTOR, false)
        .await
        .expect("resume collided suffix");
    let committed = json(&f.storage, BOOTSTRAP_RECEIPT_PATH).await;
    let old = original["batch"]["events"]
        .as_array()
        .expect("original batch");
    let new = committed["batch"]["events"]
        .as_array()
        .expect("committed batch");
    assert_eq!(old.first(), new.first());
    for (i, (old, new)) in old.iter().zip(new).enumerate().skip(1) {
        let old: MetastoreEvent =
            serde_json::from_str(old.as_str().expect("original bytes")).expect("event");
        let new: MetastoreEvent =
            serde_json::from_str(new.as_str().expect("new bytes")).expect("event");
        assert_eq!(old.event_id, new.event_id);
        assert_eq!(old.mutation, new.mutation);
        assert_eq!(new.sequence, i as u64 + 2);
    }
    f.backend.assert_no_reservation_deletes();
}

#[tokio::test]
async fn bootstrap_explicit_recovery_requires_an_ineligible_recorded_principal() {
    let f = fixture();
    let activation = activate(&f.storage).await;
    set_evidence(&f.storage, &evidence(&f.storage, &activation, false)).await;
    let initial = f
        .ledger
        .bootstrap_metastore(&spec(), ACTOR, false)
        .await
        .expect("initial");
    let mut replacement = spec();
    replacement.principal = "fixture-replacement".into();
    let mut bound = principal("fixture-binding", 4, ADMIN);
    bound.mutation = MetastoreMutation::PrincipalIdentityBound {
        principal_id: ADMIN.into(),
        binding: spec().binding.expect("configuration"),
    };
    write_normal_marker(&f.storage, WritePrecondition::DoesNotExist).await;
    f.ledger
        .append_owned(&bound)
        .await
        .expect("fixture current binding");
    let error = f
        .ledger
        .bootstrap_metastore(&replacement, ACTOR, true)
        .await
        .expect_err("existing eligible admin");
    assert!(error.to_string().contains("still_eligible"), "{error}");
    let mut false_current_binding = replacement.clone();
    false_current_binding.binding = Some(IdentityBinding::new("https://different.invalid", "sub"));
    let error = f
        .ledger
        .bootstrap_metastore(&false_current_binding, ACTOR, true)
        .await
        .expect_err("replacement cannot supply its own current configuration");
    assert!(
        error
            .to_string()
            .contains("bootstrap_scope_evidence_mismatch")
    );
    assert_eq!(
        f.ledger
            .load_events()
            .await
            .expect("no replacement effects")
            .len(),
        4
    );
    let mut disable = principal("fixture-disable", 5, ADMIN);
    if let MetastoreMutation::PrincipalUpserted(record) = &mut disable.mutation {
        record.lifecycle_state = LifecycleState::Disabled;
    }
    f.ledger
        .append_owned(&disable)
        .await
        .expect("fixture disable");
    assert!(
        f.ledger
            .bootstrap_metastore(&spec(), ACTOR, false)
            .await
            .expect_err("inactive repeat")
            .to_string()
            .contains("ineligible")
    );
    let report = f
        .ledger
        .bootstrap_metastore(&replacement, ACTOR, true)
        .await
        .expect("explicit recovery");
    assert_ne!(report.receipt_id, initial.receipt_id);
    assert_eq!(
        report,
        f.ledger
            .bootstrap_metastore(&replacement, ACTOR, true)
            .await
            .expect("new receipt retry")
    );
    let state = f.ledger.replay().await.expect("state");
    assert_eq!(
        state.principal_bindings.get(&replacement.principal),
        replacement.binding.as_ref()
    );
    assert_eq!(
        state
            .principals
            .get(ADMIN)
            .expect("prior principal")
            .lifecycle_state,
        LifecycleState::Disabled
    );
}

#[tokio::test]
async fn orphan_recovery_resumes_before_and_after_each_checkpoint_and_before_watermark() {
    for (path, contains, after) in (1..=4)
        .flat_map(|n| {
            [false, true].map(|after| {
                (
                    ORPHAN_RECOVERY_RECEIPT_PATH.to_string(),
                    format!(r#""checkpoint":{n}"#),
                    after,
                )
            })
        })
        .chain([
            (LATEST.to_string(), String::new(), false),
            (
                BOOTSTRAP_RECEIPT_PATH.to_string(),
                r#""applied":1"#.into(),
                true,
            ),
            (
                ORPHAN_RECOVERY_RECEIPT_PATH.to_string(),
                r#""applied":1"#.into(),
                true,
            ),
        ])
    {
        let (f, approval) = orphan().await;
        orphan_crash(&f, &approval, &path, &contains, after).await;
        let before = f.ledger.load_events().await.expect("prefix");
        assert!(
            !f.ledger
                .bootstrap_metastore(&spec(), ACTOR, false)
                .await
                .expect_err("ordinary lane closed")
                .to_string()
                .is_empty()
        );
        let report = f
            .ledger
            .recover_orphaned_metastore(&spec(), ACTOR, &approval)
            .await
            .unwrap_or_else(|error| panic!("resume at {path} {contains} after={after}: {error}"));
        assert_eq!(report.recovered_sequence, 1);
        assert_eq!(report.watermark.sequence, 5);
        let marker = load_format_marker(&f.storage)
            .await
            .expect("read marker")
            .expect("exists");
        assert!(
            matches!(marker.mode, MarkerMode::Recovery { sequence: 1, event_id, .. } if event_id == ORPHAN)
        );
        let events = f.ledger.load_events().await.expect("events");
        assert_eq!(events.len(), 5);
        assert!(before.iter().all(|event| events.contains(event)));
        let state = f.ledger.replay().await.expect("state");
        assert_eq!(state.principal_bindings.get(ADMIN), spec().binding.as_ref());
        assert_eq!(state.grants.len(), 2);
        let record = json(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await;
        assert_eq!(record["checkpoint"], 4);
        assert_eq!(record["committed"], true);
        let attempts = record["attempts"].as_array().expect("steps");
        let sink = DurableAuditSink::new(f.backend.clone());
        for id in attempts
            .iter()
            .chain(std::iter::once(&record["transition_attempt"]))
        {
            let attempt = sink
                .load_attempt(
                    &DecisionAuditScope::new(f.storage.scope()),
                    id.as_str().expect("id"),
                )
                .await
                .expect("acknowledged");
            assert_eq!(attempt.fields().reason, "orphaned_slot_recovery");
            assert_eq!(
                sink.attempt_outcome(&attempt).await.expect("outcome"),
                Some(DecisionAuditOutcome::Committed)
            );
        }
        assert_eq!(f.backend.creates_of(FORMAT_MARKER_PATH), 1);
        assert_eq!(f.backend.creates_of(&event_key(ORPHAN)), 1);
        assert_eq!(
            report,
            f.ledger
                .recover_orphaned_metastore(&spec(), ACTOR, &approval)
                .await
                .expect("terminal retry")
        );
        f.backend.assert_no_reservation_deletes();
    }
}

#[tokio::test]
async fn orphan_recovery_refuses_missing_or_changed_deployment_controls() {
    let (f, good) = orphan().await;
    let current: BootstrapScopeEvidence =
        serde_json::from_value(json(&f.storage, BOOTSTRAP_SCOPE_EVIDENCE_PATH).await)
            .expect("current evidence");
    f.storage
        .delete(BOOTSTRAP_SCOPE_EVIDENCE_PATH)
        .await
        .expect("remove synthetic close evidence");
    f.ledger
        .recover_orphaned_metastore(&spec(), ACTOR, &good)
        .await
        .expect_err("missing independent evidence");
    for bad in [
        BootstrapScopeEvidence {
            scope_closed: false,
            ..current.clone()
        },
        BootstrapScopeEvidence {
            privileged_apis_closed: false,
            ..current.clone()
        },
        BootstrapScopeEvidence {
            drained_at_ms: Some(1),
            ..current.clone()
        },
    ] {
        set_evidence(&f.storage, &bad).await;
        f.ledger
            .recover_orphaned_metastore(&spec(), ACTOR, &good)
            .await
            .expect_err("refuse bad deployment evidence");
    }
    set_evidence(&f.storage, &current).await;
    for bad in [
        OrphanRecovery {
            accept_forward_only: false,
            ..good.clone()
        },
        OrphanRecovery {
            deployment_id: "old-deployment".into(),
            ..good.clone()
        },
        OrphanRecovery {
            activation_id: "old-activation".into(),
            ..good.clone()
        },
        OrphanRecovery {
            evidence_id: "different-closure".into(),
            ..good.clone()
        },
    ] {
        f.ledger
            .recover_orphaned_metastore(&spec(), ACTOR, &bad)
            .await
            .expect_err("fail closed");
    }
    assert!(
        f.storage
            .head_raw(ORPHAN_RECOVERY_RECEIPT_PATH)
            .await
            .expect("receipt")
            .is_none()
    );
}

#[tokio::test]
async fn orphan_recovery_refuses_compatible_filler_and_different_marker() {
    let (f, good) = orphan().await;
    let f2 = fixture();
    let activation = activate(&f2.storage).await;
    let good2 = install_scope_evidence(&f2.storage, &activation).await;
    f2.ledger
        .append_owned(&principal("fixture-prior", 1, "prior"))
        .await
        .expect("prior state");
    f2.storage
        .put_raw(
            &reservation_key(2),
            ORPHAN.into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("reserve");
    let error = f2
        .ledger
        .recover_orphaned_metastore(&spec(), ACTOR, &good2)
        .await
        .expect_err("compatible filler");
    assert!(
        error.to_string().contains("compatible_filler_exists"),
        "{error}"
    );

    orphan_crash(&f, &good, FORMAT_MARKER_PATH, "", true).await;
    let mut changed = spec();
    changed.binding = Some(IdentityBinding::new("https://different.invalid", "sub"));
    f.ledger
        .recover_orphaned_metastore(&changed, ACTOR, &good)
        .await
        .expect_err("changed configuration");
    write_normal_marker(&f.storage, WritePrecondition::None).await;
    let error = f
        .ledger
        .recover_orphaned_metastore(&spec(), ACTOR, &good)
        .await
        .expect_err("wrong durable marker");
    assert!(error.to_string().contains("marker_mismatch"), "{error}");
    assert!(
        f.storage
            .head_raw(&event_key(ORPHAN))
            .await
            .expect("filler")
            .is_none()
    );
}

#[cfg(feature = "test-utils")]
#[tokio::test]
async fn tenant_bootstrap_uses_named_cut_and_never_creates_local_principals() {
    use arco_catalog::metastore::ledger::bootstrap::NamedIdentityCut;
    use arco_catalog::state_store::identity_probe::{IdentityMutation, PrincipalIdentityStore};
    use arco_core::IdentityStorage;

    let backend = Arc::new(SlotBackend::default());
    let scope = ControlPlaneScope::new(TENANT, WORKSPACE, "fixture-metastore").expect("scope");
    let storage =
        ScopedStorage::new_metastore_scoped(backend.clone(), &scope).expect("scoped storage");
    let ledger = MetastoreLedger::new(storage.clone()).expect("ledger");
    let identities = PrincipalIdentityStore::new(
        IdentityStorage::new(backend.clone(), TENANT).expect("tenant identity"),
    )
    .expect("identity writer fixture");
    let activation = activate(&storage).await;
    let error = ledger
        .bootstrap_metastore(&spec(), ACTOR, false)
        .await
        .expect_err("missing cut");
    assert!(error.to_string().contains("identity_authority_required"));
    let (admin, token) = identities
        .commit(
            IdentityMutation::Onboard {
                name: "fixture tenant admin".into(),
                kind: PrincipalKind::User,
                issuer: "https://fixture.invalid".into(),
                subject: "fixture-user".into(),
            },
            None,
        )
        .await
        .expect("synthetic tenant admin");
    let mut spec = spec();
    spec.principal = admin.principal_id;
    spec.identity_cut = Some(NamedIdentityCut {
        manifest_id: token.authority_manifest_id().into(),
        sequence: token.logical_sequence(),
    });
    let mut unknown_cut = spec.clone();
    unknown_cut.identity_cut.as_mut().expect("cut").manifest_id = "wrong-named-cut".into();
    let error = ledger
        .bootstrap_metastore(&unknown_cut, ACTOR, false)
        .await
        .expect_err("exact cut required");
    assert!(
        error
            .to_string()
            .contains("bootstrap_identity_cut_not_found")
    );
    identities
        .commit(
            IdentityMutation::Create {
                name: "unrelated identity".into(),
                kind: PrincipalKind::User,
            },
            None,
        )
        .await
        .expect("later, unrelated identity cut");
    let prefix = "tenant=tenant1/identity/";
    let identity_before = backend.inner.list(prefix).await.expect("identity objects");
    let recovery = install_scope_evidence(&storage, &activation).await;
    storage
        .put_raw(
            &reservation_key(1),
            ORPHAN.into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("orphan");
    let result = ledger
        .recover_orphaned_metastore(&spec, ACTOR, &recovery)
        .await
        .expect("tenant orphan recovery");
    assert_eq!(result.watermark.sequence, 4);
    let state = ledger.replay().await.expect("tenant grants");
    assert!(state.principals.is_empty());
    assert_eq!(
        state.principal_bindings.get(&spec.principal),
        spec.binding.as_ref()
    );
    assert_eq!(state.grants.len(), 2);
    for grant in state.grants.values() {
        let cut = grant.identity_cut.as_ref().expect("named cut evidence");
        assert_eq!(cut.identity_manifest_id, token.authority_manifest_id());
        assert_eq!(cut.identity_sequence, token.logical_sequence());
        assert_eq!(grant.principal_id, spec.principal);
    }
    let identity_after = backend
        .inner
        .list(prefix)
        .await
        .expect("identity objects after");
    assert_eq!(identity_before.len(), identity_after.len());
    assert!(
        identity_before
            .iter()
            .zip(identity_after)
            .all(|(before, after)| {
                before.path == after.path && before.version == after.version
            })
    );
}

#[tokio::test]
async fn orphan_recovery_leaves_populated_null_parent_catalog_unchanged() {
    use arco_catalog::parquet_util::NamespaceRecord;
    use arco_catalog::tier1_events::CatalogDdlEvent;
    use arco_catalog::{CatalogReader, Tier1Compactor, Tier1Writer};
    use arco_core::CatalogDomain;
    let (f, approval) = orphan().await;
    let writer = Tier1Writer::new(f.storage.clone());
    writer.initialize().await.expect("catalog initialize");
    let guard = writer
        .acquire_lock(Duration::from_secs(30), 1)
        .await
        .expect("fixture lock");
    let namespace = NamespaceRecord {
        id: "018f0000-0000-7000-8000-000000000001".into(),
        catalog_id: None,
        name: "legacy".into(),
        description: None,
        properties_json: None,
        storage_root: None,
        created_at: 1,
        updated_at: 1,
        owner_principal_id: None,
    };
    let event = CatalogDdlEvent::NamespaceCreated { namespace };
    let id = writer
        .append_ledger_event(&guard, CatalogDomain::Catalog, &event, ACTOR)
        .await
        .expect("synthetic legacy event");
    Tier1Compactor::new(f.storage.clone())
        .sync_compact(
            "catalog",
            vec![format!("ledger/catalog/{id}.json")],
            guard.fencing_token().sequence(),
        )
        .await
        .expect("publish null-parent namespace");
    guard.release().await.expect("release fixture lock");
    let reader = CatalogReader::new(f.storage.clone());
    let before = reader.list_namespaces().await.expect("legacy catalog");
    assert_eq!(before.len(), 1);
    assert!(
        before
            .first()
            .expect("legacy namespace")
            .catalog_id
            .is_none()
    );
    f.ledger
        .recover_orphaned_metastore(&spec(), ACTOR, &approval)
        .await
        .expect("exit with legacy layout unchanged");
    let after = reader
        .list_namespaces()
        .await
        .expect("legacy catalog after recovery");
    assert_eq!(after.len(), 1);
    assert_eq!(
        after.first().expect("legacy namespace").id,
        before.first().expect("legacy namespace").id
    );
    assert!(
        after
            .first()
            .expect("legacy namespace")
            .catalog_id
            .is_none()
    );
}

#[tokio::test]
async fn orphan_recovery_refuses_existing_intent_or_event_and_audit_failures() {
    for existing in [
        "intent",
        "event",
        "decision-audit/v1/attempts/",
        "decision-audit/v1/probes/",
    ] {
        let (f, approval) = orphan().await;
        let candidate = principal(ORPHAN, 1, "fixture-historical-owner");
        match existing {
            "intent" => {
                let intent = MetastoreSlotIntentV1::new(
                    f.storage.scope(),
                    &candidate,
                    String::from_utf8(event_bytes(&candidate).to_vec()).expect("fixture JSON"),
                )
                .expect("fixture intent");
                f.storage
                    .put_raw(
                        &metastore_slot_intent_path(1),
                        serde_json::to_vec_pretty(&intent)
                            .expect("fixture intent bytes")
                            .into(),
                        WritePrecondition::DoesNotExist,
                    )
                    .await
                    .expect("fixture intent");
            }
            "event" => {
                f.storage
                    .put_raw(
                        &event_key(ORPHAN),
                        event_bytes(&candidate),
                        WritePrecondition::DoesNotExist,
                    )
                    .await
                    .expect("fixture event");
            }
            prefix => f.backend.inject(Fault::FailPut, prefix),
        }
        f.ledger
            .recover_orphaned_metastore(&spec(), ACTOR, &approval)
            .await
            .expect_err(existing);
        assert!(
            f.storage
                .head_raw(FORMAT_MARKER_PATH)
                .await
                .expect("marker")
                .is_none()
        );
        assert!(
            f.storage
                .head_raw(ORPHAN_RECOVERY_RECEIPT_PATH)
                .await
                .expect("no receipt")
                .is_none()
        );
    }

    let (f, approval) = orphan().await;
    f.backend
        .inject(Fault::FailPut, "decision-audit/v1/outcomes/");
    f.ledger
        .recover_orphaned_metastore(&spec(), ACTOR, &approval)
        .await
        .expect_err("marker outcome did not acknowledge");
    let record = json(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await;
    assert_eq!(record["checkpoint"], 0);
    assert!(
        f.storage
            .head_raw(FORMAT_MARKER_PATH)
            .await
            .expect("marker")
            .is_some()
    );
    assert!(
        f.storage
            .head_raw(&event_key(ORPHAN))
            .await
            .expect("filler")
            .is_none()
    );
    f.ledger
        .recover_orphaned_metastore(&spec(), ACTOR, &approval)
        .await
        .expect("adopt exact effect and publish missing outcome");
    assert_eq!(f.backend.creates_of(FORMAT_MARKER_PATH), 1);
}

#[tokio::test]
async fn bootstrap_declarative_grants_are_opt_in_and_binding_is_post_marker_only() {
    use arco_catalog::metastore::events::CatalogObjectRecord;
    use arco_catalog::metastore::ledger::bootstrap::StarterGrant;
    let f = fixture();
    activate(&f.storage).await;
    let binding = MetastoreEvent::new_scoped(
        &scope(),
        "pre-marker-binding",
        1,
        MetastoreMutation::PrincipalIdentityBound {
            principal_id: ADMIN.into(),
            binding: spec().binding.expect("fixture configuration"),
        },
    );
    f.ledger
        .append_owned(&binding)
        .await
        .expect_err("binding format is gated");
    let mut config = spec();
    config.break_glass.push("fixture-break-glass".into());
    config.probe_principals.push("fixture-probe".into());
    config.starter_grants.push(StarterGrant {
        principal: "fixture-probe".into(),
        object_id: "fixture-catalog-id".into(),
        privilege: "CREATE_SCHEMA".into(),
    });
    f.ledger
        .bootstrap_metastore(&config, ACTOR, false)
        .await
        .expect_err("starter grant requires an active target");
    let object = MetastoreEvent::new_scoped(
        &scope(),
        "fixture-catalog",
        1,
        MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
            object_id: "fixture-catalog-id".into(),
            object_type: "CATALOG".into(),
            qualified_name: "fixture-catalog".into(),
            owner: ACTOR.into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        }),
    );
    f.ledger
        .append_owned(&object)
        .await
        .expect("fixture target");
    f.ledger
        .bootstrap_metastore(&config, ACTOR, false)
        .await
        .expect("declarative bootstrap");
    let state = f.ledger.replay().await.expect("state");
    assert_eq!(state.principals.len(), 3);
    assert!(state.principal_bindings.is_empty());
    assert_eq!(state.grants.len(), 5);
    assert!(
        state
            .grants
            .values()
            .filter(|grant| grant.principal_id == "fixture-probe")
            .all(|grant| grant.privilege == "CREATE_SCHEMA"
                && grant.object_id == "fixture-catalog-id")
    );
}

#[tokio::test]
async fn orphan_recovery_refuses_watermark_regression_and_ordinary_repair_cannot_bypass_it() {
    let (f, approval) = orphan().await;
    orphan_crash(
        &f,
        &approval,
        ORPHAN_RECOVERY_RECEIPT_PATH,
        r#""checkpoint":1"#,
        true,
    )
    .await;
    f.ledger
        .repair_slots(ACTOR)
        .await
        .expect_err("dedicated recovery owns post-marker filler");
    assert!(
        f.storage
            .head_raw(&event_key(ORPHAN))
            .await
            .expect("unchanged")
            .is_none()
    );
    orphan_crash(
        &f,
        &approval,
        ORPHAN_RECOVERY_RECEIPT_PATH,
        r#""checkpoint":2"#,
        true,
    )
    .await;
    f.storage
        .delete(LATEST)
        .await
        .expect("synthetic missing watermark");
    let error = f
        .ledger
        .recover_orphaned_metastore(&spec(), ACTOR, &approval)
        .await
        .expect_err("recorded progress may not regress");
    assert!(error.to_string().contains("watermark_regressed"), "{error}");
    assert!(
        f.storage
            .head_raw(BOOTSTRAP_RECEIPT_PATH)
            .await
            .expect("no bootstrap")
            .is_none()
    );
}

#[tokio::test]
async fn ordinary_receipt_stops_at_a_marker_and_orphan_stops_if_its_fence_lifts() {
    let f = fixture();
    activate(&f.storage).await;
    ordinary_crash(&f, BOOTSTRAP_RECEIPT_PATH, r#""applied":1"#, true).await;
    write_normal_marker(&f.storage, WritePrecondition::DoesNotExist).await;
    let error = f
        .ledger
        .bootstrap_metastore(&spec(), ACTOR, false)
        .await
        .expect_err("must not write stage 1 after stage 3");
    assert!(
        error
            .to_string()
            .contains("bootstrap_receipt_format_changed"),
        "{error}"
    );
    assert_eq!(f.ledger.load_events().await.expect("prefix").len(), 1);

    let (f, approval) = orphan().await;
    orphan_crash(
        &f,
        &approval,
        ORPHAN_RECOVERY_RECEIPT_PATH,
        r#""checkpoint":1"#,
        true,
    )
    .await;
    let mut reopened: BootstrapScopeEvidence =
        serde_json::from_value(json(&f.storage, BOOTSTRAP_SCOPE_EVIDENCE_PATH).await)
            .expect("fixture evidence");
    reopened.scope_closed = false;
    set_evidence(&f.storage, &reopened).await;
    f.ledger
        .recover_orphaned_metastore(&spec(), ACTOR, &approval)
        .await
        .expect_err("scope fence lifted");
    assert!(
        f.storage
            .head_raw(&event_key(ORPHAN))
            .await
            .expect("filler")
            .is_none()
    );
}
