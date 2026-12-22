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

const OUTCOMES: &str = "decision-audit/v1/outcomes/";

async fn object_version_and_bytes(storage: &ScopedStorage, path: &str) -> Option<(String, Bytes)> {
    let meta = storage.head_raw(path).await.expect("object metadata")?;
    Some((
        meta.version,
        storage.get_raw(path).await.expect("object bytes"),
    ))
}

async fn assert_outcomes_preserved(
    f: &Fixture,
    snapshots: &BTreeMap<String, (String, Bytes)>,
    total: usize,
) {
    let outcomes = f.backend.created_under(OUTCOMES);
    assert_eq!(
        outcomes.len(),
        total,
        "exactly one outcome per logical attempt"
    );
    assert_eq!(
        outcomes
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        total
    );
    for (path, witness) in snapshots {
        assert_eq!(
            object_version_and_bytes(&f.storage, path).await.as_ref(),
            Some(witness)
        );
    }
}

async fn outcome_snapshots(f: &Fixture) -> BTreeMap<String, (String, Bytes)> {
    let mut snapshots = BTreeMap::new();
    for path in f.backend.created_under(OUTCOMES) {
        let bytes = object_version_and_bytes(&f.storage, &path)
            .await
            .expect("durable outcome");
        assert!(snapshots.insert(path, bytes).is_none());
    }
    snapshots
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
        let audited = outcome_snapshots(&f).await;
        if phase == r#""phase":"committed""# {
            assert_eq!(
                audited.len(),
                1,
                "the exact outcome is durable before receipt CAS"
            );
        }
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
        assert_outcomes_preserved(&f, &audited, 1).await;
        assert_eq!(f.backend.created_under("ledger/metastore/").len(), 3);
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

async fn assert_replacement_refused_without_writes(
    f: &Fixture,
    replacement: &BootstrapSpec,
    reason: &str,
) {
    let put_count = f.backend.creates.lock().expect("puts").len();
    let delete_count = f.backend.deletes.lock().expect("deletes").len();
    let error = f
        .ledger
        .bootstrap_metastore(replacement, ACTOR, true)
        .await
        .expect_err("replacement must be refused");
    assert!(error.to_string().contains(reason), "{error}");
    assert_eq!(f.backend.creates.lock().expect("puts").len(), put_count);
    assert_eq!(
        f.backend.deletes.lock().expect("deletes").len(),
        delete_count
    );
}

#[tokio::test]
async fn bootstrap_recovery_refuses_active_workspace_incumbent_with_manage_without_binding() {
    let f = fixture();
    let activation = activate(&f.storage).await;
    set_evidence(&f.storage, &evidence(&f.storage, &activation, false)).await;
    f.ledger
        .bootstrap_metastore(&spec(), ACTOR, false)
        .await
        .expect("incumbent");
    let mut replacement = spec();
    replacement.principal = "fixture-replacement".into();
    assert_replacement_refused_without_writes(&f, &replacement, "still_eligible").await;

    write_normal_marker(&f.storage, WritePrecondition::DoesNotExist).await;
    assert_replacement_refused_without_writes(&f, &replacement, "binding_unproven").await;
}

#[cfg(feature = "test-utils")]
#[tokio::test]
async fn bootstrap_recovery_refuses_active_tenant_incumbent_with_manage_without_binding() {
    use arco_catalog::metastore::ledger::bootstrap::NamedIdentityCut;
    use arco_catalog::state_store::identity_probe::{IdentityMutation, PrincipalIdentityStore};
    use arco_core::IdentityStorage;

    let backend = Arc::new(SlotBackend::default());
    let scope = ControlPlaneScope::new(TENANT, WORKSPACE, "fixture-metastore").expect("scope");
    let storage =
        ScopedStorage::new_metastore_scoped(backend.clone(), &scope).expect("scoped storage");
    let ledger = MetastoreLedger::new(storage.clone()).expect("ledger");
    let authority = PrincipalIdentityStore::new(
        IdentityStorage::new(backend.clone(), TENANT).expect("tenant identity"),
    )
    .expect("identity writer fixture");
    let f = Fixture {
        backend,
        storage,
        ledger,
    };
    let activation = activate(&f.storage).await;
    set_evidence(&f.storage, &evidence(&f.storage, &activation, false)).await;
    let (incumbent, _) = authority
        .commit(
            IdentityMutation::Create {
                name: "synthetic incumbent".into(),
                kind: PrincipalKind::User,
            },
            None,
        )
        .await
        .expect("incumbent identity");
    let (candidate, token) = authority
        .commit(
            IdentityMutation::Create {
                name: "synthetic candidate".into(),
                kind: PrincipalKind::User,
            },
            None,
        )
        .await
        .expect("candidate identity");

    let mut initial = spec();
    initial.principal = incumbent.principal_id.clone();
    initial.identity_cut = Some(NamedIdentityCut {
        manifest_id: token.authority_manifest_id().into(),
        sequence: token.logical_sequence(),
    });
    f.ledger
        .bootstrap_metastore(&initial, ACTOR, false)
        .await
        .expect("bootstrap incumbent");
    let mut replacement = initial;
    replacement.principal = candidate.principal_id;
    assert_replacement_refused_without_writes(&f, &replacement, "still_eligible").await;

    authority
        .commit(
            IdentityMutation::Disable {
                principal_id: incumbent.principal_id,
            },
            None,
        )
        .await
        .expect("disable fixture incumbent in current identity");
    f.ledger
        .bootstrap_metastore(&replacement, ACTOR, true)
        .await
        .expect("proven tenant disable");
}

#[tokio::test]
async fn bootstrap_recovery_allows_pre_marker_deleted_incumbent_or_loss_of_manage() {
    for deleted in [true, false] {
        let f = fixture();
        let activation = activate(&f.storage).await;
        set_evidence(&f.storage, &evidence(&f.storage, &activation, false)).await;
        f.ledger
            .bootstrap_metastore(&spec(), ACTOR, false)
            .await
            .expect("bootstrap incumbent");

        let mut state = f.ledger.replay().await.expect("bootstrap grants");
        let mut change = principal("fixture-ineligibility", 4, ADMIN);
        if deleted {
            let mut record = state.principals.remove(ADMIN).expect("incumbent");
            record.lifecycle_state = LifecycleState::Deleted;
            change.mutation = MetastoreMutation::PrincipalUpserted(record);
        } else {
            let mut grant = state
                .grants
                .into_values()
                .find(|grant| grant.privilege == "MANAGE")
                .expect("manage grant");
            grant.lifecycle_state = LifecycleState::Deleted;
            change.mutation = MetastoreMutation::GrantUpserted(grant);
        }
        f.ledger
            .append_owned(&change)
            .await
            .expect("fixture ineligibility");

        let mut replacement = spec();
        replacement.principal = "fixture-replacement".into();
        f.ledger
            .bootstrap_metastore(&replacement, ACTOR, true)
            .await
            .expect("proven ineligibility");
        let state = f.ledger.replay().await.expect("replacement");
        assert!(state.principal_bindings.is_empty());
        assert!(
            state
                .grants
                .into_values()
                .any(|grant| grant.principal_id == replacement.principal
                    && grant.privilege == "MANAGE"
                    && grant.lifecycle_state == LifecycleState::Active)
        );
    }
}

#[tokio::test]
async fn bootstrap_recovery_requires_proven_binding_drift_and_counts_metastore_ownership() {
    use arco_catalog::metastore::events::CatalogObjectRecord;

    let f = fixture();
    let activation = activate(&f.storage).await;
    let mut controls = evidence(&f.storage, &activation, false);
    set_evidence(&f.storage, &controls).await;
    f.ledger
        .bootstrap_metastore(&spec(), ACTOR, false)
        .await
        .expect("bootstrap incumbent");
    let mut grant = f
        .ledger
        .replay()
        .await
        .expect("bootstrap grants")
        .grants
        .into_values()
        .find(|grant| grant.privilege == "MANAGE")
        .expect("incumbent grant");
    grant.lifecycle_state = LifecycleState::Deleted;
    let revoke = MetastoreEvent::new_scoped(
        &scope(),
        "fixture-revoke",
        4,
        MetastoreMutation::GrantUpserted(grant),
    );
    f.ledger
        .append_owned(&revoke)
        .await
        .expect("remove direct grant");
    let root = MetastoreEvent::new_scoped(
        &scope(),
        "fixture-owner",
        5,
        MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
            object_id: WORKSPACE.into(),
            object_type: "METASTORE".into(),
            qualified_name: WORKSPACE.into(),
            owner: ADMIN.into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 5,
            properties: BTreeMap::new(),
        }),
    );
    f.ledger.append_owned(&root).await.expect("owner of record");
    let mut replacement = spec();
    replacement.principal = "fixture-replacement".into();
    assert_replacement_refused_without_writes(&f, &replacement, "still_eligible").await;

    write_normal_marker(&f.storage, WritePrecondition::DoesNotExist).await;
    let binding = MetastoreEvent::new_scoped(
        &scope(),
        "fixture-binding",
        6,
        MetastoreMutation::PrincipalIdentityBound {
            principal_id: ADMIN.into(),
            binding: controls.binding.clone(),
        },
    );
    f.ledger
        .append_owned(&binding)
        .await
        .expect("durable incumbent binding");
    assert_replacement_refused_without_writes(&f, &replacement, "still_eligible").await;
    controls.binding = IdentityBinding::new("https://current.fixture.invalid", "principal");
    controls.evidence_id = "fixture-current-evidence".into();
    set_evidence(&f.storage, &controls).await;
    replacement.binding = Some(controls.binding);
    f.ledger
        .bootstrap_metastore(&replacement, ACTOR, true)
        .await
        .expect("recorded binding differs from independently verified current configuration");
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

async fn assert_committed_recovery_audit(f: &Fixture) {
    let record = json(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await;
    assert_eq!(record.get("checkpoint").and_then(Value::as_u64), Some(4));
    assert_eq!(record.get("committed").and_then(Value::as_bool), Some(true));
    let attempts = record
        .get("attempts")
        .and_then(Value::as_array)
        .expect("steps");
    let sink = DurableAuditSink::new(f.backend.clone());
    for id in attempts.iter().chain(std::iter::once(
        record
            .get("transition_attempt")
            .expect("transition attempt"),
    )) {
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
            (
                ORPHAN_RECOVERY_RECEIPT_PATH.to_string(),
                r#""committed":true"#.into(),
                false,
            ),
            (
                ORPHAN_RECOVERY_RECEIPT_PATH.to_string(),
                r#""committed":true"#.into(),
                true,
            ),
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
        let audited = outcome_snapshots(&f).await;
        if let Some(index) = contains.strip_prefix(r#""checkpoint":"#) {
            let step = index.parse::<usize>().expect("checkpoint index");
            assert_eq!(audited.len(), step + usize::from(step >= 3));
        }
        if contains == r#""committed":true"# {
            assert_eq!(
                audited.len(),
                6,
                "transition outcome precedes terminal receipt CAS"
            );
        }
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
        assert_committed_recovery_audit(&f).await;
        assert_eq!(f.backend.creates_of(FORMAT_MARKER_PATH), 1);
        assert_eq!(f.backend.creates_of(&event_key(ORPHAN)), 1);
        assert_eq!(
            report,
            f.ledger
                .recover_orphaned_metastore(&spec(), ACTOR, &approval)
                .await
                .expect("terminal retry")
        );
        assert_outcomes_preserved(&f, &audited, 6).await;
        assert_eq!(f.backend.created_under("ledger/metastore/").len(), 5);
        f.backend.assert_no_reservation_deletes();
    }
}

#[tokio::test]
async fn orphan_filler_restarts_before_and_after_each_owned_write() {
    let intent_path = metastore_slot_intent_path(1);
    let filler_path = event_key(ORPHAN);
    for path in [&intent_path, PENDING, &filler_path, LATEST] {
        for after in [false, true] {
            let (f, approval) = orphan().await;
            let evidence =
                object_version_and_bytes(&f.storage, BOOTSTRAP_SCOPE_EVIDENCE_PATH).await;
            orphan_crash(&f, &approval, path, "", after).await;
            let receipt = json(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await;
            assert_eq!(receipt["checkpoint"], 1, "{path} after={after}");
            let intended = receipt["filler"].as_str().expect("exact expected filler");
            let landed_intent = object_version_and_bytes(&f.storage, &intent_path).await;
            let landed_pending = object_version_and_bytes(&f.storage, PENDING).await;
            let landed_filler = object_version_and_bytes(&f.storage, &filler_path).await;
            let landed_latest = f.ledger.inspect_head().await.expect("raw head").watermark;
            assert_eq!(
                object_version_and_bytes(&f.storage, path).await.is_some(),
                after
            );
            assert_eq!(
                landed_latest.as_ref().map(|mark| mark.sequence),
                (path == LATEST && after).then_some(1)
            );

            // Stop the retry at its first bootstrap intent, after the filler
            // checkpoint but before later events can advance pending.
            orphan_crash(&f, &approval, &metastore_slot_intent_path(2), "", false).await;
            let intent = object_version_and_bytes(&f.storage, &intent_path)
                .await
                .expect("intent");
            let pending = object_version_and_bytes(&f.storage, PENDING)
                .await
                .expect("pending");
            let filler = object_version_and_bytes(&f.storage, &filler_path)
                .await
                .expect("filler");
            let mark = f
                .ledger
                .inspect_head()
                .await
                .expect("raw head")
                .watermark
                .expect("settled");
            assert_eq!(mark.sequence, 1);
            assert_eq!(mark.event_id, ORPHAN);
            assert_eq!(
                serde_json::from_slice::<MetastoreLedgerWatermark>(&pending.1).expect("pending"),
                mark
            );
            assert_eq!(
                MetastoreSlotIntentV1::decode(&intent.1, f.storage.scope(), 1)
                    .expect("intent")
                    .event_json,
                intended
            );
            assert_eq!(filler.1.as_ref(), intended.as_bytes());
            for (before, current) in [
                (landed_intent, intent),
                (landed_pending, pending),
                (landed_filler, filler),
            ] {
                if let Some(before) = before {
                    assert_eq!(
                        before, current,
                        "idempotent adoption did not overwrite {path}"
                    );
                }
            }

            let report = f
                .ledger
                .recover_orphaned_metastore(&spec(), ACTOR, &approval)
                .await
                .expect("finish from exact filler");
            assert_eq!(report.recovered_sequence, 1);
            assert_eq!(report.watermark.sequence, 5);
            assert_eq!(f.backend.creates_of(&intent_path), 1);
            assert_eq!(f.backend.creates_of(&filler_path), 1);
            assert_eq!(
                object_version_and_bytes(&f.storage, BOOTSTRAP_SCOPE_EVIDENCE_PATH).await,
                evidence
            );
            assert!(
                f.ledger
                    .bootstrap_metastore(&spec(), ACTOR, false)
                    .await
                    .is_err()
            );
        }
    }
}

#[tokio::test]
async fn orphan_prepared_before_marker_is_not_repaired_in_the_ordinary_lane() {
    let (f, approval) = orphan().await;
    orphan_crash(&f, &approval, FORMAT_MARKER_PATH, "", false).await;
    let prepared = object_version_and_bytes(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await;
    assert!(prepared.is_some());
    assert!(
        object_version_and_bytes(&f.storage, FORMAT_MARKER_PATH)
            .await
            .is_none()
    );

    let report = f.ledger.repair_slots(ACTOR).await.expect("audited refusal");
    assert_eq!(
        report.outcome,
        MetastoreLedgerSlotRepairOutcome::Orphaned {
            sequence: 1,
            event_id: ORPHAN.into(),
        }
    );
    assert!(report.actions.is_empty());
    assert_eq!(
        object_version_and_bytes(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await,
        prepared
    );
    for path in [
        metastore_slot_intent_path(1),
        event_key(ORPHAN),
        LATEST.into(),
        FORMAT_MARKER_PATH.into(),
    ] {
        assert!(object_version_and_bytes(&f.storage, &path).await.is_none());
    }
}

#[tokio::test]
async fn bootstrap_receipt_refuses_inconsistent_outcome_or_projection() {
    for missing_effect in [false, true] {
        let f = fixture();
        activate(&f.storage).await;
        ordinary_crash(&f, BOOTSTRAP_RECEIPT_PATH, r#""phase":"committed""#, false).await;
        let outcomes = outcome_snapshots(&f).await;
        let (path, (_, bytes)) = outcomes.iter().next().expect("outcome before CAS");
        if missing_effect {
            f.storage
                .delete(POINTER)
                .await
                .expect("synthetic missing projection");
        } else {
            let mut conflict: Value = serde_json::from_slice(bytes).expect("outcome");
            *conflict
                .pointer_mut("/kind/outcome/result")
                .expect("result") = "conflict".into();
            f.storage
                .put_raw(
                    path,
                    serde_json::to_vec(&conflict)
                        .expect("conflicting outcome")
                        .into(),
                    WritePrecondition::None,
                )
                .await
                .expect("synthetic conflicting outcome");
        }
        let before = f.backend.creates.lock().expect("puts").len();
        f.ledger
            .bootstrap_metastore(&spec(), ACTOR, false)
            .await
            .expect_err("inconsistent durable effect");
        assert_eq!(f.backend.creates.lock().expect("puts").len(), before);
        assert_eq!(
            json(&f.storage, BOOTSTRAP_RECEIPT_PATH).await["phase"],
            "events_committed"
        );
        assert_eq!(
            f.ledger.load_events().await.expect("exact event set").len(),
            3
        );
    }
}

#[tokio::test]
async fn orphan_receipt_refuses_to_recreate_effect_with_a_durable_outcome() {
    let (f, approval) = orphan().await;
    orphan_crash(
        &f,
        &approval,
        ORPHAN_RECOVERY_RECEIPT_PATH,
        r#""checkpoint":1"#,
        false,
    )
    .await;
    let outcomes = outcome_snapshots(&f).await;
    let before = object_version_and_bytes(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await;
    f.storage
        .delete(FORMAT_MARKER_PATH)
        .await
        .expect("synthetic missing marker");
    f.ledger
        .recover_orphaned_metastore(&spec(), ACTOR, &approval)
        .await
        .expect_err("audited marker is absent");
    assert_eq!(
        object_version_and_bytes(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await,
        before
    );
    assert!(
        object_version_and_bytes(&f.storage, FORMAT_MARKER_PATH)
            .await
            .is_none()
    );
    assert!(
        f.ledger
            .load_events()
            .await
            .expect("no follower events")
            .is_empty()
    );
    assert_outcomes_preserved(&f, &outcomes, 1).await;
}

#[tokio::test]
async fn orphan_terminal_receipt_requires_its_transition_outcome() {
    let (f, approval) = orphan().await;
    orphan_crash(
        &f,
        &approval,
        ORPHAN_RECOVERY_RECEIPT_PATH,
        r#""committed":true"#,
        true,
    )
    .await;
    let before = object_version_and_bytes(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await;
    let receipt = json(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await;
    let attempt = receipt["transition_attempt"].as_str().expect("transition");
    let path = format!("{OUTCOMES}{attempt}.json");
    f.storage
        .delete(&path)
        .await
        .expect("synthetic absent transition outcome");
    f.ledger
        .recover_orphaned_metastore(&spec(), ACTOR, &approval)
        .await
        .expect_err("terminal receipt cannot recreate an absent outcome");
    assert!(object_version_and_bytes(&f.storage, &path).await.is_none());
    assert_eq!(
        object_version_and_bytes(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await,
        before
    );
    assert_eq!(f.ledger.load_events().await.expect("exact events").len(), 5);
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

async fn catalog_object_snapshot(storage: &ScopedStorage) -> BTreeMap<String, (String, Bytes)> {
    let pointer_path =
        arco_core::CatalogPaths::domain_manifest_pointer(arco_core::CatalogDomain::Catalog);
    let pointer = object_version_and_bytes(storage, &pointer_path)
        .await
        .expect("catalog pointer");
    let manifest: arco_catalog::manifest::DomainManifestPointer =
        serde_json::from_slice(&pointer.1).expect("catalog pointer JSON");
    let published = object_version_and_bytes(storage, &manifest.manifest_path)
        .await
        .expect("catalog manifest");
    let mut snapshots =
        BTreeMap::from([(pointer_path, pointer), (manifest.manifest_path, published)]);
    for prefix in ["snapshots/catalog/", "ledger/catalog/"] {
        let objects = storage.list(prefix).await.expect("catalog objects");
        assert!(
            !objects.is_empty(),
            "the legacy fixture has objects under {prefix}"
        );
        for path in objects {
            let value = object_version_and_bytes(storage, path.as_str())
                .await
                .expect("catalog object");
            snapshots.insert(path.as_str().to_owned(), value);
        }
    }
    snapshots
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
    let snapshots = catalog_object_snapshot(&f.storage).await;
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
    assert_eq!(catalog_object_snapshot(&f.storage).await, snapshots);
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

#[cfg(feature = "format-marker-admin")]
#[tokio::test]
async fn orphan_receipt_resumes_with_the_exact_version_two_activation() {
    use arco_catalog::metastore::ledger::protocol::activate_ledger_protocol_with_legacy_boundary;

    let f = fixture();
    let activation =
        activate_ledger_protocol_with_legacy_boundary(&f.storage, drain("release-1/a"))
            .await
            .expect("activation");
    f.storage
        .put_raw(
            &reservation_key(1),
            ORPHAN.into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("orphan slot");
    let approval = install_scope_evidence(&f.storage, &activation).await;
    orphan_crash(&f, &approval, ORPHAN_RECOVERY_RECEIPT_PATH, "", true).await;
    let receipt = json(&f.storage, ORPHAN_RECOVERY_RECEIPT_PATH).await;
    assert_eq!(
        receipt["activation"],
        serde_json::to_value(&activation).expect("activation JSON")
    );

    let mut edited = receipt.clone();
    edited["activation"]["legacyBoundary"] =
        serde_json::json!({"kind": "settled", "sequence": 1, "eventId": ORPHAN});
    for (receipt, should_resume) in [(edited, false), (receipt, true)] {
        f.storage
            .put_raw(
                ORPHAN_RECOVERY_RECEIPT_PATH,
                serde_json::to_vec(&receipt).expect("receipt JSON").into(),
                WritePrecondition::None,
            )
            .await
            .expect("fixture receipt");
        let result = f
            .ledger
            .recover_orphaned_metastore(&spec(), ACTOR, &approval)
            .await;
        if should_resume {
            assert_eq!(
                result.expect("resume original receipt").recovered_sequence,
                1
            );
        } else {
            assert_message(
                &result.expect_err("boundary mismatch"),
                "orphan_recovery_receipt_mismatch",
            );
            assert!(read(&f.storage, FORMAT_MARKER_PATH).await.is_none());
        }
    }
}

/// A new root with its marker, before any ledger event.
async fn marked() -> (Fixture, LedgerProtocolActivationV1) {
    let f = fixture();
    let activation = activate(&f.storage).await;
    write_normal_marker(&f.storage, WritePrecondition::DoesNotExist).await;
    (f, activation)
}

async fn assert_bootstrap_refused_without_events(
    f: &Fixture,
    spec: &BootstrapSpec,
    operator: &str,
    recover: bool,
    reason: &str,
) {
    let before = f.ledger.load_events().await.expect("events before");
    let error = f
        .ledger
        .bootstrap_metastore(spec, operator, recover)
        .await
        .expect_err(reason);
    assert!(error.to_string().contains(reason), "{reason}: {error}");
    assert_eq!(
        f.ledger.load_events().await.expect("events after"),
        before,
        "{reason}"
    );
}

#[tokio::test]
async fn marked_root_bootstrap_binds_its_admin_and_resumes_at_each_boundary() {
    for (path, contains, after) in [
        (BOOTSTRAP_RECEIPT_PATH, r#""phase":"prepared""#, false),
        (BOOTSTRAP_RECEIPT_PATH, r#""phase":"prepared""#, true),
        (BOOTSTRAP_RECEIPT_PATH, r#""applied":2"#, true),
        (BOOTSTRAP_RECEIPT_PATH, r#""phase":"committed""#, false),
        (BOOTSTRAP_RECEIPT_PATH, r#""phase":"committed""#, true),
    ] {
        let (f, _) = marked().await;
        ordinary_crash(&f, path, contains, after).await;
        // The second pass replays a committed receipt.
        for _ in 0..2 {
            f.ledger
                .bootstrap_metastore(&spec(), ACTOR, false)
                .await
                .expect("resume or replay");
        }
        let events = f.ledger.load_events().await.expect("events");
        assert_eq!(events.len(), 4, "one principal, one binding, two grants");
        let state = f.ledger.replay().await.expect("state");
        assert_eq!(state.principal_bindings.get(ADMIN), spec().binding.as_ref());
        assert_eq!(
            json(&f.storage, BOOTSTRAP_RECEIPT_PATH).await["bound"],
            true
        );
    }
}

#[tokio::test]
async fn a_second_bootstrap_cannot_change_a_bound_root() {
    let (f, _) = marked().await;
    f.ledger
        .bootstrap_metastore(&spec(), ACTOR, false)
        .await
        .expect("bootstrap");

    let mut other_principal = spec();
    other_principal.principal = "intruder".into();
    let mut other_issuer = spec();
    other_issuer.binding = Some(IdentityBinding::new("https://intruder.invalid", "sub"));
    assert_bootstrap_refused_without_events(
        &f,
        &other_principal,
        ACTOR,
        false,
        "bootstrap_principal_mismatch",
    )
    .await;
    assert_bootstrap_refused_without_events(
        &f,
        &other_issuer,
        ACTOR,
        false,
        "bootstrap_receipt_mismatch",
    )
    .await;
    assert_bootstrap_refused_without_events(
        &f,
        &spec(),
        "intruder",
        false,
        "bootstrap_receipt_mismatch",
    )
    .await;
    // Recovery needs the deployment authority's own evidence record.
    assert_bootstrap_refused_without_events(
        &f,
        &other_principal,
        ACTOR,
        true,
        "bootstrap_scope_evidence_required",
    )
    .await;
}

#[tokio::test]
async fn bootstrap_requires_an_identity_and_a_marked_root_requires_an_empty_ledger() {
    let mut unbound = spec();
    unbound.binding = None;
    let (f, _) = marked().await;
    assert_bootstrap_refused_without_events(
        &f,
        &unbound,
        ACTOR,
        false,
        "identity configuration required",
    )
    .await;

    // A principal that another writer already created must not be adopted.
    f.ledger
        .append_owned(&principal("fixture-existing", 1, ADMIN))
        .await
        .expect("existing principal");
    assert_bootstrap_refused_without_events(
        &f,
        &spec(),
        ACTOR,
        false,
        "bound_bootstrap_requires_empty_ledger",
    )
    .await;
    assert!(read(&f.storage, BOOTSTRAP_RECEIPT_PATH).await.is_none());

    let f = fixture();
    activate(&f.storage).await;
    assert_bootstrap_refused_without_events(
        &f,
        &unbound,
        ACTOR,
        false,
        "identity configuration required",
    )
    .await;
}

#[tokio::test]
async fn recovery_never_moves_an_existing_identity_binding() {
    let (f, activation) = marked().await;
    let mut initial = spec();
    initial.break_glass = vec!["backup".into()];
    f.ledger
        .bootstrap_metastore(&initial, ACTOR, false)
        .await
        .expect("bootstrap");

    // The deployment moved to another issuer, so the incumbent is replaceable.
    let current = IdentityBinding::new("https://current.fixture.invalid", "sub");
    let mut controls = evidence(&f.storage, &activation, false);
    controls.binding = current.clone();
    set_evidence(&f.storage, &controls).await;

    // The same ID under the new issuer may be another person.
    let mut replacement = spec();
    replacement.principal = "backup".into();
    replacement.binding = Some(current.clone());
    assert_bootstrap_refused_without_events(
        &f,
        &replacement,
        ACTOR,
        true,
        "bootstrap_principal_already_bound",
    )
    .await;

    replacement.principal = "successor".into();
    f.ledger
        .bootstrap_metastore(&replacement, ACTOR, true)
        .await
        .expect("a principal without a binding can take over");
    let state = f.ledger.replay().await.expect("state");
    assert_eq!(state.principal_bindings.get("successor"), Some(&current));
    for id in [ADMIN, "backup"] {
        assert_eq!(state.principal_bindings.get(id), spec().binding.as_ref());
    }
}
