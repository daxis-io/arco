use super::*;
use crate::metastore::ledger::protocol::{LedgerProtocolActivationV1, require_ledger_protocol};
use crate::metastore::slot_intent::{MetastoreSlotIntentV1, metastore_slot_intent_path};
use std::sync::atomic::AtomicBool;
use tokio::sync::{Mutex, OwnedMutexGuard};

const STAGE_EVENT_PATH: &str = "ledger/metastore/stage.json";
const LATEST: &str = "ledger/metastore-latest/watermark.json";

struct Stage {
    // The fixture owns all writers and transition operations. Keep its
    // exclusive fence across preparation, the synthetic claim, and recovery.
    fence: OwnedMutexGuard<Fixture>,
    plan: ValidatedPlan,
    report: Value,
    id: String,
    activation: LedgerProtocolActivationV1,
    event: MetastoreEvent,
    json: String,
}

impl Stage {
    async fn new() -> Self {
        let mut fence = Arc::new(Mutex::new(Fixture::default())).lock_owned().await;
        let storage = fence.writer();
        let activation = activate_ledger_protocol(&storage, drain()).await.unwrap();
        let marker = FormatCapabilityMarkerV1::new(
            storage.scope(),
            MarkerAttestation {
                attested_by: "fixture".into(),
                drain_attestation: "fixture owns every writer".into(),
                attested_at_ms: OLD,
            },
        )
        .unwrap();
        publish_format_marker(&storage, &marker).await.unwrap();
        fence.legacy(1, OLD, vec![table(X, "name")], false).await;
        fence.principal("p", PrincipalKind::User, true).await;
        fence
            .grant(
                "admit",
                grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION),
                ADMISSION,
            )
            .await;
        let (reader, readonly) = fence.reader(None);
        let report = serde_json::to_value(plan(reader.clone(), options()).await.unwrap()).unwrap();
        let validated = preflight(reader, options(), &report).await.unwrap();
        readonly.assert_read_only();
        let scope = ControlPlaneScope::new("acme", "ws", "ws").unwrap();
        let event = MetastoreEvent::new_scoped(
            &scope,
            "stage",
            4,
            MetastoreMutation::GrantUpserted(GrantRecord {
                lifecycle_state: LifecycleState::Disabled,
                ..grant("staged-g", X, Type::Table, "SELECT", ADMISSION + 1)
            }),
        );
        let json = serde_json::to_string_pretty(&event).unwrap();
        Self {
            fence,
            plan: validated,
            id: report["plan_id"].as_str().unwrap().into(),
            report,
            activation,
            event,
            json,
        }
    }

    fn storage(&self) -> ScopedStorage {
        self.fence.writer()
    }

    fn ledger(&self) -> MetastoreLedger {
        MetastoreLedger::new(self.storage()).unwrap()
    }

    fn path(&self, record: &str) -> String {
        let digest = self.id.strip_prefix("sha256:").unwrap();
        format!("ledger/metastore-migration/{digest}/{record}.json")
    }

    async fn prepare(&self, ledger: &MetastoreLedger) -> Result<()> {
        ledger
            .prepare_migration_stage(&self.plan, &self.activation, self.json.clone())
            .await
    }

    async fn validate_candidate(
        &self,
        opts: PlanOptions,
        report: &Value,
        source: &str,
        event: &MetastoreEvent,
    ) -> Result<()> {
        self.validate_json(
            opts,
            report,
            source,
            &serde_json::to_string_pretty(event).unwrap(),
        )
        .await
    }

    async fn validate_json(
        &self,
        opts: PlanOptions,
        report: &Value,
        source: &str,
        json: &str,
    ) -> Result<()> {
        let (reader, readonly) = self.fence.reader(None);
        let result = MetastoreLedger::new(reader)
            .unwrap()
            .validate_fresh_migration_stage(opts, report, &self.activation, source, json)
            .await;
        readonly.assert_read_only();
        result
    }

    async fn validate(&self, source: &str, event: &MetastoreEvent) -> Result<()> {
        self.validate_candidate(options(), &self.report, source, event)
            .await
    }

    async fn claim(&self, event: &MetastoreEvent, json: String) {
        assert!(
            self.storage()
                .head_raw(&self.path("prepared"))
                .await
                .unwrap()
                .is_some()
        );
        let storage = self.storage();
        let intent = MetastoreSlotIntentV1::new(storage.scope(), event, json).unwrap();
        assert!(matches!(
            storage
                .put_raw(
                    &metastore_slot_intent_path(event.sequence),
                    encode(&intent),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap(),
            WriteResult::Success { .. }
        ));
    }

    async fn assert_incomplete(&self) {
        assert!(
            self.storage()
                .head_raw(&self.path("completed"))
                .await
                .unwrap()
                .is_none()
        );
    }

    async fn assert_published_once(&self) {
        let storage = self.storage();
        assert_eq!(
            storage.get_raw(STAGE_EVENT_PATH).await.unwrap(),
            self.json.as_bytes()
        );
        let head = self.ledger().latest_watermark().await.unwrap().unwrap();
        assert_eq!(head.sequence, self.event.sequence);
        assert_eq!(head.event_id, self.event.event_id);
        assert_eq!(storage.list("ledger/metastore/").await.unwrap().len(), 4);
        assert_eq!(
            storage
                .list("ledger/metastore-intents/")
                .await
                .unwrap()
                .len(),
            4
        );
        assert_eq!(
            storage
                .list("ledger/metastore-sequences/")
                .await
                .unwrap()
                .len(),
            4
        );
    }

    fn faulted_ledger(
        &self,
        put_suffix: &str,
        get_suffix: &str,
        lose_ack: bool,
    ) -> MetastoreLedger {
        let backend = Arc::new(InterruptedWrite {
            memory: self.fence.backend.clone(),
            put_suffix: put_suffix.into(),
            get_suffix: get_suffix.into(),
            lose_ack,
            landed: AtomicBool::new(false),
        });
        MetastoreLedger::new(ScopedStorage::new(backend, "acme", "ws").unwrap()).unwrap()
    }
}

fn encode(value: &impl Serialize) -> Bytes {
    serde_json::to_vec(value).unwrap().into()
}

#[tokio::test]
async fn restart_requires_a_claim_and_retries_the_exact_stage() {
    let stage = Stage::new().await;
    let ledger = stage.ledger();
    assert!(
        ledger
            .recover_migration_stage(&stage.id)
            .await
            .unwrap_err()
            .to_string()
            .contains("missing prepared")
    );
    stage.prepare(&ledger).await.unwrap();
    drop(ledger);

    let restarted = stage.ledger();
    assert!(
        restarted
            .recover_migration_stage(&stage.id)
            .await
            .unwrap_err()
            .to_string()
            .contains("missing or mismatched intent")
    );
    stage.assert_incomplete().await;
    assert!(
        stage
            .storage()
            .head_raw(&metastore_slot_intent_path(4))
            .await
            .unwrap()
            .is_none()
    );
    stage.claim(&stage.event, stage.json.clone()).await;
    let first = restarted.recover_migration_stage(&stage.id).await.unwrap();
    stage.assert_published_once().await;
    let storage = stage.storage();
    let path = stage.path("completed");
    let checkpoint = storage.head_raw(&path).await.unwrap().unwrap();
    let receipt: Value = serde_json::from_slice(&storage.get_raw(&path).await.unwrap()).unwrap();
    assert_eq!(receipt["successor"], serde_json::to_value(&first).unwrap());
    stage.prepare(&stage.ledger()).await.unwrap();
    assert_eq!(
        stage
            .ledger()
            .recover_migration_stage(&stage.id)
            .await
            .unwrap(),
        first
    );
    assert_eq!(
        storage.head_raw(&path).await.unwrap().unwrap().version,
        checkpoint.version
    );
    drop(stage);
}

#[tokio::test]
async fn restart_recovers_lost_checkpoint_and_append_acknowledgements() {
    let stage = Stage::new().await;
    let prepared = stage.faulted_ledger("/prepared.json", "/prepared.json", true);
    assert!(stage.prepare(&prepared).await.is_err());
    assert!(
        stage
            .storage()
            .head_raw(&metastore_slot_intent_path(4))
            .await
            .unwrap()
            .is_none()
    );
    stage.prepare(&stage.ledger()).await.unwrap();
    stage.claim(&stage.event, stage.json.clone()).await;
    let append = stage.faulted_ledger(STAGE_EVENT_PATH, STAGE_EVENT_PATH, true);
    assert!(append.recover_migration_stage(&stage.id).await.is_err());
    stage.assert_incomplete().await;
    assert_eq!(
        stage.storage().get_raw(STAGE_EVENT_PATH).await.unwrap(),
        stage.json.as_bytes()
    );
    let completed = stage.faulted_ledger("/completed.json", "/completed.json", true);
    assert!(completed.recover_migration_stage(&stage.id).await.is_err());
    stage
        .ledger()
        .recover_migration_stage(&stage.id)
        .await
        .unwrap();
    stage.assert_published_once().await;
    drop(stage);
}

#[tokio::test]
async fn completion_requires_reading_proof_even_after_watermark_acknowledgement() {
    let stage = Stage::new().await;
    stage.prepare(&stage.ledger()).await.unwrap();
    stage.claim(&stage.event, stage.json.clone()).await;
    let interrupted = stage.faulted_ledger(LATEST, STAGE_EVENT_PATH, false);
    assert!(
        interrupted
            .recover_migration_stage(&stage.id)
            .await
            .is_err()
    );
    stage.assert_published_once().await;
    stage.assert_incomplete().await;
    stage
        .ledger()
        .recover_migration_stage(&stage.id)
        .await
        .unwrap();

    // A surviving receipt and watermark cannot stand in for a missing event.
    stage.storage().delete(STAGE_EVENT_PATH).await.unwrap();
    assert!(
        stage
            .ledger()
            .recover_migration_stage(&stage.id)
            .await
            .is_err()
    );
    assert!(
        stage
            .storage()
            .head_raw(STAGE_EVENT_PATH)
            .await
            .unwrap()
            .is_none()
    );
    drop(stage);
}

#[tokio::test]
async fn changed_payload_foreign_scope_and_competing_slot_are_refused() {
    let stage = Stage::new().await;
    let ledger = stage.ledger();
    stage.prepare(&ledger).await.unwrap();
    let edited = format!("{}\n", stage.json);
    assert!(
        ledger
            .prepare_migration_stage(&stage.plan, &stage.activation, edited)
            .await
            .is_err()
    );

    let storage = stage.storage();
    let foreign = ScopedStorage::new(stage.fence.backend.clone(), "acme", "other").unwrap();
    let path = stage.path("prepared");
    foreign
        .put_raw(
            &path,
            storage.get_raw(&path).await.unwrap(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(
        MetastoreLedger::new(foreign.clone())
            .unwrap()
            .recover_migration_stage(&stage.id)
            .await
            .is_err()
    );
    assert!(
        foreign
            .head_raw(&stage.path("completed"))
            .await
            .unwrap()
            .is_none()
    );

    let mut competing = stage.event.clone();
    competing.event_id = "competitor".into();
    stage
        .claim(
            &competing,
            serde_json::to_string_pretty(&competing).unwrap(),
        )
        .await;
    assert!(ledger.recover_migration_stage(&stage.id).await.is_err());
    ledger.governance_mutation_view().await.unwrap();
    assert!(ledger.recover_migration_stage(&stage.id).await.is_err());
    assert_eq!(
        ledger.latest_watermark().await.unwrap().unwrap().sequence,
        4
    );
    assert!(
        storage
            .head_raw(&metastore_slot_intent_path(5))
            .await
            .unwrap()
            .is_none()
    );
    assert!(storage.head_raw(STAGE_EVENT_PATH).await.unwrap().is_none());
    stage.assert_incomplete().await;
    drop(stage);
}

#[tokio::test]
async fn existing_intent_must_match_the_prepared_bytes() {
    let stage = Stage::new().await;
    let ledger = stage.ledger();
    stage.prepare(&ledger).await.unwrap();
    stage.claim(&stage.event, format!("{}\n", stage.json)).await;
    assert!(ledger.recover_migration_stage(&stage.id).await.is_err());
    stage.assert_incomplete().await;
    drop(stage);
}

#[tokio::test]
async fn recovery_refuses_a_different_activation() {
    let stage = Stage::new().await;
    let ledger = stage.ledger();
    stage.prepare(&ledger).await.unwrap();
    stage.claim(&stage.event, stage.json.clone()).await;
    let storage = stage.storage();
    let actual = require_ledger_protocol(&storage).await.unwrap();
    let other = LedgerProtocolActivationV1::first(storage.scope(), drain()).unwrap();
    assert_ne!(actual, other);
    storage
        .put_raw(
            LEDGER_PROTOCOL_ACTIVATION_PATH,
            encode(&other),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(
        ledger
            .recover_migration_stage(&stage.id)
            .await
            .unwrap_err()
            .to_string()
            .contains("activation changed")
    );
    assert!(storage.head_raw(STAGE_EVENT_PATH).await.unwrap().is_none());
    stage.assert_incomplete().await;
    drop(stage);
}

#[tokio::test]
async fn recovery_requires_the_expected_predecessor() {
    let stage = Stage::new().await;
    let ledger = stage.ledger();
    stage.prepare(&ledger).await.unwrap();
    stage.claim(&stage.event, stage.json.clone()).await;
    let storage = stage.storage();
    // Inject a different owner at the prepared predecessor's slot.
    storage
        .put_raw(
            "ledger/metastore-sequences/00000000000000000003.event_id",
            Bytes::from_static(b"another-admission"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(
        ledger
            .recover_migration_stage(&stage.id)
            .await
            .unwrap_err()
            .to_string()
            .contains("expected predecessor changed")
    );
    assert!(storage.head_raw(STAGE_EVENT_PATH).await.unwrap().is_none());
    stage.assert_incomplete().await;
    drop(stage);
}

#[tokio::test]
async fn fresh_stage_binds_fields_without_preparing_or_claiming() {
    let stage = Stage::new().await;
    // This check runs independently of prepare and the fixture claim. Even
    // success supplies no authority for either operation.
    stage.validate("g", &stage.event).await.unwrap();
    let storage = stage.storage();
    for path in [
        stage.path("prepared"),
        metastore_slot_intent_path(stage.event.sequence),
        STAGE_EVENT_PATH.into(),
    ] {
        assert!(storage.head_raw(&path).await.unwrap().is_none(), "{path}");
    }
    let error = stage
        .validate("invented-source", &stage.event)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("source has no validated mapping"),
        "{error}"
    );

    for (field, wrong, reason) in [
        (
            "object_type",
            json!("SCHEMA"),
            "candidate differs from its mapping",
        ),
        ("object_id", json!(Y), "candidate differs from its mapping"),
        (
            "principal_id",
            json!("other"),
            "candidate differs from its mapping",
        ),
        (
            "lifecycle_state",
            json!("active"),
            "stage requires a disabled grant upsert",
        ),
        (
            "lifecycle_state",
            json!("deleted"),
            "stage requires a disabled grant upsert",
        ),
        ("grant_id", json!(""), "candidate differs from its mapping"),
        (
            "owner",
            json!("other"),
            "candidate differs from its mapping",
        ),
        (
            "properties",
            json!({"unexpected": "value"}),
            "candidate differs from its mapping",
        ),
        (
            "identity_cut",
            json!({
                "tenant_id": "acme",
                "identity_manifest_id": "forged",
                "identity_sequence": 1,
                "membership_revision": 1,
            }),
            "candidate identity cut differs from its source",
        ),
    ] {
        let mut event = stage.event.clone();
        let MetastoreMutation::GrantUpserted(row) = &mut event.mutation else {
            panic!("expected stage grant");
        };
        let mut payload = serde_json::to_value(&*row).unwrap();
        payload[field] = wrong;
        *row = serde_json::from_value(payload).unwrap();
        let error = stage.validate("g", &event).await.unwrap_err();
        assert!(error.to_string().contains(reason), "{field}: {error}");
    }

    let mut event = stage.event.clone();
    event.scope.as_mut().unwrap().workspace_id = "other".into();
    let error = stage.validate("g", &event).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("scope does not match storage authority"),
        "{error}"
    );
    event.scope.clone_from(&stage.event.scope);
    event.sequence += 1;
    let error = stage.validate("g", &event).await.unwrap_err();
    drop(stage);
    assert!(
        error
            .to_string()
            .contains("invalid scope, stage event, or slot"),
        "{error}"
    );
}

#[tokio::test]
async fn fresh_stage_accepts_historical_privilege_spelling_only_on_the_source() {
    let mut stage = Stage::new().await;
    stage
        .fence
        .grant(
            "historical-alias",
            grant("g", "c.s.name", Type::Table, "select", ADMISSION),
            ADMISSION,
        )
        .await;
    stage.event.sequence += 1;
    let report = serde_json::to_value(stage.fence.report(options()).await).unwrap();
    let mapping = &report["plan"]["history_derived_mappings"][0];
    assert_eq!(mapping["legacy_grant"]["privilege"], "select");
    stage
        .validate_candidate(options(), &report, "g", &stage.event)
        .await
        .unwrap();
    let mut event = stage.event.clone();
    for (privilege, reason) in [
        ("not_a_privilege", "candidate privilege is invalid"),
        ("select", "candidate privilege must be canonical"),
        ("MODIFY", "candidate privilege differs from its mapping"),
    ] {
        let MetastoreMutation::GrantUpserted(row) = &mut event.mutation else {
            panic!("expected stage grant");
        };
        row.privilege = privilege.into();
        let error = stage
            .validate_candidate(options(), &report, "g", &event)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
    }
    drop(stage);
}

#[tokio::test]
async fn fresh_stage_checks_json_fields_without_comparing_encoding() {
    let stage = Stage::new().await;
    let mut candidate = serde_json::to_value(&stage.event).unwrap();
    candidate["mutation"]["identity_cut"] = Value::Null;
    stage
        .validate_json(options(), &stage.report, "g", &candidate.to_string())
        .await
        .unwrap();

    for path in ["", "/scope", "/mutation"] {
        let mut edited = candidate.clone();
        edited.pointer_mut(path).unwrap()["unexpected"] = json!(true);
        let error = stage
            .validate_json(options(), &stage.report, "g", &edited.to_string())
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("stage candidate contains unknown fields"),
            "{path}: {error}"
        );
    }
    drop(stage);
}

#[tokio::test]
async fn fresh_stage_requires_independent_mapping_evidence() {
    let stage = Stage::new().await;
    let source = grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION);
    let without_approval = || PlanOptions {
        clock_skew_ms: None,
        ..options()
    };
    let approved = || PlanOptions {
        approvals: Some(approval(&source, "admit", X, "ws")),
        ..without_approval()
    };
    let report = serde_json::to_value(stage.fence.report(approved()).await).unwrap();
    stage
        .validate_candidate(approved(), &report, "g", &stage.event)
        .await
        .unwrap();
    let error = stage
        .validate_candidate(without_approval(), &report, "g", &stage.event)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("evidence mismatch"), "{error}");

    for duplicate_mapping in [false, true] {
        let mut forged = report.clone();
        let mappings = forged["plan"]["operator_approved_mappings"]
            .as_array_mut()
            .unwrap();
        if duplicate_mapping {
            mappings.push(mappings[0].clone());
        } else {
            mappings[0]["legacy_row_sha256"] = json!("sha256:forged");
        }
        forged["plan_id"] = json!(canonical::plan_hash(&forged["plan"]).unwrap());
        let error = stage
            .validate_candidate(approved(), &forged, "g", &stage.event)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("evidence mismatch"), "{error}");
    }
    drop(stage);
}

#[tokio::test]
async fn fresh_stage_refuses_scope_wide_blockers_with_a_valid_mapping() {
    let stage = Stage::new().await;
    let unconfigured = || PlanOptions {
        identity_binding: None,
        ..options()
    };
    let report = stage.fence.report(unconfigured()).await;
    assert_eq!(report.plan.history_derived_mappings.len(), 1);
    assert!(finding(
        &report,
        "identity_configuration_not_supplied",
        None
    ));
    let error = stage
        .validate_candidate(
            unconfigured(),
            &serde_json::to_value(report).unwrap(),
            "g",
            &stage.event,
        )
        .await
        .unwrap_err();
    drop(stage);
    assert!(
        error.to_string().contains("unresolved scope-wide evidence"),
        "{error}"
    );
}

#[tokio::test]
async fn fresh_stage_refuses_occupied_grant_ids_and_destination_tuples() {
    for (id, target, lifecycle, error) in [
        (
            "staged-g",
            Y,
            LifecycleState::Disabled,
            "overwrite an existing grant",
        ),
        (
            "staged-g",
            X,
            LifecycleState::Disabled,
            "destination tuple is occupied",
        ),
        (
            "other-id",
            X,
            LifecycleState::Deleted,
            "destination tuple is occupied",
        ),
    ] {
        let mut stage = Stage::new().await;
        stage
            .fence
            .grant(
                "occupancy",
                GrantRecord {
                    lifecycle_state: lifecycle,
                    ..grant(id, target, Type::Table, "SELECT", ADMISSION + 1)
                },
                ADMISSION + 1,
            )
            .await;
        stage.event.sequence += 1;
        let report = serde_json::to_value(stage.fence.report(options()).await).unwrap();
        let refusal = stage
            .validate_candidate(options(), &report, "g", &stage.event)
            .await
            .unwrap_err();
        drop(stage);
        assert!(refusal.to_string().contains(error), "{refusal}");
    }
}

#[tokio::test]
async fn fresh_stage_refuses_two_valid_sources_mapping_to_the_same_empty_tuple() {
    let mut stage = Stage::new().await;
    stage
        .fence
        .grant(
            "second-admission",
            grant("other-id", "c.s.name", Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    stage.event.sequence += 1;
    let report = stage.fence.report(options()).await;
    assert_eq!(report.plan.history_derived_mappings.len(), 2);
    assert!(
        report
            .plan
            .history_derived_mappings
            .iter()
            .all(|mapping| mapping.destination_rows.is_empty())
    );
    assert_eq!(
        report.plan.duplicate_destination_evidence[0].grant_ids,
        ["g", "other-id"]
    );
    let refusal = stage
        .validate_candidate(
            options(),
            &serde_json::to_value(report).unwrap(),
            "g",
            &stage.event,
        )
        .await
        .unwrap_err();
    drop(stage);
    assert!(
        refusal
            .to_string()
            .contains("destination tuple has competing mappings"),
        "{refusal}"
    );
}

#[tokio::test]
async fn fresh_stage_refuses_occupied_slot_and_event_keys() {
    let stage = Stage::new().await;
    let mut event = stage.event.clone();
    event.event_id = "admit".into();
    let refusal = stage.validate("g", &event).await.unwrap_err();
    assert!(
        refusal.to_string().contains("event key is occupied"),
        "{refusal}"
    );

    let storage = stage.storage();
    let reservation = "ledger/metastore-sequences/00000000000000000004.event_id";
    storage
        .put_raw(
            reservation,
            "competitor".into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let error = stage.validate("g", &stage.event).await.unwrap_err();
    assert!(error.to_string().contains("state: Unresolved"), "{error}");
    storage.delete(reservation).await.unwrap();

    for event_id in ["stage", "competitor"] {
        let mut event = stage.event.clone();
        event.event_id = event_id.into();
        let intent = MetastoreSlotIntentV1::new(
            storage.scope(),
            &event,
            serde_json::to_string_pretty(&event).unwrap(),
        )
        .unwrap();
        let path = metastore_slot_intent_path(event.sequence);
        storage
            .put_raw(&path, encode(&intent), WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        let error = stage.validate("g", &stage.event).await.unwrap_err();
        assert!(error.to_string().contains("state: IntentOnly"), "{error}");
        storage.delete(&path).await.unwrap();
    }
    drop(stage);
    assert!(storage.head_raw(reservation).await.unwrap().is_none());
    assert!(storage.head_raw(STAGE_EVENT_PATH).await.unwrap().is_none());
}

#[tokio::test]
async fn fresh_stage_refuses_stale_and_incomplete_predecessor_evidence() {
    let stage = Stage::new().await;
    stage
        .fence
        .legacy(2, RENAME, vec![table(X, "name")], false)
        .await;
    let error = stage.validate("g", &stage.event).await.unwrap_err();
    assert!(matches!(error, CatalogError::CasFailed { .. }), "{error}");

    // A freshly frozen planning report can describe a missing intent. That
    // does not establish the owned prefix required for a fresh candidate.
    stage.fence.delete(&metastore_slot_intent_path(3)).await;
    let report = serde_json::to_value(stage.fence.report(options()).await).unwrap();
    let error = stage
        .validate_candidate(options(), &report, "g", &stage.event)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("missing owned intent"),
        "{error}"
    );

    stage.fence.delete("ledger/metastore/admit.json").await;
    let report = serde_json::to_value(stage.fence.report(options()).await).unwrap();
    let error = stage
        .validate_candidate(options(), &report, "g", &stage.event)
        .await
        .unwrap_err();
    drop(stage);
    assert!(
        error.to_string().contains("complete ledger history"),
        "{error}"
    );
}

struct InterruptedWrite {
    memory: Arc<MemoryBackend>,
    put_suffix: String,
    get_suffix: String,
    lose_ack: bool,
    landed: AtomicBool,
}

#[async_trait]
impl StorageBackend for InterruptedWrite {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        if self.landed.load(Ordering::Relaxed) && path.ends_with(&self.get_suffix) {
            return Err(Error::storage("fixture lost access to the confirming read"));
        }
        self.memory.get(path).await
    }

    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let result = self.memory.put(path, bytes, condition).await?;
        if path.ends_with(&self.put_suffix) {
            self.landed.store(true, Ordering::Relaxed);
            if self.lose_ack {
                return Err(Error::storage("fixture lost write acknowledgement"));
            }
        }
        Ok(result)
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.memory.head(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.memory.list(prefix).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.memory.delete(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.memory.get_range(path, range).await
    }

    async fn signed_url(&self, path: &str, duration: Duration) -> arco_core::Result<String> {
        self.memory.signed_url(path, duration).await
    }
}
