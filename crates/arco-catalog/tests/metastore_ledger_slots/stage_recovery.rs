//! ADR-045 P3c: test-only staging and append-recovery proof.
//!
//! Every object below is an in-memory synthetic fixture in a closed,
//! post-marker scope: the protocol is activated, the format marker is
//! published, one bound and eligible principal holds exactly one legacy
//! (name-keyed) grant, and the typed destination of that grant is empty.
//!
//! There is no production stage writer. The only stage form that exists today
//! is a typed grant row whose lifecycle is `Disabled`, which both compilers
//! already skip. This module therefore appends that row through the real slot
//! protocol (`append_owned`, `recover_slots`, `append_owned_plan`) under the
//! P3a fault harness and checks, with the real release 1 and typed
//! evaluators, that access is unchanged and that the event is published once
//! with its exact bytes.
//!
//! The typed evaluator inputs here (grant-service provenance, identity
//! bindings, and the `USE_CATALOG`/`USE_SCHEMA` gate rows) are synthetic
//! fixture data supplied through the compiler's reader hooks. No persisted
//! provenance, checkpoint or lineage format exists, and none is claimed.
//!
//! What this module does not prove is listed in the PR description, not
//! implied here: it does not run `migration::plan`, writes no lineage, and
//! persists no migration checkpoint, because none exists.

use super::*;

#[cfg(feature = "test-utils")]
#[path = "exact_settlement.rs"]
mod exact_settlement;

use arco_catalog::authz::access::CatalogOperation;
use arco_catalog::authz::compiler::{
    CompiledPermissionSet, GrantProvenance, PermissionCompileInput, SecurableObject,
    TypedIndexInput, compile_permissions, compile_typed_index,
};
use arco_catalog::authz::decision::{
    AuthzDecision, AuthzRequest, DecisionOutcome, IdentityBinding,
};
use arco_catalog::authz::enforce::{
    AccessRequest, AllowVia, AuthorizationDecision, CatalogAuthorizer, CatalogCaller, DecisionMode,
    PermissionView, RecordKind, Verdict,
};
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::authz::securable::{ChainElement, SecurableChain, SecurableRef};
use arco_catalog::authz::visibility::ResolvedPath;
use arco_catalog::identity::memberships::IdentitySnapshot;
use arco_catalog::metastore::events::GrantRecord;

const PRINCIPAL: &str = "p";
const LEGACY_NAME: &str = "c.s.name";
const LEGACY_GRANT: &str = "g";
const STAGE_GRANT: &str = "stage-g";
const STAGE_EVENT: &str = "stage-event-1";
const METASTORE_ID: &str = "ms";
const CATALOG_ID: &str = "cat-1";
const SCHEMA_ID: &str = "sch-1";
const TABLE_ID: &str = "tbl-x";
/// Event-write failures armed in the persistent-failure test.
const ARMED: usize = 4;
/// The slot after the three setup events.
const STAGE_SLOT: u64 = 4;

fn binding() -> IdentityBinding {
    IdentityBinding::new("https://fixture.invalid", "sub")
}

fn table_type() -> String {
    SecurableRef::table(TABLE_ID)
        .securable_type()
        .as_str()
        .to_string()
}

fn legacy_row() -> GrantRecord {
    GrantRecord {
        grant_id: LEGACY_GRANT.into(),
        object_id: LEGACY_NAME.into(),
        object_type: table_type(),
        principal_id: PRINCIPAL.into(),
        privilege: "SELECT".into(),
        owner: "operator".into(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: 3,
        properties: BTreeMap::new(),
        identity_cut: None,
    }
}

/// The synthetic stage: an existing-form typed row on the immutable table ID,
/// `Disabled`. Nothing in it names the legacy grant: lineage has no format yet.
fn stage_row(lifecycle_state: LifecycleState) -> GrantRecord {
    GrantRecord {
        grant_id: STAGE_GRANT.into(),
        object_id: TABLE_ID.into(),
        object_type: table_type(),
        principal_id: PRINCIPAL.into(),
        privilege: "SELECT".into(),
        owner: "operator".into(),
        lifecycle_state,
        updated_at_ms: 4,
        properties: BTreeMap::new(),
        identity_cut: None,
    }
}

fn stage_event(sequence: u64) -> MetastoreEvent {
    MetastoreEvent::new_scoped(
        &scope(),
        STAGE_EVENT,
        sequence,
        MetastoreMutation::GrantUpserted(stage_row(LifecycleState::Disabled)),
    )
}

/// A closed post-marker scope at head 3: the principal, its binding and the
/// one legacy grant.
async fn closed_fixture() -> Fixture {
    let fixture = fixture();
    activate(&fixture.storage).await;
    publish_marker(&fixture.storage).await;
    let setup = [
        principal("create-p", 1, PRINCIPAL),
        MetastoreEvent::new_scoped(
            &scope(),
            "bind-p",
            2,
            MetastoreMutation::PrincipalIdentityBound {
                principal_id: PRINCIPAL.into(),
                binding: binding(),
            },
        ),
        MetastoreEvent::new_scoped(
            &scope(),
            "legacy-g",
            3,
            MetastoreMutation::GrantUpserted(legacy_row()),
        ),
    ];
    for event in &setup {
        fixture
            .ledger
            .append_owned(event)
            .await
            .unwrap_or_else(|error| panic!("setup {}: {error}", event.event_id));
    }
    assert_eq!(
        fixture.ledger.latest_watermark().await.expect("head"),
        Some(watermark("legacy-g", 3))
    );
    fixture
}

// ============================================================================
// Evaluators
// ============================================================================

/// Today's table-read guard, keyed by the legacy name.
fn today(compiled: &CompiledPermissionSet) -> bool {
    AuthzDecision::evaluate(
        &AuthzRequest::new(PRINCIPAL, LEGACY_NAME, table_type(), Privilege::Select),
        compiled,
    )
    .outcome
        == DecisionOutcome::Allow
}

fn typed_chain() -> SecurableChain {
    let owners: [Option<&str>; 4] = [None; 4];
    SecurableChain::from_elements(
        [
            SecurableRef::metastore(METASTORE_ID),
            SecurableRef::catalog(CATALOG_ID),
            SecurableRef::schema(SCHEMA_ID),
            SecurableRef::table(TABLE_ID),
        ]
        .into_iter()
        .zip(owners)
        .map(|(securable, owner)| ChainElement::new(securable, owner)),
    )
    .expect("typed chain")
}

fn gate(id: &str, on: &SecurableRef, privilege: &str) -> GrantRecord {
    GrantRecord {
        grant_id: id.into(),
        object_id: on.id().to_string(),
        object_type: on.securable_type().as_str().to_string(),
        principal_id: PRINCIPAL.into(),
        privilege: privilege.into(),
        owner: "operator".into(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: 1,
        properties: BTreeMap::new(),
        identity_cut: None,
    }
}

fn via(decision: &AuthorizationDecision) -> Option<AllowVia> {
    match decision.verdict() {
        Verdict::Allow(via) => Some(*via),
        _ => None,
    }
}

/// Every access outcome the proof pins.
#[derive(Debug, PartialEq)]
struct Observed {
    /// Release 1 with today's guard at a guarded consumer, binding step passed.
    release_1: Option<AllowVia>,
    release_1_records: Vec<RecordKind>,
    /// Release 1 without today's allow: only A1, the typed grant-service rows.
    typed_a1: Option<AllowVia>,
    /// The full new rule (release 2 `Enforce`).
    new_rule_allowed: bool,
}

/// Evaluates the cut. Typed gates (`USE_CATALOG`, `USE_SCHEMA`) are added in
/// memory as grant-service rows, so that the table `SELECT` row is the only
/// thing the typed arms lack. Only the staged row and these gates carry
/// grant-service provenance, which is the strongest case for the stage: if it
/// were active, A1 would count it.
fn observe(mut state: MetastoreState, watermark: &str) -> Observed {
    for row in [
        gate("gate-c", &SecurableRef::catalog(CATALOG_ID), "USE_CATALOG"),
        gate("gate-s", &SecurableRef::schema(SCHEMA_ID), "USE_SCHEMA"),
    ] {
        state.grants.insert(row.grant_id.clone(), row);
    }
    let provenance = |record: &GrantRecord| {
        if record.grant_id == STAGE_GRANT || record.grant_id.starts_with("gate-") {
            GrantProvenance::GrantService
        } else {
            GrantProvenance::Legacy
        }
    };
    let bound =
        |record: &PrincipalRecord| state.principal_bindings.get(&record.principal_id).cloned();
    let index = compile_typed_index(
        TypedIndexInput::new(&state, watermark)
            .with_provenance(&provenance)
            .with_identity_binding(&bound),
    );
    let identity = IdentitySnapshot::new(watermark.to_string(), Vec::new());
    let securables = [SecurableObject::new(LEGACY_NAME, table_type(), None, "")];
    let legacy = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &securables,
        ledger_watermark: watermark,
    })
    .expect("legacy compile");
    let view = PermissionView::new(Arc::new(legacy), Arc::new(index)).expect("one cut");

    let caller = CatalogCaller::new(PRINCIPAL, scope(), Some(binding()));
    let chain = typed_chain();
    let with_today = AccessRequest::new(
        CatalogOperation::LoadTable,
        ResolvedPath::found(chain.clone()),
        "snapshot_1",
    )
    .with_legacy_check(&today);
    let without_today = AccessRequest::new(
        CatalogOperation::LoadTable,
        ResolvedPath::found(chain),
        "snapshot_1",
    );
    let transition = CatalogAuthorizer::new(
        view.clone(),
        DecisionMode::Transition {
            binding_step_passed: true,
        },
        false,
    );
    let release_1 = transition.authorize(&caller, &with_today);
    let typed = transition.authorize(&caller, &without_today);
    let enforced = CatalogAuthorizer::new(view, DecisionMode::Enforce, false)
        .with_identity_configuration(binding())
        .authorize(&caller, &without_today);
    Observed {
        release_1: via(&release_1),
        release_1_records: release_1
            .records()
            .iter()
            .map(|record| record.kind)
            .collect(),
        typed_a1: via(&typed),
        new_rule_allowed: enforced.is_allowed(),
    }
}

async fn observe_ledger(fixture: &Fixture) -> Observed {
    let state = fixture.ledger.replay().await.expect("replay");
    let head = fixture
        .ledger
        .latest_watermark()
        .await
        .expect("head")
        .expect("a head");
    observe(state, &head.event_id)
}

/// The access the legacy grant gives today, and nothing typed.
fn assert_baseline(observed: &Observed) {
    assert_eq!(observed.release_1, Some(AllowVia::Legacy), "{observed:?}");
    assert_eq!(observed.typed_a1, None, "{observed:?}");
    assert!(!observed.new_rule_allowed, "{observed:?}");
}

// ============================================================================
// Ledger assertions
// ============================================================================

/// The stage event is published exactly once at `sequence`, byte-for-byte as
/// `expected`, and the replayed state holds exactly one typed row for the
/// tuple, the `Disabled` stage, beside the untouched legacy row.
async fn assert_staged_once(fixture: &Fixture, expected: &MetastoreEvent) {
    assert_eq!(
        read(&fixture.storage, &event_key(STAGE_EVENT)).await,
        Some(event_bytes(expected))
    );
    assert_eq!(fixture.backend.creates_of(&event_key(STAGE_EVENT)), 1);
    let intent = MetastoreSlotIntentV1::decode(
        &read(
            &fixture.storage,
            &metastore_slot_intent_path(expected.sequence),
        )
        .await
        .expect("intent"),
        fixture.storage.scope(),
        expected.sequence,
    )
    .expect("decode intent");
    assert_eq!(intent.event_json.as_bytes(), event_bytes(expected).as_ref());
    assert_eq!(
        read(&fixture.storage, &reservation_key(expected.sequence))
            .await
            .as_deref(),
        Some(STAGE_EVENT.as_bytes())
    );

    let events = fixture.ledger.load_events().await.expect("events");
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_id == STAGE_EVENT)
            .count(),
        1,
        "{events:?}"
    );
    let state = assert_one_event_per_slot(fixture).await;
    let typed_rows = state
        .grants
        .values()
        .filter(|row| {
            row.object_id == TABLE_ID && row.principal_id == PRINCIPAL && row.privilege == "SELECT"
        })
        .collect::<Vec<_>>();
    assert_eq!(typed_rows.len(), 1, "{typed_rows:?}");
    assert_eq!(
        typed_rows.first().copied(),
        Some(&stage_row(LifecycleState::Disabled))
    );
    assert_eq!(state.grants.get(LEGACY_GRANT), Some(&legacy_row()));
    assert_eq!(state.grants.len(), 2);
}

/// The stage event is absent: its key is unwritten and no loaded event has the
/// stage event ID. This checks by event ID only. It says nothing about the
/// intent or reservation, which the callers assert where it matters.
async fn assert_nothing_staged(fixture: &Fixture) {
    assert!(
        read(&fixture.storage, &event_key(STAGE_EVENT))
            .await
            .is_none()
    );
    let events = fixture.ledger.load_events().await.expect("events");
    assert!(events.iter().all(|event| event.event_id != STAGE_EVENT));
}

// ============================================================================
// Tests
// ============================================================================

/// The synthetic stage is inert on every evaluator path, and that is because
/// of its lifecycle: the same row, active, would change the typed arms.
#[tokio::test]
async fn a_disabled_typed_row_changes_no_access_on_any_evaluator_path() {
    let fixture = closed_fixture().await;
    let before = observe_ledger(&fixture).await;
    assert_baseline(&before);
    assert_eq!(
        before.release_1_records,
        vec![RecordKind::Allow, RecordKind::WouldDeny],
        "the legacy allow stands and the new rule records would_deny"
    );

    let event = stage_event(STAGE_SLOT);
    fixture.ledger.append_owned(&event).await.expect("stage");
    assert_staged_once(&fixture, &event).await;
    let after = observe_ledger(&fixture).await;
    assert_eq!(before, after);

    let state = fixture.ledger.replay().await.expect("replay");
    let head = fixture
        .ledger
        .latest_watermark()
        .await
        .expect("head")
        .expect("a head");
    assert_active_stage_changes_access(state, &head.event_id);
}

/// Evaluator control using an Active row in the in-memory replay.
fn assert_active_stage_changes_access(mut state: MetastoreState, watermark: &str) {
    state
        .grants
        .insert(STAGE_GRANT.into(), stage_row(LifecycleState::Active));
    let activated = observe(state, watermark);
    assert_eq!(activated.release_1, Some(AllowVia::Legacy));
    assert_eq!(activated.typed_a1, Some(AllowVia::Typed));
    assert!(activated.new_rule_allowed);
}

/// A lost or failed response at any step of the stage append is resolved by
/// retrying the exact bytes: one event, one row, unchanged access.
#[tokio::test]
async fn a_stage_append_with_a_failed_or_lost_write_publishes_the_exact_event_once() {
    for (fault, step) in [
        (
            Fault::LandThenFailPut,
            metastore_slot_intent_path(STAGE_SLOT),
        ),
        (Fault::LandThenFailPut, reservation_key(STAGE_SLOT)),
        (Fault::LandThenFailPut, event_key(STAGE_EVENT)),
        (Fault::LandThenFailPut, PENDING.to_string()),
        (Fault::LandThenFailPut, LATEST.to_string()),
        (Fault::FailPut, metastore_slot_intent_path(STAGE_SLOT)),
        (Fault::FailPut, reservation_key(STAGE_SLOT)),
        (Fault::FailPut, event_key(STAGE_EVENT)),
        (Fault::FailPut, PENDING.to_string()),
        (Fault::FailPut, LATEST.to_string()),
    ] {
        let fixture = closed_fixture().await;
        let before = observe_ledger(&fixture).await;
        assert_baseline(&before);
        let event = stage_event(STAGE_SLOT);
        fixture.backend.inject(fault, &step);
        fixture
            .ledger
            .append_owned(&event)
            .await
            .unwrap_or_else(|error| panic!("{fault:?} {step}: {error}"));
        // Separate from the end state: the armed fault was reached and consumed,
        // so a green result below cannot come from a case that never faulted.
        assert_eq!(
            fixture.backend.unconsumed_fault_suffixes(),
            Vec::<String>::new(),
            "{fault:?} {step}: the injected fault was not consumed"
        );
        assert_staged_once(&fixture, &event).await;
        assert_eq!(
            fixture.ledger.latest_watermark().await.expect("head"),
            Some(watermark(STAGE_EVENT, STAGE_SLOT)),
            "{fault:?} {step}"
        );
        assert_eq!(observe_ledger(&fixture).await, before, "{fault:?} {step}");
    }
}

/// A stage append whose event write keeps failing leaves the slot to
/// recovery. Access is unchanged while it is unconfirmed, recovery publishes
/// the exact bytes, and retrying the same event afterwards adds nothing.
#[tokio::test]
async fn an_unconfirmed_stage_event_is_adopted_by_recovery_and_a_retry_adds_nothing() {
    let fixture = closed_fixture().await;
    let before = observe_ledger(&fixture).await;
    let event = stage_event(STAGE_SLOT);
    for _ in 0..ARMED {
        fixture
            .backend
            .inject(Fault::FailPut, &event_key(STAGE_EVENT));
    }
    let error = fixture
        .ledger
        .append_owned(&event)
        .await
        .expect_err("the event write keeps failing");
    assert!(matches!(error, CatalogError::Storage { .. }), "{error:?}");
    // The intended fault was reached: at least one armed failure was consumed,
    // and only faults for the event key were armed.
    let unconsumed = fixture.backend.unconsumed_fault_suffixes();
    assert!(
        unconsumed.len() < ARMED && unconsumed.iter().all(|s| *s == event_key(STAGE_EVENT)),
        "{unconsumed:?}"
    );
    assert_nothing_staged(&fixture).await;
    // The intent and the reservation landed; the head did not move.
    assert!(
        read(&fixture.storage, &metastore_slot_intent_path(STAGE_SLOT))
            .await
            .is_some()
    );
    // Pending evidence is the `latest_watermark()` error, with the stage event
    // excluded (checked above by event ID) until settlement. No permission
    // view can be built meanwhile, so access is unobservable here, not shown
    // unchanged. The evaluator comparison is made after recovery, below.
    assert_message(
        &fixture
            .ledger
            .latest_watermark()
            .await
            .expect_err("pending head fails closed"),
        "pending",
    );

    let recovered = fixture.ledger.recover_slots().await.expect("recovery");
    assert_eq!(recovered, Some(watermark(STAGE_EVENT, STAGE_SLOT)));
    assert_staged_once(&fixture, &event).await;
    assert_eq!(observe_ledger(&fixture).await, before);

    // A retry of the same event is recognized as published: no second create.
    fixture
        .ledger
        .append_owned(&event)
        .await
        .expect("an exact retry is idempotent");
    assert_staged_once(&fixture, &event).await;
    assert_eq!(observe_ledger(&fixture).await, before);
}

/// A stage writer that crashes before any of its steps after the intent is
/// recovered by the next governance write, with the exact bytes and no second
/// row, and an exact retry adds nothing.
#[tokio::test]
async fn a_crashed_stage_writer_is_recovered_with_exact_bytes_and_no_duplicate_row() {
    for step in [
        reservation_key(STAGE_SLOT),
        PENDING.to_string(),
        event_key(STAGE_EVENT),
        LATEST.to_string(),
    ] {
        let fixture = closed_fixture().await;
        let before = observe_ledger(&fixture).await;
        let event = stage_event(STAGE_SLOT);
        let mut paused = fixture.backend.pause_put(&step);
        let writer = {
            let ledger = fixture.ledger.clone();
            let event = event.clone();
            tokio::spawn(async move { ledger.append_owned(&event).await })
        };
        paused.arrived().await;
        writer.abort();
        assert!(writer.await.expect_err("aborted").is_cancelled());
        drop(paused);

        let (state, next) = fixture
            .ledger
            .governance_mutation_view()
            .await
            .unwrap_or_else(|error| panic!("{step}: recovery: {error}"));
        assert_eq!(next, STAGE_SLOT + 1, "{step}");
        assert_eq!(
            state.grants.get(STAGE_GRANT),
            Some(&stage_row(LifecycleState::Disabled)),
            "{step}"
        );
        assert_staged_once(&fixture, &event).await;
        assert_eq!(observe_ledger(&fixture).await, before, "{step}");

        fixture
            .ledger
            .append_owned(&event)
            .await
            .unwrap_or_else(|error| panic!("{step}: exact retry: {error}"));
        assert_staged_once(&fixture, &event).await;
        assert_eq!(observe_ledger(&fixture).await, before, "{step}");
    }
}

/// A foreign claim on the stage slot, as far as the existing API tells it
/// apart. An own interrupted append is adopted with identical bytes (the test
/// above). A competitor's intent for another event is adopted as theirs, and
/// the stage writer gets an error and writes nothing; only an explicit re-plan
/// publishes the stage, at the next slot, with the same event ID and a
/// different sequence, so different bytes.
#[tokio::test]
async fn a_foreign_intent_on_the_stage_slot_is_adopted_and_the_stage_replans_above_it() {
    let fixture = closed_fixture().await;
    let before = observe_ledger(&fixture).await;
    let foreign = principal("foreign-4", STAGE_SLOT, "dave");
    let intent = MetastoreSlotIntentV1::new(
        fixture.storage.scope(),
        &foreign,
        String::from_utf8(event_bytes(&foreign).to_vec()).expect("utf8"),
    )
    .expect("intent");
    fixture
        .storage
        .put_raw(
            &metastore_slot_intent_path(STAGE_SLOT),
            serde_json::to_vec_pretty(&intent).expect("encode").into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("foreign intent");

    let original = stage_event(STAGE_SLOT);
    fixture
        .ledger
        .append_owned(&original)
        .await
        .expect_err("another event owns the slot");
    assert_nothing_staged(&fixture).await;
    assert_eq!(
        read(&fixture.storage, &event_key("foreign-4")).await,
        Some(event_bytes(&foreign)),
        "the foreign event, not the stage, was adopted"
    );
    assert_eq!(observe_ledger(&fixture).await, before);

    let mut replans = Vec::new();
    let published = fixture
        .ledger
        .append_owned_plan(vec![original.clone()], |state, next, suffix| {
            replans.push((next, suffix.len()));
            assert!(state.principals.contains_key("dave"));
            Ok(suffix
                .iter()
                .zip(next..)
                .map(|(event, sequence)| {
                    let mut event = event.clone();
                    event.sequence = sequence;
                    event
                })
                .collect())
        })
        .await
        .expect("replan");
    assert_eq!(replans, vec![(STAGE_SLOT + 1, 1)]);
    let replanned = stage_event(STAGE_SLOT + 1);
    assert_eq!(published, vec![replanned.clone()]);
    assert_ne!(event_bytes(&original), event_bytes(&replanned));
    assert_staged_once(&fixture, &replanned).await;
    assert_eq!(
        fixture.ledger.latest_watermark().await.expect("head"),
        Some(watermark(STAGE_EVENT, STAGE_SLOT + 1))
    );
    let after = observe_ledger(&fixture).await;
    assert_eq!(after, before);
}

/// A reservation with neither an intent nor an event, whoever holds it, is
/// not adopted and is not fenced: the stage writer fails closed, nothing is
/// staged, and access is unchanged. The API does not say whose it is.
#[tokio::test]
async fn an_unresolved_foreign_reservation_blocks_the_stage_without_changing_access() {
    let fixture = closed_fixture().await;
    let before = observe_ledger(&fixture).await;
    fixture
        .storage
        .put_raw(
            &reservation_key(STAGE_SLOT),
            Bytes::from_static(b"foreign-orphan"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("reserve");
    let error = fixture
        .ledger
        .append_owned(&stage_event(STAGE_SLOT))
        .await
        .expect_err("fail closed");
    assert_message(&error, LEDGER_RESERVATION_UNRESOLVED);
    assert_nothing_staged(&fixture).await;
    assert!(
        read(&fixture.storage, &metastore_slot_intent_path(STAGE_SLOT))
            .await
            .is_none()
    );
    assert_eq!(
        read(&fixture.storage, &reservation_key(STAGE_SLOT)).await,
        Some(Bytes::from_static(b"foreign-orphan"))
    );
    assert_eq!(
        fixture.ledger.latest_watermark().await.expect("head"),
        Some(watermark("legacy-g", 3))
    );
    assert_eq!(observe_ledger(&fixture).await, before);
    fixture.backend.assert_no_reservation_deletes();
}

#[cfg(feature = "format-marker-admin")]
#[path = "stage_intent_adoption.rs"]
mod stage_intent_adoption;
