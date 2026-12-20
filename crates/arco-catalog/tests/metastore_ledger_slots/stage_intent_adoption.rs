//! ADR-045 current behavior at the V1 slot-intent boundary.
//!
//! The existing in-memory fixture seeds the first activation and format
//! marker directly. The owned append writes the synthetic Disabled intent;
//! retirement and replacement use the ledger protocol admin APIs in memory.
//! These observations leave the cross-activation adoption policy open.

use super::*;
use arco_catalog::metastore::ledger::protocol::{
    activate_ledger_protocol, load_ledger_protocol, require_ledger_protocol, retire_ledger_protocol,
};

async fn scoped_objects(storage: &ScopedStorage) -> BTreeMap<String, (String, Bytes)> {
    let mut objects = BTreeMap::new();
    for meta in storage.list_meta("").await.expect("list scope") {
        let path = meta.path.as_str();
        let bytes = storage.get_raw(path).await.expect("read listed object");
        objects.insert(path.to_owned(), (meta.version, bytes));
    }
    objects
}

async fn leave_stage_intent(fixture: &Fixture) -> MetastoreEvent {
    let intent_path = metastore_slot_intent_path(STAGE_SLOT);
    let before = scoped_objects(&fixture.storage).await;
    for path in [
        &intent_path,
        &reservation_key(STAGE_SLOT),
        &event_key(STAGE_EVENT),
    ] {
        assert!(!before.contains_key(path), "unexpected setup object {path}");
    }

    let event = stage_event(STAGE_SLOT);
    let mut paused = fixture.backend.pause_put(&reservation_key(STAGE_SLOT));
    let writer = {
        let ledger = fixture.ledger.clone();
        let event = event.clone();
        tokio::spawn(async move { ledger.append_owned(&event).await })
    };
    tokio::time::timeout(Duration::from_secs(5), paused.arrived())
        .await
        .expect("writer reaches the reservation PUT");
    writer.abort();
    assert!(writer.await.expect_err("writer aborted").is_cancelled());

    let mut after = scoped_objects(&fixture.storage).await;
    let (_, bytes) = after.remove(&intent_path).expect("intent landed");
    let intent = MetastoreSlotIntentV1::decode(&bytes, fixture.storage.scope(), STAGE_SLOT)
        .expect("valid V1 intent");
    assert_eq!(intent.event_id, event.event_id);
    assert_eq!(intent.event_json.as_bytes(), event_bytes(&event).as_ref());
    // This covers both watermark objects as well as the missing reservation and event.
    assert_eq!(after, before);
    event
}

async fn retire(
    fixture: &Fixture,
    original: &LedgerProtocolActivationV1,
) -> LedgerProtocolActivationV1 {
    let retired = retire_ledger_protocol(
        &fixture.storage,
        &original.activation_id,
        "operator",
        "synthetic retirement with outstanding intent",
    )
    .await
    .expect("retire fixture activation");
    assert!(!retired.is_active());
    assert_eq!(retired.activation_id, original.activation_id);
    assert_eq!(retired.deployment_id, original.deployment_id);
    assert_eq!(retired.generation, original.generation);
    retired
}

async fn assert_ordinary_adoption(
    fixture: &Fixture,
    event: &MetastoreEvent,
    access_before: &Observed,
) {
    let mut expected_grants = fixture
        .ledger
        .replay()
        .await
        .expect("replay before recovery")
        .grants;
    assert!(
        expected_grants
            .insert(STAGE_GRANT.into(), stage_row(LifecycleState::Disabled))
            .is_none(),
        "stage key must be absent before recovery"
    );
    let (state, next) = fixture
        .ledger
        .governance_mutation_view()
        .await
        .expect("ordinary governance mutation view recovers the slot");
    assert_eq!(next, STAGE_SLOT + 1);
    assert_eq!(
        state.grants, expected_grants,
        "recovery adds exactly the keyed Disabled grant and preserves every prior row"
    );
    assert_eq!(
        read(&fixture.storage, &event_key(&event.event_id)).await,
        Some(event_bytes(event)),
        "recovery stores the exact original event bytes"
    );
    assert_eq!(
        fixture.ledger.latest_watermark().await.expect("head"),
        Some(watermark(STAGE_EVENT, STAGE_SLOT))
    );
    // Re-evaluate LoadTable for the fixture principal at the published head.
    assert_baseline(access_before);
    assert_eq!(
        access_before.release_1_records,
        vec![RecordKind::Allow, RecordKind::WouldDeny]
    );
    let access_after = observe_ledger(fixture).await;
    assert_eq!(
        access_after.release_1, access_before.release_1,
        "Release 1 with the legacy guard"
    );
    assert_eq!(
        access_after.release_1_records, access_before.release_1_records,
        "Release 1 decision record kinds"
    );
    assert_eq!(
        access_after.typed_a1, access_before.typed_a1,
        "Release 1 typed A1 without the legacy guard"
    );
    assert_eq!(
        access_after.new_rule_allowed, access_before.new_rule_allowed,
        "Release 2 Enforce decision"
    );
    assert_active_stage_changes_access(state.clone(), &event.event_id);

    let published_objects = scoped_objects(&fixture.storage).await;
    // append_owned reports unit success for an already-published exact event.
    let retry = fixture.ledger.append_owned(event).await;
    assert!(matches!(retry, Ok(())), "same-event retry: {retry:?}");
    assert_eq!(
        fixture
            .ledger
            .governance_mutation_view()
            .await
            .expect("repeat recovery"),
        (state, next)
    );
    assert_eq!(scoped_objects(&fixture.storage).await, published_objects);
    assert_staged_once(fixture, event).await;
}

#[tokio::test]
async fn original_activation_adopts_the_intent_only_stage() {
    let fixture = closed_fixture().await;
    let original = require_ledger_protocol(&fixture.storage)
        .await
        .expect("active fixture");
    let access_before = observe_ledger(&fixture).await;
    let event = leave_stage_intent(&fixture).await;

    assert_ordinary_adoption(&fixture, &event, &access_before).await;
    assert_eq!(
        require_ledger_protocol(&fixture.storage)
            .await
            .expect("still active"),
        original
    );
}

#[tokio::test]
async fn retired_activation_refuses_intent_only_stage_recovery() {
    let fixture = closed_fixture().await;
    let original = require_ledger_protocol(&fixture.storage)
        .await
        .expect("active fixture");
    let prior_state = fixture.ledger.replay().await.expect("replay old head");
    leave_stage_intent(&fixture).await;
    let retired = retire(&fixture, &original).await;
    assert_eq!(
        load_ledger_protocol(&fixture.storage)
            .await
            .expect("read retirement"),
        Some(retired)
    );
    let before = scoped_objects(&fixture.storage).await;
    let error = fixture
        .ledger
        .recover_slots()
        .await
        .expect_err("retired recovery refuses");
    assert_message(&error, LEDGER_PROTOCOL_NOT_ACTIVE);
    assert!(matches!(
        error,
        CatalogError::RequestFailed {
            http_status: 409,
            ..
        }
    ));
    assert_eq!(scoped_objects(&fixture.storage).await, before);

    // The ordinary view still returns the prior replay and leaves the stage slot open.
    let (state, next) = fixture
        .ledger
        .governance_mutation_view()
        .await
        .expect("ordinary view returns the prior state");
    assert_eq!(state, prior_state);
    assert_eq!(next, STAGE_SLOT);
    assert_nothing_staged(&fixture).await;
    assert_eq!(scoped_objects(&fixture.storage).await, before);
}

#[tokio::test]
async fn replacement_activation_adopts_the_earlier_intent_only_stage() {
    let fixture = closed_fixture().await;
    let original = require_ledger_protocol(&fixture.storage)
        .await
        .expect("active fixture");
    let access_before = observe_ledger(&fixture).await;
    let event = leave_stage_intent(&fixture).await;
    let mut original_objects = scoped_objects(&fixture.storage).await;
    original_objects
        .remove(LEDGER_PROTOCOL_ACTIVATION_PATH)
        .expect("original activation object");
    let retired = retire(&fixture, &original).await;
    let LedgerProtocolState::Retired { retired_at_ms, .. } = retired.state else {
        panic!("expected retired activation");
    };

    let later_drain = LedgerDrainAttestation {
        attested_at_ms: retired_at_ms + 1,
        statement: "synthetic drain of the original deployment after retirement".into(),
        ..drain("release-1/b")
    };
    let replacement = activate_ledger_protocol(&fixture.storage, later_drain.clone())
        .await
        .expect("replace the fixture activation");
    assert_eq!(original.deployment_id, "release-1/a");
    assert_eq!(original.generation, 1);
    assert_eq!(replacement.deployment_id, "release-1/b");
    assert_eq!(replacement.generation, 2);
    assert_eq!(replacement.drain, later_drain);
    assert_ne!(replacement.activation_id, original.activation_id);
    assert_eq!(
        replacement.supersedes.as_deref(),
        Some(original.activation_id.as_str())
    );
    assert_eq!(
        require_ledger_protocol(&fixture.storage)
            .await
            .expect("replacement is active"),
        replacement
    );
    let mut replaced_objects = scoped_objects(&fixture.storage).await;
    replaced_objects
        .remove(LEDGER_PROTOCOL_ACTIVATION_PATH)
        .expect("replacement activation object");
    assert_eq!(replaced_objects, original_objects);

    assert_ordinary_adoption(&fixture, &event, &access_before).await;
}
