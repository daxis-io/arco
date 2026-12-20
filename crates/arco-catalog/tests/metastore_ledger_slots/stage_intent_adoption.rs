//! ADR-045 current behavior at the V1 slot-intent boundary.
//!
//! The existing in-memory fixture seeds the first activation and format
//! marker directly. The owned append writes the synthetic Disabled intent.
//! Retired fixtures seed a historical record from before the settled-slot
//! check. The replacement uses the ledger protocol admin API in memory.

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

pub(super) async fn seed_historical_retirement(
    fixture: &Fixture,
    original: &LedgerProtocolActivationV1,
) -> LedgerProtocolActivationV1 {
    let mut retired = original.clone();
    retired.state = LedgerProtocolState::Retired {
        retired_by: "operator".into(),
        reason: "historical fixture with outstanding intent".into(),
        retired_at_ms: original.drain.attested_at_ms + 1,
    };
    let version = fixture
        .storage
        .head_raw(LEDGER_PROTOCOL_ACTIVATION_PATH)
        .await
        .expect("read activation metadata")
        .expect("activation exists")
        .version;
    assert!(matches!(
        fixture
            .storage
            .put_raw(
                LEDGER_PROTOCOL_ACTIVATION_PATH,
                serde_json::to_vec(&retired)
                    .expect("encode retirement")
                    .into(),
                WritePrecondition::MatchesVersion(version),
            )
            .await
            .expect("seed historical retirement"),
        WriteResult::Success { .. }
    ));
    retired
}

async fn assert_retirement_refused(fixture: &Fixture, activation_id: &str, message: &str) {
    let before = scoped_objects(&fixture.storage).await;
    let error = retire_ledger_protocol(&fixture.storage, activation_id, "operator", "rollback")
        .await
        .expect_err("retirement must refuse");
    assert_message(&error, message);
    assert_eq!(scoped_objects(&fixture.storage).await, before);
}

#[tokio::test]
async fn retirement_refuses_an_intent_only_slot() {
    let fixture = closed_fixture().await;
    let original = require_ledger_protocol(&fixture.storage)
        .await
        .expect("active fixture");
    leave_stage_intent(&fixture).await;

    assert_retirement_refused(
        &fixture,
        &original.activation_id,
        "requires slot 4 to be free",
    )
    .await;
}

#[tokio::test]
async fn retirement_refuses_unsettled_or_unreadable_state() {
    let ahead = serde_json::to_vec(&watermark(STAGE_EVENT, STAGE_SLOT)).expect("encode pending");
    let conflicting =
        serde_json::to_vec(&watermark("wrong-event", STAGE_SLOT - 1)).expect("encode pending");
    let missing =
        serde_json::to_vec(&watermark("missing-event", STAGE_SLOT - 1)).expect("encode latest");
    let reservation = reservation_key(STAGE_SLOT);
    let intent = metastore_slot_intent_path(STAGE_SLOT);
    for (path, bytes, message) in [
        (
            reservation.as_str(),
            STAGE_EVENT.as_bytes(),
            "requires slot 4 to be free",
        ),
        (
            PENDING,
            ahead.as_slice(),
            "requires a settled pending watermark",
        ),
        (
            PENDING,
            conflicting.as_slice(),
            "requires a settled pending watermark",
        ),
        (PENDING, b"{", "failed to deserialize metastore watermark"),
        (LATEST, b"{", "failed to deserialize metastore watermark"),
        (
            reservation.as_str(),
            b"\xff",
            "failed to deserialize metastore sequence marker",
        ),
        (intent.as_str(), b"{", "requires slot 4 to be free"),
    ] {
        let fixture = closed_fixture().await;
        let original = require_ledger_protocol(&fixture.storage)
            .await
            .expect("active fixture");
        fixture
            .storage
            .put_raw(path, Bytes::copy_from_slice(bytes), WritePrecondition::None)
            .await
            .expect("seed ledger state");
        assert_retirement_refused(&fixture, &original.activation_id, message).await;
    }

    let fixture = closed_fixture().await;
    let original = require_ledger_protocol(&fixture.storage)
        .await
        .expect("active fixture");
    // Move both watermarks together so only the dangling head causes refusal.
    for path in [PENDING, LATEST] {
        fixture
            .storage
            .put_raw(
                path,
                Bytes::copy_from_slice(&missing),
                WritePrecondition::None,
            )
            .await
            .expect("seed dangling watermark");
    }
    assert_retirement_refused(
        &fixture,
        &original.activation_id,
        "metastore_latest_watermark_missing_event",
    )
    .await;
}

#[tokio::test]
async fn markerless_historical_head_needs_a_durable_latest_watermark() {
    let fixture = fixture();
    for sequence in 1..=2 {
        let event = principal(&format!("historical-{sequence}"), sequence, "alice");
        fixture
            .ledger
            .append_event(&event)
            .await
            .expect("legacy append");
    }
    for path in [LATEST, PENDING] {
        fixture
            .storage
            .delete(path)
            .await
            .expect("seed marker-less history");
    }
    let activation = activate(&fixture.storage).await;

    // The compatibility reader recognizes this fully landed historical prefix.
    let before = scoped_objects(&fixture.storage).await;
    assert_eq!(
        fixture
            .ledger
            .latest_watermark()
            .await
            .expect("historical head"),
        Some(watermark("historical-2", 2))
    );
    assert_eq!(scoped_objects(&fixture.storage).await, before);
    assert_retirement_refused(
        &fixture,
        &activation.activation_id,
        "requires a durable latest watermark",
    )
    .await;

    // Observe the listing before and after arming the fault. Exact slot reads
    // should still see history after the compatibility reader loses its head.
    assert_eq!(
        fixture
            .storage
            .list(SEQUENCES)
            .await
            .expect("list history")
            .len(),
        2
    );
    *fixture
        .backend
        .omitted_listing_fragment
        .lock()
        .expect("listing fault") = Some("/ledger/metastore".into());
    assert!(
        fixture
            .storage
            .list(SEQUENCES)
            .await
            .expect("list with omission")
            .is_empty()
    );
    assert_eq!(
        fixture
            .ledger
            .latest_watermark()
            .await
            .expect("lookup with omission"),
        None
    );
    assert_retirement_refused(
        &fixture,
        &activation.activation_id,
        "requires a durable latest watermark",
    )
    .await;

    *fixture
        .backend
        .omitted_listing_fragment
        .lock()
        .expect("listing fault") = None;
    let report = fixture
        .ledger
        .repair_slots("operator")
        .await
        .expect("offline repair");
    assert_eq!(report.outcome, MetastoreLedgerSlotRepairOutcome::Resolved);
    let expected = watermark("historical-2", 2);
    assert_eq!(report.before.watermark, None);
    assert_eq!(report.after.watermark, Some(expected.clone()));
    let bytes = read(&fixture.storage, LATEST)
        .await
        .expect("repair persisted latest");
    assert_eq!(
        serde_json::from_slice::<MetastoreLedgerWatermark>(&bytes).expect("decode latest"),
        expected
    );
    assert_eq!(read(&fixture.storage, PENDING).await, None);

    retire_and_assert_only_activation_changed(&fixture, &activation).await;
}

#[tokio::test]
async fn markerless_history_with_a_gap_refuses() {
    let gapped = fixture();
    gapped
        .ledger
        .append_event(&principal("historical-2", 2, "alice"))
        .await
        .expect("legacy path permits a gap");
    for path in [LATEST, PENDING] {
        gapped
            .storage
            .delete(path)
            .await
            .expect("seed marker-less history");
    }
    let activation = activate(&gapped.storage).await;
    assert_retirement_refused(
        &gapped,
        &activation.activation_id,
        "requires a durable latest watermark",
    )
    .await;
}

#[tokio::test]
async fn retirement_refuses_later_intent_only_and_reservation_only_slots_without_pending() {
    let fixture = closed_fixture().await;
    fixture
        .storage
        .delete(PENDING)
        .await
        .expect("remove pending");
    let bytes = read(&fixture.storage, LATEST)
        .await
        .expect("durable latest");
    assert_eq!(
        serde_json::from_slice::<MetastoreLedgerWatermark>(&bytes).expect("decode latest"),
        watermark("legacy-g", STAGE_SLOT - 1)
    );
    let activation = require_ledger_protocol(&fixture.storage)
        .await
        .expect("active fixture");
    let event = stage_event(STAGE_SLOT);
    let intent = MetastoreSlotIntentV1::new(
        fixture.storage.scope(),
        &event,
        std::str::from_utf8(&event_bytes(&event))
            .expect("UTF-8")
            .into(),
    )
    .expect("intent");
    for (key, bytes) in [
        (
            metastore_slot_intent_path(STAGE_SLOT),
            serde_json::to_vec(&intent).expect("encode intent"),
        ),
        (reservation_key(STAGE_SLOT), STAGE_EVENT.as_bytes().to_vec()),
    ] {
        fixture
            .storage
            .put_raw(&key, bytes.into(), WritePrecondition::DoesNotExist)
            .await
            .expect("seed outstanding slot");
        assert_retirement_refused(
            &fixture,
            &activation.activation_id,
            "requires slot 4 to be free",
        )
        .await;
        fixture
            .storage
            .delete(&key)
            .await
            .expect("clear synthetic slot");
    }
}

async fn retire_and_assert_only_activation_changed(
    fixture: &Fixture,
    original: &LedgerProtocolActivationV1,
) -> LedgerProtocolActivationV1 {
    let mut before = scoped_objects(&fixture.storage).await;
    let (original_version, original_bytes) = before
        .remove(LEDGER_PROTOCOL_ACTIVATION_PATH)
        .expect("original activation object");
    let retired = retire_ledger_protocol(
        &fixture.storage,
        &original.activation_id,
        "operator",
        "rollback",
    )
    .await
    .expect("retire settled head");
    assert!(matches!(
        &retired.state,
        LedgerProtocolState::Retired { retired_by, reason, retired_at_ms }
            if retired_by == "operator" && reason == "rollback"
                && *retired_at_ms > original.drain.attested_at_ms
    ));
    let mut expected = original.clone();
    expected.state = retired.state.clone();
    assert_eq!(retired, expected);
    assert_eq!(
        load_ledger_protocol(&fixture.storage)
            .await
            .expect("read persisted retirement"),
        Some(retired.clone())
    );

    let mut after = scoped_objects(&fixture.storage).await;
    let (retired_version, retired_bytes) = after
        .remove(LEDGER_PROTOCOL_ACTIVATION_PATH)
        .expect("retired activation object");
    assert_ne!(retired_version, original_version);
    assert_ne!(retired_bytes, original_bytes);
    assert_eq!(after, before);
    retired
}

#[tokio::test]
async fn settled_retirement_changes_only_activation_and_retries_without_writing() {
    let fixture = closed_fixture().await;
    let original = require_ledger_protocol(&fixture.storage)
        .await
        .expect("active fixture");
    let retired = retire_and_assert_only_activation_changed(&fixture, &original).await;
    let after = scoped_objects(&fixture.storage).await;
    assert_eq!(
        retire_ledger_protocol(
            &fixture.storage,
            &original.activation_id,
            "operator",
            "retry"
        )
        .await
        .expect("retry same retirement"),
        retired
    );
    assert_eq!(scoped_objects(&fixture.storage).await, after);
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
    let retired = seed_historical_retirement(&fixture, &original).await;
    assert_eq!(
        load_ledger_protocol(&fixture.storage)
            .await
            .expect("read retirement"),
        Some(retired.clone())
    );
    let before = scoped_objects(&fixture.storage).await;
    assert_retirement_refused(
        &fixture,
        "wrong-activation",
        "activation changed before retirement",
    )
    .await;
    assert_eq!(
        retire_ledger_protocol(
            &fixture.storage,
            &original.activation_id,
            "operator",
            "retry"
        )
        .await
        .expect("historical retirement retries despite the intent"),
        retired
    );
    assert_eq!(scoped_objects(&fixture.storage).await, before);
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
    let retired = seed_historical_retirement(&fixture, &original).await;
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
