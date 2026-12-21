use super::*;
use arco_catalog::metastore::ledger::protocol::require_ledger_protocol;

async fn put(fixture: &Fixture, path: &str, bytes: impl Into<Bytes>) {
    assert!(matches!(
        fixture
            .storage
            .put_raw(path, bytes.into(), WritePrecondition::None)
            .await
            .expect("fixture PUT"),
        WriteResult::Success { .. }
    ));
}

async fn claim(fixture: &Fixture, event: &MetastoreEvent, bytes: &Bytes) {
    let intent = MetastoreSlotIntentV1::new(
        fixture.storage.scope(),
        event,
        std::str::from_utf8(bytes).expect("UTF-8").to_string(),
    )
    .expect("intent");
    put(
        fixture,
        &metastore_slot_intent_path(event.sequence),
        serde_json::to_vec(&intent).expect("intent bytes"),
    )
    .await;
}

fn write_attempts(fixture: &Fixture) -> (usize, usize) {
    (
        fixture.backend.put_attempts.load(Ordering::Relaxed),
        fixture.backend.deletes.lock().expect("deletes").len(),
    )
}

async fn refuse(
    fixture: &Fixture,
    activation: &LedgerProtocolActivationV1,
    event: &MetastoreEvent,
    bytes: &Bytes,
    reason: &str,
) {
    let before = write_attempts(fixture);
    let error = fixture
        .ledger
        .settle_exact_owned_slot_for_test(activation, event, bytes)
        .await
        .expect_err(reason);
    assert_message(&error, reason);
    assert_eq!(write_attempts(fixture), before, "{reason}");
}

#[tokio::test]
async fn exact_settlement_resumes_each_crash_point_and_recognizes_history() {
    for step in [
        reservation_key(STAGE_SLOT),
        PENDING.into(),
        event_key(STAGE_EVENT),
        LATEST.into(),
    ] {
        let fixture = closed_fixture().await;
        let activation = require_ledger_protocol(&fixture.storage)
            .await
            .expect("activation");
        let event = stage_event(STAGE_SLOT);
        let bytes = event_bytes(&event);
        let mut paused = fixture.backend.pause_put(&step);
        let ledger = fixture.ledger.clone();
        let append = event.clone();
        let writer = tokio::spawn(async move { ledger.append_owned(&append).await });
        paused.arrived().await;
        writer.abort();
        assert!(writer.await.expect_err("aborted").is_cancelled());
        drop(paused);

        let head = watermark(STAGE_EVENT, STAGE_SLOT);
        let later = principal("later", STAGE_SLOT + 1, "later");
        claim(&fixture, &later, &event_bytes(&later)).await;
        assert_eq!(
            fixture
                .ledger
                .settle_exact_owned_slot_for_test(&activation, &event, &bytes)
                .await
                .expect(&step),
            head
        );
        assert_staged_once(&fixture, &event).await;
        assert!(read(&fixture.storage, &event_key("later")).await.is_none());
        assert!(
            read(&fixture.storage, &reservation_key(later.sequence))
                .await
                .is_none()
        );
        assert_eq!(
            read(&fixture.storage, LATEST).await,
            Some(serde_json::to_vec_pretty(&head).expect("watermark").into())
        );

        let before = write_attempts(&fixture);
        assert_eq!(
            fixture
                .ledger
                .settle_exact_owned_slot_for_test(&activation, &event, &bytes)
                .await
                .expect("retry"),
            head
        );
        assert_eq!(write_attempts(&fixture), before);

        fixture
            .ledger
            .append_owned(&later)
            .await
            .expect("later append");
        let before = write_attempts(&fixture);
        assert_eq!(
            fixture
                .ledger
                .settle_exact_owned_slot_for_test(&activation, &event, &bytes)
                .await
                .expect("historic retry"),
            head
        );
        assert_eq!(write_attempts(&fixture), before);
    }
}

#[tokio::test]
async fn exact_settlement_reconciles_failed_and_lost_write_acknowledgements() {
    for fault in [Fault::FailPut, Fault::LandThenFailPut] {
        let fixture = closed_fixture().await;
        let activation = require_ledger_protocol(&fixture.storage)
            .await
            .expect("activation");
        let event = stage_event(STAGE_SLOT);
        let bytes = event_bytes(&event);
        claim(&fixture, &event, &bytes).await;
        for step in [
            reservation_key(STAGE_SLOT),
            PENDING.into(),
            event_key(STAGE_EVENT),
            LATEST.into(),
        ] {
            fixture.backend.inject(fault, &step);
        }
        assert_eq!(
            fixture
                .ledger
                .settle_exact_owned_slot_for_test(&activation, &event, &bytes)
                .await
                .expect("settlement"),
            watermark(STAGE_EVENT, STAGE_SLOT)
        );
        assert!(fixture.backend.unconsumed_fault_suffixes().is_empty());
        assert_staged_once(&fixture, &event).await;
    }
}

#[tokio::test]
async fn exact_settlement_refuses_missing_and_conflicting_claims_without_writes() {
    let fixture = closed_fixture().await;
    let activation = require_ledger_protocol(&fixture.storage)
        .await
        .expect("activation");
    let event = stage_event(STAGE_SLOT);
    let bytes = event_bytes(&event);
    let reservation = reservation_key(STAGE_SLOT);
    let missing = "missing or mismatched intent";
    let conflict = "conflicting reservation or event bytes";
    refuse(&fixture, &activation, &event, &bytes, missing).await;
    put(&fixture, &reservation, "foreign").await;
    refuse(&fixture, &activation, &event, &bytes, missing).await;

    let foreign = principal("foreign", STAGE_SLOT, "foreign");
    claim(&fixture, &foreign, &event_bytes(&foreign)).await;
    refuse(&fixture, &activation, &event, &bytes, missing).await;

    let mut other_encoding = bytes.to_vec();
    other_encoding.push(b' ');
    let other_encoding = Bytes::from(other_encoding);
    claim(&fixture, &event, &other_encoding).await;
    refuse(&fixture, &activation, &event, &bytes, missing).await;

    claim(&fixture, &event, &bytes).await;
    refuse(&fixture, &activation, &event, &bytes, conflict).await;
    put(&fixture, &reservation, STAGE_EVENT).await;
    put(&fixture, &event_key(STAGE_EVENT), other_encoding).await;
    refuse(&fixture, &activation, &event, &bytes, conflict).await;

    let filler = MetastoreEvent {
        mutation: MetastoreMutation::AppendAborted,
        ..event.clone()
    };
    put(&fixture, &event_key(STAGE_EVENT), event_bytes(&filler)).await;
    refuse(&fixture, &activation, &event, &bytes, conflict).await;
    claim(&fixture, &filler, &event_bytes(&filler)).await;
    refuse(
        &fixture,
        &activation,
        &filler,
        &event_bytes(&filler),
        "invalid target event",
    )
    .await;
}

#[tokio::test]
async fn exact_settlement_requires_a_contiguous_cut_and_the_expected_activation() {
    let fixture = closed_fixture().await;
    let activation = require_ledger_protocol(&fixture.storage)
        .await
        .expect("activation");
    let later = stage_event(STAGE_SLOT + 1);
    let event = stage_event(STAGE_SLOT);
    let bytes = event_bytes(&event);
    claim(&fixture, &later, &event_bytes(&later)).await;
    refuse(
        &fixture,
        &activation,
        &later,
        &event_bytes(&later),
        "predecessor is unsettled",
    )
    .await;

    claim(&fixture, &event, &bytes).await;
    let other = LedgerProtocolActivationV1::first(fixture.storage.scope(), drain("release-1/b"))
        .expect("other activation");
    refuse(&fixture, &other, &event, &bytes, "activation changed").await;
    put(
        &fixture,
        PENDING,
        serde_json::to_vec(&watermark("foreign", STAGE_SLOT)).expect("pending"),
    )
    .await;
    refuse(&fixture, &activation, &event, &bytes, "conflicting pending").await;

    put(
        &fixture,
        LATEST,
        serde_json::to_vec(&watermark(STAGE_EVENT, STAGE_SLOT)).expect("latest"),
    )
    .await;
    put(&fixture, &reservation_key(STAGE_SLOT), STAGE_EVENT).await;
    refuse(
        &fixture,
        &activation,
        &event,
        &bytes,
        "missing settled effect",
    )
    .await;
    put(&fixture, &event_key(STAGE_EVENT), bytes.clone()).await;
    put(
        &fixture,
        LATEST,
        serde_json::to_vec(&watermark("foreign", STAGE_SLOT + 1)).expect("latest"),
    )
    .await;
    refuse(
        &fixture,
        &activation,
        &event,
        &bytes,
        "gap in settled prefix",
    )
    .await;
}

#[tokio::test]
async fn exact_settlement_refuses_the_exact_bytes_of_a_compatible_filler() {
    let fixture = fixture();
    let activation = activate(&fixture.storage).await;
    fixture
        .ledger
        .append_owned(&principal("first", 1, "alice"))
        .await
        .expect("first event");
    put(&fixture, &reservation_key(2), "orphan").await;
    fixture
        .ledger
        .repair_slots("operator")
        .await
        .expect("repair");
    let bytes = read(&fixture.storage, &event_key("orphan"))
        .await
        .expect("compatible filler");
    let filler = serde_json::from_slice(&bytes).expect("filler event");
    refuse(
        &fixture,
        &activation,
        &filler,
        &bytes,
        "replay-neutral target",
    )
    .await;
}

#[tokio::test]
async fn exact_settlement_refuses_predecessor_copies_even_when_replay_would_change() {
    let fixture = fixture();
    let activation = activate(&fixture.storage).await;
    let first = principal("first", 1, "alice");
    fixture
        .ledger
        .append_owned(&first)
        .await
        .expect("first event");

    let neutral = MetastoreEvent {
        sequence: 2,
        event_id: "neutral".into(),
        ..first.clone()
    };
    let bytes = event_bytes(&neutral);
    claim(&fixture, &neutral, &bytes).await;
    refuse(
        &fixture,
        &activation,
        &neutral,
        &bytes,
        "replay-neutral target",
    )
    .await;
    fixture
        .ledger
        .append_owned(&neutral)
        .await
        .expect("ordinary append can reassert an unchanged record");

    let intervening = principal("intervening", 3, "alice");
    fixture
        .ledger
        .append_owned(&intervening)
        .await
        .expect("intervening update");
    assert_ne!(intervening.mutation, first.mutation);
    let restore = MetastoreEvent {
        sequence: 4,
        event_id: "restore".into(),
        ..first
    };
    let bytes = event_bytes(&restore);
    claim(&fixture, &restore, &bytes).await;
    refuse(
        &fixture,
        &activation,
        &restore,
        &bytes,
        "cannot be distinguished from a filler",
    )
    .await;
}

#[tokio::test]
async fn exact_settlement_refuses_intentless_legacy_history_after_reopen() {
    let mut fixture = fixture();
    fixture
        .ledger
        .append_event(&principal("legacy", 1, "alice"))
        .await
        .expect("legacy append");
    assert!(
        read(&fixture.storage, &metastore_slot_intent_path(1))
            .await
            .is_none()
    );

    let activation = activate(&fixture.storage).await;
    #[cfg(feature = "format-marker-admin")]
    {
        let original = read(&fixture.storage, LEDGER_PROTOCOL_ACTIVATION_PATH).await;
        assert_eq!(
            arco_catalog::metastore::ledger::protocol::activate_ledger_protocol_with_legacy_boundary(
                &fixture.storage, activation.drain.clone(),
            )
            .await
            .expect("historical record retry"),
            activation
        );
        assert_eq!(
            read(&fixture.storage, LEDGER_PROTOCOL_ACTIVATION_PATH).await,
            original
        );
    }
    let target = principal("target", 2, "bob");
    let bytes = event_bytes(&target);
    claim(&fixture, &target, &bytes).await;
    fixture.ledger = MetastoreLedger::new(fixture.storage.clone()).expect("reopen ledger");
    refuse(
        &fixture,
        &activation,
        &target,
        &bytes,
        "missing owned intent",
    )
    .await;

    fixture
        .ledger
        .append_owned(&target)
        .await
        .expect("generic settlement still handles legacy history");
    refuse(
        &fixture,
        &activation,
        &target,
        &bytes,
        "missing owned intent",
    )
    .await;
}

#[tokio::test]
async fn exact_settlement_refuses_a_prefix_with_a_lost_owned_intent() {
    let fixture = closed_fixture().await;
    let activation = require_ledger_protocol(&fixture.storage)
        .await
        .expect("activation");
    let target = stage_event(STAGE_SLOT);
    let bytes = event_bytes(&target);
    claim(&fixture, &target, &bytes).await;

    let path = metastore_slot_intent_path(STAGE_SLOT - 1);
    let saved = read(&fixture.storage, &path).await.expect("owned intent");
    fixture
        .storage
        .delete(&path)
        .await
        .expect("simulate lost owned intent");
    refuse(
        &fixture,
        &activation,
        &target,
        &bytes,
        "missing owned intent",
    )
    .await;

    put(&fixture, &path, saved).await;
    assert_eq!(
        fixture
            .ledger
            .settle_exact_owned_slot_for_test(&activation, &target, &bytes)
            .await
            .expect("settle with complete owned evidence"),
        watermark(STAGE_EVENT, STAGE_SLOT),
    );
    assert_staged_once(&fixture, &target).await;
}

#[tokio::test]
async fn exact_settlement_refuses_a_gap_left_by_compatible_repair() {
    let fixture = fixture();
    let activation = activate(&fixture.storage).await;
    fixture
        .ledger
        .append_owned(&principal("first", 1, "alice"))
        .await
        .expect("owned first slot");
    put(&fixture, &reservation_key(3), "orphan").await;
    let repaired_cut = serde_json::to_vec_pretty(&watermark("orphan", 3)).expect("watermark");
    put(&fixture, PENDING, repaired_cut.clone()).await;
    let repair = fixture
        .ledger
        .repair_slots("operator")
        .await
        .expect("compatible repair");
    assert_eq!(repair.outcome, MetastoreLedgerSlotRepairOutcome::Resolved);
    assert!(read(&fixture.storage, &reservation_key(2)).await.is_none());
    assert_eq!(
        read(&fixture.storage, LATEST).await,
        Some(repaired_cut.into())
    );

    let target = principal("target", 4, "bob");
    let bytes = event_bytes(&target);
    claim(&fixture, &target, &bytes).await;
    refuse(
        &fixture,
        &activation,
        &target,
        &bytes,
        "gap in settled prefix",
    )
    .await;
}

#[tokio::test]
async fn exact_settlement_preserves_concurrently_advanced_watermark_versions() {
    for path in [PENDING, LATEST] {
        let fixture = closed_fixture().await;
        let activation = require_ledger_protocol(&fixture.storage)
            .await
            .expect("activation");
        let event = stage_event(STAGE_SLOT);
        let bytes = event_bytes(&event);
        claim(&fixture, &event, &bytes).await;
        let ledger = fixture.ledger.clone();
        let mut paused = fixture.backend.pause_put(path);
        let exact = tokio::spawn(async move {
            ledger
                .settle_exact_owned_slot_for_test(&activation, &event, &bytes)
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), paused.arrived())
            .await
            .expect("exact settlement attempts the watermark PUT");

        let later = principal("later", STAGE_SLOT + 1, "later");
        fixture
            .ledger
            .append_owned(&later)
            .await
            .expect("recover target and advance both markers");
        let advanced = Bytes::from(
            serde_json::to_vec_pretty(&watermark("later", later.sequence)).expect("advanced bytes"),
        );
        assert_eq!(
            read(&fixture.storage, path).await,
            Some(advanced.clone()),
            "{path}"
        );
        let version = fixture
            .storage
            .head_raw(path)
            .await
            .expect("head")
            .expect("marker")
            .version;

        paused.release();
        assert_eq!(
            exact.await.expect("join").expect("exact settlement"),
            watermark(STAGE_EVENT, STAGE_SLOT),
            "{path}"
        );
        assert_eq!(read(&fixture.storage, path).await, Some(advanced), "{path}");
        assert_eq!(
            fixture
                .storage
                .head_raw(path)
                .await
                .expect("head")
                .expect("marker")
                .version,
            version,
            "{path} was rewritten by the stale attempt"
        );
        assert_staged_once(&fixture, &stage_event(STAGE_SLOT)).await;
    }
}

#[cfg(feature = "format-marker-admin")]
mod legacy_boundary {
    use super::super::stage_intent_adoption::seed_historical_retirement;
    use super::*;
    use arco_catalog::metastore::ledger::protocol::{
        LedgerLegacyBoundary, activate_ledger_protocol,
        activate_ledger_protocol_with_legacy_boundary, retire_ledger_protocol,
    };

    async fn activate_boundary(fixture: &Fixture) -> LedgerProtocolActivationV1 {
        activate_ledger_protocol_with_legacy_boundary(&fixture.storage, drain("release-1/a"))
            .await
            .expect("first activation")
    }

    #[tokio::test]
    async fn retirement_requires_latest_to_cover_the_captured_legacy_boundary() {
        let fixture = fixture();
        for event in [
            principal("first", 1, "alice"),
            principal("legacy", 2, "bob"),
        ] {
            fixture
                .ledger
                .append_event(&event)
                .await
                .expect("legacy append");
        }
        let activation = activate_boundary(&fixture).await;
        assert_eq!(
            activation.legacy_boundary,
            Some(LedgerLegacyBoundary::Settled {
                sequence: 2,
                event_id: "legacy".into()
            })
        );
        let original = read(&fixture.storage, LEDGER_PROTOCOL_ACTIVATION_PATH).await;
        fixture
            .storage
            .delete(PENDING)
            .await
            .expect("clear pending watermark");
        fixture
            .storage
            .delete(LATEST)
            .await
            .expect("clear latest watermark");

        for latest in [
            None,
            Some(watermark("first", 1)),
            Some(watermark("wrong", 2)),
        ] {
            if let Some(latest) = latest {
                put(
                    &fixture,
                    LATEST,
                    serde_json::to_vec(&latest).expect("encode latest"),
                )
                .await;
            }
            let before = write_attempts(&fixture);
            let error = retire_ledger_protocol(
                &fixture.storage,
                &activation.activation_id,
                "operator",
                "rollback",
            )
            .await
            .expect_err("latest must cover the legacy boundary");
            assert_message(
                &error,
                "requires a latest watermark covering the legacy boundary",
            );
            assert_eq!(write_attempts(&fixture), before);
            assert_eq!(
                read(&fixture.storage, LEDGER_PROTOCOL_ACTIVATION_PATH).await,
                original
            );
        }

        put(
            &fixture,
            LATEST,
            serde_json::to_vec(&watermark("legacy", 2)).expect("encode latest"),
        )
        .await;
        retire_ledger_protocol(
            &fixture.storage,
            &activation.activation_id,
            "operator",
            "rollback",
        )
        .await
        .expect("latest covers the legacy boundary");
    }

    #[tokio::test]
    async fn settles_and_reproves_mixed_history_after_reopen() {
        let mut fixture = fixture();
        let legacy = principal("legacy", 1, "alice");
        let target = principal("target", 2, "bob");
        let bytes = event_bytes(&target);
        fixture
            .ledger
            .append_event(&legacy)
            .await
            .expect("legacy append");

        let activation = activate_boundary(&fixture).await;
        assert_eq!(
            activation.legacy_boundary,
            Some(LedgerLegacyBoundary::Settled {
                sequence: 1,
                event_id: "legacy".into()
            })
        );
        assert!(
            read(&fixture.storage, &metastore_slot_intent_path(1))
                .await
                .is_none()
        );
        claim(&fixture, &target, &bytes).await;
        assert_eq!(
            fixture
                .ledger
                .settle_exact_owned_slot_for_test(&activation, &target, &bytes)
                .await
                .expect("settlement across the legacy head"),
            watermark("target", 2)
        );
        fixture
            .ledger
            .append_owned(&principal("later", 3, "carol"))
            .await
            .expect("later append");

        fixture.ledger = MetastoreLedger::new(fixture.storage.clone()).expect("reopen");
        let reopened = require_ledger_protocol(&fixture.storage)
            .await
            .expect("reloaded activation");
        assert_eq!(activation, reopened);
        let before = write_attempts(&fixture);
        assert_eq!(
            fixture
                .ledger
                .settle_exact_owned_slot_for_test(&reopened, &target, &bytes)
                .await
                .expect("mixed historical proof"),
            watermark("target", 2)
        );
        assert_eq!(write_attempts(&fixture), before);

        let later_intent = metastore_slot_intent_path(3);
        let original_intent = read(&fixture.storage, &later_intent)
            .await
            .expect("owned intent");
        fixture
            .storage
            .delete(&later_intent)
            .await
            .expect("simulate lost intent");
        refuse(&fixture, &reopened, &target, &bytes, "missing owned intent").await;
        put(&fixture, &later_intent, original_intent).await;

        // Validate intents even within the legacy prefix, including exact bytes.
        let mut altered_encoding = event_bytes(&legacy).to_vec();
        altered_encoding.push(b' ');
        claim(&fixture, &legacy, &altered_encoding.into()).await;
        refuse(
            &fixture,
            &reopened,
            &target,
            &bytes,
            "inconsistent intent in settled prefix",
        )
        .await;
        let legacy_bytes = event_bytes(&legacy);
        claim(&fixture, &legacy, &legacy_bytes).await;
        refuse(
            &fixture,
            &reopened,
            &legacy,
            &legacy_bytes,
            "target is not above the legacy boundary",
        )
        .await;

        // A coherent reservation and event at the cut still must match the
        // event ID captured at activation.
        let replacement = principal("replacement", 1, "alice");
        put(&fixture, &reservation_key(1), "replacement").await;
        put(
            &fixture,
            &event_key("replacement"),
            event_bytes(&replacement),
        )
        .await;
        refuse(
            &fixture,
            &reopened,
            &target,
            &bytes,
            "legacy boundary event identity mismatch",
        )
        .await;
    }

    #[tokio::test]
    async fn mixed_prefix_settlement_stops_if_activation_is_retired_during_proof() {
        let fixture = fixture();
        fixture
            .ledger
            .append_event(&principal("legacy", 1, "alice"))
            .await
            .expect("legacy append");
        let activation = activate_boundary(&fixture).await;
        fixture
            .ledger
            .append_owned(&principal("owned", 2, "bob"))
            .await
            .expect("owned predecessor");

        let target = principal("target", 3, "carol");
        let bytes = event_bytes(&target);
        claim(&fixture, &target, &bytes).await;
        let mut paused = fixture.backend.pause_get(&event_key("legacy"));
        let ledger = fixture.ledger.clone();
        let proof_activation = activation.clone();
        let attempt = tokio::spawn(async move {
            ledger
                .settle_exact_owned_slot_for_test(&proof_activation, &target, &bytes)
                .await
        });
        // Only prefix proof reads this event. The target reads and the initial
        // activation check have already finished when the GET reaches this gate.
        tokio::time::timeout(Duration::from_secs(10), paused.arrived())
            .await
            .expect("settlement reached the prefix GET");
        let (puts, deletes) = write_attempts(&fixture);
        let pending = read(&fixture.storage, PENDING).await;
        let latest = read(&fixture.storage, LATEST).await;
        // Simulate a pre-check retirement to exercise the proof's own activation
        // recheck. Administrative retirement now refuses this outstanding claim.
        let retired = seed_historical_retirement(&fixture, &activation).await;
        assert!(!retired.is_active());
        assert_eq!(
            write_attempts(&fixture),
            (puts + 1, deletes),
            "only retirement writes"
        );

        paused.release();
        let error = attempt
            .await
            .expect("join")
            .expect_err("retired activation must stop settlement");
        assert_message(&error, LEDGER_PROTOCOL_NOT_ACTIVE);
        assert_eq!(
            write_attempts(&fixture),
            (puts + 1, deletes),
            "settlement must be read-only"
        );
        assert_eq!(read(&fixture.storage, PENDING).await, pending);
        assert_eq!(read(&fixture.storage, LATEST).await, latest);
        assert!(read(&fixture.storage, &reservation_key(3)).await.is_none());
        assert!(read(&fixture.storage, &event_key("target")).await.is_none());
    }

    #[tokio::test]
    async fn late_legacy_append_after_capture_is_outside_the_boundary() {
        let fixture = fixture();
        fixture
            .ledger
            .append_event(&principal("legacy", 1, "alice"))
            .await
            .expect("legacy append");
        let mut paused = fixture.backend.pause_put(LEDGER_PROTOCOL_ACTIVATION_PATH);
        let storage = fixture.storage.clone();
        let writer = tokio::spawn(async move {
            activate_ledger_protocol_with_legacy_boundary(&storage, drain("release-1/a")).await
        });
        // The conditional PUT has reached storage with the captured cut,
        // but the record is still absent, so this writer takes the legacy path.
        tokio::time::timeout(Duration::from_secs(10), paused.arrived())
            .await
            .expect("activation reached the conditional PUT");
        assert!(
            read(&fixture.storage, LEDGER_PROTOCOL_ACTIVATION_PATH)
                .await
                .is_none()
        );
        let late = principal("late", 2, "bob");
        fixture
            .ledger
            .append_event(&late)
            .await
            .expect("late legacy append");
        assert!(
            read(&fixture.storage, &metastore_slot_intent_path(2))
                .await
                .is_none()
        );
        assert_eq!(
            read(&fixture.storage, &event_key("late")).await,
            Some(event_bytes(&late))
        );

        paused.release();
        let activation = writer.await.expect("join").expect("activation");
        assert_eq!(
            activation.legacy_boundary,
            Some(LedgerLegacyBoundary::Settled {
                sequence: 1,
                event_id: "legacy".into(),
            })
        );

        let target = principal("target", 3, "carol");
        let bytes = event_bytes(&target);
        claim(&fixture, &target, &bytes).await;
        refuse(
            &fixture,
            &activation,
            &target,
            &bytes,
            "missing owned intent in settled prefix",
        )
        .await;
        assert_eq!(
            read(&fixture.storage, LATEST).await,
            Some(
                serde_json::to_vec_pretty(&watermark("late", 2))
                    .expect("watermark")
                    .into()
            )
        );
        assert!(read(&fixture.storage, &reservation_key(3)).await.is_none());
        assert!(read(&fixture.storage, &event_key("target")).await.is_none());
    }

    #[tokio::test]
    async fn mixed_prefix_exact_settlement_refuses_compatible_filler() {
        let fixture = fixture();
        fixture
            .ledger
            .append_event(&principal("legacy", 1, "alice"))
            .await
            .expect("legacy append");
        let activation = activate_boundary(&fixture).await;
        put(&fixture, &reservation_key(2), "orphan").await;
        fixture
            .ledger
            .repair_slots("operator")
            .await
            .expect("compatible repair");
        let bytes = read(&fixture.storage, &event_key("orphan"))
            .await
            .expect("compatible filler");
        let filler = serde_json::from_slice(&bytes).expect("filler event");
        refuse(
            &fixture,
            &activation,
            &filler,
            &bytes,
            "replay-neutral target",
        )
        .await;
    }

    #[tokio::test]
    async fn capture_refuses_pending_or_reserved_next_slot_without_writes() {
        for (path, bytes) in [
            (
                PENDING.to_string(),
                serde_json::to_vec(&watermark("next", 2))
                    .expect("pending")
                    .into(),
            ),
            (reservation_key(2), Bytes::from_static(b"next")),
        ] {
            let fixture = fixture();
            fixture
                .ledger
                .append_event(&principal("legacy", 1, "alice"))
                .await
                .expect("legacy append");
            put(&fixture, &path, bytes).await;
            let before = write_attempts(&fixture);
            let error = activate_ledger_protocol_with_legacy_boundary(
                &fixture.storage,
                drain("release-1/a"),
            )
            .await
            .expect_err("unsettled cut");
            assert_message(&error, "requires a settled ledger head");
            assert_eq!(write_attempts(&fixture), before);
            assert!(
                read(&fixture.storage, LEDGER_PROTOCOL_ACTIVATION_PATH)
                    .await
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn retry_preserves_activation_bytes_after_crash_or_lost_ack() {
        for crash in [false, true] {
            let fixture = fixture();
            let storage = &fixture.storage;
            let attestation = drain("release-1/a");
            if crash {
                let mut paused =
                    fixture
                        .backend
                        .pause_matching_put(LEDGER_PROTOCOL_ACTIVATION_PATH, "", true);
                let storage = storage.clone();
                let attestation = attestation.clone();
                let writer = tokio::spawn(async move {
                    activate_ledger_protocol_with_legacy_boundary(&storage, attestation).await
                });
                paused.arrived().await;
                writer.abort();
                assert!(writer.await.expect_err("crashed").is_cancelled());
            } else {
                fixture
                    .backend
                    .inject(Fault::LandThenFailPut, LEDGER_PROTOCOL_ACTIVATION_PATH);
                activate_ledger_protocol_with_legacy_boundary(storage, attestation.clone())
                    .await
                    .expect_err("lost acknowledgement");
            }
            let original = read(storage, LEDGER_PROTOCOL_ACTIVATION_PATH)
                .await
                .expect("saved record");
            let activation = require_ledger_protocol(storage).await.expect("reload");
            assert_eq!(
                activation.legacy_boundary,
                Some(LedgerLegacyBoundary::Empty)
            );

            let target = principal("owned", 1, "alice");
            let bytes = event_bytes(&target);
            claim(&fixture, &target, &bytes).await;
            assert_eq!(
                fixture
                    .ledger
                    .settle_exact_owned_slot_for_test(&activation, &target, &bytes)
                    .await
                    .expect("settle from explicit empty head"),
                watermark("owned", 1)
            );
            // A retry bypasses capture even when the ledger has an unsettled slot.
            put(&fixture, &reservation_key(2), "next").await;
            let before = write_attempts(&fixture);
            assert_eq!(
                activate_ledger_protocol_with_legacy_boundary(storage, attestation.clone())
                    .await
                    .expect("same-drain retry"),
                activation
            );
            assert_eq!(
                activate_ledger_protocol(storage, attestation)
                    .await
                    .expect("default retry"),
                activation
            );
            assert_eq!(
                read(storage, LEDGER_PROTOCOL_ACTIVATION_PATH).await,
                Some(original)
            );
            assert_eq!(write_attempts(&fixture), before);
        }
    }

    #[tokio::test]
    async fn reactivation_cannot_relabel_a_lost_owned_intent() {
        let fixture = fixture();
        let storage = &fixture.storage;
        let activation = activate_boundary(&fixture).await;
        let first = principal("owned", 1, "alice");
        fixture
            .ledger
            .append_owned(&first)
            .await
            .expect("owned append");
        storage
            .delete(&metastore_slot_intent_path(1))
            .await
            .expect("simulate lost intent");

        let target = principal("target", 2, "bob");
        let bytes = event_bytes(&target);
        claim(&fixture, &target, &bytes).await;
        refuse(
            &fixture,
            &activation,
            &target,
            &bytes,
            "missing owned intent",
        )
        .await;
        storage
            .delete(&metastore_slot_intent_path(2))
            .await
            .expect("remove synthetic claim");

        let retired =
            retire_ledger_protocol(storage, &activation.activation_id, "operator", "rollback")
                .await
                .expect("retire");
        assert_eq!(retired.legacy_boundary, activation.legacy_boundary);
        let LedgerProtocolState::Retired { retired_at_ms, .. } = retired.state else {
            panic!("expected retirement");
        };
        fixture
            .ledger
            .append_event(&principal("rollback-legacy", 2, "bob"))
            .await
            .expect("legacy append after retirement");
        let before = write_attempts(&fixture);
        let error =
            activate_ledger_protocol_with_legacy_boundary(storage, activation.drain.clone())
                .await
                .expect_err("stale activation");
        assert_message(&error, "ledger_protocol_drain_stale");
        assert_eq!(write_attempts(&fixture), before);
        let reactivated = activate_ledger_protocol_with_legacy_boundary(
            storage,
            LedgerDrainAttestation {
                attested_at_ms: retired_at_ms + 1,
                ..drain("release-1/b")
            },
        )
        .await
        .expect("new activation");
        assert_eq!(reactivated.generation, 2);
        assert_eq!(reactivated.legacy_boundary, None);

        let target = principal("target", 3, "carol");
        let bytes = event_bytes(&target);
        claim(&fixture, &target, &bytes).await;
        refuse(&fixture, &activation, &target, &bytes, "activation changed").await;
        refuse(
            &fixture,
            &reactivated,
            &target,
            &bytes,
            "missing owned intent",
        )
        .await;
    }
}
