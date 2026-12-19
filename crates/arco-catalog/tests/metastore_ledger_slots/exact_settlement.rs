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
        .settle_exact_owned_slot_for_test(activation, None, event, bytes)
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
                .settle_exact_owned_slot_for_test(&activation, None, &event, &bytes)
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
                .settle_exact_owned_slot_for_test(&activation, None, &event, &bytes)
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
                .settle_exact_owned_slot_for_test(&activation, None, &event, &bytes)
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
                .settle_exact_owned_slot_for_test(&activation, None, &event, &bytes)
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
async fn exact_settlement_requires_owned_evidence_above_the_witnessed_legacy_cut() {
    let fixture = fixture();
    fixture
        .ledger
        .append_event(&principal("legacy", 1, "alice"))
        .await
        .expect("legacy append");
    let legacy_cut = fixture
        .ledger
        .capture_exact_slot_legacy_cut_for_test()
        .await
        .expect("read before activation")
        .expect("legacy witness");
    assert!(
        read(&fixture.storage, &metastore_slot_intent_path(1))
            .await
            .is_none()
    );

    let activation = activate(&fixture.storage).await;
    let predecessor = principal("owned", 2, "bob");
    fixture
        .ledger
        .append_owned(&predecessor)
        .await
        .expect("owned predecessor");
    let target = principal("target", 3, "charlie");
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

    let predecessor_intent = metastore_slot_intent_path(predecessor.sequence);
    let saved_intent = read(&fixture.storage, &predecessor_intent)
        .await
        .expect("owned intent");
    fixture
        .storage
        .delete(&predecessor_intent)
        .await
        .expect("simulate lost owned evidence");
    let before = write_attempts(&fixture);
    let capture = fixture
        .ledger
        .capture_exact_slot_legacy_cut_for_test()
        .await;
    let Err(error) = capture else {
        panic!("a lost owned intent cannot be relabeled as legacy");
    };
    assert_message(&error, "legacy cut requires no activation record");
    let error = fixture
        .ledger
        .settle_exact_owned_slot_for_test(&activation, Some(&legacy_cut), &target, &bytes)
        .await
        .expect_err("missing owned evidence");
    assert_message(&error, "missing owned intent");
    assert_eq!(write_attempts(&fixture), before);

    put(&fixture, &predecessor_intent, saved_intent).await;
    assert_eq!(
        fixture
            .ledger
            .settle_exact_owned_slot_for_test(&activation, Some(&legacy_cut), &target, &bytes)
            .await
            .expect("settle above the proved cut"),
        watermark("target", 3)
    );
    assert_eq!(
        read(&fixture.storage, &event_key("target")).await,
        Some(bytes)
    );
    assert!(
        read(&fixture.storage, &metastore_slot_intent_path(1))
            .await
            .is_none()
    );
}

#[tokio::test]
async fn exact_settlement_refuses_a_legacy_witness_from_another_physical_prefix() {
    let source = fixture();
    let first = principal("first", 1, "alice");
    source
        .ledger
        .append_event(&first)
        .await
        .expect("legacy event");
    let witness = source
        .ledger
        .capture_exact_slot_legacy_cut_for_test()
        .await
        .expect("capture")
        .expect("legacy witness");

    let storage = source
        .storage
        .clone()
        .with_storage_prefix("another-deployment")
        .expect("prefix");
    let ledger = MetastoreLedger::new(storage.clone()).expect("ledger");
    let destination = Fixture {
        ledger,
        storage,
        backend: source.backend.clone(),
    };
    let activation = activate(&destination.storage).await;
    destination
        .ledger
        .append_owned(&first)
        .await
        .expect("owned event at identical logical slot");
    destination
        .storage
        .delete(&metastore_slot_intent_path(1))
        .await
        .expect("simulate lost owned evidence");
    let target = principal("target", 2, "bob");
    let bytes = event_bytes(&target);
    claim(&destination, &target, &bytes).await;

    let before = write_attempts(&destination);
    let error = destination
        .ledger
        .settle_exact_owned_slot_for_test(&activation, Some(&witness), &target, &bytes)
        .await
        .expect_err("foreign storage root");
    assert_message(&error, "legacy cut came from a different storage root");
    assert_eq!(write_attempts(&destination), before);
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
                .settle_exact_owned_slot_for_test(&activation, None, &event, &bytes)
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
