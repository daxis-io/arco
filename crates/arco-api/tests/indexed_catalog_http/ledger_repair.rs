//! Offline ledger repair, and a reader without an indexed switch, on a
//! metastore whose HEAD names the permission position.
use super::*;
use arco_catalog::metastore::ledger::MetastoreLedgerSlotRepairOutcome;

fn ledger_prefix() -> String {
    format!("tenant={TENANT}/workspace={WORKSPACE}/ledger/")
}

/// A published revoke loses its intent and its event, and the watermark is an
/// older one. A filler under the same event ID would admit the user again.
#[tokio::test]
async fn a_repair_never_fills_a_slot_that_head_covers() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let ledger = ledger_prefix();
    let watermark = format!("tenant={TENANT}/workspace={WORKSPACE}{LATEST_WATERMARK}");
    let older = metastore.data.inner.get(&watermark).await.unwrap();
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    let position = metastore.position().await.unwrap();
    let whole = metastore.data.contents(&ledger).await;
    let mut damaged = whole.clone();
    for lost in [
        format!("{ledger}metastore/{}.json", position.1),
        format!("{ledger}metastore-intents/{:020}.json", position.0),
    ] {
        assert!(damaged.remove(&lost).is_some(), "{lost}");
    }
    damaged.insert(watermark, older);
    metastore.data.put_back(&ledger, &damaged).await;

    let repaired = metastore.ledger.repair_slots("operator").await;
    let cold = metastore.server().await;
    let answer = create(&cold, "bob", "k1", "sales").await;
    assert_eq!(answer.status, StatusCode::FORBIDDEN, "{}", answer.body);
    let error = repaired.unwrap_err();
    assert!(error.to_string().contains("HEAD"), "{error}");
    assert_eq!(metastore.data.contents(&ledger).await, damaged);
    assert_eq!(metastore.position().await.unwrap(), position);

    // The way out is to put the lost objects back.
    metastore.data.put_back(&ledger, &whole).await;
    let restored = metastore.server().await;
    for (who, expected) in [("bob", StatusCode::FORBIDDEN), (ADMIN, StatusCode::CREATED)] {
        let answer = create(&restored, who, "k2", "sales").await;
        assert_eq!(answer.status, expected, "{who}: {}", answer.body);
    }
}

/// Leaves only the reservation of a new slot, as a writer without an intent
/// did, and returns the slot.
async fn unresolved_slot(metastore: &Metastore) -> u64 {
    let ledger = ledger_prefix();
    let mut state = metastore.data.contents(&ledger).await;
    metastore
        .append_only(grant("carol", LifecycleState::Active))
        .await;
    let sequence = metastore.latest().await.0;
    let newer = metastore.data.contents(&ledger).await;
    state.extend(
        newer
            .into_iter()
            .filter(|(path, _)| path.contains("/metastore-sequences/")),
    );
    metastore.data.put_back(&ledger, &state).await;
    sequence
}

#[tokio::test]
async fn a_repair_still_fills_the_slot_after_the_position_of_head() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let position = metastore.position().await.unwrap();
    let sequence = unresolved_slot(&metastore).await;
    assert_eq!(sequence, position.0 + 1);

    let report = metastore.ledger.repair_slots("operator").await.unwrap();
    assert_eq!(report.outcome, MetastoreLedgerSlotRepairOutcome::Resolved);
    assert!(report.actions.iter().any(|a| a.sequence == sequence));
    metastore.publish().await.unwrap();
    assert_eq!(metastore.position().await.unwrap().0, sequence);
    let answer = create(&metastore.server().await, "bob", "k1", "sales").await;
    assert_eq!(answer.status, StatusCode::CREATED, "{}", answer.body);
}

/// Without HEAD the repair cannot tell whether the slot is published.
#[tokio::test]
async fn a_repair_fills_nothing_while_head_cannot_be_read() {
    let metastore = Metastore::ready().await;
    unresolved_slot(&metastore).await;
    let before = metastore.data.contents(&ledger_prefix()).await;
    metastore.data.fail_next_head.store(true, Ordering::Relaxed);
    let error = metastore.ledger.repair_slots("operator").await.unwrap_err();
    assert!(error.to_string().contains("HEAD unavailable"), "{error}");
    assert_eq!(metastore.data.contents(&ledger_prefix()).await, before);
}

/// The reader settles an entry that HEAD does not name. A failed request for
/// HEAD is not a failed write of the watermark, which it may ignore.
#[tokio::test]
async fn a_reader_serves_no_settled_position_while_head_cannot_be_read() {
    let metastore = Metastore::ready().await;
    metastore
        .interrupted_append(grant("bob", LifecycleState::Active), true)
        .await;
    let before = metastore.data.contents("").await;
    for (answer, expected) in [
        (Some("connection reset"), "connection reset"),
        (None, "indexed root"),
    ] {
        *metastore.data.probe_error.lock().unwrap() = answer;
        let reader = ledger_without_publisher(&metastore.data);
        for read in [
            reader.latest_watermark().await,
            reader.cached_permission_watermark().await,
        ] {
            let error = read.unwrap_err();
            assert!(error.to_string().contains(expected), "{expected}: {error}");
        }
        assert_eq!(metastore.data.contents("").await, before);
    }
}

/// Reserves slot 1 of an empty ledger, and nothing else.
async fn reserve_first_slot(data: &Arc<Backend>) {
    activate(data).await;
    let workspace = ScopedStorage::new(data.clone(), TENANT, WORKSPACE).unwrap();
    let reservation = "ledger/metastore-sequences/00000000000000000001.event_id";
    let put = workspace.put_raw(
        reservation,
        "unresolved".into(),
        WritePrecondition::DoesNotExist,
    );
    put.await.unwrap();
}

/// The handle was opened for an indexed root, so a HEAD that is gone or damaged
/// says nothing about the slot.
#[tokio::test]
async fn a_repair_of_an_indexed_root_fills_nothing_without_a_valid_head() {
    let metastore = Metastore::ready().await;
    unresolved_slot(&metastore).await;
    let before = metastore.data.contents(&ledger_prefix()).await;
    let head = metastore.indexed.get_raw(arco_indexed_state::HEAD).await;
    let head = head.unwrap();
    for damage in ["missing", "malformed"] {
        if damage == "missing" {
            let delete = metastore.indexed.delete(arco_indexed_state::HEAD);
            delete.await.unwrap();
        } else {
            metastore.restore_root("not a HEAD".into()).await;
        }
        let repaired = metastore.ledger.repair_slots("operator").await;
        let error = repaired.expect_err(damage);
        assert!(error.to_string().contains("HEAD"), "{damage}: {error}");
        assert_eq!(metastore.data.contents(&ledger_prefix()).await, before);
        metastore.restore_root(head.clone()).await;
    }
    metastore.ledger.repair_slots("operator").await.unwrap();
}

#[tokio::test]
async fn a_repair_fills_a_slot_while_no_position_is_published_or_no_root_exists() {
    let indexed = Metastore::provisioned().await;
    reserve_first_slot(&indexed.data).await;
    assert_eq!(indexed.position().await, None);
    let legacy = Arc::new(Backend::default());
    reserve_first_slot(&legacy).await;
    for ledger in [indexed.ledger, ledger_without_publisher(&legacy)] {
        let report = ledger.repair_slots("operator").await.unwrap();
        assert_eq!(report.outcome, MetastoreLedgerSlotRepairOutcome::Resolved);
        assert!(report.actions.iter().any(|a| a.sequence == 1));
    }
}

/// A publisher proved the revoke before its objects were lost, and moves HEAD
/// after the repair looked at it. Only the operating rule prevents this. The
/// repair must at least not report success. The filler stays in the slot, so this
/// says nothing about access before the original objects are restored.
#[tokio::test]
async fn a_repair_that_head_overtakes_fails_and_names_the_slot() {
    let metastore = Arc::new(Metastore::ready().await);
    metastore.creator("bob").await;
    let ledger = ledger_prefix();
    let watermark = format!("tenant={TENANT}/workspace={WORKSPACE}{LATEST_WATERMARK}");
    let older = metastore.data.inner.get(&watermark).await.unwrap();
    metastore
        .append_only(grant("bob", LifecycleState::Deleted))
        .await;
    let entry = metastore.latest().await;
    let whole = metastore.data.contents(&ledger).await;
    let (proved, move_head) = metastore.data.arm_paused(Fault::Delay);
    let publisher = tokio::spawn({
        let metastore = Arc::clone(&metastore);
        async move { metastore.publish().await }
    });
    proved.await.unwrap();

    let mut damaged = whole.clone();
    damaged.remove(&format!("{ledger}metastore/{}.json", entry.1));
    damaged.remove(&format!("{ledger}metastore-intents/{:020}.json", entry.0));
    damaged.insert(watermark, older);
    metastore.data.put_back(&ledger, &damaged).await;
    let (arrived, looked) = oneshot::channel();
    let (resume, release) = oneshot::channel();
    *metastore.data.after_head.lock().unwrap() = Some(Pause { arrived, release });
    let repair = tokio::spawn({
        let ledger = metastore.ledger.clone();
        async move { ledger.repair_slots("operator").await }
    });
    looked.await.unwrap();
    move_head.send(()).unwrap();
    publisher.await.unwrap().unwrap();
    assert_eq!(metastore.position().await.unwrap(), entry);
    resume.send(()).unwrap();

    let error = repair.await.unwrap().unwrap_err().to_string();
    for part in [format!("slot {}", entry.0), entry.1, "restore".into()] {
        assert!(error.contains(&part), "{part}: {error}");
    }
    metastore.data.put_back(&ledger, &whole).await;
    let restored = metastore.server().await;
    let answer = create(&restored, "bob", "k1", "sales").await;
    assert_eq!(answer.status, StatusCode::FORBIDDEN, "{}", answer.body);
}

/// Without an indexed root, only the watermark write failed, so its reader may
/// ignore that. It asks for the root once and does not depend on a second answer.
#[tokio::test]
async fn a_reader_without_a_root_ignores_only_the_failed_watermark_write() {
    let data = Arc::new(Backend::default());
    activate(&data).await;
    let ledger = ledger_without_publisher(&data);
    let event = |sequence| {
        let entry = grant("bob", LifecycleState::Active);
        MetastoreEvent::new_scoped(&scope(), format!("event-{sequence}"), sequence, entry)
    };
    ledger.append_owned(&event(1)).await.unwrap();
    data.refuse_watermark.store(true, Ordering::Relaxed);
    ledger.append_owned(&event(2)).await.unwrap_err();

    *data.probe_error.lock().unwrap() = None;
    let settled = ledger.latest_watermark().await.unwrap().unwrap();
    assert_eq!(settled.sequence, 2);
    // The first answer is needed: a denied one does not say that there is no root.
    *data.probe_error.lock().unwrap() = Some("permission denied");
    let error = ledger.latest_watermark().await.unwrap_err();
    assert!(error.to_string().contains("permission denied"), "{error}");
}

/// The receipt of the bootstrap names its events, so the first publication needs
/// no other required position.
#[tokio::test]
async fn a_bootstrap_that_lost_its_last_entry_is_never_published() {
    let metastore = Metastore::provisioned().await;
    mark(&metastore.indexed).await;
    metastore.bootstrap_ledger().await;
    let ledger = ledger_prefix();
    let last = metastore.latest().await;
    let mut state = metastore.data.contents(&ledger).await;
    let reservation = |slot: u64| format!("{ledger}metastore-sequences/{slot:020}.event_id");
    let before = String::from_utf8(state[&reservation(last.0 - 1)].to_vec()).unwrap();
    for lost in [
        reservation(last.0),
        format!("{ledger}metastore/{}.json", last.1),
        format!("{ledger}metastore-intents/{:020}.json", last.0),
    ] {
        assert!(state.remove(&lost).is_some(), "{lost}");
    }
    let marker = json!({"event_id": before, "sequence": last.0 - 1}).to_string();
    for name in ["watermark", "pending"] {
        let path = format!("{ledger}metastore-latest/{name}.json");
        assert!(
            state.insert(path, marker.clone().into()).is_some(),
            "{name}"
        );
    }
    metastore.data.put_back(&ledger, &state).await;
    assert_eq!(metastore.latest().await.0, last.0 - 1);
    let error = metastore.publish().await.unwrap_err();
    assert!(error.to_string().contains("bootstrap"), "{error}");
    assert_eq!(metastore.position().await, None);
}
