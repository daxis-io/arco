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
    assert_eq!(report.actions[0].sequence, sequence);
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
