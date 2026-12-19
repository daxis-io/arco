//! Focused correctness gates for the attached sealed-slot WAL owner.

#![allow(
    clippy::expect_used,
    clippy::panic,
    reason = "small deterministic protocol tests"
)]

use std::sync::Arc;

use arco_core::{MemoryBackend, ScopedStorage};
use bytes::Bytes;
use moraine_slatedb_probe::ProbeError;
use moraine_slatedb_probe::journal::Change;
use moraine_slatedb_probe::sealed_wal::{SealedWalOwner, SealedWalReader};

fn put(key: &str, value: &str) -> Change {
    Change::Put {
        key: key.to_string(),
        value: Bytes::copy_from_slice(value.as_bytes()),
    }
}

fn storage() -> ScopedStorage {
    ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        "sealed-wal-tenant",
        "sealed-wal-workspace",
    )
    .expect("scoped storage")
}

#[tokio::test]
async fn takeover_seals_stale_owner_and_replays_receipts() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut first = SealedWalOwner::attach(storage.clone(), "catalog", "claim-a")
        .await
        .expect("first attach");
    let first_result = first
        .append("r1", vec![put("orders", "table-1")])
        .await
        .expect("r1");
    let second_changes = vec![put("customers", "table-2")];
    let second_result = first
        .append("r2", second_changes.clone())
        .await
        .expect("r2");

    let mut successor = SealedWalOwner::attach(storage.clone(), "catalog", "claim-b")
        .await
        .expect("successor attach");
    assert_eq!(successor.next_slot(), 0);

    let stale = first.append("r3", vec![put("stale", "must-fail")]).await;
    assert!(matches!(stale, Err(ProbeError::CasConflict(_))));

    let replay = successor
        .append("r2", second_changes)
        .await
        .expect("replay");
    assert!(replay.duplicate);
    assert_eq!(replay.token, second_result.token);

    let third = successor
        .append("r3", vec![put("returns", "table-3")])
        .await
        .expect("r3");
    assert!(!third.duplicate);
    assert_eq!(third.token.logical_revision, 3);
    assert_eq!(first_result.token.logical_revision, 1);
}

#[tokio::test]
async fn exact_reads_survive_successive_takeovers() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut first_owner = SealedWalOwner::attach(storage.clone(), "catalog", "reader-a")
        .await
        .expect("first attach");
    let first = first_owner
        .append("r1", vec![put("orders", "table-1")])
        .await
        .expect("r1");
    let mut second_owner = SealedWalOwner::attach(storage.clone(), "catalog", "reader-b")
        .await
        .expect("second attach");
    let second = second_owner
        .append("r2", vec![put("customers", "table-2")])
        .await
        .expect("r2");
    let reader = SealedWalReader::new(storage.clone(), "catalog");

    let first_state = reader.read_at(&first.token).await.expect("read r1");
    assert_eq!(first_state.len(), 1);
    assert_eq!(
        first_state.get("orders"),
        Some(&Bytes::from_static(b"table-1"))
    );
    assert!(!first_state.contains_key("customers"));

    let second_state = reader.read_at(&second.token).await.expect("read r2");
    assert_eq!(second_state.len(), 2);
    assert_eq!(
        second_state.get("customers"),
        Some(&Bytes::from_static(b"table-2"))
    );

    second_owner
        .append("r3", vec![put("returns", "table-3")])
        .await
        .expect("r3");
    let _empty_owner = SealedWalOwner::attach(storage.clone(), "catalog", "reader-empty")
        .await
        .expect("empty takeover");
    let retained_state = reader
        .read_at(&second.token)
        .await
        .expect("read retained r2");
    assert_eq!(retained_state, second_state);
}

#[tokio::test]
async fn same_head_claimers_share_seal_but_only_one_wins_head_cas() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut owner = SealedWalOwner::attach(storage.clone(), "catalog", "claim-a")
        .await
        .expect("first attach");
    owner
        .append("r1", vec![put("orders", "table-1")])
        .await
        .expect("r1");

    let left = SealedWalOwner::prepare_attach(storage.clone(), "catalog", "claim-b")
        .await
        .expect("left prepare");
    let right = SealedWalOwner::prepare_attach(storage, "catalog", "claim-c")
        .await
        .expect("right prepare");
    let (left, right) = tokio::join!(left.publish(), right.publish());
    match (left, right) {
        (Ok(_), Err(error)) | (Err(error), Ok(_)) => {
            assert!(matches!(error, ProbeError::CasConflict(_)));
        }
        (Ok(_), Ok(_)) => panic!("both same-HEAD claimers won"),
        (Err(left), Err(right)) => panic!("both claimers failed: {left}; {right}"),
    }
}

#[tokio::test]
async fn claim_nonce_cannot_escape_slot_namespace() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let error = match SealedWalOwner::attach(storage, "catalog", "../outside").await {
        Err(error) => error,
        Ok(_) => panic!("unsafe claim must fail"),
    };
    assert!(matches!(error, ProbeError::Invariant(_)));
}
