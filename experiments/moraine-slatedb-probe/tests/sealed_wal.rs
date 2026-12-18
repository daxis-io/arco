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
use moraine_slatedb_probe::sealed_wal::SealedWalOwner;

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
async fn successive_claimers_advance_head_without_duplicate_epoch() {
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

    let (left, right) = tokio::join!(
        SealedWalOwner::attach(storage.clone(), "catalog", "claim-b"),
        SealedWalOwner::attach(storage, "catalog", "claim-c"),
    );
    match (left, right) {
        (Ok(left), Ok(right)) => assert_ne!(left.epoch(), right.epoch()),
        (Err(error), Ok(_)) | (Ok(_), Err(error)) => {
            assert!(matches!(error, ProbeError::CasConflict(_)));
        }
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
