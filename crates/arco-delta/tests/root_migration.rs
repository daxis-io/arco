//! Coordinator state written before root binding, and the bind guard that keeps
//! a coordinator without history off a log it never reserved.

#![allow(clippy::expect_used)]

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use arco_core::storage::{MemoryBackend, WritePrecondition};
use arco_core::{DeltaPaths, ScopedStorage};
use arco_delta::{DeltaCommitCoordinator, DeltaCoordinatorState, DeltaError};
use bytes::Bytes;
use chrono::Utc;
use uuid::Uuid;

const ROOT: &str = "warehouse/sales/orders";
const MIGRATION_REQUIRED: &str = "delta_coordinator_root_migration_required";

fn fixture() -> (ScopedStorage, DeltaPaths, DeltaPaths) {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant1", "workspace1")
        .expect("scoped storage");
    let table_id = Uuid::now_v7();
    let registered = DeltaPaths::new(table_id, ROOT).expect("registered root");
    (storage, registered, DeltaPaths::legacy(table_id))
}

fn log(seed: i64) -> Bytes {
    Bytes::from(format!("{{\"commitInfo\":{{\"seed\":{seed}}}}}\n"))
}

async fn put(storage: &ScopedStorage, path: &str, bytes: Bytes) {
    storage
        .put_raw(path, bytes, WritePrecondition::DoesNotExist)
        .await
        .expect("seed object");
}

async fn put_log(storage: &ScopedStorage, paths: &DeltaPaths, version: i64, bytes: Bytes) {
    put(
        storage,
        &paths.delta_log_json(version).expect("log path"),
        bytes,
    )
    .await;
}

/// Writes coordinator state the way 0.3.0 serialized it: no root binding and no
/// log digests.
async fn seed_v030_state(
    storage: &ScopedStorage,
    paths: &DeltaPaths,
    state: &DeltaCoordinatorState,
) -> Bytes {
    let bytes = Bytes::from(serde_json::to_vec(state).expect("serialize 0.3.0 state"));
    put(storage, &paths.coordinator_state(), bytes.clone()).await;
    bytes
}

/// Every object in the scope, with its version token.
async fn objects(storage: &ScopedStorage) -> BTreeMap<String, String> {
    storage
        .list_meta("")
        .await
        .expect("list scope")
        .into_iter()
        .map(|meta| (meta.path.as_str().to_string(), meta.version))
        .collect()
}

fn assert_conflict<T: Debug>(result: &Result<T, DeltaError>, expected: &str) {
    assert!(
        matches!(result, Err(DeltaError::Conflict { message }) if message == expected),
        "expected conflict {expected}, got {result:?}"
    );
}

#[tokio::test]
async fn fresh_coordinator_refuses_a_root_that_already_holds_a_log() {
    // A table registered at the location of a dropped table that kept its log.
    let (storage, registered, _) = fixture();
    put_log(&storage, &registered, 0, log(0)).await;
    let before = objects(&storage).await;
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered);
    assert_conflict(
        &coordinator.stage_commit_payload(log(1)).await,
        MIGRATION_REQUIRED,
    );
    assert_eq!(
        objects(&storage).await,
        before,
        "a refused first stage writes no coordinator state and no staged payload"
    );

    // An orphaned first log at the default root is refused whether or not the
    // owner's payload matches it, so the coordinator never adopts history it
    // has no record of.
    let owner_table = Uuid::now_v7();
    put_log(&storage, &DeltaPaths::legacy(owner_table), 0, log(2)).await;
    let before = objects(&storage).await;
    let owner = DeltaCommitCoordinator::new(storage.clone(), owner_table);
    for payload in [log(3), log(2)] {
        assert_conflict(
            &owner
                .commit_owner_append(&Uuid::now_v7().to_string(), payload, Utc::now())
                .await,
            MIGRATION_REQUIRED,
        );
        assert_eq!(objects(&storage).await, before);
    }
}

#[tokio::test]
async fn unbound_history_is_not_bound_over_a_foreign_next_log() {
    let (storage, registered, _) = fixture();
    let canonical = DeltaPaths::legacy(Uuid::now_v7());
    for paths in [&registered, &canonical] {
        let state = seed_v030_state(
            &storage,
            paths,
            &DeltaCoordinatorState {
                latest_version: 1,
                inflight: None,
            },
        )
        .await;
        for version in 0..=1 {
            put_log(&storage, paths, version, log(version)).await;
        }
        // A log the coordinator never reserved, at the version it would reserve next.
        put_log(&storage, paths, 2, log(20)).await;
        let before = objects(&storage).await;

        let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), paths.clone());
        assert_conflict(
            &coordinator.stage_commit_payload(log(2)).await,
            MIGRATION_REQUIRED,
        );
        assert_eq!(objects(&storage).await, before);
        assert_eq!(
            storage
                .get_raw(&paths.coordinator_state())
                .await
                .expect("coordinator state"),
            state
        );
    }
}
