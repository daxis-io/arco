//! Coordinator state written before root binding: the bind guard that keeps a
//! coordinator without history off a log it never reserved, and the operator
//! migration that verifies such state and binds its root.

#![allow(clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_core::storage::{
    ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{DeltaPaths, Error as CoreError, Result as CoreResult, ScopedStorage};
use arco_delta::coordinator::{
    DigestResolution, InflightMigration, InflightResolution, MAX_ROOT_MIGRATION_VERSIONS,
    RootMigrationError, RootMigrationOptions, RootMigrationOutcome, RootMigrationReport,
};
use arco_delta::{
    CommitDeltaRequest, DeltaCommitCoordinator, DeltaCoordinatorState, DeltaError, InflightCommit,
    StagedCommit,
};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use ulid::Ulid;
use uuid::Uuid;

const TENANT: &str = "tenant1";
const WORKSPACE: &str = "workspace1";
const ROOT: &str = "warehouse/sales/orders";
const MIGRATION_REQUIRED: &str = "delta_coordinator_root_migration_required";
const ROOT_MISMATCH: &str = "delta_coordinator_root_mismatch";

fn fixture() -> (ScopedStorage, DeltaPaths, DeltaPaths) {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)
        .expect("scoped storage");
    let table_id = Uuid::now_v7();
    let registered = DeltaPaths::new(table_id, ROOT).expect("registered root");
    (storage, registered, DeltaPaths::legacy(table_id))
}

fn log(seed: i64) -> Bytes {
    Bytes::from(format!("{{\"commitInfo\":{{\"seed\":{seed}}}}}\n"))
}

async fn put(storage: &ScopedStorage, path: &str, bytes: Bytes) -> String {
    match storage
        .put_raw(path, bytes, WritePrecondition::DoesNotExist)
        .await
        .expect("seed object")
    {
        WriteResult::Success { version } => version,
        WriteResult::PreconditionFailed { .. } => panic!("{path} already exists"),
    }
}

async fn put_log(storage: &ScopedStorage, paths: &DeltaPaths, version: i64, bytes: Bytes) {
    put(
        storage,
        &paths.delta_log_json(version).expect("log path"),
        bytes,
    )
    .await;
}

async fn get_log(storage: &ScopedStorage, paths: &DeltaPaths, version: i64) -> Bytes {
    storage
        .get_raw(&paths.delta_log_json(version).expect("log path"))
        .await
        .expect("read log")
}

async fn delete_log(storage: &ScopedStorage, paths: &DeltaPaths, version: i64) {
    storage
        .delete(&paths.delta_log_json(version).expect("log path"))
        .await
        .expect("delete log");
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

/// Stages a payload the way the 0.3.0 coordinator did.
async fn stage(storage: &ScopedStorage, paths: &DeltaPaths, payload: Bytes) -> StagedCommit {
    let staged_path = paths.staging_payload(&Ulid::new().to_string());
    let staged_version = put(storage, &staged_path, payload).await;
    StagedCommit {
        staged_path,
        staged_version,
    }
}

/// A reservation whose time to live ran out long ago.
fn expired(
    commit_id: &str,
    version: i64,
    staged: &StagedCommit,
    now: DateTime<Utc>,
) -> InflightCommit {
    let now_ms = now.timestamp_millis();
    InflightCommit {
        commit_id: commit_id.to_string(),
        read_version: Some(version - 1),
        version,
        staged_path: staged.staged_path.clone(),
        staged_version: staged.staged_version.clone(),
        started_at_ms: now_ms - 600_000,
        expires_at_ms: now_ms - 300_000,
    }
}

async fn state_json(storage: &ScopedStorage, paths: &DeltaPaths) -> Value {
    serde_json::from_slice(
        &storage
            .get_raw(&paths.coordinator_state())
            .await
            .expect("coordinator state"),
    )
    .expect("decode coordinator state")
}

/// Removes the fields 0.3.0 does not know, keeping or dropping the digests.
async fn strip_root(storage: &ScopedStorage, paths: &DeltaPaths, keep_digests: bool) {
    let mut state = state_json(storage, paths).await;
    let fields = state.as_object_mut().expect("state object");
    fields.remove("table_root");
    if !keep_digests {
        fields.remove("canonical_log_sha256");
    }
    storage
        .put_raw(
            &paths.coordinator_state(),
            Bytes::from(state.to_string()),
            WritePrecondition::None,
        )
        .await
        .expect("rewrite coordinator state");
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

fn dry_run() -> RootMigrationOptions {
    RootMigrationOptions::default()
}

fn apply() -> RootMigrationOptions {
    RootMigrationOptions {
        apply: true,
        ..RootMigrationOptions::default()
    }
}

async fn migrate(
    coordinator: &DeltaCommitCoordinator,
    options: RootMigrationOptions,
) -> Result<RootMigrationReport, RootMigrationError> {
    coordinator.migrate_unbound_root(options, Utc::now()).await
}

/// Asserts that a migration was refused with `code` and wrote nothing.
async fn assert_refused(
    storage: &ScopedStorage,
    coordinator: &DeltaCommitCoordinator,
    options: RootMigrationOptions,
    code: &str,
) {
    let before = objects(storage).await;
    let result = migrate(coordinator, options).await;
    assert!(
        matches!(
            &result,
            Err(RootMigrationError { error: DeltaError::Conflict { message }, wrote: false })
                if message == code
        ),
        "expected refusal {code} without writes, got {result:?}"
    );
    assert_eq!(
        objects(storage).await,
        before,
        "a refused migration writes nothing"
    );
}

async fn commit_next(
    coordinator: &DeltaCommitCoordinator,
    read_version: i64,
    payload: Bytes,
) -> arco_delta::CommitDeltaResponse {
    let staged = coordinator
        .stage_commit_payload(payload)
        .await
        .expect("stage after migration");
    coordinator
        .commit(
            CommitDeltaRequest {
                read_version,
                staged_path: staged.staged_path,
                staged_version: staged.staged_version,
                idempotency_key: Uuid::now_v7().to_string(),
            },
            Utc::now(),
        )
        .await
        .expect("commit after migration")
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

/// Seeds what an engine's log cleanup leaves after a checkpoint at version 10:
/// the checkpoint, its pointer and later versions, but no version 0.
async fn seed_cleaned_up_log(storage: &ScopedStorage, paths: &DeltaPaths) {
    let prefix = paths.delta_log_prefix();
    put(
        storage,
        &format!("{prefix}00000000000000000010.checkpoint.parquet"),
        Bytes::from_static(b"PAR1"),
    )
    .await;
    put(
        storage,
        &format!("{prefix}_last_checkpoint"),
        Bytes::from_static(b"{\"version\":10,\"size\":3}"),
    )
    .await;
    for version in 10..=11 {
        put_log(storage, paths, version, log(version)).await;
    }
}

#[tokio::test]
async fn fresh_coordinator_refuses_a_log_without_version_zero() {
    // At a registered location, any object under _delta_log/ is another
    // incarnation's: a later version alone, a checkpoint pointer alone, or what
    // log cleanup leaves after a checkpoint.
    let (storage, _, _) = fixture();
    let later_version = DeltaPaths::new(Uuid::now_v7(), "warehouse/sales/later").expect("root");
    put_log(&storage, &later_version, 7, log(7)).await;
    let pointer_only = DeltaPaths::new(Uuid::now_v7(), "warehouse/sales/pointer").expect("root");
    put(
        &storage,
        &format!("{}_last_checkpoint", pointer_only.delta_log_prefix()),
        Bytes::from_static(b"{\"version\":7,\"size\":3}"),
    )
    .await;
    let cleaned = DeltaPaths::new(Uuid::now_v7(), "warehouse/sales/cleaned").expect("root");
    seed_cleaned_up_log(&storage, &cleaned).await;

    // At the default root, a log whose cleanup removed version 0 still keeps
    // its checkpoint pointer.
    let canonical = DeltaPaths::legacy(Uuid::now_v7());
    seed_cleaned_up_log(&storage, &canonical).await;

    for paths in [later_version, pointer_only, cleaned, canonical] {
        let before = objects(&storage).await;
        let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), paths.clone());
        assert_conflict(
            &coordinator.stage_commit_payload(log(0)).await,
            MIGRATION_REQUIRED,
        );
        assert_eq!(
            objects(&storage).await,
            before,
            "{} binds nothing and stages nothing",
            paths.table_root()
        );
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

#[tokio::test]
async fn unbound_history_is_adopted_beside_an_engine_checkpoint() {
    // An engine checkpointed 0.3.0 history at the default root. The checkpoint
    // pointer refuses a bind only for a coordinator without committed history.
    let (storage, _, _) = fixture();
    let canonical = DeltaPaths::legacy(Uuid::now_v7());
    seed_v030_state(
        &storage,
        &canonical,
        &DeltaCoordinatorState {
            latest_version: 1,
            inflight: None,
        },
    )
    .await;
    for version in 0..=1 {
        put_log(&storage, &canonical, version, log(version)).await;
    }
    let prefix = canonical.delta_log_prefix();
    put(
        &storage,
        &format!("{prefix}00000000000000000001.checkpoint.parquet"),
        Bytes::from_static(b"PAR1"),
    )
    .await;
    put(
        &storage,
        &format!("{prefix}_last_checkpoint"),
        Bytes::from_static(b"{\"version\":1,\"size\":3}"),
    )
    .await;

    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), canonical.clone());
    coordinator
        .stage_commit_payload(log(2))
        .await
        .expect("adopt the history beside its checkpoint");
    assert_eq!(
        state_json(&storage, &canonical).await["table_root"],
        canonical.table_root()
    );
}

#[tokio::test]
async fn v030_history_beyond_the_unbound_limit_binds_after_full_verification() {
    let (storage, registered, _) = fixture();
    seed_v030_state(
        &storage,
        &registered,
        &DeltaCoordinatorState {
            latest_version: 79,
            inflight: None,
        },
    )
    .await;
    for version in 0..=79 {
        put_log(&storage, &registered, version, log(version)).await;
    }
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());
    assert_conflict(
        &coordinator.stage_commit_payload(log(80)).await,
        MIGRATION_REQUIRED,
    );

    let before = objects(&storage).await;
    let planned = migrate(&coordinator, dry_run()).await.expect("dry run");
    assert_eq!(
        planned,
        RootMigrationReport {
            table_root: ROOT.to_string(),
            outcome: RootMigrationOutcome::Ready,
            latest_version: 79,
            finalized_version: 79,
            verified_versions: 80,
            relocated_versions: 0,
            inflight: None,
            digests: DigestResolution::Absent,
        }
    );
    assert_eq!(objects(&storage).await, before, "a dry run writes nothing");

    let bound = migrate(&coordinator, apply()).await.expect("apply");
    assert_eq!(bound.outcome, RootMigrationOutcome::Bound);
    assert_eq!(bound.finalized_version, 79);
    let state = state_json(&storage, &registered).await;
    assert_eq!(state["table_root"], ROOT);
    assert_eq!(state["latest_version"], 79);

    let committed = commit_next(&coordinator, 79, log(80)).await;
    assert_eq!(committed.version, 80);
    assert_eq!(
        committed.delta_log_path,
        registered.delta_log_json(80).expect("log path")
    );
}

#[tokio::test]
async fn v030_orphaned_inflight_is_finalized_under_the_registered_root() {
    let now = Utc::now();
    for premade in [false, true] {
        let (storage, registered, _) = fixture();
        for version in 0..=2 {
            put_log(&storage, &registered, version, log(version)).await;
        }
        let staged = stage(&storage, &registered, log(3)).await;
        let key = Uuid::now_v7().to_string();
        seed_v030_state(
            &storage,
            &registered,
            &DeltaCoordinatorState {
                latest_version: 2,
                inflight: Some(expired(&key, 3, &staged, now)),
            },
        )
        .await;
        let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());
        let original = CommitDeltaRequest {
            read_version: 2,
            staged_path: staged.staged_path.clone(),
            staged_version: staged.staged_version.clone(),
            idempotency_key: key.clone(),
        };
        // Another commit cannot recover the rootless reservation first.
        assert_conflict(
            &coordinator
                .commit(
                    CommitDeltaRequest {
                        idempotency_key: Uuid::now_v7().to_string(),
                        ..original.clone()
                    },
                    now,
                )
                .await,
            MIGRATION_REQUIRED,
        );

        // A different log at the reserved version is refused before any write.
        put_log(&storage, &registered, 3, log(30)).await;
        assert_refused(
            &storage,
            &coordinator,
            apply(),
            "delta_root_migration_log_conflict",
        )
        .await;
        delete_log(&storage, &registered, 3).await;

        let premade_version = if premade {
            put_log(&storage, &registered, 3, log(3)).await;
            storage
                .head_raw(&registered.delta_log_json(3).expect("log path"))
                .await
                .expect("head log")
                .map(|meta| meta.version)
        } else {
            None
        };
        let planned = migrate(&coordinator, dry_run()).await.expect("dry run");
        assert_eq!(planned.outcome, RootMigrationOutcome::Ready);
        assert_eq!(planned.finalized_version, 3);

        let report = migrate(&coordinator, apply()).await.expect("apply");
        assert_eq!(report.outcome, RootMigrationOutcome::Bound);
        assert_eq!((report.latest_version, report.finalized_version), (2, 3));
        assert_eq!(report.verified_versions, 3);
        assert_eq!(
            report.inflight,
            Some(InflightMigration {
                commit_id: key.clone(),
                version: 3,
                resolution: InflightResolution::Finalize,
            })
        );
        assert_eq!(get_log(&storage, &registered, 3).await, log(3));
        if premade {
            assert_eq!(
                storage
                    .head_raw(&registered.delta_log_json(3).expect("log path"))
                    .await
                    .expect("head log")
                    .map(|meta| meta.version),
                premade_version,
                "an identical log at the reserved version is not rewritten"
            );
        }
        let state = state_json(&storage, &registered).await;
        assert_eq!(state["table_root"], ROOT);
        assert_eq!(state["latest_version"], 3);
        assert!(state["inflight"].is_null());

        let replayed = coordinator
            .replay_committed(&original)
            .await
            .expect("replay the reservation's request")
            .expect("receipt");
        assert_eq!(replayed.version, 3);
        assert_eq!(commit_next(&coordinator, 3, log(4)).await.version, 4);
    }
}

#[tokio::test]
async fn live_inflight_and_broken_histories_are_refused_without_writes() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)
        .expect("scoped storage");
    let now = Utc::now();
    let table = || {
        let table_id = Uuid::now_v7();
        DeltaPaths::new(table_id, format!("warehouse/sales/{table_id}")).expect("registered root")
    };

    // A reservation that a 0.3.0 replica may still finalize.
    let live = table();
    put_log(&storage, &live, 0, log(0)).await;
    let staged = stage(&storage, &live, log(1)).await;
    let mut reservation = expired(&Uuid::now_v7().to_string(), 1, &staged, now);
    reservation.expires_at_ms = now.timestamp_millis() + 60_000;
    seed_v030_state(
        &storage,
        &live,
        &DeltaCoordinatorState {
            latest_version: 0,
            inflight: Some(reservation),
        },
    )
    .await;

    // Unbound history committed through `latest`, with logs for `versions` only.
    let history = |latest: i64, versions: Vec<i64>| {
        let storage = storage.clone();
        let paths = table();
        async move {
            let state = DeltaCoordinatorState {
                latest_version: latest,
                inflight: None,
            };
            seed_v030_state(&storage, &paths, &state).await;
            for version in versions {
                put_log(&storage, &paths, version, log(version)).await;
            }
            paths
        }
    };
    // A committed version missing from the history.
    let gap = history(2, vec![0, 2]).await;
    // The log of the committed head itself is missing.
    let headless = history(2, vec![0, 1]).await;
    // A log beyond the committed head.
    let beyond = history(1, vec![0, 1, 3]).await;
    // More history than one call verifies.
    let long = history(MAX_ROOT_MIGRATION_VERSIONS, Vec::new()).await;

    // A reservation that does not follow the committed head.
    let skipped = table();
    put_log(&storage, &skipped, 0, log(0)).await;
    let staged = stage(&storage, &skipped, log(5)).await;
    seed_v030_state(
        &storage,
        &skipped,
        &DeltaCoordinatorState {
            latest_version: 0,
            inflight: Some(expired(&Uuid::now_v7().to_string(), 5, &staged, now)),
        },
    )
    .await;

    // Recorded digests for versions that never committed.
    let digests = DeltaPaths::legacy(Uuid::now_v7());
    put_log(&storage, &digests, 0, log(0)).await;
    put(
        &storage,
        &digests.coordinator_state(),
        Bytes::from(
            json!({
                "latest_version": 0,
                "inflight": null,
                "canonical_log_sha256": ["00", "11", "22"],
            })
            .to_string(),
        ),
    )
    .await;

    for (paths, code) in [
        (&live, "delta_root_migration_inflight_live"),
        (&gap, "delta_root_migration_history_incomplete"),
        (&headless, "delta_root_migration_history_incomplete"),
        (&beyond, "delta_root_migration_log_conflict"),
        (&long, "delta_root_migration_history_too_long"),
        (&skipped, "delta_root_migration_state_invalid"),
        (&digests, "delta_root_migration_state_invalid"),
    ] {
        let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), paths.clone());
        for options in [dry_run(), apply()] {
            assert_refused(&storage, &coordinator, options, code).await;
        }
    }
}

#[tokio::test]
async fn legacy_root_history_requires_explicit_relocation() {
    // 0.3.0 Unity Catalog preview commits wrote under tables/{table_id}.
    let (storage, registered, legacy) = fixture();
    seed_v030_state(
        &storage,
        &registered,
        &DeltaCoordinatorState {
            latest_version: 1,
            inflight: None,
        },
    )
    .await;
    put_log(&storage, &legacy, 0, log(0)).await;
    put_log(&storage, &registered, 1, log(1)).await;
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());
    assert_refused(
        &storage,
        &coordinator,
        apply(),
        "delta_root_migration_legacy_logs_present",
    )
    .await;

    let relocate = RootMigrationOptions {
        relocate_legacy_logs: true,
        ..RootMigrationOptions::default()
    };
    let before = objects(&storage).await;
    let planned = migrate(&coordinator, relocate).await.expect("dry run");
    assert_eq!(planned.outcome, RootMigrationOutcome::Ready);
    assert_eq!(planned.relocated_versions, 1);
    assert_eq!(objects(&storage).await, before);

    let report = migrate(
        &coordinator,
        RootMigrationOptions {
            apply: true,
            ..relocate
        },
    )
    .await
    .expect("relocate and bind");
    assert_eq!(report.outcome, RootMigrationOutcome::Bound);
    assert_eq!(
        (report.verified_versions, report.relocated_versions),
        (2, 1)
    );
    assert_eq!(get_log(&storage, &registered, 0).await, log(0));
    assert_eq!(
        get_log(&storage, &legacy, 0).await,
        log(0),
        "relocation leaves the default-root copy in place"
    );
    let committed = commit_next(&coordinator, 1, log(2)).await;
    assert_eq!(committed.version, 2);
    assert_eq!(
        committed.delta_log_path,
        registered.delta_log_json(2).expect("log path")
    );
}

#[tokio::test]
async fn uc_client_backfilled_split_root_is_refused_until_the_preview_copies_move() {
    // 0.3.0 Unity Catalog preview commits wrote Arco's payloads under
    // tables/{table_id}, while the engine backfilled its own bytes for the same
    // versions at the registered location. Neither copy can be preferred
    // automatically, so the migration refuses: a known limit.
    let (storage, registered, legacy) = fixture();
    seed_v030_state(
        &storage,
        &registered,
        &DeltaCoordinatorState {
            latest_version: 1,
            inflight: None,
        },
    )
    .await;
    for version in 0..=1 {
        put_log(&storage, &legacy, version, log(version)).await;
        put_log(&storage, &registered, version, log(100 + version)).await;
    }
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());
    assert_refused(
        &storage,
        &coordinator,
        apply(),
        "delta_root_migration_legacy_logs_present",
    )
    .await;
    assert_refused(
        &storage,
        &coordinator,
        RootMigrationOptions {
            relocate_legacy_logs: true,
            ..apply()
        },
        "delta_root_migration_log_conflict",
    )
    .await;

    // The manual remedy in the runbook: once the registered location holds the
    // whole history, move the preview copies out of tables/{table_id} and
    // migrate the registered history alone.
    for version in 0..=1 {
        delete_log(&storage, &legacy, version).await;
    }
    let report = migrate(&coordinator, apply()).await.expect("apply");
    assert_eq!(report.outcome, RootMigrationOutcome::Bound);
    assert_eq!(
        (report.verified_versions, report.relocated_versions),
        (2, 0)
    );
    assert_eq!(get_log(&storage, &registered, 1).await, log(101));
}

#[tokio::test]
async fn pre_binding_digests_are_verified_kept_or_cleared() {
    // Canonical history committed with digests, then stripped of its root
    // binding the way builds before root binding stored it.
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)
        .expect("scoped storage");
    let table_id = Uuid::now_v7();
    let canonical = DeltaPaths::legacy(table_id);
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);
    for version in 0..=2 {
        coordinator
            .commit_owner_append(&Uuid::now_v7().to_string(), log(version), Utc::now())
            .await
            .expect("owner append");
    }
    let digests = coordinator
        .pinned_log_digests(2)
        .await
        .expect("recorded digests");
    strip_root(&storage, &canonical, true).await;

    let path = canonical.delta_log_json(1).expect("log path");
    storage
        .put_raw(&path, log(11), WritePrecondition::None)
        .await
        .expect("tamper with log 1");
    assert_refused(
        &storage,
        &coordinator,
        apply(),
        "delta_root_migration_digest_mismatch",
    )
    .await;
    storage
        .put_raw(&path, log(1), WritePrecondition::None)
        .await
        .expect("restore log 1");

    let report = migrate(&coordinator, apply()).await.expect("apply");
    assert_eq!(report.outcome, RootMigrationOutcome::Bound);
    assert_eq!(report.digests, DigestResolution::Verified);
    assert_eq!(
        coordinator
            .pinned_log_digests(2)
            .await
            .expect("digests survive"),
        digests
    );

    // The same history at the default root, now registered elsewhere: the
    // digests verify against the relocated logs and are cleared, because
    // pinned reads serve only the default root.
    let (storage, registered, legacy) = fixture();
    let previous = DeltaCommitCoordinator::with_paths(storage.clone(), legacy.clone());
    for version in 0..=1 {
        previous
            .commit_owner_append(&Uuid::now_v7().to_string(), log(version), Utc::now())
            .await
            .expect("owner append at the default root");
    }
    strip_root(&storage, &legacy, true).await;
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());
    let report = migrate(
        &coordinator,
        RootMigrationOptions {
            relocate_legacy_logs: true,
            ..apply()
        },
    )
    .await
    .expect("relocate and bind");
    assert_eq!(report.outcome, RootMigrationOutcome::Bound);
    assert_eq!(report.digests, DigestResolution::Cleared);
    assert_eq!(report.relocated_versions, 2);
    let state = state_json(&storage, &registered).await;
    assert_eq!(state["table_root"], ROOT);
    assert!(state.get("canonical_log_sha256").is_none());
}

#[tokio::test]
async fn unrecoverable_inflight_is_abandoned_only_on_request() {
    let (storage, registered, _) = fixture();
    let now = Utc::now();
    for version in 0..=1 {
        put_log(&storage, &registered, version, log(version)).await;
    }
    let staged = stage(&storage, &registered, log(2)).await;
    storage
        .delete(&staged.staged_path)
        .await
        .expect("lose the staged payload");
    let key = Uuid::now_v7().to_string();
    seed_v030_state(
        &storage,
        &registered,
        &DeltaCoordinatorState {
            latest_version: 1,
            inflight: Some(expired(&key, 2, &staged, now)),
        },
    )
    .await;
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());
    let abandon = RootMigrationOptions {
        abandon_unrecoverable_inflight: true,
        ..apply()
    };
    assert_refused(
        &storage,
        &coordinator,
        apply(),
        "delta_root_migration_inflight_unrecoverable",
    )
    .await;

    // A receipt or a log for the reservation means it may have been
    // acknowledged, so it is never abandoned.
    let receipt = registered.idempotency_marker(&key);
    put(
        &storage,
        &receipt,
        Bytes::from(
            json!({
                "idempotency_key": key,
                "idempotency_key_hash": "00",
                "request_hash": "00",
                "version": 2,
                "delta_log_path": registered.delta_log_json(2).expect("log path"),
                "committed_at_ms": 0,
            })
            .to_string(),
        ),
    )
    .await;
    assert_refused(
        &storage,
        &coordinator,
        abandon,
        "delta_root_migration_inflight_unrecoverable",
    )
    .await;
    storage.delete(&receipt).await.expect("delete receipt");
    put_log(&storage, &registered, 2, log(2)).await;
    assert_refused(
        &storage,
        &coordinator,
        abandon,
        "delta_root_migration_inflight_unrecoverable",
    )
    .await;
    delete_log(&storage, &registered, 2).await;

    let planned = migrate(
        &coordinator,
        RootMigrationOptions {
            apply: false,
            ..abandon
        },
    )
    .await
    .expect("dry run");
    assert_eq!(planned.outcome, RootMigrationOutcome::Ready);
    assert_eq!(
        planned.inflight.map(|inflight| inflight.resolution),
        Some(InflightResolution::Abandon)
    );

    let report = migrate(&coordinator, abandon)
        .await
        .expect("abandon and bind");
    assert_eq!(report.outcome, RootMigrationOutcome::Bound);
    assert_eq!((report.latest_version, report.finalized_version), (1, 1));
    let state = state_json(&storage, &registered).await;
    assert!(state["inflight"].is_null());
    assert_eq!(state["latest_version"], 1);
    assert_eq!(commit_next(&coordinator, 1, log(20)).await.version, 2);
}

#[tokio::test]
async fn bound_and_empty_states_report_without_writes() {
    let (storage, registered, legacy) = fixture();
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());
    let before = objects(&storage).await;
    let report = migrate(&coordinator, apply()).await.expect("empty table");
    assert_eq!(report.outcome, RootMigrationOutcome::NotRequired);
    assert_eq!(objects(&storage).await, before);

    // Logs without coordinator history, under the registered location or under
    // the default root of a table registered elsewhere.
    let reused = DeltaPaths::new(Uuid::now_v7(), "warehouse/sales/reused").expect("registered");
    put_log(&storage, &reused, 0, log(0)).await;
    let split = DeltaPaths::new(Uuid::now_v7(), "warehouse/sales/split").expect("registered");
    put_log(&storage, &DeltaPaths::legacy(split.table_id()), 0, log(0)).await;
    for registered in [reused, split] {
        let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered);
        assert_refused(
            &storage,
            &coordinator,
            apply(),
            "delta_root_migration_log_only_history",
        )
        .await;
    }

    coordinator
        .stage_commit_payload(log(0))
        .await
        .expect("first stage binds the root");
    let before = objects(&storage).await;
    let report = migrate(&coordinator, apply()).await.expect("bound table");
    assert_eq!(report.outcome, RootMigrationOutcome::AlreadyBound);
    assert_eq!(report.digests, DigestResolution::NotChecked);
    assert_eq!(objects(&storage).await, before);

    let elsewhere = DeltaCommitCoordinator::with_paths(storage.clone(), legacy);
    assert_refused(&storage, &elsewhere, apply(), ROOT_MISMATCH).await;

    // A live reservation on a bound table belongs to a running commit.
    let live = DeltaPaths::new(Uuid::now_v7(), "warehouse/sales/live").expect("registered root");
    let staged = stage(&storage, &live, log(0)).await;
    let mut reservation = expired(&Uuid::now_v7().to_string(), 0, &staged, Utc::now());
    reservation.expires_at_ms = Utc::now().timestamp_millis() + 60_000;
    let mut state = serde_json::to_value(DeltaCoordinatorState {
        latest_version: -1,
        inflight: Some(reservation.clone()),
    })
    .expect("state");
    state["table_root"] = json!(live.table_root());
    put(
        &storage,
        &live.coordinator_state(),
        Bytes::from(state.to_string()),
    )
    .await;
    let before = objects(&storage).await;
    let report = migrate(
        &DeltaCommitCoordinator::with_paths(storage.clone(), live),
        apply(),
    )
    .await
    .expect("bound table with a live reservation");
    assert_eq!(report.outcome, RootMigrationOutcome::AlreadyBound);
    assert_eq!(
        report.inflight,
        Some(InflightMigration {
            commit_id: reservation.commit_id,
            version: 0,
            resolution: InflightResolution::Live,
        })
    );
    assert_eq!(objects(&storage).await, before);
}

#[tokio::test]
async fn activity_history_beyond_the_unbound_limit_resumes_owner_appends() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)
        .expect("scoped storage");
    let table_id = Uuid::now_v7();
    let canonical = DeltaPaths::legacy(table_id);
    let owner = DeltaCommitCoordinator::new(storage.clone(), table_id);
    let keys: Vec<String> = (0..70).map(|_| Uuid::now_v7().to_string()).collect();
    for (version, key) in (0_i64..).zip(&keys) {
        let receipt = owner
            .commit_owner_append(key, log(version), Utc::now())
            .await
            .expect("owner append");
        assert_eq!(receipt.version, version);
    }
    strip_root(&storage, &canonical, false).await;
    assert_conflict(&owner.finalized_version().await, MIGRATION_REQUIRED);

    let report = migrate(&owner, apply()).await.expect("apply");
    assert_eq!(report.outcome, RootMigrationOutcome::Bound);
    assert_eq!(report.verified_versions, 70);
    assert_eq!(report.digests, DigestResolution::Absent);
    assert_eq!(owner.finalized_version().await.expect("head"), 69);
    assert_eq!(
        owner
            .commit_owner_append(&Uuid::now_v7().to_string(), log(70), Utc::now())
            .await
            .expect("next owner append")
            .version,
        70
    );
    let replayed = keys.get(5).expect("event 5");
    assert_eq!(
        owner
            .commit_owner_append(replayed, log(5), Utc::now())
            .await
            .expect("replay event 5")
            .version,
        5
    );
}

#[tokio::test]
async fn placed_history_is_verified_in_its_analytical_store() {
    // A placed table keeps coordinator state in catalog storage and its log in
    // a separately scoped analytical store under the default root.
    let (catalog, _, _) = fixture();
    let analytical = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)
        .expect("analytical scope")
        .with_storage_prefix("approved")
        .expect("approved prefix");
    let paths = DeltaPaths::legacy(Uuid::now_v7());
    seed_v030_state(
        &catalog,
        &paths,
        &DeltaCoordinatorState {
            latest_version: 1_000,
            inflight: None,
        },
    )
    .await;
    for version in 0..=1_000 {
        put_log(&analytical, &paths, version, log(version)).await;
    }
    let coordinator = DeltaCommitCoordinator::with_paths(catalog.clone(), paths.clone())
        .with_log_storage(analytical.clone());

    // A gap is visible only through the analytical listing.
    delete_log(&analytical, &paths, 999).await;
    assert_refused(
        &catalog,
        &coordinator,
        apply(),
        "delta_root_migration_history_incomplete",
    )
    .await;
    put_log(&analytical, &paths, 999, log(999)).await;

    let report = migrate(&coordinator, apply()).await.expect("apply");
    assert_eq!(report.outcome, RootMigrationOutcome::Bound);
    assert_eq!(report.verified_versions, 1_001);
    let committed = commit_next(&coordinator, 1_000, log(1_001)).await;
    assert_eq!(committed.version, 1_001);
    assert_eq!(
        get_log(&analytical, &paths, 1_001).await,
        log(1_001),
        "the next log lands in the analytical store"
    );
    assert!(
        catalog
            .head_raw(&paths.delta_log_json(1_001).expect("log path"))
            .await
            .expect("catalog head")
            .is_none()
    );
}

/// What an armed fault does to the next write of its key.
#[derive(Debug, Clone)]
enum Fault {
    /// The write fails before it reaches storage.
    Fail,
    /// The write reaches storage, and then the call reports a failure, as a
    /// request that timed out after its write landed does.
    LandThenFail,
    /// Another writer rewrites this scope-relative key just before the write.
    RewriteFirst(String),
}

/// Another writer's work, which runs to completion inside one armed read.
type Rival = BoxFuture<'static, ()>;

/// Memory storage with one armed fault for the next write of one exact key,
/// and one rival writer that runs just before the next read of one exact key.
/// It counts write attempts and the most reads in flight at once.
#[derive(Default)]
struct FaultyStorage {
    inner: Arc<MemoryBackend>,
    armed: Mutex<Option<(String, Fault)>>,
    rival: Mutex<Option<(String, Rival)>>,
    puts: AtomicUsize,
    reads_in_flight: AtomicUsize,
    max_reads_in_flight: AtomicUsize,
}

/// Counts one read in flight until it is dropped.
struct InFlight<'a>(&'a AtomicUsize);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn scoped(path: &str) -> String {
    format!("tenant={TENANT}/workspace={WORKSPACE}/{path}")
}

impl FaultyStorage {
    /// Arms `fault` for the next write of the scope-relative `path`.
    fn arm(&self, path: &str, fault: Fault) {
        *self.armed.lock().expect("lock") = Some((scoped(path), fault));
    }

    fn puts(&self) -> usize {
        self.puts.load(Ordering::SeqCst)
    }

    /// The most reads in flight at once since the previous call.
    fn take_max_reads_in_flight(&self) -> usize {
        self.max_reads_in_flight.swap(0, Ordering::SeqCst)
    }

    /// The same objects, without faults or rivals, for a rival writer.
    fn rival_scope(&self) -> ScopedStorage {
        ScopedStorage::new(self.inner.clone(), TENANT, WORKSPACE).expect("rival scope")
    }

    /// Runs `rival` to completion just before the next read of the
    /// scope-relative `key`: a HEAD of that object, or a listing of that prefix.
    fn arm_rival(&self, key: &str, rival: impl Future<Output = ()> + Send + 'static) {
        *self.rival.lock().expect("lock") = Some((scoped(key), Box::pin(rival)));
    }

    /// Whether no rival is still waiting, so an armed one has run.
    fn rival_ran(&self) -> bool {
        self.rival.lock().expect("lock").is_none()
    }

    async fn run_rival(&self, key: &str) {
        let rival = {
            let mut armed = self.rival.lock().expect("lock");
            if armed
                .as_ref()
                .is_some_and(|(armed_key, _)| armed_key == key)
            {
                armed.take().map(|(_, rival)| rival)
            } else {
                None
            }
        };
        if let Some(rival) = rival {
            rival.await;
        }
    }
}

#[async_trait]
impl StorageBackend for FaultyStorage {
    async fn get(&self, path: &str) -> CoreResult<Bytes> {
        let in_flight = self.reads_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        let _read = InFlight(&self.reads_in_flight);
        self.max_reads_in_flight
            .fetch_max(in_flight, Ordering::SeqCst);
        // Lets the caller start its other reads before this one completes.
        tokio::task::yield_now().await;
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> CoreResult<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> CoreResult<WriteResult> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        let fault = {
            let mut armed = self.armed.lock().expect("lock");
            if armed.as_ref().is_some_and(|(key, _)| key == path) {
                armed.take().map(|(_, fault)| fault)
            } else {
                None
            }
        };
        match fault {
            None => self.inner.put(path, data, precondition).await,
            Some(Fault::Fail) => Err(CoreError::storage(format!(
                "injected write failure: {path}"
            ))),
            Some(Fault::LandThenFail) => {
                self.inner.put(path, data, precondition).await?;
                Err(CoreError::storage(format!(
                    "injected failure after the write landed: {path}"
                )))
            }
            Some(Fault::RewriteFirst(other)) => {
                let other = scoped(&other);
                let current = self.inner.get(&other).await?;
                self.inner
                    .put(&other, current, WritePrecondition::None)
                    .await?;
                self.inner.put(path, data, precondition).await
            }
        }
    }

    async fn delete(&self, path: &str) -> CoreResult<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> CoreResult<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> CoreResult<ListPage> {
        self.run_rival(prefix).await;
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> CoreResult<Option<ObjectMeta>> {
        self.run_rival(path).await;
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> CoreResult<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[tokio::test]
async fn bound_reservation_left_by_a_failed_finalization_converges_on_rerun() {
    let backend = Arc::new(FaultyStorage::default());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scoped storage");
    let registered = DeltaPaths::new(Uuid::now_v7(), ROOT).expect("registered root");
    let now = Utc::now();
    for version in 0..=1 {
        put_log(&storage, &registered, version, log(version)).await;
    }
    let staged = stage(&storage, &registered, log(2)).await;
    let key = Uuid::now_v7().to_string();
    seed_v030_state(
        &storage,
        &registered,
        &DeltaCoordinatorState {
            latest_version: 1,
            inflight: Some(expired(&key, 2, &staged, now)),
        },
    )
    .await;
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());

    // The root binds, then writing the recovered commit's receipt fails.
    backend.arm(&registered.idempotency_marker(&key), Fault::Fail);
    let failure = migrate(&coordinator, apply())
        .await
        .expect_err("receipt write fails");
    assert!(failure.wrote, "the failed apply had bound the root");
    let state = state_json(&storage, &registered).await;
    assert_eq!(state["table_root"], ROOT);
    assert_eq!(state["inflight"]["commit_id"], key.as_str());

    let pending = InflightMigration {
        commit_id: key.clone(),
        version: 2,
        resolution: InflightResolution::Finalize,
    };
    let before = objects(&storage).await;
    let planned = migrate(&coordinator, dry_run()).await.expect("dry run");
    assert_eq!(planned.outcome, RootMigrationOutcome::AlreadyBound);
    assert_eq!(planned.inflight, Some(pending.clone()));
    assert_eq!((planned.latest_version, planned.finalized_version), (1, 2));
    assert_eq!(objects(&storage).await, before);

    let puts = backend.puts();
    let (recovered, announcements) = migrate_announced(&coordinator, &backend, apply()).await;
    let recovered = recovered.expect("re-run");
    assert_eq!(
        announcements,
        vec![puts],
        "recovery announces its first write"
    );
    assert_eq!(recovered.outcome, RootMigrationOutcome::Recovered);
    assert_eq!(recovered.inflight, Some(pending));
    assert_eq!(recovered.finalized_version, 2);
    let state = state_json(&storage, &registered).await;
    assert_eq!(state["latest_version"], 2);
    assert!(state["inflight"].is_null());
    assert!(
        storage
            .head_raw(&registered.idempotency_marker(&key))
            .await
            .expect("head receipt")
            .is_some()
    );

    let settled = migrate(&coordinator, apply()).await.expect("settled");
    assert_eq!(settled.outcome, RootMigrationOutcome::AlreadyBound);
    assert_eq!(settled.inflight, None);
}

/// Seeds 0.3.0 state with `latest` committed versions whose logs sit only under
/// the default root of a table registered at its own location.
async fn seed_split_root(
    backend: &Arc<FaultyStorage>,
    latest: i64,
) -> (ScopedStorage, DeltaPaths, DeltaPaths) {
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scoped storage");
    let table_id = Uuid::now_v7();
    let registered =
        DeltaPaths::new(table_id, format!("warehouse/sales/{table_id}")).expect("registered root");
    let legacy = DeltaPaths::legacy(table_id);
    seed_v030_state(
        &storage,
        &registered,
        &DeltaCoordinatorState {
            latest_version: latest,
            inflight: None,
        },
    )
    .await;
    for version in 0..=latest {
        put_log(&storage, &legacy, version, log(version)).await;
    }
    (storage, registered, legacy)
}

fn relocate() -> RootMigrationOptions {
    RootMigrationOptions {
        relocate_legacy_logs: true,
        ..apply()
    }
}

#[tokio::test]
async fn a_write_that_lands_before_it_fails_counts_as_written() {
    // A relocated log reaches storage, but its create reports a failure, as a
    // request that timed out after its write landed does.
    let backend = Arc::new(FaultyStorage::default());
    let (storage, registered, _) = seed_split_root(&backend, 1).await;
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());
    backend.arm(
        &registered.delta_log_json(0).expect("log path"),
        Fault::LandThenFail,
    );
    let failure = migrate(&coordinator, relocate())
        .await
        .expect_err("the first relocated create reports a failure");
    assert!(
        failure.wrote,
        "a create that reported a failure may have landed"
    );
    assert_eq!(get_log(&storage, &registered, 0).await, log(0));
    let report = migrate(&coordinator, relocate()).await.expect("re-run");
    assert_eq!(report.outcome, RootMigrationOutcome::Bound);
    assert_eq!(
        report.relocated_versions, 1,
        "the landed copy verifies, and only version 1 is copied"
    );

    // The binding reaches storage, but its write reports a failure.
    let (storage, registered, _) = seed_split_root(&backend, 1).await;
    for version in 0..=1 {
        put_log(&storage, &registered, version, log(version)).await;
    }
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());
    backend.arm(&registered.coordinator_state(), Fault::LandThenFail);
    let failure = migrate(&coordinator, relocate())
        .await
        .expect_err("the binding reports a failure");
    assert!(
        failure.wrote,
        "a binding that reported a failure may have landed"
    );
    assert_eq!(
        state_json(&storage, &registered).await["table_root"],
        registered.table_root()
    );
    let report = migrate(&coordinator, relocate()).await.expect("re-run");
    assert_eq!(report.outcome, RootMigrationOutcome::AlreadyBound);
    assert_eq!(commit_next(&coordinator, 1, log(2)).await.version, 2);
}

#[tokio::test]
async fn a_binding_lost_after_relocation_reports_its_writes() {
    let backend = Arc::new(FaultyStorage::default());
    let (storage, registered, legacy) = seed_split_root(&backend, 1).await;
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());
    // Another writer rewrites the coordinator state while the logs relocate,
    // so the binding's compare-and-swap is lost.
    backend.arm(
        &registered.delta_log_json(0).expect("log path"),
        Fault::RewriteFirst(registered.coordinator_state()),
    );
    let failure = migrate(&coordinator, relocate())
        .await
        .expect_err("the binding is lost");
    assert!(
        matches!(
            &failure.error,
            DeltaError::Conflict { message } if message == "delta_root_migration_state_changed"
        ),
        "{failure:?}"
    );
    assert!(failure.wrote, "both versions were relocated first");
    assert!(
        state_json(&storage, &registered)
            .await
            .get("table_root")
            .is_none()
    );
    for version in 0..=1 {
        assert_eq!(
            get_log(&storage, &registered, version).await,
            get_log(&storage, &legacy, version).await
        );
    }

    // A re-run verifies the copies and binds.
    let report = migrate(&coordinator, relocate()).await.expect("re-run");
    assert_eq!(report.outcome, RootMigrationOutcome::Bound);
    assert_eq!(
        (report.verified_versions, report.relocated_versions),
        (2, 0)
    );
}

/// Runs a migration and returns its result with the number of write attempts
/// seen at each announcement of a first write.
async fn migrate_announced(
    coordinator: &DeltaCommitCoordinator,
    backend: &FaultyStorage,
    options: RootMigrationOptions,
) -> (Result<RootMigrationReport, RootMigrationError>, Vec<usize>) {
    let announcements = Mutex::new(Vec::new());
    let result = coordinator
        .migrate_unbound_root_with_hook(options, Utc::now(), || {
            announcements.lock().expect("lock").push(backend.puts());
        })
        .await;
    (result, announcements.into_inner().expect("lock"))
}

#[tokio::test]
async fn the_first_write_is_announced_before_it_starts() {
    let backend = Arc::new(FaultyStorage::default());
    let (storage, registered, _) = seed_split_root(&backend, 1).await;
    let coordinator = DeltaCommitCoordinator::with_paths(storage, registered);

    // A dry run and a refusal write nothing and announce nothing.
    for options in [
        RootMigrationOptions {
            relocate_legacy_logs: true,
            ..dry_run()
        },
        apply(),
    ] {
        let (_, announcements) = migrate_announced(&coordinator, &backend, options).await;
        assert!(announcements.is_empty(), "{options:?}");
    }

    // An apply announces once, before any write starts.
    let puts = backend.puts();
    let (result, announcements) = migrate_announced(&coordinator, &backend, relocate()).await;
    assert_eq!(result.expect("apply").outcome, RootMigrationOutcome::Bound);
    assert_eq!(announcements, vec![puts]);
    assert!(backend.puts() > puts);

    // A re-run with nothing left to write announces nothing.
    let (result, announcements) = migrate_announced(&coordinator, &backend, relocate()).await;
    assert_eq!(
        result.expect("re-run").outcome,
        RootMigrationOutcome::AlreadyBound
    );
    assert!(announcements.is_empty());
}

/// The log versions stored under `paths`, in ascending order.
async fn stored_versions(storage: &ScopedStorage, paths: &DeltaPaths) -> Vec<i64> {
    let prefix = paths.delta_log_prefix();
    let mut versions: Vec<i64> = storage
        .list_meta(&prefix)
        .await
        .expect("list log")
        .into_iter()
        .filter_map(|meta| {
            meta.path
                .as_str()
                .strip_prefix(prefix.as_str())?
                .strip_suffix(".json")?
                .parse()
                .ok()
        })
        .collect();
    versions.sort_unstable();
    versions
}

#[tokio::test]
async fn a_cut_off_relocation_continues_on_a_rerun() {
    let backend = Arc::new(FaultyStorage::default());
    let (storage, registered, legacy) = seed_split_root(&backend, 31).await;
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), registered.clone());

    // The apply stops at version 20, as a call cut off part-way does.
    backend.arm(
        &registered.delta_log_json(20).expect("log path"),
        Fault::Fail,
    );
    backend.take_max_reads_in_flight();
    let failure = migrate(&coordinator, relocate())
        .await
        .expect_err("the create of version 20 fails");
    assert!(failure.wrote);
    assert!(
        backend.take_max_reads_in_flight() > 2,
        "the logs to copy are read several at a time"
    );
    assert_eq!(
        stored_versions(&storage, &registered).await,
        (0..20).collect::<Vec<_>>(),
        "creates run in version order, so nothing is missing below the failure"
    );

    // The next call compares both copies of the 20 copied versions several at
    // a time, so the re-check costs far less than the copies did.
    let planned = migrate(
        &coordinator,
        RootMigrationOptions {
            relocate_legacy_logs: true,
            ..dry_run()
        },
    )
    .await
    .expect("dry run");
    assert_eq!(planned.relocated_versions, 12);
    assert!(
        backend.take_max_reads_in_flight() > 2,
        "copied versions are compared several at a time"
    );

    let report = migrate(&coordinator, relocate()).await.expect("re-run");
    assert_eq!(report.outcome, RootMigrationOutcome::Bound);
    assert_eq!(
        (report.verified_versions, report.relocated_versions),
        (32, 12)
    );
    for version in 0..=31 {
        assert_eq!(
            get_log(&storage, &registered, version).await,
            get_log(&storage, &legacy, version).await
        );
    }
}

/// Storage whose rival writes through [`FaultyStorage::rival_scope`], and the
/// scope that the writer under test uses.
fn racing_storage() -> (Arc<FaultyStorage>, ScopedStorage) {
    let backend = Arc::new(FaultyStorage::default());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scoped storage");
    (backend, storage)
}

#[tokio::test]
async fn an_append_that_loses_the_first_bind_goes_ahead() {
    // 0.3.0 history at the default root, as an event stream left it. Another
    // append binds the root and commits version 2 while this append's guard
    // checks that version 2 is free.
    let (backend, storage) = racing_storage();
    let table_id = Uuid::now_v7();
    let canonical = DeltaPaths::legacy(table_id);
    seed_v030_state(
        &storage,
        &canonical,
        &DeltaCoordinatorState {
            latest_version: 1,
            inflight: None,
        },
    )
    .await;
    for version in 0..=1 {
        put_log(&storage, &canonical, version, log(version)).await;
    }
    let rival = DeltaCommitCoordinator::new(backend.rival_scope(), table_id);
    backend.arm_rival(
        &canonical.delta_log_json(2).expect("log path"),
        async move {
            rival
                .commit_owner_append(&Uuid::now_v7().to_string(), log(2), Utc::now())
                .await
                .expect("the rival append");
        },
    );
    let owner = DeltaCommitCoordinator::new(storage.clone(), table_id);
    let appended = owner
        .commit_owner_append(&Uuid::now_v7().to_string(), log(3), Utc::now())
        .await
        .expect("the append that lost the first bind");
    assert!(backend.rival_ran());
    assert_eq!(appended.version, 3);
    assert_eq!(get_log(&storage, &canonical, 2).await, log(2));
    assert_eq!(get_log(&storage, &canonical, 3).await, log(3));
}

/// Races a first stage without history against a concurrent first commit,
/// which creates version 0 when the stage's guard reads `guarded`.
async fn assert_a_lost_first_stage_goes_ahead(paths: &DeltaPaths, guarded: &str) {
    let (backend, storage) = racing_storage();
    let rival = DeltaCommitCoordinator::with_paths(backend.rival_scope(), paths.clone());
    backend.arm_rival(guarded, async move {
        commit_next(&rival, -1, log(0)).await;
    });
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), paths.clone());
    let staged = coordinator
        .stage_commit_payload(log(1))
        .await
        .expect("the stage that lost the first bind");
    assert!(backend.rival_ran());
    let committed = coordinator
        .commit(
            CommitDeltaRequest {
                read_version: 0,
                staged_path: staged.staged_path,
                staged_version: staged.staged_version,
                idempotency_key: Uuid::now_v7().to_string(),
            },
            Utc::now(),
        )
        .await
        .expect("commit after the rival's version 0");
    assert_eq!(committed.version, 1);
    let state = state_json(&storage, paths).await;
    assert_eq!(
        state.get("table_root").and_then(Value::as_str),
        Some(paths.table_root())
    );
}

#[tokio::test]
async fn a_registered_first_stage_that_loses_the_bind_goes_ahead() {
    // The guard lists the registered location's log.
    let registered = DeltaPaths::new(Uuid::now_v7(), ROOT).expect("registered root");
    assert_a_lost_first_stage_goes_ahead(&registered, &registered.delta_log_prefix()).await;
}

#[tokio::test]
async fn a_default_root_first_stage_that_loses_the_bind_goes_ahead() {
    // The guard reads version 0 at the default root.
    let canonical = DeltaPaths::legacy(Uuid::now_v7());
    assert_a_lost_first_stage_goes_ahead(
        &canonical,
        &canonical.delta_log_json(0).expect("log path"),
    )
    .await;
}

#[tokio::test]
async fn a_rewrite_that_leaves_the_state_unbound_still_refuses_a_foreign_next_log() {
    // 0.3.0 history with a log the coordinator never reserved at the version
    // it would reserve next. While the guard reads that version, another
    // writer rewrites the coordinator state with the same bytes, so the state
    // has a new version but still no root. A new version alone does not show
    // that a concurrent first write bound the root and committed that log, so
    // the guard reads the state again and still refuses.
    let (backend, storage) = racing_storage();
    let registered = DeltaPaths::new(Uuid::now_v7(), ROOT).expect("registered root");
    let canonical = DeltaPaths::legacy(Uuid::now_v7());
    for paths in [&registered, &canonical] {
        let root = paths.table_root();
        let state_path = paths.coordinator_state();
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
        put_log(&storage, paths, 2, log(20)).await;
        let before = objects(&storage).await;

        let rival = backend.rival_scope();
        let (rewrite_path, rewrite) = (state_path.clone(), state.clone());
        backend.arm_rival(&paths.delta_log_json(2).expect("log path"), async move {
            rival
                .put_raw(&rewrite_path, rewrite, WritePrecondition::None)
                .await
                .expect("the rival rewrite");
        });
        let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), paths.clone());
        let staged = coordinator.stage_commit_payload(log(2)).await;
        assert!(backend.rival_ran(), "{root}: the rival ran");
        assert!(
            matches!(&staged, Err(DeltaError::Conflict { message }) if message == MIGRATION_REQUIRED),
            "{root}: expected {MIGRATION_REQUIRED}, got {staged:?}"
        );

        let after = objects(&storage).await;
        assert_ne!(
            after[&state_path], before[&state_path],
            "{root}: the rival gave the state a new version"
        );
        assert!(
            after.keys().eq(before.keys()),
            "{root}: the refused stage writes no object"
        );
        assert_eq!(
            storage.get_raw(&state_path).await.expect("state"),
            state,
            "{root}: the state keeps the rival's unbound bytes"
        );
        assert!(
            state_json(&storage, paths)
                .await
                .get("table_root")
                .is_none(),
            "{root}: the state has no root binding"
        );
    }
}

fn assert_state_changed(result: &Result<RootMigrationReport, RootMigrationError>) {
    assert!(
        matches!(
            result,
            Err(RootMigrationError { error: DeltaError::Conflict { message }, wrote: false })
                if message == "delta_root_migration_state_changed"
        ),
        "expected a state change without writes, got {result:?}"
    );
}

#[tokio::test]
async fn a_migration_that_races_first_use_adoption_reports_a_state_change() {
    // A request adopts 0.3.0 history on first use and commits version 2 while
    // the migration lists the log. That version is the table's own commit, not
    // a foreign log beyond the head.
    let (backend, storage) = racing_storage();
    let table_id = Uuid::now_v7();
    let canonical = DeltaPaths::legacy(table_id);
    seed_v030_state(
        &storage,
        &canonical,
        &DeltaCoordinatorState {
            latest_version: 1,
            inflight: None,
        },
    )
    .await;
    for version in 0..=1 {
        put_log(&storage, &canonical, version, log(version)).await;
    }
    let rival = DeltaCommitCoordinator::new(backend.rival_scope(), table_id);
    backend.arm_rival(&canonical.delta_log_prefix(), async move {
        rival
            .commit_owner_append(&Uuid::now_v7().to_string(), log(2), Utc::now())
            .await
            .expect("the first-use append");
    });
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);
    assert_state_changed(&migrate(&coordinator, apply()).await);
    assert!(backend.rival_ran());

    let report = migrate(&coordinator, dry_run()).await.expect("re-run");
    assert_eq!(report.outcome, RootMigrationOutcome::AlreadyBound);
    assert_eq!(report.latest_version, 2);
}

#[tokio::test]
async fn a_migration_that_races_a_first_commit_reports_a_state_change() {
    // Without history, a first commit binds the root and creates version 0
    // while the migration checks that no log exists.
    let (backend, storage) = racing_storage();
    let table_id = Uuid::now_v7();
    let canonical = DeltaPaths::legacy(table_id);
    let rival = DeltaCommitCoordinator::new(backend.rival_scope(), table_id);
    backend.arm_rival(&canonical.delta_log_prefix(), async move {
        commit_next(&rival, -1, log(0)).await;
    });
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);
    assert_state_changed(&migrate(&coordinator, dry_run()).await);
    assert!(backend.rival_ran());

    let report = migrate(&coordinator, dry_run()).await.expect("re-run");
    assert_eq!(report.outcome, RootMigrationOutcome::AlreadyBound);
    assert_eq!(report.latest_version, 0);
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

async fn digest_count(storage: &ScopedStorage, paths: &DeltaPaths) -> usize {
    state_json(storage, paths)
        .await
        .get("canonical_log_sha256")
        .and_then(Value::as_array)
        .map_or(0, Vec::len)
}

#[tokio::test]
async fn abandoning_a_reservation_drops_its_recorded_digest() {
    // Owner appends record the digests of versions 0 and 1 at the default root.
    // The reservation of version 2 records its own digest, and then its log
    // write fails.
    let backend = Arc::new(FaultyStorage::default());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scoped storage");
    let table_id = Uuid::now_v7();
    let canonical = DeltaPaths::legacy(table_id);
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);
    for version in 0..=1 {
        coordinator
            .commit_owner_append(&Uuid::now_v7().to_string(), log(version), Utc::now())
            .await
            .expect("owner append");
    }
    let mut digests = coordinator
        .pinned_log_digests(1)
        .await
        .expect("recorded digests");
    let staged = coordinator
        .stage_commit_payload(log(2))
        .await
        .expect("stage version 2");
    backend.arm(&canonical.delta_log_json(2).expect("log path"), Fault::Fail);
    let long_ago = DateTime::from_timestamp_millis(Utc::now().timestamp_millis() - 600_000)
        .expect("ten minutes ago");
    coordinator
        .commit(
            CommitDeltaRequest {
                read_version: 1,
                staged_path: staged.staged_path.clone(),
                staged_version: staged.staged_version,
                idempotency_key: Uuid::now_v7().to_string(),
            },
            long_ago,
        )
        .await
        .expect_err("the log write of version 2 fails");
    assert_eq!(digest_count(&storage, &canonical).await, 3);

    // The expired reservation loses its staged payload, and the state loses
    // its root binding but keeps the digests, as builds before root binding
    // stored it.
    storage
        .delete(&staged.staged_path)
        .await
        .expect("lose the staged payload");
    strip_root(&storage, &canonical, true).await;
    let report = migrate(
        &coordinator,
        RootMigrationOptions {
            abandon_unrecoverable_inflight: true,
            ..apply()
        },
    )
    .await
    .expect("abandon and bind");
    assert_eq!(report.outcome, RootMigrationOutcome::Bound);
    assert_eq!(
        report.inflight.map(|inflight| inflight.resolution),
        Some(InflightResolution::Abandon)
    );
    assert_eq!(
        digest_count(&storage, &canonical).await,
        2,
        "the abandoned reservation's digest is dropped"
    );

    // The next commit takes version 2 and records the digest of its own log.
    assert_eq!(commit_next(&coordinator, 1, log(20)).await.version, 2);
    digests.push(sha256_hex(&log(20)));
    assert_eq!(
        coordinator
            .pinned_log_digests(2)
            .await
            .expect("pinned digests"),
        digests
    );
}
