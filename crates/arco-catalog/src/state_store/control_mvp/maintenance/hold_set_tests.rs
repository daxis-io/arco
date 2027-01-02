//! Every collector of the control store against every state of the hold truth table.
#![allow(clippy::unwrap_used, clippy::panic, reason = "test assertions")]

use super::super::TxnOptions;
use super::*;
use crate::managed_delta_holds::tests::workspace::{
    Probe, State, block_states, enrolled, enrolled_r2, never_enrolled, plain_of_size, root_vector,
};
use crate::retention_coordination::{RETENTION_MUTATION_EPOCH_PATH, RetentionMutationKind};
use crate::workspace_io_budget::EPOCH_BYTES;
use arco_core::{MemoryBackend, ScopedStorage, WritePrecondition};
use std::collections::BTreeMap;

/// Rows with an epoch that a claim accepts, so only the loader can stop the collector.
const CLAIMABLE: [u32; 3] = [2, 11, 12];

fn scope() -> StateScope {
    StateScope::new("tenant", "workspace", "catalog")
}

fn memory() -> ScopedStorage {
    ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap()
}

/// A catalog whose maintenance job has expired, so each phase has something to delete.
async fn expired_job(storage: &ScopedStorage) -> (ControlMvpMaintenanceWorker, DateTime<Utc>) {
    let binding = DurableAuthorityBinding::new([9; 32]);
    let job = DurableMaintenanceWorker::new(storage.clone(), scope(), binding).unwrap();
    for _ in 0..16 {
        let store = &job.worker.store;
        let txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.commit().await.unwrap();
    }
    let now = Utc::now();
    let plan = job.prepare_at(now).await.unwrap().unwrap();
    job.start_at(&plan, now).await.unwrap();
    let worker = ControlMvpMaintenanceWorker::new(storage.clone(), scope()).unwrap();
    (worker, now + ChronoDuration::days(9))
}

/// Everything except the lock and the epoch, which each claim changes.
async fn inventory(storage: &ScopedStorage) -> BTreeMap<String, String> {
    let objects = storage.list_meta("").await.unwrap();
    objects
        .into_iter()
        .map(|object| (object.path.to_string(), object.version))
        .filter(|(path, _)| path != RETENTION_GC_LOCK_PATH && path != RETENTION_MUTATION_EPOCH_PATH)
        .collect()
}

#[track_caller]
fn assert_blocked<T>(result: Result<T>, state: &State, exact: bool, case: &str) {
    let Err(error) = result else {
        panic!("{}: {case} continued", state.name);
    };
    let error = error.to_string();
    assert!(
        !exact || error.contains(state.refusal),
        "{}: {case}: {error}",
        state.name
    );
}

/// First pages and empty pages of both phases.
fn cursors(worker: &ControlMvpMaintenanceWorker) -> [Option<String>; 4] {
    [
        None,
        Some(format!("{}/~", worker.store.paths.base_prefix())),
        Some(PIN_GC_CURSOR.into()),
        Some(format!("{PIN_GC_CURSOR}retention/pins/~")),
    ]
}

#[tokio::test]
async fn no_page_of_control_gc_passes_a_block_state() {
    let storage = memory();
    let (worker, now) = expired_job(&storage).await;
    for state in block_states() {
        for cursor in cursors(&worker) {
            let case = format!("page {cursor:?}");
            state.install(&storage).await;
            let before = inventory(&storage).await;
            let plan = worker.plan_gc_page_at(now, [], cursor.as_deref()).await;
            assert_blocked(plan, &state, true, &case);
            let page = worker.collect_gc_page_at(now, [], cursor.as_deref()).await;
            assert_blocked(page, &state, CLAIMABLE.contains(&state.row), &case);
            assert_eq!(inventory(&storage).await, before, "{}: {case}", state.name);
        }
    }
    // The same pages delete objects when the hold state is sound.
    for state in [
        never_enrolled().remove(1),
        enrolled(root_vector("03-renewed.json")),
    ] {
        let storage = memory();
        let (worker, now) = expired_job(&storage).await;
        state.install(&storage).await;
        for cursor in [None, Some(PIN_GC_CURSOR)] {
            let page = worker.collect_gc_page_at(now, [], cursor).await.unwrap();
            assert!(page.objects_deleted > 0, "{}: {cursor:?}", state.name);
        }
    }
}

/// A refused collection must not repair the evidence that stopped it. Each claim raises the
/// epoch number, so the second pass runs on exactly what the first one left.
#[tokio::test]
async fn repeated_collections_never_launder_an_epoch_at_the_floor() {
    let states = block_states();
    let at_floor = states
        .iter()
        .filter(|state| state.row == 13 && state.name.contains("at the floor"));
    let mut tested = 0;
    for state in at_floor {
        for preserve_only in [false, true] {
            let storage = memory();
            let (worker, now) = expired_job(&storage).await;
            state.install(&storage).await;
            let before = inventory(&storage).await;
            for pass in 1..=3 {
                let case = format!("pass {pass}, preserve only {preserve_only}");
                let page = worker.collect_gc_page_at(now, [], None).await;
                assert_blocked(page, state, false, &case);
                assert_eq!(inventory(&storage).await, before, "{}: {case}", state.name);
                if preserve_only {
                    let _ = preserve(&storage).await;
                }
            }
            tested += 1;
        }
    }
    assert_eq!(tested, 4);
}

/// A claim writes a small record. It must not replace an epoch that the loader refuses.
#[tokio::test]
async fn an_oversized_epoch_stops_every_page_and_is_kept() {
    for (size, accepted) in [(EPOCH_BYTES, true), (EPOCH_BYTES + 1, false)] {
        for cursor in [None, Some(PIN_GC_CURSOR)] {
            let case = format!("{size} bytes, {cursor:?}");
            let storage = memory();
            let (worker, now) = expired_job(&storage).await;
            let epoch = plain_of_size(7, false, size);
            let state = never_enrolled().remove(1).with_epoch(epoch.clone());
            state.install(&storage).await;
            let before = inventory(&storage).await;
            let plan = worker.plan_gc_page_at(now, [], cursor).await;
            assert_eq!(plan.is_ok(), accepted, "{case}");
            if accepted {
                let page = worker.collect_gc_page_at(now, [], cursor).await.unwrap();
                assert!(page.objects_deleted > 0, "{case}");
                continue;
            }
            for pass in 1..=2 {
                let page = worker.collect_gc_page_at(now, [], cursor).await;
                assert!(page.is_err(), "{case}, pass {pass}");
                assert_eq!(inventory(&storage).await, before, "{case}, pass {pass}");
                let kept = storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await;
                assert_eq!(kept.unwrap(), epoch, "{case}, pass {pass}");
            }
        }
    }
}

/// A claim that deletes nothing and settles at once, as a snapshot does.
async fn preserve(storage: &ScopedStorage) -> Result<()> {
    let root = RootStorage::from(storage.clone());
    let mut guard = DistributedLock::new(Arc::new(root.clone()), RETENTION_GC_LOCK_PATH)
        .acquire(RETENTION_GC_LOCK_TTL, 1)
        .await?;
    let kind = RetentionMutationKind::CatalogCheckpointPublish;
    let claim = RetentionMutationEpoch::claim(root, &mut guard, kind, "preserve").await;
    guard.release().await?;
    claim?.settle().await
}

/// Without a HEAD both phases return early, before they look at retained roots.
#[tokio::test]
async fn a_missing_head_does_not_hide_a_block_state() {
    for state in block_states() {
        let storage = memory();
        let worker = ControlMvpMaintenanceWorker::new(storage.clone(), scope()).unwrap();
        state.install(&storage).await;
        for cursor in [None, Some(PIN_GC_CURSOR)] {
            let plan = worker.plan_gc_page_at(Utc::now(), [], cursor).await;
            assert_blocked(plan, &state, true, "missing HEAD");
        }
    }
}

#[tokio::test]
async fn neither_the_horizon_nor_external_protection_passes_a_block_state() {
    let storage = memory();
    let (worker, now) = expired_job(&storage).await;
    for state in block_states() {
        state.install(&storage).await;
        let horizon = worker.retention_horizon_inputs(now).await;
        assert_blocked(horizon, &state, true, "horizon");
        let protected = worker.store.externally_protected(now, |_| true).await;
        assert_blocked(protected, &state, true, "external protection");
    }
}

#[tokio::test]
async fn no_page_of_control_gc_passes_a_denied_read() {
    let (backend, storage) = Probe::workspace();
    let (worker, now) = expired_job(&storage).await;
    for state in [
        never_enrolled().remove(1),
        enrolled_r2(root_vector("03-renewed.json")),
    ] {
        for name in ["epoch", "enrollment", "root"] {
            for cursor in [None, Some(PIN_GC_CURSOR)] {
                let case = format!("{}: {name} {cursor:?}", state.name);
                state.install(&storage).await;
                let before = inventory(&storage).await;
                backend.deny(Some(name));
                let page = worker.collect_gc_page_at(now, [], cursor).await;
                backend.deny(None);
                let error = page.err().unwrap_or_else(|| panic!("{case}: continued"));
                assert!(error.to_string().contains("denied"), "{case}: {error}");
                assert_eq!(inventory(&storage).await, before, "{case}");
            }
        }
    }
}

/// Delta files do not pin catalog sequences.
#[tokio::test]
async fn holds_do_not_change_the_horizon() {
    let (backend, storage) = Probe::workspace();
    let (worker, now) = expired_job(&storage).await;
    let (_, _, before) = worker.retention_horizon_inputs(now).await.unwrap();
    enrolled_r2(root_vector("03-renewed.json"))
        .install(&storage)
        .await;
    backend.take();
    let (_, _, after) = worker.retention_horizon_inputs(now).await.unwrap();
    // The same call read the set, so an equal horizon is not an overlooked one.
    let reads = backend.take();
    let roots = reads.iter().filter(|request| *request == "GET root");
    assert_eq!(roots.count(), 1, "{reads:?}");
    assert_eq!(after.horizon_sequence, before.horizon_sequence);
    assert!(
        !worker
            .store
            .externally_protected(now, |_| true)
            .await
            .unwrap()
    );
}

/// The cost for everyone: each page loads the hold set exactly once.
#[tokio::test]
async fn each_page_reads_the_hold_records_once() {
    let (backend, storage) = Probe::workspace();
    let (worker, now) = expired_job(&storage).await;
    for (state, expected) in [
        (never_enrolled().remove(1), 5),
        (enrolled_r2(root_vector("03-renewed.json")), 10),
    ] {
        for cursor in cursors(&worker) {
            state.install(&storage).await;
            backend.take();
            worker
                .plan_gc_page_at(now, [], cursor.as_deref())
                .await
                .unwrap();
            let hold_reads = backend
                .take()
                .iter()
                .filter(|request| {
                    ["epoch", "enrollment", "root"]
                        .iter()
                        .any(|name| request.ends_with(&format!(" {name}")))
                })
                .count();
            assert_eq!(hold_reads, expected, "{}: {cursor:?}", state.name);
        }
    }
}

#[cfg(feature = "test-utils")]
#[tokio::test]
async fn no_bounded_page_passes_a_block_state() {
    for deletable in [true, false] {
        let storage = memory();
        let store = ControlMvpStateStore::new_synthetic_bounded(storage.clone(), scope()).unwrap();
        store
            .install_synthetic_genesis("hold-set", 1, 0, [], 0, [])
            .await
            .unwrap();
        if deletable {
            let orphan = store.paths.state_object("000-orphan");
            let create = WritePrecondition::DoesNotExist;
            let bytes = Bytes::from_static(b"orphan");
            storage.put_raw(&orphan, bytes, create).await.unwrap();
        }
        let worker = ControlMvpMaintenanceWorker::new_synthetic_bounded(&store);
        let now = Utc::now() + ChronoDuration::days(40);
        for state in block_states() {
            state.install(&storage).await;
            let plan = worker.plan_gc_page_at(now, [], None).await;
            let exact = CLAIMABLE.contains(&state.row);
            assert_blocked(plan, &state, exact, "bounded page");
        }
        enrolled(root_vector("01-genesis.json"))
            .install(&storage)
            .await;
        let plan = worker.plan_gc_page_at(now, [], None).await.unwrap();
        assert_eq!(!plan.candidates().is_empty(), deletable);
    }
}
