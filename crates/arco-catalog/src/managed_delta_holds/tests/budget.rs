//! Section 6 of the format: one hold batch and its recovery fit in one budget.

use super::super::load::load_hold_set;
use super::super::{HOLD_SET_PATH, MAX_HOLD_SET_BYTES};
use super::limits::{wide_scope, widest_set};
use super::workspace::{Probe, put, widest_state};
use super::*;
use crate::retention_coordination::{RETENTION_MUTATION_EPOCH_PATH, RetentionMutationEpoch};
use crate::workspace_io_budget::{METADATA_BYTES, OPERATIONS, WorkspaceIoBudget};

const MIB: usize = 1024 * 1024;
/// Largest settled and armed epoch, as `retention_coordination` measures them.
const SETTLED_EPOCH: usize = 659;
const ARMED_EPOCH: usize = 5460;

/// Reads the epoch as the claim, arm, send and settlement do.
async fn read_epoch(storage: &ScopedStorage, budget: &mut WorkspaceIoBudget) {
    let pin = "pin_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    RetentionMutationEpoch::last_reader_hold_reclamation(storage, pin, budget)
        .await
        .unwrap();
}

async fn read_root(storage: &ScopedStorage, budget: &mut WorkspaceIoBudget) {
    budget
        .read_exact_stable_record(storage, HOLD_SET_PATH, MAX_HOLD_SET_BYTES)
        .await
        .unwrap();
}

/// A store with a root of exactly 1 MiB. Only its size matters here.
async fn full_root() -> ScopedStorage {
    let storage = storage();
    put(&storage, HOLD_SET_PATH, vec![b' '; MAX_HOLD_SET_BYTES]).await;
    put(
        &storage,
        RETENTION_MUTATION_EPOCH_PATH,
        vector("epoch-v4-armed-hold-32-members.json"),
    )
    .await;
    storage
}

#[tokio::test]
async fn an_epoch_read_is_charged_at_its_limit() {
    let storage = full_root().await;
    let mut budget = WorkspaceIoBudget::new();
    read_epoch(&storage, &mut budget).await;
    let (bytes, operations, heads, _) = budget.test_accounting();
    assert_eq!((bytes - heads, operations), (262_145, 3));
}

#[tokio::test]
async fn the_hold_reserve_covers_finalization_and_recovery() {
    let storage = full_root().await;
    let mut budget = WorkspaceIoBudget::new();
    let mut reserve = budget.reserve_hold_finalization().unwrap();
    assert_eq!(budget.test_accounting(), (6_815_744, 64, 0, 0));

    let mut lock = WorkspaceIoBudget::new();
    let mut guard = lock
        .acquire_retention_lock(storage.clone(), "hold-batch")
        .await
        .unwrap();
    // Candidate readback, one more read, barrier readback, one retry and the barrier write.
    for _ in 0..4 {
        read_root(&storage, &mut reserve).await;
    }
    reserve.reserve_bytes(MAX_HOLD_SET_BYTES).unwrap();
    reserve.charge_operations(1).unwrap();
    // Before sending, before settling, readback and one retry.
    for _ in 0..4 {
        read_epoch(&storage, &mut reserve).await;
    }
    for _ in 0..4 {
        reserve.extend_retention_lock(&mut guard).await.unwrap();
    }
    reserve.reserve_bytes(SETTLED_EPOCH).unwrap();
    reserve.charge_operations(1).unwrap();
    let (bytes, operations, _, _) = reserve.test_accounting();
    assert!((6_500_000..=6_815_744).contains(&bytes), "{bytes}");
    assert!(operations <= 64, "{operations}");
    // The reserve is a limit of its own and never borrows from the batch.
    assert!(reserve.reserve_bytes(MIB).is_err());
    assert!(reserve.charge_operations(64).is_err());
}

/// The largest root with every read retried three times, 8 MiB of source files and the
/// reserve for recovery.
#[tokio::test]
async fn the_worst_batch_fits_in_one_budget() {
    let backend = Arc::new(Probe::default());
    let storage = wide_scope(backend.clone());
    widest_state(canonical(&widest_set(16)).unwrap())
        .install(&storage)
        .await;
    let mut budget = WorkspaceIoBudget::new();
    let _reserve = budget.reserve_hold_finalization().unwrap();

    let mut guard = budget
        .acquire_retention_lock(storage.clone(), "hold-batch")
        .await
        .unwrap();
    backend.disturb_hold_reads();
    read_epoch(&storage, &mut budget).await; // claim
    assert!(
        load_hold_set(&storage, &mut budget)
            .await
            .unwrap()
            .is_some()
    );
    read_epoch(&storage, &mut budget).await; // before arming
    budget.extend_retention_lock(&mut guard).await.unwrap();
    // Candidate and barrier buffers, both epoch writes and a readback of each.
    budget.reserve_bytes(2 * MAX_HOLD_SET_BYTES).unwrap();
    budget.reserve_bytes(SETTLED_EPOCH + ARMED_EPOCH).unwrap();
    budget.charge_operations(2).unwrap();
    read_epoch(&storage, &mut budget).await;
    // 1,024 source objects with one probe byte each, by HEAD and GET.
    budget.reserve_bytes(8 * MIB + 1024).unwrap();
    budget.charge_operations(2 * 1024).unwrap();

    let (bytes, operations, _, _) = budget.test_accounting();
    assert!(bytes <= METADATA_BYTES, "{bytes}");
    assert!(operations <= OPERATIONS, "{operations}");
    // Each object of the source also returns its metadata.
    assert!(METADATA_BYTES - bytes > 1024 * 1024, "{bytes}");
}
