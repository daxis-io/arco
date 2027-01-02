//! The hold set in the mark seed, in its fences and at its largest shape.
#![allow(clippy::unwrap_used, clippy::panic, reason = "test assertions")]

use super::super::super::{ArcoStateTxn as _, TxnOptions};
use super::*;
use crate::managed_delta_holds::tests::workspace::{
    Probe, block_states, enrolled, enrolled_r2, legacy_pin, never_enrolled, put, root_vector,
    store_widest_version, widest_root, widest_scope, widest_state,
};
use crate::managed_delta_holds::{ENROLLMENT_PATH, HOLD_SET_PATH};
use crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;
use crate::state_store::{ControlMvpStateStore, StateScope};
use arco_core::{MemoryBackend, ScopedStorage};
use std::sync::Arc;

const BYTES: usize = 64 * 1024 * 1024;
const OPERATIONS: usize = 4096;

async fn marked(storage: &ScopedStorage) -> ControlMvpMaintenanceWorker {
    let scope = StateScope::new(storage.tenant_id(), storage.workspace_id(), "catalog");
    let store = ControlMvpStateStore::new_synthetic_bounded(storage.clone(), scope).unwrap();
    store
        .install_synthetic_genesis("hold-mark", 1, 0, [], 0, [])
        .await
        .unwrap();
    ControlMvpMaintenanceWorker::new_synthetic_bounded(&store)
}

fn memory() -> ScopedStorage {
    ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap()
}

async fn produce(worker: &ControlMvpMaintenanceWorker, seed: &str) {
    let mut cursor = None;
    loop {
        let page = worker.advance_gc_mark(seed, cursor.as_ref()).await.unwrap();
        cursor = page.continuation;
        if cursor.is_none() {
            return;
        }
    }
}

async fn stored_seed(worker: &ControlMvpMaintenanceWorker, seed: &str) -> serde_json::Value {
    let path = seed_path(worker, seed).unwrap();
    serde_json::from_slice(&worker.lifecycle.get_raw(&path).await.unwrap()).unwrap()
}

#[track_caller]
fn assert_stale<T>(result: Result<T>, step: &str) {
    match result {
        Ok(_) => panic!("{step} accepted a stale seed"),
        Err(error) => assert!(
            matches!(error, CatalogError::CasFailed { .. }),
            "{step}: {error}"
        ),
    }
}

#[tokio::test]
async fn the_seed_names_the_hold_set_or_null() {
    let storage = memory();
    let worker = marked(&storage).await;
    never_enrolled().remove(1).install(&storage).await;
    let seed = worker.begin_gc_mark_at(Utc::now()).await.unwrap();
    let value = stored_seed(&worker, &seed).await;
    assert_eq!(value["version"], 2);
    let snapshot = value["snapshot"].as_object().unwrap();
    assert!(snapshot["hold_set"].is_null() && snapshot.contains_key("hold_set"));

    for name in ["01-genesis.json", "03-renewed.json"] {
        let root = root_vector(name);
        enrolled(root.clone()).install(&storage).await;
        let seed = worker.begin_gc_mark_at(Utc::now()).await.unwrap();
        let value = stored_seed(&worker, &seed).await;
        let witness = &value["snapshot"]["hold_set"];
        assert_eq!(witness["root_sha256"], sha256_hex(&root));
        let records = value["snapshot"]["root_records"].as_array().unwrap();
        let paths = records.iter().map(|record| record[0].as_str().unwrap());
        assert_eq!(paths.collect::<Vec<_>>(), [ENROLLMENT_PATH, HOLD_SET_PATH]);
    }
}

/// A seed of the released version carries no witness, so it proves nothing about holds.
#[tokio::test]
async fn a_version_1_seed_is_refused() {
    let storage = memory();
    let worker = marked(&storage).await;
    let digest = worker.begin_gc_mark_at(Utc::now()).await.unwrap();
    let bytes = storage.get_raw(&seed_path(&worker, &digest).unwrap()).await;
    let mut seed: Seed = decode_json(&bytes.unwrap(), "test seed").unwrap();
    seed.version = 1;
    let bytes = encode_json_limited(&seed, RECORD_BYTES, "old seed").unwrap();
    let old = sha256_hex(&bytes);
    let create = WritePrecondition::DoesNotExist;
    let path = seed_path(&worker, &old).unwrap();
    storage.put_raw(&path, bytes, create).await.unwrap();
    assert!(worker.advance_gc_mark(&old, None).await.is_err());
}

#[tokio::test]
async fn no_mark_step_passes_a_block_state() {
    let storage = memory();
    let worker = marked(&storage).await;
    let now = Utc::now();
    let seed = worker.begin_gc_mark_at(now).await.unwrap();
    produce(&worker, &seed).await;
    for state in block_states() {
        state.install(&storage).await;
        let Err(error) = worker.begin_gc_mark_at(now).await else {
            panic!("{}: began a mark", state.name);
        };
        if [2, 11, 12].contains(&state.row) {
            let error = error.to_string();
            assert!(error.contains(state.refusal), "{}: {error}", state.name);
        }
        assert!(worker.advance_gc_mark(&seed, None).await.is_err());
        let plan = worker.begin_marked_gc_plan(&seed, [], None).await;
        assert!(plan.is_err(), "{}: planned", state.name);
    }
}

/// Only the root changes. The epoch keeps its bytes and its version, so nothing but the
/// recorded version of the root can show the change.
#[tokio::test]
async fn a_root_that_changes_after_the_dry_run_stops_the_session() {
    let first = root_vector("01-genesis.json");
    for (next, same_bytes) in [
        (first.clone(), true),
        (root_vector("03-renewed.json"), false),
    ] {
        let storage = memory();
        let worker = marked(&storage).await;
        enrolled(first.clone()).install(&storage).await;
        let (seed, mut planning) = planned(&worker).await;
        let epoch = epoch_version(&storage).await;
        put(&storage, HOLD_SET_PATH, next).await;

        let advance = worker.advance_gc_mark(&seed, None).await;
        let plan = worker.begin_marked_gc_plan(&seed, [], None).await;
        if same_bytes {
            assert_stale(advance, "advance");
            assert_stale(plan.map(|_| ()), "plan");
        } else {
            // The loader refuses the pair before the seeds are compared.
            assert!(advance.is_err() && plan.is_err());
        }
        let sweep = worker.advance_marked_gc_plan(&mut planning).await;
        assert_stale(sweep.map(|_| ()), "sweep");
        assert_eq!(epoch_version(&storage).await, epoch);
    }
}

/// The seed saw no enrollment and no root. A session compares only what its seed recorded, so
/// it must also look again at what was absent.
#[tokio::test]
async fn a_hold_record_that_appears_after_the_dry_run_stops_the_session() {
    for first in [never_enrolled().remove(0), never_enrolled().remove(1)] {
        for (path, bytes) in [
            (ENROLLMENT_PATH, root_vector("enrollment-r2.json")),
            (HOLD_SET_PATH, root_vector("03-renewed.json")),
        ] {
            let case = format!("{}: {path}", first.name);
            let (_, storage) = Probe::workspace();
            let worker = marked(&storage).await;
            first.install(&storage).await;
            let (_, mut planning) = planned(&worker).await;
            let epoch = epoch_version(&storage).await;
            put(&storage, path, bytes).await;
            let sweep = worker.advance_marked_gc_plan(&mut planning).await;
            assert_stale(sweep.map(|_| ()), &case);
            assert_eq!(epoch_version(&storage).await, epoch, "{case}");

            // The same session continues once the record is gone again.
            storage.delete(path).await.unwrap();
            worker.advance_marked_gc_plan(&mut planning).await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_denied_hold_record_stops_the_session() {
    for first in [
        never_enrolled().remove(1),
        enrolled_r2(root_vector("03-renewed.json")),
    ] {
        for name in ["epoch", "enrollment", "root"] {
            let (backend, storage) = Probe::workspace();
            let worker = marked(&storage).await;
            first.install(&storage).await;
            let (_, mut planning) = planned(&worker).await;
            backend.deny(Some(name));
            let sweep = worker.advance_marked_gc_plan(&mut planning).await;
            let error = sweep
                .err()
                .unwrap_or_else(|| panic!("{}: {name}", first.name));
            assert!(error.to_string().contains("denied"), "{name}: {error}");
        }
    }
}

/// A complete mark and an open plan for its first inventory page.
async fn planned(worker: &ControlMvpMaintenanceWorker) -> (String, GcMarkedPlan) {
    let seed = worker.begin_gc_mark_at(Utc::now()).await.unwrap();
    produce(worker, &seed).await;
    let planning = worker.begin_marked_gc_plan(&seed, [], None).await.unwrap();
    (seed, planning)
}

async fn epoch_version(storage: &ScopedStorage) -> Option<String> {
    let meta = storage.head_raw(RETENTION_MUTATION_EPOCH_PATH).await;
    meta.unwrap().map(|meta| meta.version)
}

/// Section 6 of the format. Every hold-set read needs all four attempts.
#[tokio::test]
async fn the_largest_hold_set_passes_every_mark_step() {
    let backend = Arc::new(Probe::default());
    let storage = widest_scope(backend.clone());
    let worker = marked(&storage).await;
    for ordinal in 1..16_u32 {
        let store = &worker.store;
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        let operation = format!("op-{ordinal}");
        txn.set_logical_operation(&operation, "catalog", &"11".repeat(32))
            .unwrap();
        txn.put(operation.as_bytes(), Bytes::from_static(b"value"))
            .await
            .unwrap();
        store.commit_bounded(txn).await.unwrap();
    }
    widest_state(widest_root()).install(&storage).await;
    for table in 1..=16 {
        let version = store_widest_version(&storage, 9000 + table).await;
        legacy_pin(&storage, &version).await;
    }
    backend.disturb_hold_reads();

    let (seed, bytes, operations) = worker
        .begin_gc_mark_at_with_admission(Utc::now())
        .await
        .unwrap();
    let value = stored_seed(&worker, &seed).await;
    let snapshot = &value["snapshot"];
    assert_eq!(snapshot["manifests"].as_array().unwrap().len(), 16);
    let held = 512 + 2;
    let pinned = 16 * 49;
    let paths = snapshot["required_paths"].as_array().unwrap().len();
    assert!(paths >= held + pinned, "{paths}");

    // Every page captures the same state twice, so one page shows the cost of each.
    let advance = worker.advance_gc_mark(&seed, None).await.unwrap();
    let advance = (advance.admitted_bytes, advance.charged_operations);
    let planning = worker.begin_marked_gc_plan(&seed, [], None).await.unwrap();
    let invoices = [
        ("begin_gc_mark_at_with_admission", (bytes, operations)),
        ("advance_gc_mark", advance),
        ("begin_marked_gc_plan", planning.last_admission()),
    ];
    println!("{invoices:?}");
    for (step, (bytes, operations)) in invoices {
        assert!(bytes <= BYTES && operations <= OPERATIONS, "{step}");
    }
}
