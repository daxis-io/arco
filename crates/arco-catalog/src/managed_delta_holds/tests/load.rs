use std::collections::BTreeSet;

use super::super::load::{LoadedHoldSet, load_hold_set};
use super::super::time::ClockReading;
use super::super::{ENROLLMENT_PATH, HOLD_SET_PATH};
use super::workspace::{
    Probe, State, block_states, enrolled, enrolled_r2, never_enrolled, plain, plain_of_size, put,
    witnessed,
};
use super::*;
use crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;
use crate::workspace_io_budget::{EPOCH_BYTES, WorkspaceIoBudget};

async fn load(storage: &ScopedStorage) -> Result<Option<LoadedHoldSet>> {
    load_hold_set(storage, &mut WorkspaceIoBudget::new()).await
}

#[tokio::test]
async fn a_workspace_that_never_enrolled_has_no_set() {
    for state in never_enrolled() {
        let storage = storage();
        state.install(&storage).await;
        assert!(load(&storage).await.unwrap().is_none(), "{}", state.name);
    }
}

#[tokio::test]
async fn every_block_state_is_refused_for_its_own_reason() {
    let states = block_states();
    let rows = states
        .iter()
        .map(|state| state.row)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        rows,
        BTreeSet::from([2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14])
    );
    for state in states {
        let storage = storage();
        state.install(&storage).await;
        let error = match load(&storage).await {
            Ok(_) => panic!("{}: accepted", state.name),
            Err(error) => error.to_string(),
        };
        assert!(error.contains(state.refusal), "{}: {error}", state.name);
    }
}

/// A collector loads the set under its own claim, so another operation may be in flight.
#[tokio::test]
async fn an_enrolled_workspace_returns_the_set_that_its_epoch_names() {
    for name in ["01-genesis.json", "02-two-owners.json", "03-renewed.json"] {
        for in_flight in [false, true] {
            let storage = storage();
            let mut state = enrolled(vector(name));
            if in_flight {
                let mut epoch: Value = serde_json::from_slice(&state.epoch.unwrap()).unwrap();
                epoch["state"] = json!("IN_FLIGHT");
                epoch["completed_at"] = Value::Null;
                state.epoch = Some(canonical(&epoch).unwrap());
            }
            state.install(&storage).await;
            let loaded = load(&storage).await.unwrap().expect("enrolled");
            let expected = stored(name);
            assert_eq!(loaded.witness.generation, expected.generation);
            assert_eq!(loaded.witness.publication_id, expected.publication_id);
            assert_eq!(loaded.witness.root_sha256, sha256_hex(&vector(name)));
            assert_eq!(canonical(&loaded.set).unwrap(), vector(name));
            for (path, version, size) in &loaded.records {
                let meta = storage.head_raw(path).await.unwrap().unwrap();
                assert_eq!((version, size), (&meta.version, &meta.size), "{path}");
            }
            assert_eq!(
                loaded.records.each_ref().map(|(path, _, _)| path.as_str()),
                [ENROLLMENT_PATH, HOLD_SET_PATH]
            );
        }
    }
}

#[tokio::test]
async fn each_outcome_has_its_exact_requests() {
    let (backend, storage) = Probe::workspace();
    load(&storage).await.unwrap();
    assert_eq!(
        backend.take(),
        ["HEAD epoch", "HEAD enrollment", "HEAD root"]
    );

    put(&storage, RETENTION_MUTATION_EPOCH_PATH, plain(7, false)).await;
    backend.take();
    let mut budget = WorkspaceIoBudget::new();
    load_hold_set(&storage, &mut budget).await.unwrap();
    assert_eq!(
        backend.take(),
        [
            "HEAD epoch",
            "GET epoch",
            "HEAD epoch",
            "HEAD enrollment",
            "HEAD root"
        ]
    );
    assert_eq!(budget.test_accounting().1, 5);

    enrolled_r2(vector("03-renewed.json"))
        .install(&storage)
        .await;
    backend.take();
    let mut budget = WorkspaceIoBudget::new();
    load_hold_set(&storage, &mut budget).await.unwrap().unwrap();
    assert_eq!(
        backend.take(),
        [
            "HEAD epoch",
            "GET epoch",
            "HEAD epoch",
            "HEAD enrollment",
            "GET enrollment",
            "HEAD enrollment",
            "HEAD root",
            "GET root",
            "HEAD root",
            "HEAD epoch",
        ]
    );
    assert_eq!(budget.test_accounting().1, 10);
}

/// A disturbed read needs four attempts. The last look at the epoch has no retry.
#[tokio::test]
async fn unstable_records_are_read_again_within_the_budget() {
    let (backend, storage) = Probe::workspace();
    let bytes = vector("03-renewed.json");
    let state = enrolled_r2(bytes.clone());
    state.install(&storage).await;
    backend.disturb_hold_reads();
    let mut budget = WorkspaceIoBudget::new();
    load_hold_set(&storage, &mut budget).await.unwrap().unwrap();
    let (charged, operations, head_bytes, _) = budget.test_accounting();
    assert_eq!(operations, 3 * 4 * 3 + 1);
    let sizes = [&state.epoch, &state.enrollment, &state.root]
        .map(|record| record.as_ref().unwrap().len() + 1);
    let reads = 4 * sizes.iter().sum::<usize>();
    assert_eq!(charged, head_bytes + reads + 2 * bytes.len());
}

/// A publication that settles between the reads is a lost race, not damage.
#[tokio::test]
async fn a_change_during_the_read_is_a_lost_race() {
    let next = vector("04-released.json");
    let later = |number| (RETENTION_MUTATION_EPOCH_PATH, witnessed(number, &next));
    let root = || (HOLD_SET_PATH, next.clone());
    for (request, objects) in [
        ("HEAD enrollment", vec![root(), later(12)]),
        ("HEAD root", vec![root(), later(12)]),
        ("GET root", vec![root(), later(12)]),
        ("HEAD root", vec![later(12)]),
    ] {
        let (backend, storage) = Probe::workspace();
        enrolled_r2(vector("03-renewed.json"))
            .install(&storage)
            .await;
        backend.arrive(request, objects);
        let error = load(&storage).await.err().expect("changed");
        assert!(
            matches!(error, CatalogError::CasFailed { .. }),
            "{request}: {error}"
        );
    }
}

/// A denied read proves nothing about the record. It is never absence, which would let a
/// workspace with a missing witness pass as never enrolled.
#[tokio::test]
async fn a_denied_read_of_any_record_is_not_absence() {
    for state in [
        never_enrolled().remove(0),
        never_enrolled().remove(1),
        enrolled_r2(vector("03-renewed.json")),
    ] {
        let (backend, storage) = Probe::workspace();
        state.install(&storage).await;
        for name in ["epoch", "enrollment", "root"] {
            backend.deny(Some(name));
            let error = load(&storage).await.err();
            let error = error.unwrap_or_else(|| panic!("{}: {name} passed", state.name));
            let error = error.to_string();
            assert!(error.contains("denied"), "{}: {name}: {error}", state.name);
            backend.deny(None);
            load(&storage).await.unwrap();
        }
    }
}

/// The root alone changes only after an arm, which also changes the epoch.
#[tokio::test]
async fn a_root_that_changes_without_its_epoch_is_refused() {
    let (backend, storage) = Probe::workspace();
    enrolled_r2(vector("03-renewed.json"))
        .install(&storage)
        .await;
    backend.arrive(
        "GET root",
        vec![(HOLD_SET_PATH, vector("04-released.json"))],
    );
    let error = load(&storage).await.err().expect("changed").to_string();
    assert!(error.contains("differs from the epoch witness"), "{error}");
}

#[tokio::test]
async fn only_a_workspace_has_a_hold_set() {
    let backend = Arc::new(MemoryBackend::new());
    let scope = arco_core::ControlPlaneScope::new("tenant", "metastore", "workspace").unwrap();
    let storage = ScopedStorage::new_metastore_scoped(backend, &scope).unwrap();
    let mut budget = WorkspaceIoBudget::new();
    assert!(
        load_hold_set(&storage, &mut budget)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(budget.test_accounting().1, 0);
}

const fn clock(now_ms: u64) -> ClockReading {
    ClockReading {
        now_ms,
        reported_error_ms: 0,
    }
}

/// Two holds use one version. The Flow hold of the vector ends first.
#[tokio::test]
async fn live_holds_protect_each_file_once_and_expired_holds_protect_none() {
    let storage = storage();
    let mut draft = Draft::new(&stored("02-two-owners.json"), 60_000, 50, 51);
    draft.acquire(&hold_id(9), named_owner(), "other", 3_600_000, &small(9));
    let set = draft.finish().unwrap();
    let bytes = set.encode(&enrollment(), &storage).unwrap();
    enrolled(bytes).install(&storage).await;
    let loaded = load(&storage).await.unwrap().unwrap();

    let keys = [ENROLLMENT_PATH.to_owned(), HOLD_SET_PATH.to_owned()];
    let files = |entry: &DescriptorEntry| {
        let reference = entry.descriptor.reference(&storage, entry.sha256.clone());
        entry.descriptor.source_paths(&reference.unwrap()).unwrap()
    };
    let all = set
        .descriptors
        .iter()
        .flat_map(files)
        .chain(keys.clone())
        .collect::<BTreeSet<_>>();
    assert_eq!(all.len(), 3 + 2 + 2, "the shared version counts once");
    let paths = |clock| loaded.protected_paths(clock, &storage).unwrap();

    let paths_at = |clock| paths(Some(clock));
    let named = |id: &str| {
        let hold = set.holds.iter().find(|hold| hold.hold_id == id);
        hold.unwrap().deadline_ms
    };
    let last = set.holds.iter().map(|hold| hold.deadline_ms).max().unwrap();
    assert_eq!(paths_at(clock(START + 60_000)), all);
    assert_eq!(
        paths_at(clock(named(FLOW) + 2000)),
        all,
        "the named hold remains"
    );
    let only_named = files(&small(9)).into_iter().chain(keys.clone()).collect();
    let (own, other) = (named(NAMED), named(&hold_id(9)));
    assert!(own < other);
    assert_eq!(
        paths_at(clock(own + 1999)),
        all,
        "the clock may be 2 s ahead"
    );
    assert_eq!(paths_at(clock(own + 2000)), only_named);
    assert_eq!(paths_at(clock(last + 2000)), BTreeSet::from(keys));

    // Without a usable clock every stored row protects its files.
    assert_eq!(paths(None), all);
    assert_eq!(paths_at(clock(START)), all, "the clock went back");
    let uncertain = ClockReading {
        now_ms: last + 1_000_000,
        reported_error_ms: 2001,
    };
    assert_eq!(paths_at(uncertain), all);
}

/// A state is only useful if it differs from the valid one in the named way.
#[test]
fn every_state_is_named_once() {
    let states = block_states();
    let names = states
        .iter()
        .map(|state| &state.name)
        .collect::<BTreeSet<_>>();
    assert_eq!(names.len(), states.len());
    let refusals = |state: &State| !state.refusal.is_empty();
    assert!(states.iter().all(refusals));
}

/// Claims, recovery, collectors and repair have their own tests with the same two sizes.
#[tokio::test]
async fn an_epoch_over_the_limit_is_not_read() {
    for (size, accepted) in [(EPOCH_BYTES, true), (EPOCH_BYTES + 1, false)] {
        let storage = storage();
        let epoch = plain_of_size(7, false, size);
        put(&storage, RETENTION_MUTATION_EPOCH_PATH, epoch).await;
        assert_eq!(load(&storage).await.is_ok(), accepted, "{size}");
    }
}
