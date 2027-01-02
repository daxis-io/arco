//! The retained-root iterator and the protection set of catalog repair.

use std::collections::BTreeSet;

use arco_core::{ControlPlaneScope, RootStorage};
use chrono::{DateTime, TimeDelta, Utc};

use super::super::time::ClockReading;
use super::super::{ENROLLMENT_PATH, HOLD_SET_PATH};
use super::workspace::{
    Probe, State, block_states, enrolled, enrolled_r2, legacy_pin, never_enrolled, plain, put,
    set_with, source_paths, store_version,
};
use super::*;
use crate::Tier1Writer;
use crate::gc::collector::{load_protection_set, load_protection_set_at};
use crate::gc::reachability::{RetainedAuthorityRoot, RetainedAuthorityRoots, RetainedRootKind};
use crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;
use crate::workspace_io_budget::WorkspaceIoBudget;

/// Every root, with the record versions that a bounded traversal saw.
async fn roots(
    storage: &ScopedStorage,
    now: DateTime<Utc>,
    clock: Option<ClockReading>,
    bounded: bool,
) -> Result<(Vec<RetainedAuthorityRoot>, Vec<(String, String, u64)>)> {
    let root = RootStorage::from(storage.clone());
    let mut roots = RetainedAuthorityRoots::new(&root, now).with_clock(clock);
    let mut budget = WorkspaceIoBudget::new();
    let mut found = Vec::new();
    loop {
        let next = if bounded {
            roots.next_bounded(&mut budget).await?
        } else {
            roots.next().await?
        };
        let Some(next) = next else {
            return Ok((found, roots.take_record_versions()));
        };
        found.push(next);
    }
}

fn keys() -> BTreeSet<String> {
    BTreeSet::from([ENROLLMENT_PATH.to_owned(), HOLD_SET_PATH.to_owned()])
}

#[tokio::test]
async fn holds_and_pins_protect_their_files_together() {
    let storage = storage();
    Tier1Writer::new(storage.clone())
        .initialize()
        .await
        .unwrap();
    let shared = store_version(&storage, 1, 2).await;
    let (held, pinned) = (
        store_version(&storage, 2, 1).await,
        store_version(&storage, 3, 1).await,
    );
    enrolled(set_with(&storage, &[&shared, &shared, &held]))
        .install(&storage)
        .await;
    legacy_pin(&storage, &shared).await;
    legacy_pin(&storage, &pinned).await;

    let of_holds = source_paths(&storage, &shared)
        .into_iter()
        .chain(source_paths(&storage, &held))
        .chain(keys())
        .collect::<BTreeSet<_>>();
    for bounded in [false, true] {
        let (found, _) = roots(&storage, Utc::now(), None, bounded).await.unwrap();
        let kinds = found.iter().map(|root| root.kind).collect::<Vec<_>>();
        assert_eq!(
            kinds,
            [
                RetainedRootKind::ManagedDeltaHoldSet,
                RetainedRootKind::ManagedDeltaSnapshot,
                RetainedRootKind::ManagedDeltaSnapshot,
            ]
        );
        assert_eq!(found[0].required_paths, of_holds);
        assert!(found[0].authorities.is_empty() && found[0].protected_prefixes.is_empty());
        let pins = found[1].required_paths.union(&found[2].required_paths);
        let pins = pins.cloned().collect::<BTreeSet<_>>();
        for entry in [&shared, &pinned] {
            assert!(pins.is_superset(&source_paths(&storage, entry)));
        }
    }
    let protection = load_protection_set(&storage, Utc::now()).await.unwrap();
    for entry in [&shared, &held, &pinned] {
        for path in source_paths(&storage, entry) {
            assert!(protection.protects_object(&path), "{path}");
        }
    }
    assert!(keys().iter().all(|path| protection.protects_object(path)));

    // The pins expire. The holds remain, since no clock proves that they ended.
    let later = Utc::now() + TimeDelta::days(3650);
    let (found, _) = roots(&storage, later, None, false).await.unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].required_paths, of_holds);
    let protection = load_protection_set(&storage, later).await.unwrap();
    assert!(of_holds.iter().all(|path| protection.protects_object(path)));
    let unheld = source_paths(&storage, &pinned);
    assert!(unheld.iter().all(|path| !protection.protects_object(path)));
}

#[tokio::test]
async fn expired_holds_protect_nothing_with_a_usable_clock() {
    let storage = storage();
    Tier1Writer::new(storage.clone())
        .initialize()
        .await
        .unwrap();
    enrolled(vector("03-renewed.json")).install(&storage).await;
    let set = stored("03-renewed.json");
    let files = source_paths(&storage, &set.descriptors[0]);
    let last = set.holds.iter().map(|hold| hold.deadline_ms).max().unwrap();
    for (now_ms, live) in [(last + 1999, true), (last + 2000, false)] {
        let clock = Some(ClockReading {
            now_ms,
            reported_error_ms: 0,
        });
        let (found, _) = roots(&storage, Utc::now(), clock, false).await.unwrap();
        let expected = if live {
            files.union(&keys()).cloned().collect()
        } else {
            keys()
        };
        assert_eq!(found[0].required_paths, expected);
        let protection = load_protection_set_at(&storage, Utc::now(), clock)
            .await
            .unwrap();
        for path in &files {
            assert_eq!(protection.protects_object(path), live);
        }
    }
}

/// The marking fence compares these versions, so an empty set must report them too.
#[tokio::test]
async fn a_bounded_traversal_reports_both_records() {
    for name in ["01-genesis.json", "03-renewed.json"] {
        let storage = storage();
        enrolled(vector(name)).install(&storage).await;
        let (found, versions) = roots(&storage, Utc::now(), None, true).await.unwrap();
        assert_eq!(found.len(), 1);
        let mut expected = Vec::new();
        for path in [ENROLLMENT_PATH, HOLD_SET_PATH] {
            let meta = storage.head_raw(path).await.unwrap().unwrap();
            expected.push((path.to_owned(), meta.version, meta.size));
        }
        assert_eq!(versions, expected, "{name}");
    }
}

#[tokio::test]
async fn no_block_state_yields_a_root_or_a_protection_set() {
    for state in block_states() {
        let storage = storage();
        Tier1Writer::new(storage.clone())
            .initialize()
            .await
            .unwrap();
        state.install(&storage).await;
        for bounded in [false, true] {
            assert_refused(
                roots(&storage, Utc::now(), None, bounded).await,
                state.refusal,
            );
        }
        assert_refused(
            load_protection_set(&storage, Utc::now()).await,
            state.refusal,
        );
    }
}

#[tokio::test]
async fn a_traversal_loads_the_set_once() {
    let hold_reads = |requests: Vec<String>| {
        let named = |request: &String| {
            ["epoch", "enrollment", "root"]
                .iter()
                .any(|name| request.ends_with(name))
        };
        let other = requests.iter().filter(|request| !named(request)).count();
        (requests.len() - other, other)
    };
    let (backend, storage) = Probe::workspace();
    let cases: [(State, usize); 3] = [
        (never_enrolled().remove(0), 3),
        (never_enrolled().remove(1), 5),
        (enrolled_r2(vector("03-renewed.json")), 10),
    ];
    for (state, expected) in cases {
        for bounded in [false, true] {
            state.install(&storage).await;
            backend.take();
            roots(&storage, Utc::now(), None, bounded).await.unwrap();
            assert_eq!(hold_reads(backend.take()), (expected, 1), "{}", state.name);
        }
    }
}

#[tokio::test]
async fn a_root_without_a_workspace_reads_no_hold_records() {
    let backend = Arc::new(Probe::default());
    let scope = ControlPlaneScope::new("tenant", "metastore", "workspace").unwrap();
    let storage = ScopedStorage::new_metastore_scoped(backend.clone(), &scope).unwrap();
    put(&storage, RETENTION_MUTATION_EPOCH_PATH, plain(7, false)).await;
    backend.take();
    let (found, _) = roots(&storage, Utc::now(), None, true).await.unwrap();
    assert!(found.is_empty());
    let requests = backend.take();
    assert!(requests.iter().all(|request| request.starts_with("LIST")));
}
