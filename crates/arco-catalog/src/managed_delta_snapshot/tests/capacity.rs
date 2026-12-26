//! Capacity ceilings of the reader-hold metadata budget on the memory store.
//!
//! The operation each test is about runs through the production entry points.
//! [`admit_at`] and [`release_at`] only seed first-wave state that must be
//! expired or live at a chosen time: they run the production record writers with
//! fixed instants, [`long_ago`] or [`far_ahead`], so no pause can expire it.
//!
//! With the `test-utils` feature, which hosted CI enables, `FixedInputs` freezes
//! the clock that production admission, production release and the 30-second
//! workspace lock lease read, so a slow run cannot expire a hold or a lease. The
//! release test needs that clock and is compiled only with the feature. Without it
//! the other tests here depend on the lease like the rest of the module, for example
//! `persisted_hold_limits_include_partial_publications_and_reserve_release`.
//!
//! A reopened handle is a fresh `ScopedStorage` over the same process-local
//! store, not a restart.

use super::*;
#[cfg(feature = "test-utils")]
use arco_core::test_inputs::FixedInputs;

const PINS: &str = "retention/pins/";
const TICK: TimeDelta = TimeDelta::nanoseconds(1);

/// 2020-01-01T00:00:00Z.
fn long_ago() -> DateTime<Utc> {
    DateTime::from_timestamp(1_577_836_800, 0).unwrap()
}

/// 2100-01-01T00:00:00Z.
fn far_ahead() -> DateTime<Utc> {
    DateTime::from_timestamp(4_102_444_800, 0).unwrap()
}

/// Physical pin records next to the total that admission charges for them.
#[derive(Debug, PartialEq, Eq)]
struct PinInventory {
    objects: usize,
    selectors: usize,
    charged: usize,
}

/// Two objects and one selector per hold, plus one release revision per release.
fn expected_inventory(holds: usize, released: usize) -> PinInventory {
    PinInventory {
        objects: 2 * holds + released,
        selectors: holds,
        charged: 3 * holds + released,
    }
}

async fn pin_inventory(storage: &ScopedStorage) -> PinInventory {
    let paths = stored_paths(storage, PINS).await;
    let selectors = paths
        .iter()
        .filter(|path| path.ends_with("/latest.json"))
        .count();
    PinInventory {
        objects: paths.len(),
        selectors,
        // Admission reserves one possible release revision per selector.
        charged: paths.len() + selectors,
    }
}

fn reference(storage: &ScopedStorage, descriptor: &Descriptor) -> ManagedDeltaSnapshotRef {
    descriptor
        .reference(storage, digest(&to_canonical_bytes(descriptor).unwrap()))
        .unwrap()
}

fn reopen(storage: &ScopedStorage) -> ScopedStorage {
    ScopedStorage::new(storage.backend().clone(), "tenant", "workspace").unwrap()
}

fn plan(index: u128) -> String {
    Ulid::from(index).to_string()
}

/// Seeds one hold with a chosen creation time.
async fn admit_at(
    storage: &ScopedStorage,
    descriptor: &Descriptor,
    plan: &str,
    created_at: DateTime<Utc>,
) -> ReaderHold {
    let bytes = to_canonical_bytes(descriptor).unwrap();
    let id = digest(&bytes);
    let pin = format!("pin_{}", Ulid::new());
    let until = created_at + HOLD_TTL;
    let mut budget = WorkspaceIoBudget::new();
    let (mut guard, mut epoch) = coordinate(storage, &pin, None, &mut budget).await.unwrap();
    admit_hold_metadata(storage, &mut budget).await.unwrap();
    descriptor
        .verify_source(storage, &reference(storage, descriptor), &mut budget)
        .await
        .unwrap();
    let revision =
        RetentionPinRevision::new(&pin, 1, delta_target(&id, plan), created_at, until, None)
            .unwrap();
    epoch
        .refence_bounded(&mut guard, &mut budget)
        .await
        .unwrap();
    epoch
        .put_immutable_bounded(&record_path(&id), bytes.into(), &mut budget)
        .await
        .unwrap();
    let selector = write_revision(&mut epoch, &revision, &mut budget)
        .await
        .unwrap();
    epoch
        .put_immutable_bounded(
            &retention_pin_latest_path(&pin).unwrap(),
            selector,
            &mut budget,
        )
        .await
        .unwrap();
    finish(guard, epoch, &mut budget, Ok(())).await.unwrap();
    (plan.to_owned(), pin, until)
}

/// Seeds the release of a hold whose times are injected. Production release would
/// not release it, because the clock it reads lies outside such a hold.
async fn release_at(storage: &ScopedStorage, (_, pin, _): &ReaderHold, at: DateTime<Utc>) {
    let path = retention_pin_latest_path(pin).unwrap();
    let mut budget = WorkspaceIoBudget::new();
    let (mut guard, mut epoch) = coordinate(storage, pin, None, &mut budget).await.unwrap();
    let (_, version) = budget
        .read_exact_stable_record(storage, &path, SELECTOR_BYTES)
        .await
        .unwrap();
    let (_, latest) = budget.read_pin(storage, pin).await.unwrap();
    let release = latest.release(2, at).unwrap();
    epoch
        .refence_bounded(&mut guard, &mut budget)
        .await
        .unwrap();
    let selector = write_revision(&mut epoch, &release, &mut budget)
        .await
        .unwrap();
    let written = epoch
        .run_bounded_mutation(async {
            Ok(storage
                .put_raw(&path, selector, WritePrecondition::MatchesVersion(version))
                .await?)
        })
        .await
        .unwrap();
    assert!(matches!(written, WriteResult::Success { .. }));
    finish(guard, epoch, &mut budget, Ok(())).await.unwrap();
}

async fn assert_full(storage: &ScopedStorage, descriptor: &Descriptor) {
    let before = (
        stored_paths(storage, PINS).await,
        stored_paths(storage, DESCRIPTOR_PREFIX).await,
    );
    assert!(matches!(
        retain_fixture_snapshot(storage, descriptor, OTHER_PLAN).await,
        Err(CatalogError::MaintenanceBackpressure { message })
            if message == "local managed Delta reader hold metadata budget exhausted"
    ));
    let after = (
        stored_paths(storage, PINS).await,
        stored_paths(storage, DESCRIPTOR_PREFIX).await,
    );
    assert_eq!(after, before);
}

/// Every admission and release decision reads one frozen instant, so all releases
/// happen inside the five-minute hold however long the run takes.
#[cfg(feature = "test-utils")]
#[tokio::test]
async fn releases_shrink_the_room_left_after_one_hundred_admissions() {
    let _clock = FixedInputs::scoped();
    let now = arco_core::test_inputs::now();
    for (released, room) in [(0, 28), (1, 27), (99, 0)] {
        let (storage, descriptor, _) = fixture().await;
        let s1 = reference(&storage, &descriptor);
        let holds = admit_pressure_holds(&storage, &descriptor, &s1, 1..=100).await;
        assert!(holds.iter().all(|(_, _, until)| *until == now + HOLD_TTL));
        for (index, (plan, pin, _)) in holds[..released].iter().enumerate() {
            release_reader_hold(&storage, plan, pin, &s1, None)
                .await
                .unwrap();
            let (_, latest) = WorkspaceIoBudget::new()
                .read_pin(&storage, pin)
                .await
                .unwrap();
            assert_eq!(latest.released_at(), Some(now));
            // An expired hold would make production release a silent no-op.
            assert_eq!(
                pin_inventory(&storage).await,
                expected_inventory(100, index + 1)
            );
        }
        assert_eq!(
            pin_inventory(&storage).await,
            expected_inventory(100, released)
        );
        for index in 0..room {
            retain_fixture_snapshot(&storage, &descriptor, &plan(101 + index as u128))
                .await
                .unwrap();
        }
        assert_full(&storage, &descriptor).await;
        let full = pin_inventory(&storage).await;
        assert_eq!(full, expected_inventory(100 + room, released));
        // Production release has no budget check, so the charge can pass 384.
        assert_eq!(
            full.charged,
            match released {
                0 => 384,
                1 => 382,
                _ => 399,
            }
        );
    }
}

#[tokio::test]
async fn expired_holds_stay_charged_through_a_reopened_handle() {
    #[cfg(feature = "test-utils")]
    let _lock_lease = FixedInputs::scoped();
    let (storage, descriptor, _) = fixture().await;
    let s1 = reference(&storage, &descriptor);
    let mut holds = Vec::new();
    for index in 1..=100 {
        holds.push(admit_at(&storage, &descriptor, &plan(index), long_ago()).await);
    }

    let reopened = reopen(&storage);
    let expired_at = holds[0].2;
    for (plan, pin, until) in &holds {
        assert_eq!(*until, expired_at);
        let deadline = reader_hold_deadline(&reopened, plan, pin, &s1, expired_at, None).await;
        assert_eq!(deadline.unwrap(), None);
    }
    let root = RootStorage::from(reopened.clone());
    let mut protected = RetainedAuthorityRoots::new(&root, expired_at);
    assert!(protected.next().await.unwrap().is_none());
    assert_eq!(pin_inventory(&reopened).await, expected_inventory(100, 0));

    // The room is what 100 live holds would leave, not the whole budget.
    admit_pressure_holds(&reopened, &descriptor, &s1, 101..=128).await;
    assert_full(&reopened, &descriptor).await;
    assert_eq!(pin_inventory(&reopened).await, expected_inventory(128, 0));
}

/// Binds one more distinct data file of the fixture table.
async fn distinct_descriptor(
    storage: &ScopedStorage,
    base: &Descriptor,
    index: usize,
) -> Descriptor {
    let table = reference(storage, base).table_id;
    let path = format!("capacity-{index:03}.parquet");
    let bytes = Bytes::from(format!("data {index}"));
    let object = ManagedDeltaSnapshotObject {
        path: path.clone(),
        byte_size: bytes.len() as u64,
        sha256: digest(&bytes),
    };
    let key = format!("{}/{path}", DeltaPaths::legacy(table).table_root());
    storage
        .put_raw(&key, bytes, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    fixture_descriptor(
        base.catalog_id,
        table,
        0,
        vec![base.objects[0].clone(), object],
    )
}

#[tokio::test]
async fn descriptor_ceiling_refuses_reuse_and_survives_pin_reclamation() {
    #[cfg(feature = "test-utils")]
    let _lock_lease = FixedInputs::scoped();
    let (storage, base, _) = fixture().await;
    let mut first = None;
    // Reclaiming each expired pin keeps its descriptor, so only descriptors fill up.
    for index in 1..MAX_DESCRIPTOR_RECORDS {
        let descriptor = distinct_descriptor(&storage, &base, index).await;
        let (plan, pin, until) = admit_at(&storage, &descriptor, PLAN, long_ago()).await;
        let snapshot = reference(&storage, &descriptor);
        assert_eq!(
            reclamation::reclaim_at(&storage, &plan, &pin, &snapshot, until + TICK)
                .await
                .unwrap(),
            2
        );
        first.get_or_insert(descriptor);
    }
    let first = first.unwrap();
    assert_eq!(pin_inventory(&storage).await, expected_inventory(0, 0));
    assert_eq!(stored_paths(&storage, DESCRIPTOR_PREFIX).await.len(), 127);

    // One below the ceiling, reuse adds no descriptor and a new one still fits.
    let s1 = reference(&storage, &first);
    let mut live = admit_pressure_holds(&storage, &first, &s1, 1..=1).await;
    assert_eq!(stored_paths(&storage, DESCRIPTOR_PREFIX).await.len(), 127);
    let last = distinct_descriptor(&storage, &base, MAX_DESCRIPTOR_RECORDS).await;
    let s_last = reference(&storage, &last);
    live.extend(admit_pressure_holds(&storage, &last, &s_last, 2..=2).await);
    assert_eq!(stored_paths(&storage, DESCRIPTOR_PREFIX).await.len(), 128);

    // At the ceiling the pin budget is nearly empty, yet every admission is refused.
    let another = distinct_descriptor(&storage, &base, MAX_DESCRIPTOR_RECORDS + 1).await;
    assert_eq!(pin_inventory(&storage).await, expected_inventory(2, 0));
    for descriptor in [&first, &last, &another] {
        assert_full(&storage, descriptor).await;
    }

    // Pin reclamation returns no descriptor room.
    for ((plan, pin, until), snapshot) in live.iter().zip([&s1, &s_last]) {
        reclamation::reclaim_at(&storage, plan, pin, snapshot, *until + TICK)
            .await
            .unwrap();
    }
    assert_eq!(pin_inventory(&storage).await, expected_inventory(0, 0));
    for descriptor in [&first, &last, &another] {
        assert_full(&reopen(&storage), descriptor).await;
    }
}

/// Rebuilds the descriptor behind [`advance_fixture_snapshot`]'s reference.
async fn second_snapshot(
    storage: &ScopedStorage,
    descriptor: &Descriptor,
    s1: &ManagedDeltaSnapshotRef,
) -> (Descriptor, ManagedDeltaSnapshotRef) {
    let s2 = advance_fixture_snapshot(storage, descriptor, s1).await;
    let log = DeltaPaths::legacy(s2.table_id)
        .delta_log_json(s2.delta_version)
        .unwrap();
    let bytes = storage.get_raw(&log).await.unwrap();
    let mut objects = descriptor.objects.clone();
    objects.insert(
        1,
        ManagedDeltaSnapshotObject {
            path: format!("_delta_log/{:020}.json", s2.delta_version),
            byte_size: bytes.len() as u64,
            sha256: digest(&bytes),
        },
    );
    let next = fixture_descriptor(s2.catalog_id, s2.table_id, s2.delta_version, objects);
    assert_eq!(reference(storage, &next), s2);
    (next, s2)
}

/// Counts live holds per descriptor and checks the exact paths each protects.
async fn live_holds(
    storage: &ScopedStorage,
    at: DateTime<Utc>,
    snapshots: [(&ManagedDeltaSnapshotRef, &BTreeSet<String>); 2],
) -> [usize; 2] {
    let root = RootStorage::from(storage.clone());
    let mut roots = RetainedAuthorityRoots::new(&root, at);
    let mut counts = [0; 2];
    while let Some(selected) = roots.next().await.unwrap() {
        let index = snapshots
            .iter()
            .position(|(snapshot, _)| snapshot.descriptor_sha256 == selected.id)
            .unwrap();
        assert_eq!(&selected.required_paths, snapshots[index].1);
        counts[index] += 1;
    }
    counts
}

/// The survivor starts two minutes after the other 99 readers. Without that gap
/// there is no instant at which they are reclaimable and it is still live; see
/// [`readers_admitted_together_leave_no_reclamation_window`]. The first wave and
/// its reclamation use injected time that starts at [`far_ahead`], so this shows
/// what an operator could do in that window, not a live cleanup. The survivor is
/// therefore also live by the clock that production admission reads. The
/// second snapshot is published, and all its readers admitted, by production.
#[tokio::test]
async fn reclaimed_pins_admit_one_hundred_readers_of_the_second_snapshot() {
    #[cfg(feature = "test-utils")]
    let _lock_lease = FixedInputs::scoped();
    let (storage, descriptor, paths) = fixture().await;
    let s1 = reference(&storage, &descriptor);
    let start = far_ahead();
    let mut finished = Vec::new();
    for index in 1..=99 {
        finished.push(admit_at(&storage, &descriptor, &plan(index), start).await);
    }
    let survivor_start = start + TimeDelta::minutes(2);
    let survivor = admit_at(&storage, &descriptor, &plan(100), survivor_start).await;
    for hold in &finished {
        release_at(&storage, hold, survivor_start).await;
    }

    // Expected paths come from the fixture, not from the descriptor code under test.
    let first_log = "_delta_log/00000000000000000000.json";
    let next_log = "_delta_log/00000000000000000001.json";
    assert!(paths[0].ends_with(first_log));
    let s1_record = format!("retention/managed-delta/{}.json", s1.descriptor_sha256);
    let s1_paths: BTreeSet<_> = paths.iter().cloned().chain([s1_record.clone()]).collect();
    assert_eq!(s1_paths.len(), 3);
    let survivor_paths: Vec<_> = s1_paths
        .iter()
        .cloned()
        .chain([
            retention_pin_latest_path(&survivor.1).unwrap(),
            retention_pin_revision_path(&survivor.1, 1).unwrap(),
        ])
        .collect();
    let before = stored_identities(&storage, &survivor_paths).await;

    let (next, s2) = second_snapshot(&storage, &descriptor, &s1).await;
    assert_ne!(s1.descriptor_sha256, s2.descriptor_sha256);
    let s2_record = format!("retention/managed-delta/{}.json", s2.descriptor_sha256);
    let s2_paths: BTreeSet<_> = paths
        .iter()
        .cloned()
        .chain([paths[0].replace(first_log, next_log), s2_record.clone()])
        .collect();
    assert_eq!(s2_paths.len(), 4);
    assert_eq!(pin_inventory(&storage).await, expected_inventory(100, 99));
    assert_full(&storage, &next).await;

    let reclaim_at = start + TimeDelta::minutes(5) + TICK;
    assert!(reclaim_at < survivor.2);
    for (plan, pin, until) in &finished {
        assert_eq!(*until + TICK, reclaim_at);
        assert_eq!(
            reclamation::reclaim_at(&storage, plan, pin, &s1, reclaim_at)
                .await
                .unwrap(),
            3
        );
    }
    assert_eq!(pin_inventory(&storage).await, expected_inventory(1, 0));

    // The survivor is still pinned when production first publishes this snapshot.
    assert_eq!(
        stored_paths(&storage, DESCRIPTOR_PREFIX).await,
        BTreeSet::from([s1_record.clone()])
    );
    let second = admit_pressure_holds(&storage, &next, &s2, 101..=200).await;
    assert_eq!(pin_inventory(&storage).await, expected_inventory(101, 0));
    assert_eq!(
        stored_paths(&storage, DESCRIPTOR_PREFIX).await,
        BTreeSet::from([s1_record, s2_record])
    );
    // Just before the first second-wave deadline all 101 holds are live, whatever
    // the admission clock did while they were admitted.
    let all_live = second.iter().map(|(_, _, until)| *until).min().unwrap() - TICK;
    assert_eq!(
        live_holds(&storage, all_live, [(&s1, &s1_paths), (&s2, &s2_paths)]).await,
        [1, 100]
    );
    assert_eq!(stored_identities(&storage, &survivor_paths).await, before);
    Box::pin(assert_surviving_pressure_reader(
        &storage, &s1, &s2, &survivor, reclaim_at,
    ))
    .await;
}

#[tokio::test]
async fn readers_admitted_together_leave_no_reclamation_window() {
    #[cfg(feature = "test-utils")]
    let _lock_lease = FixedInputs::scoped();
    let (storage, descriptor, _) = fixture().await;
    let s1 = reference(&storage, &descriptor);
    let together = far_ahead();
    let finished = admit_at(&storage, &descriptor, PLAN, together).await;
    let live = admit_at(&storage, &descriptor, OTHER_PLAN, together).await;
    let until = live.2;
    assert_eq!(finished.2, until);
    release_at(&storage, &finished, together + TICK).await;

    // Reclamation needs an instant strictly after the deadline that ends every hold.
    for (at, reader_live, reclaimable) in [
        (together + TICK, true, false),
        (until - TICK, true, false),
        (until, false, false),
        (until + TICK, false, true),
    ] {
        let deadline = reader_hold_deadline(&storage, &live.0, &live.1, &s1, at, None)
            .await
            .unwrap();
        assert_eq!(deadline.is_some(), reader_live, "{at}");
        match reclamation::reclaim_at(&storage, &finished.0, &finished.1, &s1, at).await {
            Ok(deleted) => assert_eq!((deleted, reclaimable), (3, true), "{at}"),
            Err(CatalogError::Validation { .. }) => assert!(!reclaimable, "{at}"),
            Err(error) => panic!("unexpected reclamation failure at {at}: {error}"),
        }
    }
}
