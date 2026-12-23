//! Capacity ceilings of the reader-hold metadata budget on the memory store.
//!
//! Production admission stamps holds with the wall clock. Tests that need holds
//! with chosen creation times publish them through [`admit_at`], which runs the
//! production admission check and record writers with an injected instant. Only
//! differences between instants are asserted. A reopened handle is a fresh
//! `ScopedStorage` over the same process-local store, not a process restart.

use super::*;

const PINS: &str = "retention/pins/";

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

#[tokio::test]
async fn releases_shrink_the_room_left_after_one_hundred_admissions() {
    for (released, room) in [(0, 28), (1, 27), (99, 0)] {
        let (storage, descriptor, _) = fixture().await;
        let s1 = reference(&storage, &descriptor);
        let holds = admit_pressure_holds(&storage, &descriptor, &s1, 1..=100).await;
        for (plan, pin, _) in &holds[..released] {
            release_reader_hold(&storage, plan, pin, &s1, None)
                .await
                .unwrap();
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
        // Release is never refused, so the charge can pass the admission budget.
        assert_eq!(
            full.charged,
            match released {
                0 => MAX_PIN_RECORDS,
                1 => MAX_PIN_RECORDS - 2,
                _ => MAX_PIN_RECORDS + 15,
            }
        );
    }
}

#[tokio::test]
async fn holds_that_really_expired_stay_charged_through_a_reopened_handle() {
    let (storage, descriptor, _) = fixture().await;
    let s1 = reference(&storage, &descriptor);
    // These deadlines precede the wall clock that production admission reads.
    let created_at = Utc::now() - HOLD_TTL - TimeDelta::minutes(1);
    let mut holds = Vec::new();
    for index in 1..=100 {
        holds.push(admit_at(&storage, &descriptor, &plan(index), created_at).await);
    }

    let reopened = reopen(&storage);
    for (plan, pin, _) in &holds {
        let deadline = reader_hold_deadline(&reopened, plan, pin, &s1, Utc::now(), None).await;
        assert_eq!(deadline.unwrap(), None);
    }
    let root = RootStorage::from(reopened.clone());
    let mut protected = RetainedAuthorityRoots::new(&root, Utc::now());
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
    let (storage, base, _) = fixture().await;
    let expired = Utc::now() - HOLD_TTL - TimeDelta::minutes(1);
    let mut first = None;
    // Reclaiming each expired pin keeps its descriptor, so only descriptors fill up.
    for index in 1..MAX_DESCRIPTOR_RECORDS {
        let descriptor = distinct_descriptor(&storage, &base, index).await;
        let (plan, pin, _) = admit_at(&storage, &descriptor, PLAN, expired).await;
        let snapshot = reference(&storage, &descriptor);
        assert_eq!(
            reclaim_expired_reader_hold(&storage, &plan, &pin, &snapshot)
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
        let at = *until + TimeDelta::nanoseconds(1);
        reclamation::reclaim_at(&storage, plan, pin, snapshot, at)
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
    snapshots: [(&ManagedDeltaSnapshotRef, &Descriptor); 2],
) -> [usize; 2] {
    let root = RootStorage::from(storage.clone());
    let mut roots = RetainedAuthorityRoots::new(&root, at);
    let mut counts = [0; 2];
    while let Some(selected) = roots.next().await.unwrap() {
        let index = snapshots
            .iter()
            .position(|(snapshot, _)| snapshot.descriptor_sha256 == selected.id)
            .unwrap();
        let (snapshot, descriptor) = snapshots[index];
        let mut paths: BTreeSet<_> = descriptor
            .source_paths(snapshot)
            .unwrap()
            .into_iter()
            .collect();
        paths.insert(record_path(&snapshot.descriptor_sha256));
        assert_eq!(selected.required_paths, paths);
        counts[index] += 1;
    }
    counts
}

/// The survivor starts two minutes after the other 99 readers. Without that gap
/// there is no instant at which they are reclaimable and it is still live; see
/// [`readers_admitted_together_leave_no_reclamation_window`]. Time is injected:
/// the 99 are backdated and reclamation is evaluated just past their deadline,
/// so this shows what an operator could do in that window, not a live cleanup.
#[tokio::test]
async fn reclaimed_pins_admit_one_hundred_readers_of_the_second_snapshot() {
    let (storage, descriptor, paths) = fixture().await;
    let s1 = reference(&storage, &descriptor);
    let earlier = Utc::now() - TimeDelta::minutes(2);
    let mut finished = Vec::new();
    for index in 1..=99 {
        finished.push(admit_at(&storage, &descriptor, &plan(index), earlier).await);
    }
    let survivor = admit_pressure_holds(&storage, &descriptor, &s1, 100..=100)
        .await
        .remove(0);
    for (plan, pin, _) in &finished {
        release_reader_hold(&storage, plan, pin, &s1, None)
            .await
            .unwrap();
    }
    let survivor_paths: Vec<_> = paths
        .into_iter()
        .chain([
            record_path(&s1.descriptor_sha256),
            retention_pin_latest_path(&survivor.1).unwrap(),
            retention_pin_revision_path(&survivor.1, 1).unwrap(),
        ])
        .collect();
    let before = stored_identities(&storage, &survivor_paths).await;

    let (next, s2) = second_snapshot(&storage, &descriptor, &s1).await;
    assert_ne!(s1.descriptor_sha256, s2.descriptor_sha256);
    assert_eq!(pin_inventory(&storage).await, expected_inventory(100, 99));
    assert_full(&storage, &next).await;

    let reclaim_at = earlier + HOLD_TTL + TimeDelta::nanoseconds(1);
    assert!(reclaim_at < survivor.2);
    for (plan, pin, _) in &finished {
        assert_eq!(
            reclamation::reclaim_at(&storage, plan, pin, &s1, reclaim_at)
                .await
                .unwrap(),
            3
        );
    }
    assert_eq!(pin_inventory(&storage).await, expected_inventory(1, 0));

    // admit_pressure_holds checks that every new hold binds the second snapshot.
    let second = admit_pressure_holds(&storage, &next, &s2, 101..=200).await;
    assert_eq!(second.len(), 100);
    assert_eq!(pin_inventory(&storage).await, expected_inventory(101, 0));
    assert_eq!(
        stored_paths(&storage, DESCRIPTOR_PREFIX).await,
        BTreeSet::from([
            record_path(&s1.descriptor_sha256),
            record_path(&s2.descriptor_sha256),
        ])
    );
    assert_eq!(
        live_holds(&storage, reclaim_at, [(&s1, &descriptor), (&s2, &next)]).await,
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
    let (storage, descriptor, _) = fixture().await;
    let s1 = reference(&storage, &descriptor);
    let together = Utc::now() - TimeDelta::minutes(1);
    let (done_plan, done, until) = admit_at(&storage, &descriptor, PLAN, together).await;
    let (live_plan, live, live_until) = admit_at(&storage, &descriptor, OTHER_PLAN, together).await;
    assert_eq!(live_until, until);
    release_reader_hold(&storage, &done_plan, &done, &s1, None)
        .await
        .unwrap();

    // Reclamation needs an instant strictly after the deadline that ends every hold.
    let tick = TimeDelta::nanoseconds(1);
    for (at, reader_live, reclaimable) in [
        (Utc::now(), true, false),
        (until - tick, true, false),
        (until, false, false),
        (until + tick, false, true),
    ] {
        let deadline = reader_hold_deadline(&storage, &live_plan, &live, &s1, at, None)
            .await
            .unwrap();
        assert_eq!(deadline.is_some(), reader_live, "{at}");
        match reclamation::reclaim_at(&storage, &done_plan, &done, &s1, at).await {
            Ok(deleted) => assert_eq!((deleted, reclaimable), (3, true), "{at}"),
            Err(CatalogError::Validation { .. }) => assert!(!reclaimable, "{at}"),
            Err(error) => panic!("unexpected reclamation failure at {at}: {error}"),
        }
    }
}
