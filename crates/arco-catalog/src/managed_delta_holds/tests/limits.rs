//! The largest shapes, measured with the real encoder and with every separator.
//!
//! The maximum hold set is a structural upper bound. It satisfies every rule for one hold
//! set, but no sequence of publications has to reach it. For example, all its times and
//! generations are 2^53 - 1.

use super::super::root::{Accounting, OwnerKind, Previous, check_slots, slots};
use super::super::{
    FLOW_LIFETIME_MS, MAX_HOLD_SET_BYTES, MAX_INTEGER, MIN_NAMED_LIFETIME_MS, decode_canonical,
};
use super::*;
use crate::managed_delta_snapshot::MAX_DESCRIPTOR_BYTES;
use crate::retention_coordination::hold_intent::{ArmedHoldPublicationIntent, PlannedHoldSet};
use arco_core::storage::StorageBackend;

const SHARE_BYTES: usize = 256 * 1024;

fn wide_storage() -> ScopedStorage {
    wide_scope(Arc::new(MemoryBackend::new()))
}

pub(super) fn wide_scope(backend: Arc<dyn StorageBackend>) -> ScopedStorage {
    ScopedStorage::new(backend, "t".repeat(128), "w".repeat(128)).unwrap()
}

fn wide_enrollment() -> Enrollment {
    Enrollment {
        tenant: "t".repeat(128),
        workspace: "w".repeat(128),
        epoch_floor: MAX_INTEGER,
        ..enrollment()
    }
}

fn size<T: serde::Serialize>(value: &T) -> usize {
    canonical(value).unwrap().len()
}

/// A row whose every variable field has its largest legal size.
fn widest_hold(number: u128, kind: OwnerKind, entry: &DescriptorEntry) -> StoredHold {
    let named = kind == OwnerKind::Named;
    let changed_ms = MAX_INTEGER
        - if named {
            MIN_NAMED_LIFETIME_MS
        } else {
            FLOW_LIFETIME_MS
        };
    StoredHold {
        hold_id: hold_id(number),
        owner: if named {
            Owner::Named {
                owner_ref: "o".repeat(128),
            }
        } else {
            Owner::FlowReader {
                plan_id: PLAN.into(),
                reader_id: "r".repeat(64),
            }
        },
        principal_sha256: label("principal"),
        request_id: label(&format!("request:{number}")),
        request_sha256: label("body"),
        descriptor_sha256: entry.sha256.clone(),
        revision: if named { MAX_INTEGER } else { 1 },
        created_ms: changed_ms,
        changed_ms,
        deadline_ms: MAX_INTEGER,
    }
}

fn widest_receipt(name: &str, result: Outcome, kind: Option<OwnerKind>, hold: &str) -> Receipt {
    let granted = result == Outcome::Granted;
    let renewed = result == Outcome::Renewed;
    Receipt {
        request_id: label(name),
        request_sha256: label("body"),
        owner_kind: kind,
        result,
        hold_id: kind.map(|_| hold.into()),
        revision: kind.map(|kind| {
            if granted || kind == OwnerKind::FlowReader {
                1
            } else {
                MAX_INTEGER
            }
        }),
        deadline_ms: (granted || renewed).then_some(MAX_INTEGER),
        descriptor_sha256: granted.then(|| label("descriptor")),
        snapshot_id: granted.then(|| label("snapshot")),
        expires_ms: MAX_INTEGER,
        generation: MAX_INTEGER,
        retain_until_ms: MAX_INTEGER,
    }
}

/// Versions of separate tables that use exactly one share of descriptor bytes.
fn full_share(first_table: u128, count: usize) -> Vec<DescriptorEntry> {
    let build = |table, length: usize| {
        let name = |file: usize| format!("{file}{}.parquet", "p".repeat(length - 9));
        descriptor(
            &wide_storage(),
            Uuid::from_u128(table),
            0,
            (0..3).map(|file| object(&name(file), 1)).collect(),
        )
    };
    let target = SHARE_BYTES / count;
    let base = size(&build(first_table, 100));
    let length = 100 + (target - base) / 3;
    let mut entries = (0..count as u128 - 1)
        .map(|index| build(first_table + index, length))
        .collect::<Vec<_>>();
    // The last one takes up what integer division left over, one byte at a time.
    let used = entries.iter().map(size).sum::<usize>();
    let rest = SHARE_BYTES - used;
    let last = first_table + count as u128 - 1;
    let length = 100 + (rest - base) / 3;
    let extra = rest - size(&build(last, length));
    let files = (0..3)
        .map(|file| {
            let length = length + if file == 2 { extra } else { 0 };
            object(&format!("{file}{}.parquet", "p".repeat(length - 9)), 1)
        })
        .collect();
    entries.push(descriptor(&wide_storage(), Uuid::from_u128(last), 0, files));
    entries
}

fn assemble(
    holds: Vec<StoredHold>,
    descriptors: Vec<DescriptorEntry>,
    receipts: Vec<Receipt>,
) -> HoldSet {
    let mut draft = Draft {
        predecessor: stored("01-genesis.json"),
        set: HoldSet {
            tenant: "t".repeat(128),
            workspace: "w".repeat(128),
            generation: MAX_INTEGER,
            publication_id: ulid(1),
            publication_kind: PublicationKind::Barrier,
            previous: Some(Previous {
                generation: MAX_INTEGER - 1,
                publication_id: ulid(2),
                sha256: label("previous"),
            }),
            batch_id: ulid(3),
            time_floor_ms: MAX_INTEGER,
            accounting: Accounting::default(),
            holds,
            descriptors,
            receipts,
            ..stored("01-genesis.json")
        },
        carried: Vec::new(),
        observed_ms: 0,
        members: Vec::new(),
    };
    draft.arrange();
    draft.set
}

pub(super) fn widest_set(named_holds: usize) -> HoldSet {
    let flow = full_share(1000, 64);
    let named = full_share(2000, named_holds);
    let mut holds = Vec::new();
    let mut receipts = Vec::new();
    for number in 0..192 {
        let entry = &flow[number % 64];
        holds.push(widest_hold(number as u128, OwnerKind::FlowReader, entry));
    }
    for (number, entry) in named.iter().enumerate() {
        let hold = widest_hold(1000 + number as u128, OwnerKind::Named, entry);
        // Two stored renewals leave one reserved slot, which fits the most rows.
        for revision in [MAX_INTEGER - 1, MAX_INTEGER] {
            let name = format!("renew:{number}:{revision}");
            receipts.push(Receipt {
                revision: Some(revision),
                ..widest_receipt(
                    &name,
                    Outcome::Renewed,
                    Some(OwnerKind::Named),
                    &hold.hold_id,
                )
            });
        }
        holds.push(hold);
    }
    let ended = hold_id(9999);
    for (kind, count) in [
        (OwnerKind::FlowReader, 496 - 192),
        (OwnerKind::Named, 256 - 3 * named_holds),
    ] {
        for number in 0..count {
            let name = format!("grant:{kind:?}:{number}");
            receipts.push(widest_receipt(&name, Outcome::Granted, Some(kind), &ended));
        }
    }
    for number in 0..16 {
        receipts.push(widest_receipt(
            &format!("lost:{number}"),
            Outcome::Abandoned,
            None,
            "",
        ));
    }
    let mut set = assemble(holds, flow.into_iter().chain(named).collect(), receipts);
    set.accounting = set.measure(&wide_storage()).unwrap();
    set
}

#[test]
fn every_row_has_its_documented_maximum() {
    let entry = small(1);
    let (flow, named) = (Some(OwnerKind::FlowReader), Some(OwnerKind::Named));
    let receipt = |result, kind| size(&widest_receipt("row", result, kind, &hold_id(1)));
    assert_eq!(
        [
            size(&widest_hold(1, OwnerKind::FlowReader, &entry)),
            size(&widest_hold(1, OwnerKind::Named, &entry)),
        ],
        [635, 669]
    );
    assert_eq!(
        [
            receipt(Outcome::Granted, flow),
            receipt(Outcome::Granted, named),
            receipt(Outcome::Renewed, named),
            receipt(Outcome::Released, flow),
            receipt(Outcome::Released, named),
            receipt(Outcome::Abandoned, flow),
            receipt(Outcome::Abandoned, named),
            receipt(Outcome::Abandoned, None),
        ],
        [562, 556, 447, 427, 436, 428, 437, 393]
    );
}

/// A named hold with its two renewals takes three slots, and three `granted` receipts in
/// those slots are longer. So the longest set has as few named holds as can use the whole
/// descriptor share: 16 with 16 KiB each. The set with all 64 named holds is smaller.
#[test]
fn the_largest_legal_hold_set_fits_its_limit() {
    for (named_holds, expected) in [
        (64, ([164_991, 524_415, 270_447], 979, 960_832)),
        (16, ([132_831, 524_367, 307_647], 979, 965_824)),
    ] {
        let set = widest_set(named_holds);
        let bytes = set.encode(&wide_enrollment(), &wide_storage()).unwrap();
        HoldSet::decode(&bytes, &wide_enrollment(), &wide_storage()).unwrap();
        let used = slots(&set.holds, &set.receipts);
        assert_eq!((used.flow, used.named, used.spare), (496, 256, 16));
        assert_eq!(set.accounting.descriptor_bytes, 2 * SHARE_BYTES as u64);
        let rows = |lengths: Vec<usize>| {
            let separators = lengths.len() - 1;
            lengths.iter().sum::<usize>() + separators
        };
        let parts = [
            rows(set.holds.iter().map(size).collect()),
            rows(set.descriptors.iter().map(size).collect()),
            rows(set.receipts.iter().map(size).collect()),
        ];
        let envelope = bytes.len() - parts.iter().sum::<usize>();
        assert!(bytes.len() < MAX_HOLD_SET_BYTES);
        assert_eq!((parts, envelope, bytes.len()), expected);
    }
}

#[test]
fn documented_shapes_have_their_exact_sizes() {
    let wide = wide_storage();
    // All 48 files share 8 MiB, so at most three sizes can have seven digits.
    let sizes = |index: usize| if index < 3 { 1_000_000 } else { 100_000 };
    let largest = |table: u128| {
        let logs = (0..16).map(|log| format!("_delta_log/{log:020}.json"));
        let files = (0..32).map(|file| format!("{file:02}{}.parquet", "p".repeat(118)));
        let objects = logs.chain(files).enumerate();
        let objects = objects.map(|(index, path)| object(&path, sizes(index)));
        describe(&wide, Uuid::from_u128(table), 15, objects.collect())
    };
    let largest_bytes = size(&largest(1).descriptor);
    assert!(largest_bytes < MAX_DESCRIPTOR_BYTES);
    let versions = (1..=128).map(small).map(|entry| size(&entry));
    assert_eq!(
        [
            largest_bytes,
            size(&small(1).descriptor),
            versions.sum::<usize>(),
        ],
        [10_612, 817, 116_224]
    );
    let r2 = Enrollment {
        authority: super::super::enrollment::Authority::R2 {
            endpoint: format!("https://{}.r2.cloudflarestorage.com", "0".repeat(32)),
            bucket: "b".repeat(63),
        },
        created_ms: MAX_INTEGER,
        ..wide_enrollment()
    };
    assert_eq!(size(&r2), 697);

    let shape = |flow: usize, named: usize, entries: &[DescriptorEntry], ended: usize| {
        let mut holds = Vec::new();
        let mut receipts = Vec::new();
        for number in 0..flow + named {
            let kind = if number < flow {
                OwnerKind::FlowReader
            } else {
                OwnerKind::Named
            };
            let entry = &entries[number % entries.len()];
            let mut hold = widest_hold(number as u128, kind, entry);
            hold.revision = 1;
            receipts.push(Receipt {
                request_id: hold.request_id.clone(),
                descriptor_sha256: Some(entry.sha256.clone()),
                snapshot_id: Some(snapshot_id(entry)),
                ..widest_receipt("", Outcome::Granted, Some(kind), &hold.hold_id)
            });
            holds.push(hold);
        }
        for number in 0..ended {
            receipts.push(widest_receipt(
                &format!("released:{number}"),
                Outcome::Released,
                Some(OwnerKind::FlowReader),
                &hold_id(9999),
            ));
        }
        let mut set = assemble(holds, entries.to_vec(), receipts);
        set.accounting = set.measure(&wide).unwrap();
        set.encode(&wide_enrollment(), &wide).unwrap().len()
    };
    let files = (0..4).map(|file| object(&format!("part-{file:03}.parquet"), 1000));
    let one = [descriptor(&wide, Uuid::from_u128(1), 3, files.collect())];
    let many = (1..=128)
        .map(|table| {
            let file = vec![object("part-000.parquet", 1000)];
            descriptor(&wide, Uuid::from_u128(table), 0, file)
        })
        .collect::<Vec<_>>();
    let large = (1..=10).map(largest).collect::<Vec<_>>();
    assert_eq!(
        [
            shape(101, 1, &one, 100),
            shape(64, 64, &many, 0),
            shape(5, 5, &large, 0),
        ],
        [168_015, 302_478, 120_065]
    );
}

#[test]
fn each_pool_refuses_one_slot_too_many() {
    for (kind, result, limit, expected) in [
        (
            Some(OwnerKind::FlowReader),
            Outcome::Released,
            496,
            "Flow slots are full",
        ),
        (
            Some(OwnerKind::Named),
            Outcome::Released,
            256,
            "named slots are full",
        ),
        (None, Outcome::Abandoned, 16, "abandoned keys are full"),
    ] {
        let rows = |count| {
            (0..count)
                .map(|number| widest_receipt(&number.to_string(), result, kind, &hold_id(1)))
                .collect::<Vec<_>>()
        };
        check_slots(slots(&[], &rows(limit))).unwrap();
        let over = assemble(Vec::new(), Vec::new(), rows(limit + 1));
        assert_refused(over.measure(&wide_storage()), expected);
    }
}

#[test]
fn each_kind_refuses_one_hold_too_many() {
    let entry = small(1);
    for (kind, limit, expected) in [
        (OwnerKind::FlowReader, 192, "Flow holds are full"),
        (OwnerKind::Named, 64, "named holds are full"),
    ] {
        let rows = |count| {
            let holds = (0..count)
                .map(|number| widest_hold(number, kind, &entry))
                .collect();
            assemble(holds, vec![entry.clone()], Vec::new())
        };
        rows(limit).measure(&storage()).unwrap();
        assert_refused(rows(limit + 1).measure(&storage()), expected);
    }
}

#[test]
fn a_live_hold_stores_at_most_two_renewals() {
    let entry = small(1);
    let hold = widest_hold(1, OwnerKind::Named, &entry);
    let rows = |count| {
        let receipts = (0..count)
            .map(|number| Receipt {
                revision: Some(MAX_INTEGER - number),
                ..widest_receipt(
                    &number.to_string(),
                    Outcome::Renewed,
                    Some(OwnerKind::Named),
                    &hold.hold_id,
                )
            })
            .collect();
        assemble(vec![hold.clone()], vec![entry.clone()], receipts)
    };
    rows(2).measure(&storage()).unwrap();
    assert_refused(rows(3).measure(&storage()), "too many renewals");
}

/// Each kind has its own share, so neither can take the other's versions.
#[test]
fn descriptor_shares_are_separate_for_each_owner_kind() {
    for (first, second, full) in [
        (OwnerKind::FlowReader, OwnerKind::Named, "Flow"),
        (OwnerKind::Named, OwnerKind::FlowReader, "named"),
    ] {
        let set = |own: u128, other: u128| {
            let entries = (1..=own + other).map(small).collect::<Vec<_>>();
            let holds = (0..own + other)
                .zip(&entries)
                .map(|(index, entry)| {
                    widest_hold(index, if index < own { first } else { second }, entry)
                })
                .collect();
            assemble(holds, entries, Vec::new()).measure(&storage())
        };
        set(64, 0).unwrap();
        // A first hold of the other kind on a new version is accepted.
        set(64, 1).unwrap();
        if first == OwnerKind::FlowReader {
            assert_refused(set(65, 0), &format!("{full} descriptor count is full"));
            assert_refused(set(128, 0), &format!("{full} descriptor count is full"));
        } else {
            assert_refused(set(65, 0), &format!("{full} holds are full"));
        }

        let paths = |files: usize| {
            let table = |number: u128, count: usize| {
                let files = (0..count).map(|file| object(&format!("{file:03}.parquet"), 1));
                descriptor(&storage(), Uuid::from_u128(number), 0, files.collect())
            };
            let mut entries = (1..=7).map(|number| table(number, 32)).collect::<Vec<_>>();
            entries.push(table(8, files));
            let holds = (0..8)
                .zip(&entries)
                .map(|(index, entry)| widest_hold(index, first, entry))
                .collect();
            assemble(holds, entries, Vec::new()).measure(&storage())
        };
        assert_eq!(paths(24).unwrap().dependency_paths, 256);
        assert_refused(paths(25), &format!("{full} dependency paths are full"));

        let bytes = |extra: usize| {
            let mut entries = full_share(1, 64);
            let last = entries.pop().unwrap();
            let mut objects = last.descriptor.objects;
            let path = &mut objects[3].path;
            path.insert_str(1, &"p".repeat(extra));
            entries.push(describe(&wide_storage(), Uuid::from_u128(64), 0, objects));
            let holds = (0..64)
                .zip(&entries)
                .map(|(index, entry)| widest_hold(index, first, entry))
                .collect();
            assemble(holds, entries, Vec::new()).measure(&wide_storage())
        };
        assert_eq!(bytes(0).unwrap().descriptor_bytes, SHARE_BYTES as u64);
        assert_refused(bytes(1), &format!("{full} descriptor bytes are full"));
    }
}

#[test]
fn a_descriptor_used_by_both_kinds_is_charged_to_both() {
    let entries = (1..=65).map(small).collect::<Vec<_>>();
    let set = |shared: usize| {
        let mut holds = (0..64)
            .map(|index| widest_hold(index as u128, OwnerKind::Named, &entries[index]))
            .collect::<Vec<_>>();
        for (index, entry) in entries.iter().take(shared).enumerate() {
            holds.push(widest_hold(
                1000 + index as u128,
                OwnerKind::FlowReader,
                entry,
            ));
        }
        let used = entries.iter().take(shared.max(64)).cloned().collect();
        assemble(holds, used, Vec::new()).measure(&storage())
    };
    assert_eq!(set(64).unwrap().dependency_paths, 128);
    assert_refused(set(65), "Flow descriptor count is full");
}

/// Eight tables of one kind use 256 paths. One more path is refused for that kind, even
/// when the other kind uses the same descriptor and has room.
#[test]
fn sharing_a_descriptor_does_not_move_its_cost_to_the_other_kind() {
    for (full, other, expected) in [
        (
            OwnerKind::FlowReader,
            OwnerKind::Named,
            "Flow dependency paths are full",
        ),
        (
            OwnerKind::Named,
            OwnerKind::FlowReader,
            "named dependency paths are full",
        ),
    ] {
        let set = |last: usize| {
            let table = |number: u128, count: usize| {
                let files = (0..count).map(|file| object(&format!("{file:03}.parquet"), 1));
                descriptor(&storage(), Uuid::from_u128(number), 0, files.collect())
            };
            let entries = (1..=8)
                .map(|number| table(number, if number == 8 { last } else { 32 }))
                .collect::<Vec<_>>();
            let mut holds = (0..8)
                .zip(&entries)
                .map(|(index, entry)| widest_hold(index, full, entry))
                .collect::<Vec<_>>();
            holds.push(widest_hold(100, other, &entries[0]));
            assemble(holds, entries, Vec::new()).measure(&storage())
        };
        assert_eq!(set(24).unwrap().dependency_paths, 256);
        assert_refused(set(25), expected);
    }
}

#[test]
fn the_largest_intents_have_their_documented_sizes() {
    let planned = |number| PlannedHoldSet {
        publication_id: ulid(number),
        sha256: label(&number.to_string()),
        byte_size: MAX_HOLD_SET_BYTES as u64,
    };
    let intent = |members: usize| {
        let bytes = vector("intent-release.json");
        let mut intent: ArmedHoldPublicationIntent = decode_canonical(&bytes, 4096).unwrap();
        intent.predecessor_etag = "\"".repeat(1024);
        intent.candidate = planned(1);
        intent.barrier = planned(2);
        intent.time_floor_ms = MAX_INTEGER;
        intent.observed_ms = MAX_INTEGER;
        intent.request_ids = (0..members)
            .map(|member| label(&member.to_string()))
            .collect();
        intent.request_ids.sort();
        intent.validate().unwrap();
        size(&intent)
    };
    assert_eq!([intent(0), intent(32)], [2655, 4798]);
}
