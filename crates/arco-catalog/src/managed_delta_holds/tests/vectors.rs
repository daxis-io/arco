use std::collections::BTreeMap;

use super::super::barrier::{barrier, genesis, rebuild_barrier};
use super::super::root::DescriptorEntry;
use super::super::{
    ENROLLMENT_PATH, HOLD_SET_PATH, MAX_HOLD_SET_BYTES, MAX_INTEGER, RECEIPT_TAIL_MS,
    decode_canonical,
};
use super::*;
use crate::retention_coordination::hold_intent::{ArmedHoldPublicationIntent, PlannedHoldSet};

const HOUR: u64 = 3_600_000;

/// S1 of the vectors, built here from its parts.
fn s1() -> DescriptorEntry {
    let mut objects = vec![
        object("_delta_log/00000000000000000000.json", 100),
        object("_delta_log/00000000000000000001.json", 101),
        object("part-000.parquet", 1000),
    ];
    for (object, name) in objects.iter_mut().zip(["log-0", "log-1", "data-0"]) {
        object.sha256 = label(name);
    }
    describe(&storage(), Uuid::from_u128(1), 1, objects)
}

fn sums() -> BTreeMap<String, String> {
    String::from_utf8(vector("SHA256SUMS"))
        .unwrap()
        .lines()
        .map(|line| line.split_once("  ").unwrap())
        .map(|(digest, name)| (name.to_owned(), digest.to_owned()))
        .collect()
}

#[test]
fn keys_are_fixed_and_outside_the_legacy_descriptor_prefix() {
    assert_eq!(
        HOLD_SET_PATH,
        "retention/managed-delta-holds/v1/current.json"
    );
    assert_eq!(
        ENROLLMENT_PATH,
        "retention/managed-delta-holds/v1/enrollment.json"
    );
    for path in [HOLD_SET_PATH, ENROLLMENT_PATH] {
        ScopedStorage::validate_path(path).unwrap();
        assert!(!path.starts_with("retention/managed-delta/"));
    }
}

#[test]
fn every_vector_has_its_digest_and_both_encoders_agree() {
    let sums = sums();
    assert_eq!(sums.len(), 20);
    for (name, digest) in sums {
        let bytes = vector(&name);
        assert_eq!(sha256_hex(&bytes), digest, "{name}");
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(canonical(&value).unwrap(), bytes, "{name}");
        assert_eq!(serde_jcs::to_vec(&value).unwrap(), bytes, "{name}");
        // The typed records must agree too, not only the generic tree.
        if name.starts_with("enrollment-memory") {
            let record = Enrollment::decode(&bytes, &storage()).unwrap();
            assert_eq!(serde_jcs::to_vec(&record).unwrap(), bytes, "{name}");
        } else if name.starts_with("intent-") {
            let record: ArmedHoldPublicationIntent = decode_canonical(&bytes, 256 * 1024).unwrap();
            record.validate().unwrap();
            assert_eq!(canonical(&record).unwrap(), bytes, "{name}");
            assert_eq!(serde_jcs::to_vec(&record).unwrap(), bytes, "{name}");
        } else if !name.starts_with("enrollment-") {
            let record = stored(&name);
            let encoded = record.encode(&enrollment(), &storage()).unwrap();
            assert_eq!(encoded, bytes, "{name}");
            assert_eq!(serde_jcs::to_vec(&record).unwrap(), bytes, "{name}");
        }
    }
}

#[test]
fn published_enrollment_and_genesis_bytes_are_unchanged() {
    let enrolled = vector("enrollment-memory.json");
    assert_eq!(enrolled.len(), 288);
    assert_eq!(
        sha256_hex(&enrolled),
        "6ff175f8872b0be7230106975edcc42e9d0e9e20a2960aad0c1f0ef045374c0c"
    );
    assert_eq!(enrollment().encode(&storage()).unwrap(), enrolled);

    let first = genesis(&enrollment())
        .encode(&enrollment(), &storage())
        .unwrap();
    assert_eq!(first, vector("01-genesis.json"));
    assert_eq!(first.len(), 554);
    assert_eq!(
        sha256_hex(&first),
        "79de3e982b09442bb9adb73559dfa59c0838d7eb95fce7fc4b453a8ec6ad84ab"
    );
}

#[track_caller]
fn assert_builds(draft: Draft, name: &str) -> HoldSet {
    let set = draft.finish().unwrap();
    let bytes = set.encode(&enrollment(), &storage()).unwrap();
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        String::from_utf8(vector(name)).unwrap(),
        "{name}"
    );
    set
}

/// The stored bytes come from an independent encoder. These transitions must reach them.
#[test]
fn lifecycle_reaches_every_stored_hold_set() {
    let entry = s1();
    let mut draft = Draft::new(&genesis(&enrollment()), 10_000, 2, 12);
    draft.acquire(FLOW, flow_owner(), "flow-acquire", 300_000, &entry);
    draft.acquire(NAMED, named_owner(), "named-acquire", HOUR, &entry);
    let two_owners = assert_builds(draft, "02-two-owners.json");

    let mut draft = Draft::new(&two_owners, 60_000, 3, 13);
    draft.renew(NAMED, "named-renew-1", 2 * HOUR);
    let renewed = assert_builds(draft, "03-renewed.json");

    let mut draft = Draft::new(&renewed, 120_000, 4, 14);
    draft.release(FLOW, "flow-release");
    let released = assert_builds(draft, "04-released.json");

    // The named hold expires at exactly this floor and takes the last descriptor along.
    let compacted = assert_builds(
        Draft::new(&released, 2 * HOUR + 60_000, 6, 16),
        "06-compacted.json",
    );
    assert!(compacted.holds.is_empty() && compacted.descriptors.is_empty());
    assert_eq!(compacted.receipts.len(), 1);

    let mut draft = Draft::new(&renewed, 120_000, 15, 14);
    for number in 0..32 {
        let id = format!("hold_{}", ulid(60 + number));
        let name = format!("member-{number}");
        draft.acquire(&id, flow_owner(), &name, 300_000, &entry);
    }
    assert_builds(draft, "14-full-batch.json");

    let late = assert_builds(Draft::new(&renewed, HOUR, 8, 18), "08-late-commit.json");
    assert_eq!(
        late.receipts[0].retain_until_ms,
        START + HOUR + 4000 + 300_000
    );

    let mut draft = Draft::new(&renewed, 120_000, 10, 19);
    draft.abandon_key("lost-acquire");
    assert_builds(draft, "09-abandoned-key.json");

    let mut draft = Draft::new(&renewed, 120_000, 11, 20);
    draft
        .abandon(NAMED, &label("body:named-acquire"), 0)
        .unwrap();
    assert_builds(draft, "10-abandoned-hold.json");

    let mut draft = Draft::new(&late, HOUR + 10_000, 12, 21);
    draft
        .abandon(NAMED, &label("body:named-acquire"), START + 609_000)
        .unwrap();
    assert_builds(draft, "11-abandoned-late.json");

    let mut draft = Draft::new(&renewed, 120_000, 13, 22);
    draft.renew(NAMED, "named-renew-2", 2 * HOUR);
    let ceiling = assert_builds(draft, "12-renewal-ceiling.json");
    let drained = assert_builds(
        Draft::new(&ceiling, 700_000, 14, 23),
        "12-renewal-ceiling-compacted.json",
    );
    assert_eq!(drained.receipts.len(), 1);
}

#[test]
fn late_abandon_with_another_duration_changes_nothing() {
    let late = stored("08-late-commit.json");
    let mut draft = Draft::new(&late, HOUR + 10_000, 12, 21);
    let before = canonical(&draft.set).unwrap();
    let refused = draft.abandon(NAMED, &label("body:named-acquire:other-duration"), START);
    assert!(matches!(
        refused,
        Err(CatalogError::PreconditionFailed { .. })
    ));
    assert_eq!(canonical(&draft.set).unwrap(), before);
    assert!(draft.members.is_empty());
    draft
        .abandon(NAMED, &label("body:named-acquire"), START + 609_000)
        .unwrap();
    assert_builds(draft, "11-abandoned-late.json");
}

fn intent(name: &str) -> ArmedHoldPublicationIntent {
    decode_canonical(&vector(name), 256 * 1024).unwrap()
}

/// Recovery accepts a candidate only if its new receipts are exactly the armed members.
#[test]
fn every_intent_names_a_stored_candidate_with_exactly_its_members() {
    let sums = sums();
    let predecessor = stored("03-renewed.json");
    let names = sums.keys().filter(|name| name.starts_with("intent-"));
    let mut largest = 0;
    for name in names {
        let intent = intent(name);
        let find = |planned: &PlannedHoldSet| {
            let file = sums.iter().find(|(_, digest)| **digest == planned.sha256);
            let (file, _) = file.unwrap();
            let set = stored(file);
            assert_eq!(set.publication_id, planned.publication_id, "{name}");
            assert_eq!(vector(file).len() as u64, planned.byte_size, "{name}");
            set
        };
        let (candidate, barrier) = (find(&intent.candidate), find(&intent.barrier));
        let members = candidate
            .receipts
            .iter()
            .filter(|receipt| receipt.generation == candidate.generation)
            .map(|receipt| receipt.request_id.clone())
            .collect::<Vec<_>>();
        assert_eq!(members, intent.request_ids, "{name}");
        check_transition(
            &predecessor,
            &candidate,
            &intent.request_ids,
            intent.observed_ms,
        )
        .unwrap();
        assert_eq!(candidate.batch_id, barrier.batch_id, "{name}");
        assert_eq!(candidate.previous, barrier.previous, "{name}");
        assert_eq!(
            [candidate.time_floor_ms, barrier.time_floor_ms],
            [intent.time_floor_ms; 2],
            "{name}"
        );
        largest = largest.max(members.len());
    }
    assert_eq!(largest, 32);
}

#[test]
fn barriers_and_intents_keep_every_integer_portable() {
    let above = "above 2^53 - 1";
    let mut last = intent("intent-sweep.json");
    last.observed_ms = MAX_INTEGER;
    last.validate().unwrap();
    last.observed_ms += 1;
    assert_refused(last.validate(), above);

    let build = |generation, observed_ms| {
        let mut predecessor = stored("03-renewed.json");
        for receipt in &mut predecessor.receipts {
            if receipt.generation == predecessor.generation {
                receipt.generation = generation;
            }
        }
        predecessor.generation = generation;
        barrier(
            &predecessor,
            &PlannedPublication {
                publication_id: &ulid(7),
                batch_id: &ulid(14),
                time_floor_ms: predecessor.time_floor_ms,
                observed_ms,
            },
            &storage(),
        )
    };
    let latest = MAX_INTEGER - RECEIPT_TAIL_MS;
    let set = build(MAX_INTEGER - 1, latest).unwrap();
    assert_eq!(set.generation, MAX_INTEGER);
    let raised = set.receipts.iter().map(|row| row.retain_until_ms).max();
    assert_eq!(raised, Some(MAX_INTEGER));
    assert_refused(build(MAX_INTEGER - 1, latest + 1), above);
    assert_refused(build(MAX_INTEGER, latest), above);
}

#[test]
fn barriers_are_rebuilt_byte_for_byte_from_stored_evidence() {
    let predecessor = vector("03-renewed.json");
    for (intent_name, batch, candidate, expected) in [
        (
            "intent-release.json",
            14,
            "04-released.json",
            "07-barrier.json",
        ),
        (
            "intent-sweep.json",
            18,
            "08-late-commit.json",
            "08-late-commit-barrier.json",
        ),
    ] {
        let intent = intent(intent_name);
        let planned = |name: &str| PlannedHoldSet {
            publication_id: stored(name).publication_id,
            sha256: sha256_hex(&vector(name)),
            byte_size: vector(name).len() as u64,
        };
        assert_eq!(intent.candidate, planned(candidate));
        assert_eq!(intent.barrier, planned(expected));
        let rebuild = |bytes: &[u8], settled: &str, batch: u32, intent: &_| {
            rebuild_barrier(
                bytes,
                settled,
                &ulid(batch),
                intent,
                &enrollment(),
                &storage(),
            )
        };
        let settled = sha256_hex(&predecessor);
        assert_eq!(
            rebuild(&predecessor, &settled, batch, &intent).unwrap(),
            vector(expected)
        );
        assert_eq!(stored(expected).holds, stored("03-renewed.json").holds);

        assert_refused(
            rebuild(&predecessor, &label("other"), batch, &intent),
            "not the settled hold set",
        );
        assert_refused(
            rebuild(&predecessor, &settled, batch + 1, &intent),
            "differs from the armed intent",
        );
        let edits: [Change<ArmedHoldPublicationIntent>; 4] = [
            |intent| intent.observed_ms += 10_000_000,
            |intent| intent.time_floor_ms -= 1,
            |intent| intent.barrier.byte_size += 1,
            |intent| intent.barrier.publication_id = ulid(99),
        ];
        for edit in edits {
            let mut changed = intent.clone();
            edit(&mut changed);
            assert_refused(
                rebuild(&predecessor, &settled, batch, &changed),
                "differs from the armed intent",
            );
        }
        let mut foreign = intent.clone();
        foreign.enrollment_sha256 = label("other");
        assert_refused(
            rebuild(&predecessor, &settled, batch, &foreign),
            "another enrollment",
        );
    }
}

#[test]
fn barrier_refuses_a_time_before_its_predecessor() {
    let predecessor = stored("03-renewed.json");
    let build = |time_floor_ms, observed_ms| {
        barrier(
            &predecessor,
            &PlannedPublication {
                publication_id: &ulid(7),
                batch_id: &ulid(14),
                time_floor_ms,
                observed_ms,
            },
            &storage(),
        )
    };
    let floor = predecessor.time_floor_ms;
    build(floor, floor).unwrap();
    assert_refused(build(floor - 1, floor), "does not follow");
    assert_refused(build(floor + 1, floor), "does not follow");
    assert_refused(build(floor, u64::MAX), "above 2^53 - 1");
}

#[test]
fn intent_members_and_escaped_etag_have_their_exact_sizes() {
    let members = intent("intent-32-members.json");
    assert_eq!(members.request_ids.len(), 32);
    let escaped = intent("intent-escaped-etag.json");
    assert_eq!(escaped.predecessor_etag.len(), 1024);
    // Every one of the 1,024 characters needs an escape.
    let plain = vector("intent-release.json").len() - r#"\"etag-03\""#.len();
    assert_eq!(vector("intent-escaped-etag.json").len(), plain + 2048);
}

#[test]
fn intent_refuses_every_invalid_envelope() {
    let cases: [(&str, Change<ArmedHoldPublicationIntent>); 17] = [
        ("unsupported", |intent| intent.intent_type.push('x')),
        ("unsupported", |intent| intent.version = 2),
        ("unsupported", |intent| intent.encoder.push('x')),
        ("predecessor", |intent| {
            intent.enrollment_sha256 = "AB".repeat(32);
        }),
        ("predecessor", |intent| intent.predecessor_etag.clear()),
        ("predecessor", |intent| {
            intent.predecessor_etag = "e".repeat(1025);
        }),
        ("predecessor", |intent| intent.predecessor_etag.push('\n')),
        ("predecessor", |intent| {
            intent.predecessor_etag.push('\u{e9}');
        }),
        ("two distinct", |intent| {
            intent.barrier.publication_id = intent.candidate.publication_id.clone();
        }),
        ("two distinct", |intent| {
            intent.barrier.sha256 = intent.candidate.sha256.clone();
        }),
        ("two distinct", |intent| intent.candidate.byte_size = 0),
        ("two distinct", |intent| {
            intent.barrier.byte_size = MAX_HOLD_SET_BYTES as u64 + 1;
        }),
        ("before its floor", |intent| {
            intent.observed_ms = intent.time_floor_ms - 1;
        }),
        ("members", |intent| intent.request_ids.push(label("33rd"))),
        ("members", |intent| intent.request_ids.reverse()),
        ("members", |intent| {
            intent.request_ids[1] = intent.request_ids[0].clone();
        }),
        ("members", |intent| intent.request_ids[0] = "short".into()),
    ];
    for (expected, change) in cases {
        let mut changed = intent("intent-32-members.json");
        changed.validate().unwrap();
        change(&mut changed);
        assert_refused(changed.validate(), expected);
    }
    let unknown = changed("intent-release.json", |value| value["note"] = json!(1));
    assert_refused(
        decode_canonical::<ArmedHoldPublicationIntent>(&unknown, 256 * 1024),
        "unknown field",
    );
}
