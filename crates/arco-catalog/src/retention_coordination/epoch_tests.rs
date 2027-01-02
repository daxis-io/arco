//! The exact epoch bytes of every version, and what each coordination path does with them.
#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

use std::collections::BTreeMap;

use arco_core::canonical_json::to_canonical_bytes;
use serde_json::Value;

use super::*;

const SNAPSHOT: &str = "snap_01ARZ3NDEKTSV4RRFFQ69G5FAV";

fn vector(name: &str) -> Vec<u8> {
    let root = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/managed_delta_holds/v1"
    );
    std::fs::read(format!("{root}/{name}")).unwrap()
}

/// Digests of the epoch vectors. The record vectors beside them have their own list.
fn sums() -> BTreeMap<String, String> {
    String::from_utf8(vector("EPOCH_SHA256SUMS"))
        .unwrap()
        .lines()
        .map(|line| line.split_once("  ").unwrap())
        .map(|(digest, name)| (name.to_owned(), digest.to_owned()))
        .collect()
}

fn time(value: &str) -> DateTime<Utc> {
    value.parse().unwrap()
}

fn claimed(
    epoch: u64,
    operation_kind: RetentionMutationKind,
    operation_id: &str,
) -> RetentionMutationEpochRecord {
    let mut record =
        RetentionMutationEpochRecord::in_flight(epoch, "holder-01", operation_kind, operation_id)
            .unwrap();
    record.started_at = time("2027-01-15T08:00:00.123456Z");
    record
}

fn idle(mut record: RetentionMutationEpochRecord) -> RetentionMutationEpochRecord {
    record.state = RetentionMutationState::Idle;
    record.completed_at = Some(time("2027-01-15T08:00:07Z"));
    record
}

fn pointer_intent() -> ArmedRetainedPointerIntent {
    ArmedRetainedPointerIntent {
        intent_type: "arco.retained-source.pointer-intent".into(),
        version: 1,
        domain: "catalog".into(),
        pointer_path: "control/v1/domains/catalog/retained/v1/current.json".into(),
        reference_key_hex: "11".repeat(32),
        expected_pointer_json: "{}".into(),
        expected_pointer_raw_sha256: hex::encode(Sha256::digest(b"{}")),
        precondition: RetainedPointerIntentPrecondition::MatchesVersion {
            version: "\"etag-01\"".into(),
        },
    }
}

fn restore_intent() -> ArmedRestorePublicationIntent {
    ArmedRestorePublicationIntent {
        intent_type: "arco.restore.publication-intent".into(),
        version: 1,
        domain: "catalog".into(),
        plan_sha256: "11".repeat(32),
        owner_generation: 1,
        candidate_id: "22".repeat(32),
        prepared_path: format!(
            "control/v1/domains/catalog/restore/v7/{}/prepared.json",
            "22".repeat(32)
        ),
        prepared_sha256: "33".repeat(32),
        precondition: RetainedPointerIntentPrecondition::DoesNotExist {},
    }
}

/// The stored bytes come from an independent encoder. Released binaries wrote these.
#[test]
fn version_1_and_2_bytes_are_frozen() {
    let gc = claimed(7, RetentionMutationKind::ControlGc, "gc-07");
    let mut pointer = claimed(
        8,
        RetentionMutationKind::WorkspaceSnapshotFinalize,
        SNAPSHOT,
    );
    pointer.armed_retained_pointer = Some(pointer_intent());
    let mut restore = claimed(
        9,
        RetentionMutationKind::WorkspaceRestoreApply,
        "restore-apply-09",
    );
    restore.armed_restore_publication = Some(Box::new(restore_intent()));
    let restore = restore.with_derived_version();
    for (name, record) in [
        ("epoch-v1-claimed.json", gc.clone()),
        ("epoch-v1-idle.json", idle(gc)),
        ("epoch-v1-armed-pointer.json", pointer),
        ("epoch-v2-armed-restore.json", restore),
    ] {
        let bytes = vector(name);
        assert_eq!(
            String::from_utf8(encode_record(&record).unwrap()).unwrap(),
            String::from_utf8(bytes.clone()).unwrap(),
            "{name}"
        );
        assert_eq!(decode_record(&bytes).unwrap(), record, "{name}");
    }
}

#[test]
fn every_epoch_vector_has_its_digest_and_both_encoders_agree() {
    let sums = sums();
    assert_eq!(sums.len(), 4);
    for (name, digest) in sums {
        let bytes = vector(&name);
        assert_eq!(hex::encode(Sha256::digest(&bytes)), digest, "{name}");
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(to_canonical_bytes(&value).unwrap(), bytes, "{name}");
        let record = decode_record(&bytes).unwrap();
        assert_eq!(encode_record(&record).unwrap(), bytes, "{name}");
        assert_eq!(to_canonical_bytes(&record).unwrap(), bytes, "{name}");
    }
}

/// Today's reader accepts these bytes in any layout, so an upgrade must too.
#[test]
fn version_1_and_2_records_need_no_canonical_form() {
    for name in ["epoch-v1-idle.json", "epoch-v2-armed-restore.json"] {
        let value: Value = serde_json::from_slice(&vector(name)).unwrap();
        let pretty = serde_json::to_vec_pretty(&value).unwrap();
        assert_eq!(
            decode_record(&pretty).unwrap(),
            decode_record(&vector(name)).unwrap(),
            "{name}"
        );
    }
}

/// Changes one vector and keeps it canonical, so that only the change can be refused.
fn changed(name: &str, change: impl FnOnce(&mut Value)) -> Vec<u8> {
    let mut value = serde_json::from_slice(&vector(name)).unwrap();
    change(&mut value);
    to_canonical_bytes(&value).unwrap()
}

#[track_caller]
fn assert_refused(bytes: &[u8], expected: &str) {
    let error = decode_record(bytes).unwrap_err().to_string();
    assert!(error.contains(expected), "{error:?} lacks {expected:?}");
}

#[test]
fn unknown_fields_are_refused_in_every_version() {
    for name in sums().keys() {
        let unknown = changed(name, |value| value["note"] = Value::from(1));
        assert_refused(&unknown, "unknown field `note`");
    }
}

/// Draft #675 wrote version 3. Its records must never be read as another version.
#[test]
fn only_the_version_that_the_content_implies_is_accepted() {
    for (name, own) in [
        ("epoch-v1-idle.json", 1),
        ("epoch-v1-claimed.json", 1),
        ("epoch-v1-armed-pointer.json", 1),
        ("epoch-v2-armed-restore.json", 2),
    ] {
        for version in 0..=5 {
            let bytes = changed(name, |value| value["version"] = Value::from(version));
            if version == own {
                decode_record(&bytes).unwrap();
            } else {
                assert_refused(&bytes, "unsupported retention mutation epoch envelope");
            }
        }
    }
}

#[test]
fn the_version_follows_the_armed_restore() {
    let plain = claimed(
        9,
        RetentionMutationKind::WorkspaceRestoreApply,
        "restore-apply-09",
    );
    let armed = RetentionMutationEpochRecord {
        armed_restore_publication: Some(Box::new(restore_intent())),
        ..plain.clone()
    }
    .with_derived_version();
    assert_eq!(
        encode_record(&armed).unwrap(),
        vector("epoch-v2-armed-restore.json")
    );
    let cleared = RetentionMutationEpochRecord {
        armed_restore_publication: None,
        ..armed
    }
    .with_derived_version();
    assert_eq!(cleared, plain);
}
