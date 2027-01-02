//! The exact epoch bytes of every version, and what each coordination path does with them.
#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Mutex;

use arco_core::canonical_json::to_canonical_bytes;
use arco_core::{ControlPlaneScope, IdentityStorage, MemoryBackend, ObjectMeta};
use serde_json::Value;

use super::*;
use crate::managed_delta_holds::ENROLLMENT_PATH;
use crate::managed_delta_holds::tests::workspace::{BUCKET, ENDPOINT};
use crate::state_store::control_mvp::VerifiedRetainedPointer;

const WITNESS_VECTORS: [&str; 3] = [
    "epoch-v4-idle.json",
    "epoch-v4-armed-restore.json",
    "epoch-v4-armed-pointer.json",
];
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
    let mut record = RetentionMutationEpochRecord::in_flight(
        epoch,
        "holder-01",
        operation_kind,
        operation_id,
        None,
    )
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
    assert_eq!(sums.len(), 11);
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
        ("epoch-v4-idle.json", 4),
        ("epoch-v4-armed-restore.json", 4),
        ("epoch-v4-armed-pointer.json", 4),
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

/// The witness of the vectors: hold set 03, as if it had been settled last.
fn witness() -> HoldSetWitness {
    let root = vector("03-renewed.json");
    let value: Value = serde_json::from_slice(&root).unwrap();
    HoldSetWitness {
        allocation_id: value["allocation_id"].as_str().unwrap().parse().unwrap(),
        generation: value["generation"].as_u64().unwrap(),
        publication_id: value["publication_id"].as_str().unwrap().into(),
        root_sha256: hex::encode(Sha256::digest(&root)),
    }
}

fn with_witness(record: RetentionMutationEpochRecord) -> RetentionMutationEpochRecord {
    RetentionMutationEpochRecord {
        hold_set_witness: Some(witness()),
        ..record
    }
    .with_derived_version()
}

#[test]
fn a_witness_makes_every_record_version_4() {
    let mut pointer = claimed(
        13,
        RetentionMutationKind::WorkspaceSnapshotFinalize,
        SNAPSHOT,
    );
    pointer.armed_retained_pointer = Some(pointer_intent());
    let mut restore = claimed(
        12,
        RetentionMutationKind::WorkspaceRestoreApply,
        "restore-apply-12",
    );
    restore.armed_restore_publication = Some(Box::new(restore_intent()));
    for (name, record) in [
        (
            "epoch-v4-idle.json",
            idle(claimed(10, RetentionMutationKind::ControlGc, "gc-10")),
        ),
        ("epoch-v4-armed-restore.json", restore),
        ("epoch-v4-armed-pointer.json", pointer),
    ] {
        let record = with_witness(record);
        assert_eq!(record.version, 4);
        assert_eq!(
            String::from_utf8(encode_record(&record).unwrap()).unwrap(),
            String::from_utf8(vector(name)).unwrap(),
            "{name}"
        );
        assert_eq!(decode_record(&vector(name)).unwrap(), record, "{name}");
    }
}

#[test]
fn a_claim_states_its_witness_and_settlement_keeps_it() {
    let claim = |witness| {
        RetentionMutationEpochRecord::in_flight(
            11,
            "holder-01",
            RetentionMutationKind::ControlGc,
            "gc-11",
            witness,
        )
        .unwrap()
    };
    assert_eq!(claim(None).version, 1);
    let record = claim(Some(witness()));
    assert_eq!(record.version, 4);
    let settled = record.completed().unwrap();
    assert_eq!(settled.version, 4);
    assert_eq!(settled.hold_set_witness, Some(witness()));
}

#[test]
fn version_4_requires_a_valid_witness_and_canonical_bytes() {
    for name in WITNESS_VECTORS {
        let removed = changed(name, |value| {
            value.as_object_mut().unwrap().remove("hold_set_witness");
        });
        assert_refused(&removed, "unsupported retention mutation epoch envelope");
        let null = changed(name, |value| value["hold_set_witness"] = Value::Null);
        assert_refused(&null, "unsupported retention mutation epoch envelope");

        for (field, replacement) in [
            (
                "allocation_id",
                Value::from("00000000-0000-0000-0000-000000000000"),
            ),
            ("generation", Value::from(0)),
            ("generation", Value::from(MAX_INTEGER + 1)),
            ("publication_id", Value::from("01arz3ndektsv4rrffq69g5003")),
            ("root_sha256", Value::from("AB".repeat(32))),
        ] {
            let bytes = changed(name, |value| {
                value["hold_set_witness"][field] = replacement;
            });
            assert_refused(&bytes, "invalid hold set witness");
        }
        let extra = changed(name, |value| {
            value["hold_set_witness"]["note"] = Value::from(1);
        });
        assert_refused(&extra, "unknown field `note`");
        let spelled = changed(name, |value| {
            let id = value["hold_set_witness"]["allocation_id"].as_str().unwrap();
            value["hold_set_witness"]["allocation_id"] = Value::from(id.to_uppercase());
        });
        assert_refused(&spelled, "not canonical");
        let huge = changed(name, |value| value["epoch"] = Value::from(MAX_INTEGER + 1));
        assert_refused(&huge, "outside 0 to 2^53 - 1");

        let value: Value = serde_json::from_slice(&vector(name)).unwrap();
        assert_refused(&serde_json::to_vec_pretty(&value).unwrap(), "not canonical");
        let mut padded = vector(name);
        padded.resize(ARMED_EPOCH_LIMIT + 1, b' ');
        assert_refused(&padded, "exceeds 256 KiB");
    }
}

/// Records every request except those for the lease. It can replace the epoch just before
/// a write, as a competing process would, and make the enrollment key unreadable.
#[derive(Debug, Default)]
struct Recorder {
    inner: MemoryBackend,
    requests: Mutex<Vec<String>>,
    competing_epoch: Mutex<Option<Bytes>>,
    enrollment_error: Mutex<Option<std::io::ErrorKind>>,
}

impl Recorder {
    fn note(&self, operation: &str, path: &str) {
        for (suffix, name) in [
            (RETENTION_MUTATION_EPOCH_PATH, "epoch"),
            (ENROLLMENT_PATH, "enrollment"),
        ] {
            if path.ends_with(suffix) {
                let request = format!("{operation} {name}");
                self.requests.lock().unwrap().push(request);
                return;
            }
        }
        assert!(path.ends_with(RETENTION_GC_LOCK_PATH), "{operation} {path}");
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.requests.lock().unwrap())
    }

    fn readable(&self, path: &str) -> arco_core::Result<()> {
        let error = *self.enrollment_error.lock().unwrap();
        match error {
            Some(kind) if path.ends_with(ENROLLMENT_PATH) => {
                Err(arco_core::Error::storage_with_source(
                    "enrollment is unreadable",
                    std::io::Error::from(kind),
                ))
            }
            _ => Ok(()),
        }
    }
}

#[async_trait::async_trait]
impl StorageBackend for Recorder {
    fn matches_r2_authority(&self, endpoint: &str, bucket: &str) -> bool {
        endpoint == ENDPOINT && bucket == BUCKET
    }
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.note("GET", path);
        self.readable(path)?;
        self.inner.get(path).await
    }
    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.note("GET", path);
        self.readable(path)?;
        self.inner.get_range(path, range).await
    }
    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.note("PUT", path);
        if path.ends_with(RETENTION_MUTATION_EPOCH_PATH) {
            let competing = self.competing_epoch.lock().unwrap().take();
            if let Some(competing) = competing {
                let none = WritePrecondition::None;
                self.inner.put(path, competing, none).await?;
            }
        }
        self.inner.put(path, bytes, condition).await
    }
    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.note("DELETE", path);
        self.inner.delete(path).await
    }
    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.note("LIST", prefix);
        self.inner.list(prefix).await
    }
    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.note("HEAD", path);
        self.readable(path)?;
        self.inner.head(path).await
    }
    async fn signed_url(
        &self,
        path: &str,
        expiry: std::time::Duration,
    ) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

fn workspace() -> (Arc<Recorder>, ScopedStorage) {
    let backend = Arc::new(Recorder::default());
    let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
    (backend, storage)
}

async fn store(storage: &RootStorage, path: &str, bytes: Vec<u8>) {
    storage
        .put_raw(path, bytes.into(), WritePrecondition::None)
        .await
        .unwrap();
}

async fn stored_bytes(storage: &RootStorage) -> Option<Bytes> {
    storage
        .head_raw(RETENTION_MUTATION_EPOCH_PATH)
        .await
        .unwrap()?;
    Some(
        storage
            .get_raw(RETENTION_MUTATION_EPOCH_PATH)
            .await
            .unwrap(),
    )
}

async fn stored(storage: &RootStorage) -> RetentionMutationEpochRecord {
    decode_record(&stored_bytes(storage).await.unwrap()).unwrap()
}

async fn lease<S: StorageBackend + Clone + 'static>(storage: &S) -> LockGuard<S> {
    DistributedLock::new(Arc::new(storage.clone()), RETENTION_GC_LOCK_PATH)
        .acquire(RETENTION_GC_LOCK_TTL, 1)
        .await
        .unwrap()
}

#[derive(Clone, Copy, Debug)]
enum Claim {
    Root,
    Workspace,
    MaintenanceRoot,
    Bounded,
}

impl Claim {
    const fn kind(self) -> RetentionMutationKind {
        match self {
            Self::Root => RetentionMutationKind::CatalogGc,
            Self::Workspace => RetentionMutationKind::WorkspaceRestoreApply,
            Self::MaintenanceRoot => RetentionMutationKind::MaintenanceRootPublish,
            Self::Bounded => RetentionMutationKind::ManagedDeltaReaderHold,
        }
    }

    async fn run(self, storage: &ScopedStorage) -> Result<RetentionMutationEpoch> {
        let root = RootStorage::from(storage.clone());
        let kind = self.kind();
        match self {
            Self::Root => {
                let mut guard = lease(&root).await;
                let claim = RetentionMutationEpoch::claim(root, &mut guard, kind, "claim").await;
                guard.release().await.unwrap();
                claim
            }
            Self::Workspace => {
                let mut guard = lease(storage).await;
                let claim = RetentionMutationEpoch::claim_workspace(
                    storage.clone(),
                    &mut guard,
                    kind,
                    "claim",
                )
                .await;
                guard.release().await.unwrap();
                claim
            }
            Self::MaintenanceRoot => {
                let mut guard = lease(&root).await;
                let claim =
                    RetentionMutationEpoch::claim_maintenance_root(root, &mut guard, "claim", None)
                        .await;
                guard.release().await.unwrap();
                claim
            }
            Self::Bounded => {
                let mut budget = WorkspaceIoBudget::new();
                let mut guard = budget
                    .acquire_retention_lock(storage.clone(), "claim")
                    .await
                    .unwrap();
                let claim = RetentionMutationEpoch::claim_bounded(
                    storage.clone(),
                    &mut guard,
                    kind,
                    "claim",
                    &mut budget,
                )
                .await;
                budget.release_retention_lock(guard).await.unwrap();
                claim
            }
        }
    }

    /// The exact requests of one claim, without those for the lease.
    fn requests(self, previous: bool, enrollment: Option<&'static str>) -> Vec<&'static str> {
        let mut requests = vec!["HEAD epoch"];
        if previous {
            requests.push("GET epoch");
            if matches!(self, Self::Bounded) {
                requests.push("HEAD epoch");
            }
        }
        requests.extend(enrollment);
        requests.push("PUT epoch");
        requests
    }
}

/// A claim makes exactly one request for the enrollment. With a witness it reads the floor.
/// Without one it requires absence, and refuses an enrolled workspace without writing.
async fn assert_claim(claim: Claim) {
    for (previous, number) in [
        (None, 1),
        (Some("epoch-v1-idle.json"), 8),
        (Some("epoch-v4-idle.json"), 11),
    ] {
        let has_witness = previous == Some("epoch-v4-idle.json");
        for enrolled in [false, true] {
            let case = format!("{claim:?} after {previous:?}, enrolled {enrolled}");
            let (backend, storage) = workspace();
            let root = RootStorage::from(storage.clone());
            if let Some(name) = previous {
                store(&root, RETENTION_MUTATION_EPOCH_PATH, vector(name)).await;
            }
            if enrolled {
                store(&root, ENROLLMENT_PATH, vector("enrollment-r2.json")).await;
            }
            let before = stored_bytes(&root).await;
            backend.take();

            let claimed = claim.run(&storage).await;
            let requests = backend.take();
            if enrolled != has_witness {
                let Err(error) = claimed else {
                    panic!("{case}: claimed");
                };
                // Never a deferral: the worker must report this as a failure.
                assert!(
                    matches!(&error, CatalogError::InvariantViolation { message }
                    if message.contains(if enrolled {
                        "enrolled for managed Delta holds"
                    } else {
                        "enrollment is missing"
                    })),
                    "{case}: {error}"
                );
                assert!(!requests.contains(&"PUT epoch".to_owned()), "{case}");
                assert_eq!(stored_bytes(&root).await, before, "{case}");
                continue;
            }
            let claimed = claimed.unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(
                requests,
                claim.requests(
                    previous.is_some(),
                    Some(if has_witness {
                        "GET enrollment"
                    } else {
                        "HEAD enrollment"
                    })
                ),
                "{case}"
            );
            let record = stored(&root).await;
            assert_eq!(record, claimed.record, "{case}");
            assert_eq!(record.epoch, number, "{case}");
            assert_eq!(record.operation_kind, claim.kind(), "{case}");
            assert_eq!(record.state, RetentionMutationState::InFlight, "{case}");
            assert_eq!(record.hold_set_witness, has_witness.then(witness), "{case}");
            assert_eq!(record.version, if has_witness { 4 } else { 1 }, "{case}");
        }
    }
}

#[tokio::test]
async fn claim_copies_the_witness_or_requires_no_enrollment() {
    assert_claim(Claim::Root).await;
}

#[tokio::test]
async fn claim_workspace_copies_the_witness_or_requires_no_enrollment() {
    assert_claim(Claim::Workspace).await;
}

#[tokio::test]
async fn claim_maintenance_root_copies_the_witness_or_requires_no_enrollment() {
    assert_claim(Claim::MaintenanceRoot).await;
}

#[tokio::test]
async fn claim_bounded_copies_the_witness_or_requires_no_enrollment() {
    assert_claim(Claim::Bounded).await;
}

/// A denied or failed enrollment request proves nothing about the enrollment. It is not
/// absence, so the claim ends before its write.
#[tokio::test]
async fn every_claim_fails_when_the_enrollment_is_unreadable() {
    use std::io::ErrorKind::{PermissionDenied, TimedOut};
    for claim in [
        Claim::Root,
        Claim::Workspace,
        Claim::MaintenanceRoot,
        Claim::Bounded,
    ] {
        for (previous, request) in [
            (None, "HEAD enrollment"),
            (Some("epoch-v1-idle.json"), "HEAD enrollment"),
            (Some("epoch-v4-idle.json"), "GET enrollment"),
        ] {
            for kind in [PermissionDenied, TimedOut] {
                let case = format!("{claim:?} after {previous:?}, {kind:?}");
                let (backend, storage) = workspace();
                let root = RootStorage::from(storage.clone());
                if let Some(name) = previous {
                    store(&root, RETENTION_MUTATION_EPOCH_PATH, vector(name)).await;
                }
                let before = stored_bytes(&root).await;
                *backend.enrollment_error.lock().unwrap() = Some(kind);
                backend.take();

                let Err(error) = claim.run(&storage).await else {
                    panic!("{case}: claimed");
                };
                assert!(
                    error.to_string().contains("enrollment is unreadable"),
                    "{case}: {error}"
                );
                let mut expected = claim.requests(previous.is_some(), Some(request));
                assert_eq!(expected.pop(), Some("PUT epoch"));
                assert_eq!(backend.take(), expected, "{case}");
                assert_eq!(stored_bytes(&root).await, before, "{case}");
            }
        }
    }
}

/// Row 6 of the truth table. The holder of an older epoch may finish after enrollment. A
/// replay with the same ID needs a fresh claim, so only the operator override settles it.
#[tokio::test]
async fn an_enrolled_maintenance_root_replay_needs_the_operator_override() {
    for holder_lives in [true, false] {
        let (backend, storage) = workspace();
        let root = RootStorage::from(storage.clone());
        let epoch = Claim::MaintenanceRoot.run(&storage).await.unwrap();
        store(&root, ENROLLMENT_PATH, vector("enrollment-r2.json")).await;
        make_stale_unless(holder_lives, &root).await;
        let before = stored_bytes(&root).await;
        backend.take();

        // The same operation ID as the epoch in flight.
        let Err(error) = Claim::MaintenanceRoot.run(&storage).await else {
            panic!("an enrolled workspace admitted a fresh claim");
        };
        assert!(
            matches!(&error, CatalogError::InvariantViolation { .. }),
            "{error}"
        );
        assert!(!backend.take().contains(&"PUT epoch".to_owned()));
        assert_eq!(stored_bytes(&root).await, before);

        if holder_lives {
            epoch.settle().await.unwrap();
        } else {
            recover_stale_retention_epoch(&root, "the holder is dead")
                .await
                .unwrap()
                .expect("recovered");
        }
        let record = stored(&root).await;
        assert_eq!((record.epoch, record.version, record.state), (1, 1, IDLE));
        // Now row 5: only provisioning may continue.
        assert!(Claim::MaintenanceRoot.run(&storage).await.is_err());
    }
}

async fn make_stale_unless(live: bool, storage: &RootStorage) {
    if !live {
        make_stale(storage).await;
    }
}

/// The bounded claim charges the enrollment request to its budget.
#[tokio::test]
async fn claim_bounded_admits_the_enrollment_request() {
    let operations = |name: &'static str| async move {
        let (_, storage) = workspace();
        let root = RootStorage::from(storage.clone());
        store(&root, RETENTION_MUTATION_EPOCH_PATH, vector(name)).await;
        if name.contains("v4") {
            store(&root, ENROLLMENT_PATH, vector("enrollment-r2.json")).await;
        }
        let mut budget = WorkspaceIoBudget::new();
        let mut guard = budget
            .acquire_retention_lock(storage.clone(), "claim")
            .await
            .unwrap();
        let before = budget.test_accounting().1;
        RetentionMutationEpoch::claim_bounded(
            storage,
            &mut guard,
            RetentionMutationKind::ManagedDeltaReaderHold,
            "claim",
            &mut budget,
        )
        .await
        .unwrap();
        budget.test_accounting().1 - before
    };
    // Three to read the epoch, one for the enrollment, one write, and three for each of
    // two lease renewals.
    for name in ["epoch-v1-idle.json", "epoch-v4-idle.json"] {
        assert_eq!(operations(name).await, 3 + 1 + 1 + 6, "{name}");
    }
}

/// An aged control GC epoch of an enrolled workspace is still settled. New work is not.
#[tokio::test]
async fn adoption_settles_the_older_operation_before_a_claim_is_refused() {
    let (_, storage) = workspace();
    let root = RootStorage::from(storage.clone());
    store(
        &root,
        RETENTION_MUTATION_EPOCH_PATH,
        vector("epoch-v1-claimed.json"),
    )
    .await;
    store(&root, ENROLLMENT_PATH, vector("enrollment-r2.json")).await;
    make_stale(&root).await;
    assert!(Claim::Root.run(&storage).await.is_err());
    let record = stored(&root).await;
    assert_eq!((record.epoch, record.version), (7, 1));
    assert_eq!(record.state, RetentionMutationState::Idle);
}

/// Dates the current in-flight epoch back beyond the adoption age.
async fn make_stale(storage: &RootStorage) {
    let mut record = stored(storage).await;
    record.started_at = wall_clock() - Duration::seconds(STALE_RECLAMATION_EPOCH_MIN_AGE_SECS * 2);
    store(
        storage,
        RETENTION_MUTATION_EPOCH_PATH,
        encode_record(&record).unwrap(),
    )
    .await;
}

fn metastore(backend: Arc<Recorder>) -> ScopedStorage {
    let scope = ControlPlaneScope::new("tenant", "metastore", "workspace").unwrap();
    ScopedStorage::new_metastore_scoped(backend, &scope).unwrap()
}

/// Identity and metastore roots have no hold set. They keep their exact requests.
#[tokio::test]
async fn other_roots_claim_without_an_enrollment_request() {
    for identity in [true, false] {
        let backend = Arc::new(Recorder::default());
        let root: RootStorage = if identity {
            IdentityStorage::new(backend.clone(), "tenant")
                .unwrap()
                .into()
        } else {
            metastore(backend.clone()).into()
        };
        let mut guard = lease(&root).await;
        for expected in [
            Claim::Root.requests(false, None),
            Claim::Root.requests(true, None),
        ] {
            backend.take();
            let epoch = RetentionMutationEpoch::claim(
                root.clone(),
                &mut guard,
                RetentionMutationKind::ControlGc,
                "claim",
            )
            .await
            .unwrap();
            assert_eq!(backend.take(), expected);
            epoch.settle().await.unwrap();
        }
        guard.release().await.unwrap();
    }
}

#[track_caller]
fn assert_wrong_scope<T>(result: Result<T>, case: &str) {
    let Err(error) = result else {
        panic!("{case}: version 4 was accepted");
    };
    assert!(
        error.to_string().contains("only a workspace epoch"),
        "{case}: {error}"
    );
}

#[tokio::test]
async fn every_caller_refuses_version_4_outside_a_workspace() {
    let ids = BTreeSet::from(["restore-apply-12".to_owned()]);
    let kind = RetentionMutationKind::WorkspaceRestoreApply;
    for identity in [true, false] {
        let backend = Arc::new(Recorder::default());
        let root: RootStorage = if identity {
            IdentityStorage::new(backend.clone(), "tenant")
                .unwrap()
                .into()
        } else {
            metastore(backend.clone()).into()
        };
        for name in WITNESS_VECTORS {
            let case = format!("{name}, identity {identity}");
            store(&root, RETENTION_MUTATION_EPOCH_PATH, vector(name)).await;
            let mut guard = lease(&root).await;
            assert_wrong_scope(
                RetentionMutationEpoch::claim(root.clone(), &mut guard, kind, "claim").await,
                &case,
            );
            assert_wrong_scope(
                RetentionMutationEpoch::terminal_match_is_in_flight(&root, kind, &ids).await,
                &case,
            );
            assert_wrong_scope(
                RetentionMutationEpoch::maintenance_root_submitted_before(
                    &root,
                    "job",
                    wall_clock(),
                    wall_clock(),
                )
                .await,
                &case,
            );
            assert_wrong_scope(
                RetentionMutationEpoch::settle_terminal_matching(
                    root.clone(),
                    &mut guard,
                    kind,
                    &ids,
                )
                .await,
                &case,
            );
            guard.release().await.unwrap();
            assert_wrong_scope(recover_stale_epoch(&root, "scope test").await, &case);
            assert_eq!(stored_bytes(&root).await.unwrap(), vector(name), "{case}");
        }

        // The readback after a lost settlement meets the same check.
        store(
            &root,
            RETENTION_MUTATION_EPOCH_PATH,
            encode_record(&claimed(12, kind, "restore-apply-12")).unwrap(),
        )
        .await;
        *backend.competing_epoch.lock().unwrap() = Some(vector("epoch-v4-idle.json").into());
        let mut guard = lease(&root).await;
        assert_wrong_scope(
            RetentionMutationEpoch::settle_terminal_matching(root.clone(), &mut guard, kind, &ids)
                .await,
            "readback",
        );
        guard.release().await.unwrap();
    }
}

/// The bounded path takes workspace storage, but its type also admits a metastore.
#[tokio::test]
async fn the_bounded_path_refuses_version_4_outside_a_workspace() {
    let storage = metastore(Arc::new(Recorder::default()));
    let root = RootStorage::from(storage.clone());
    store(
        &root,
        RETENTION_MUTATION_EPOCH_PATH,
        vector("epoch-v4-idle.json"),
    )
    .await;
    assert_wrong_scope(Claim::Bounded.run(&storage).await, "claim_bounded");
    assert_wrong_scope(
        settled_epoch_version(&storage, &mut WorkspaceIoBudget::new()).await,
        "settled_epoch_version",
    );
}

/// A workspace with a witness, and the lease and budget of its next operation.
/// The enrollment of the vectors with this floor.
fn with_floor(floor: u64) -> Vec<u8> {
    changed("enrollment-r2.json", |record| {
        record["epoch_floor"] = Value::from(floor);
    })
}

#[track_caller]
fn assert_foreign_epoch<T>(result: Result<T>, case: &str) {
    let Err(error) = result else {
        panic!("{case}: accepted an epoch at the floor");
    };
    assert!(
        matches!(&error, CatalogError::InvariantViolation { message }
            if message.contains("belongs to another enrollment")),
        "{case}: {error}"
    );
}

/// Row 13. Every claim raises the number, so a claim of an epoch at the floor would make it
/// look valid to the next one. The first valid number is one above the floor.
#[tokio::test]
async fn no_claim_raises_an_epoch_at_the_floor() {
    for claim in [
        Claim::Root,
        Claim::Workspace,
        Claim::MaintenanceRoot,
        Claim::Bounded,
    ] {
        for (floor, accepted) in [(11, false), (10, false), (9, true)] {
            let case = format!("{claim:?}, floor {floor}");
            let (_, storage) = workspace();
            let root = RootStorage::from(storage.clone());
            store(&root, ENROLLMENT_PATH, with_floor(floor)).await;
            let idle = vector("epoch-v4-idle.json");
            store(&root, RETENTION_MUTATION_EPOCH_PATH, idle.clone()).await;
            let claimed = claim.run(&storage).await;
            if accepted {
                let claimed = claimed.unwrap_or_else(|error| panic!("{case}: {error}"));
                claimed.settle().await.unwrap();
                assert_eq!(stored(&root).await.epoch, 11, "{case}");
            } else {
                assert_foreign_epoch(claimed, &case);
                assert_eq!(stored_bytes(&root).await.unwrap(), idle, "{case}");
            }
        }
    }
}

#[tokio::test]
async fn no_claim_accepts_the_witness_of_another_allocation() {
    let (_, storage) = workspace();
    let root = RootStorage::from(storage.clone());
    store(&root, ENROLLMENT_PATH, vector("enrollment-r2.json")).await;
    let foreign = changed("epoch-v4-idle.json", |epoch| {
        epoch["hold_set_witness"]["allocation_id"] =
            Value::from(uuid::Uuid::from_u128(7).to_string());
    });
    store(&root, RETENTION_MUTATION_EPOCH_PATH, foreign.clone()).await;
    for claim in [Claim::Root, Claim::Bounded] {
        assert_foreign_epoch(claim.run(&storage).await, &format!("{claim:?}"));
        assert_eq!(stored_bytes(&root).await.unwrap(), foreign);
    }
}

/// An epoch in flight is one above the number that its claim found. Settling it would turn a
/// number at the floor into a valid one.
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one list of every path that takes over an epoch"
)]
async fn no_recovery_settles_an_epoch_that_was_claimed_at_the_floor() {
    use RetentionMutationKind::{ControlGc, WorkspaceRestoreApply, WorkspaceSnapshotFinalize};
    let ids = BTreeSet::from(["dead".to_owned()]);
    let armed = with_witness(RetentionMutationEpochRecord {
        armed_restore_publication: Some(Box::new(restore_intent())),
        ..claimed(11, WorkspaceRestoreApply, "dead")
    });
    for (path, record) in [
        ("adopt", with_witness(claimed(11, ControlGc, "dead"))),
        ("override", with_witness(claimed(11, ControlGc, "dead"))),
        (
            "replay",
            with_witness(claimed(11, Claim::MaintenanceRoot.kind(), "claim")),
        ),
        (
            "terminal",
            with_witness(claimed(11, WorkspaceRestoreApply, "dead")),
        ),
        (
            "terminal bounded",
            with_witness(claimed(11, WorkspaceRestoreApply, "dead")),
        ),
        (
            "snapshot",
            with_witness(claimed(11, WorkspaceSnapshotFinalize, SNAPSHOT)),
        ),
        ("restore", armed),
    ] {
        for (floor, accepted) in [(10, false), (9, true)] {
            let case = format!("{path}, floor {floor}");
            let mut fixture = Enrolled::with_epoch(encode_record(&record).unwrap()).await;
            let root = fixture.root.clone();
            store(&root, ENROLLMENT_PATH, with_floor(floor)).await;
            make_stale(&root).await;
            let before = stored_bytes(&root).await;
            let storage = fixture.storage.clone();
            let (guard, budget) = (&mut fixture.guard, &mut fixture.budget);
            let result = match path {
                "adopt" | "override" | "replay" => {
                    fixture.guard.release().await.unwrap();
                    match path {
                        "adopt" => Claim::Root.run(&storage).await.map(|_| ()),
                        "replay" => Claim::MaintenanceRoot.run(&storage).await.map(|_| ()),
                        _ => recover_stale_retention_epoch(&root, "the holder is dead")
                            .await
                            .map(|recovered| assert!(recovered.is_some())),
                    }
                }
                "terminal" => RetentionMutationEpoch::settle_terminal_matching_workspace(
                    storage,
                    guard,
                    WorkspaceRestoreApply,
                    &ids,
                )
                .await
                .map(|settled| assert!(settled)),
                "terminal bounded" => RetentionMutationEpoch::settle_terminal_matching_bounded(
                    &storage,
                    guard,
                    WorkspaceRestoreApply,
                    &ids,
                    budget,
                )
                .await
                .map(|settled| assert!(settled)),
                "snapshot" => {
                    RetentionMutationEpoch::load_snapshot_bounded(storage, SNAPSHOT, budget)
                        .await
                        .unwrap()
                        .unwrap()
                        .settle_recovered_snapshot_bounded(None, guard, budget)
                        .await
                }
                _ => {
                    let plan = format!("sha256:{}", "11".repeat(32));
                    RetentionMutationEpoch::load_armed_restore_bounded(storage, &ids, budget)
                        .await
                        .unwrap()
                        .unwrap()
                        .settle_recovered_restore_bounded(None, &plan, "dead", guard, budget)
                        .await
                }
            };
            if accepted {
                result.unwrap_or_else(|error| panic!("{case}: {error}"));
                assert_ne!(stored_bytes(&root).await, before, "{case}");
            } else {
                assert_foreign_epoch(result, &case);
                assert_eq!(stored_bytes(&root).await, before, "{case}");
            }
        }
    }
}

/// Every path that takes over an epoch writes a small record. That must not hide from the
/// next reader that the epoch was over the limit, which comes from no writer of this format.
#[tokio::test]
async fn no_path_replaces_an_oversized_workspace_epoch() {
    use RetentionMutationKind::{ControlGc, WorkspaceRestoreApply};
    let ids = BTreeSet::from(["dead".to_owned()]);
    let settled = idle(claimed(7, ControlGc, "dead"));
    let restore = claimed(7, WorkspaceRestoreApply, "dead");
    for (path, record) in [
        ("root", settled.clone()),
        ("workspace", settled.clone()),
        ("maintenance root", settled.clone()),
        ("bounded", settled),
        ("adopt", claimed(7, ControlGc, "dead")),
        ("override", claimed(7, ControlGc, "dead")),
        ("replay", claimed(7, Claim::MaintenanceRoot.kind(), "claim")),
        ("terminal", restore.clone()),
        ("terminal bounded", restore),
    ] {
        for (size, accepted) in [(ARMED_EPOCH_LIMIT, true), (ARMED_EPOCH_LIMIT + 1, false)] {
            let case = format!("{path}, {size} bytes");
            // The bounded paths refuse every layout but the canonical one, at any size.
            let accepted = accepted && !path.contains("bounded");
            let (_, storage) = workspace();
            let root = RootStorage::from(storage.clone());
            let epoch = encode_record(&record).unwrap();
            store(&root, RETENTION_MUTATION_EPOCH_PATH, epoch).await;
            if record.state == IN_FLIGHT {
                make_stale(&root).await;
            }
            let mut before = stored_bytes(&root).await.unwrap().to_vec();
            before.resize(size, b' ');
            store(&root, RETENTION_MUTATION_EPOCH_PATH, before.clone()).await;
            let result = match path {
                "root" | "adopt" => Claim::Root.run(&storage).await.map(|_| ()),
                "workspace" => Claim::Workspace.run(&storage).await.map(|_| ()),
                "maintenance root" | "replay" => {
                    Claim::MaintenanceRoot.run(&storage).await.map(|_| ())
                }
                "bounded" => Claim::Bounded.run(&storage).await.map(|_| ()),
                "override" => recover_stale_retention_epoch(&root, "the holder is dead")
                    .await
                    .map(|recovered| assert!(recovered.is_some())),
                "terminal" => RetentionMutationEpoch::settle_terminal_matching_workspace(
                    storage.clone(),
                    &mut lease(&storage).await,
                    WorkspaceRestoreApply,
                    &ids,
                )
                .await
                .map(|settled| assert!(settled)),
                _ => {
                    let mut budget = WorkspaceIoBudget::new();
                    let mut guard = budget
                        .acquire_retention_lock(storage.clone(), "terminal")
                        .await
                        .unwrap();
                    RetentionMutationEpoch::settle_terminal_matching_bounded(
                        &storage,
                        &mut guard,
                        WorkspaceRestoreApply,
                        &ids,
                        &mut budget,
                    )
                    .await
                    .map(|settled| assert!(settled))
                }
            };
            assert_eq!(result.is_ok(), accepted, "{case}: {result:?}");
            let kept = stored_bytes(&root).await.unwrap() == before;
            assert_eq!(kept, !accepted, "{case}");
        }
    }
}

/// The limit protects the hold set. Roots without one keep their behaviour.
#[tokio::test]
async fn an_oversized_epoch_of_another_root_is_still_claimed() {
    let root: RootStorage = IdentityStorage::new(Arc::new(MemoryBackend::new()), "tenant")
        .unwrap()
        .into();
    let mut epoch = vector("epoch-v1-idle.json");
    epoch.resize(ARMED_EPOCH_LIMIT + 1, b' ');
    store(&root, RETENTION_MUTATION_EPOCH_PATH, epoch).await;
    let mut guard = lease(&root).await;
    let kind = RetentionMutationKind::IdentityReferencePublish;
    let claim = RetentionMutationEpoch::claim(root.clone(), &mut guard, kind, "claim").await;
    claim.unwrap().settle().await.unwrap();
    guard.release().await.unwrap();
}

struct Enrolled {
    backend: Arc<Recorder>,
    storage: ScopedStorage,
    root: RootStorage,
    budget: WorkspaceIoBudget,
    guard: LockGuard<ScopedStorage>,
}

impl Enrolled {
    async fn new() -> Self {
        Self::with_epoch(vector("epoch-v4-idle.json")).await
    }

    async fn with_epoch(epoch: Vec<u8>) -> Self {
        let (backend, storage) = workspace();
        let root = RootStorage::from(storage.clone());
        store(&root, ENROLLMENT_PATH, vector("enrollment-r2.json")).await;
        store(&root, RETENTION_MUTATION_EPOCH_PATH, epoch).await;
        let mut budget = WorkspaceIoBudget::new();
        let guard = budget
            .acquire_retention_lock(storage.clone(), "path-test")
            .await
            .unwrap();
        Self {
            backend,
            storage,
            root,
            budget,
            guard,
        }
    }

    async fn claim(&mut self, kind: RetentionMutationKind, id: &str) -> RetentionMutationEpoch {
        RetentionMutationEpoch::claim_bounded(
            self.storage.clone(),
            &mut self.guard,
            kind,
            id,
            &mut self.budget,
        )
        .await
        .unwrap()
    }

    /// The stored epoch has the unchanged witness, and nothing else of an enrolled epoch
    /// was lost.
    async fn assert_kept(&self, state: RetentionMutationState, armed: bool) {
        let record = stored(&self.root).await;
        assert_eq!(record.hold_set_witness, Some(witness()));
        assert_eq!((record.version, record.state), (4, state));
        assert_eq!(record.has_armed_intent(), armed);
    }
}

const IDLE: RetentionMutationState = RetentionMutationState::Idle;
const IN_FLIGHT: RetentionMutationState = RetentionMutationState::InFlight;

#[tokio::test]
async fn settle_copies_the_witness() {
    let (_, storage) = workspace();
    let root = RootStorage::from(storage.clone());
    store(
        &root,
        RETENTION_MUTATION_EPOCH_PATH,
        vector("epoch-v4-idle.json"),
    )
    .await;
    store(&root, ENROLLMENT_PATH, vector("enrollment-r2.json")).await;
    let epoch = Claim::Root.run(&storage).await.unwrap();
    epoch.settle().await.unwrap();
    let record = stored(&root).await;
    assert_eq!((record.epoch, record.state), (11, IDLE));
    assert_eq!(record.hold_set_witness, Some(witness()));
}

#[tokio::test]
async fn settle_bounded_copies_the_witness() {
    let mut fixture = Enrolled::new().await;
    let epoch = fixture
        .claim(RetentionMutationKind::CatalogCheckpointPublish, "publish")
        .await;
    epoch
        .settle_bounded(&mut fixture.guard, &mut fixture.budget)
        .await
        .unwrap();
    fixture.assert_kept(IDLE, false).await;
}

#[tokio::test]
async fn adoption_of_a_stale_epoch_copies_the_witness() {
    let (_, storage) = workspace();
    let root = RootStorage::from(storage.clone());
    let dead = with_witness(claimed(11, RetentionMutationKind::ControlGc, "gc-11"));
    store(
        &root,
        RETENTION_MUTATION_EPOCH_PATH,
        encode_record(&dead).unwrap(),
    )
    .await;
    store(&root, ENROLLMENT_PATH, vector("enrollment-r2.json")).await;
    make_stale(&root).await;
    let previous = stored(&root).await;
    let version = storage
        .head_raw(RETENTION_MUTATION_EPOCH_PATH)
        .await
        .unwrap()
        .unwrap()
        .version;
    let guard = lease(&root).await;
    adopt_stale_reclamation_epoch(&root, &guard, &previous, &version, wall_clock())
        .await
        .unwrap()
        .expect("an aged control GC epoch is adopted");
    let settled = stored(&root).await;
    assert_eq!((settled.epoch, settled.state), (11, IDLE));
    assert_eq!(settled.hold_set_witness, Some(witness()));
    guard.release().await.unwrap();

    // The claim that follows copies it once more.
    let next = Claim::Root.run(&storage).await.unwrap();
    assert_eq!(next.record.epoch, 12);
    assert_eq!(next.record.hold_set_witness, Some(witness()));
}

#[tokio::test]
async fn terminal_settlement_copies_the_witness() {
    let kind = RetentionMutationKind::WorkspaceRestoreApply;
    let ids = BTreeSet::from(["terminal".to_owned()]);

    let mut fixture = Enrolled::new().await;
    fixture.claim(kind, "terminal").await;
    assert!(
        RetentionMutationEpoch::settle_terminal_matching_workspace(
            fixture.storage.clone(),
            &mut fixture.guard,
            kind,
            &ids,
        )
        .await
        .unwrap()
    );
    fixture.assert_kept(IDLE, false).await;

    fixture.claim(kind, "terminal").await;
    assert!(
        RetentionMutationEpoch::settle_terminal_matching_bounded(
            &fixture.storage,
            &mut fixture.guard,
            kind,
            &ids,
            &mut fixture.budget,
        )
        .await
        .unwrap()
    );
    fixture.assert_kept(IDLE, false).await;
}

/// A readback that shows the same settled operation with another witness proves nothing.
#[tokio::test]
async fn terminal_readback_requires_the_same_witness() {
    let kind = RetentionMutationKind::WorkspaceRestoreApply;
    let ids = BTreeSet::from(["terminal".to_owned()]);
    for same in [true, false] {
        let mut fixture = Enrolled::new().await;
        let epoch = fixture.claim(kind, "terminal").await;
        let mut settled = epoch.record.completed().unwrap();
        if !same {
            settled.hold_set_witness.as_mut().unwrap().generation += 1;
        }
        *fixture.backend.competing_epoch.lock().unwrap() =
            Some(encode_record(&settled).unwrap().into());
        let result = RetentionMutationEpoch::settle_terminal_matching_workspace(
            fixture.storage.clone(),
            &mut fixture.guard,
            kind,
            &ids,
        )
        .await;
        assert_eq!(result.is_ok(), same);
    }
}

#[tokio::test]
async fn publish_epoch_readback_requires_the_same_witness() {
    for same in [true, false] {
        let mut fixture = Enrolled::new().await;
        let epoch = fixture
            .claim(RetentionMutationKind::CatalogCheckpointPublish, "publish")
            .await;
        // Settlement uses the current time, so a fixed future time predicts its bytes.
        let started_at = wall_clock() + Duration::hours(1);
        let mut record = epoch.record;
        record.started_at = started_at;
        store(
            &fixture.root,
            RETENTION_MUTATION_EPOCH_PATH,
            encode_record(&record).unwrap(),
        )
        .await;
        let mut settled = record.completed().unwrap();
        if !same {
            settled.hold_set_witness.as_mut().unwrap().generation += 1;
        }
        let claimed_version = fixture
            .storage
            .head_raw(RETENTION_MUTATION_EPOCH_PATH)
            .await
            .unwrap()
            .unwrap()
            .version;
        *fixture.backend.competing_epoch.lock().unwrap() =
            Some(encode_record(&settled).unwrap().into());
        let result = RetentionMutationEpoch {
            storage: fixture.root.clone(),
            record,
            claimed_version,
            uncertain_mutation: false,
        }
        .settle_bounded(&mut fixture.guard, &mut fixture.budget)
        .await;
        assert_eq!(result.is_ok(), same, "{result:?}");
    }
}

#[tokio::test]
async fn the_operator_override_copies_the_witness() {
    for name in ["epoch-v4-armed-restore.json", "epoch-v4-armed-pointer.json"] {
        let fixture = Enrolled::with_epoch(vector(name)).await;
        let Enrolled { guard, root, .. } = fixture;
        guard.release().await.unwrap();
        recover_stale_retention_epoch(&root, "path test")
            .await
            .unwrap()
            .expect("recovered");
        let record = stored(&root).await;
        assert_eq!((record.version, record.state), (4, IDLE), "{name}");
        assert!(!record.has_armed_intent(), "{name}");
        assert_eq!(record.hold_set_witness, Some(witness()), "{name}");
    }
}

#[tokio::test]
async fn an_armed_restore_keeps_the_witness_until_it_is_settled() {
    let mut fixture = Enrolled::new().await;
    let mut epoch = fixture
        .claim(RetentionMutationKind::WorkspaceRestoreApply, "restore")
        .await;
    let mut mutation = epoch.begin_bounded_mutation();
    mutation
        .arm_restore_publication(restore_intent(), &mut fixture.guard, &mut fixture.budget)
        .await
        .unwrap();
    mutation.finish(Ok(())).unwrap();
    fixture.assert_kept(IN_FLIGHT, true).await;

    let recovered = RetentionMutationEpoch::load_armed_restore_bounded(
        fixture.storage.clone(),
        &BTreeSet::from(["restore".to_owned()]),
        &mut fixture.budget,
    )
    .await
    .unwrap()
    .expect("armed restore");
    assert_eq!(recovered.record, epoch.record);
    recovered
        .settle_recovered_restore_bounded(
            None,
            &format!("sha256:{}", "11".repeat(32)),
            "restore",
            &mut fixture.guard,
            &mut fixture.budget,
        )
        .await
        .unwrap();
    fixture.assert_kept(IDLE, false).await;
}

#[tokio::test]
async fn an_armed_pointer_keeps_the_witness_until_it_is_cleared() {
    let mut fixture = Enrolled::new().await;
    let mut epoch = fixture
        .claim(RetentionMutationKind::WorkspaceSnapshotFinalize, SNAPSHOT)
        .await;
    epoch
        .arm_retained_pointer(pointer_intent(), &mut fixture.guard, &mut fixture.budget)
        .await
        .unwrap();
    fixture.assert_kept(IN_FLIGHT, true).await;
    epoch
        .refence_bounded(&mut fixture.guard, &mut fixture.budget)
        .await
        .unwrap();
    epoch
        .clear_retained_pointer(
            VerifiedRetainedPointer::for_epoch_test(&pointer_intent()),
            &mut fixture.guard,
            &mut fixture.budget,
        )
        .await
        .unwrap();
    fixture.assert_kept(IN_FLIGHT, false).await;
    epoch
        .settle_bounded(&mut fixture.guard, &mut fixture.budget)
        .await
        .unwrap();
    fixture.assert_kept(IDLE, false).await;
}

#[tokio::test]
async fn a_recovered_snapshot_copies_the_witness() {
    for armed in [false, true] {
        let mut fixture = Enrolled::new().await;
        let mut epoch = fixture
            .claim(RetentionMutationKind::WorkspaceSnapshotFinalize, SNAPSHOT)
            .await;
        if armed {
            epoch
                .arm_retained_pointer(pointer_intent(), &mut fixture.guard, &mut fixture.budget)
                .await
                .unwrap();
        }
        let recovered = RetentionMutationEpoch::load_snapshot_bounded(
            fixture.storage.clone(),
            SNAPSHOT,
            &mut fixture.budget,
        )
        .await
        .unwrap()
        .expect("snapshot epoch");
        assert_eq!(recovered.record, epoch.record);
        let proof = armed.then(|| crate::state_store::VerifiedRetainedSource {
            pointer: VerifiedRetainedPointer::for_epoch_test(&pointer_intent()),
        });
        recovered
            .settle_recovered_snapshot_bounded(proof, &mut fixture.guard, &mut fixture.budget)
            .await
            .unwrap();
        fixture.assert_kept(IDLE, false).await;
    }
}

/// The read-only checks see a version 4 epoch through the same decoder.
#[tokio::test]
async fn read_only_checks_accept_an_enrolled_epoch() {
    let mut fixture = Enrolled::new().await;
    settled_epoch_version(&fixture.storage, &mut fixture.budget)
        .await
        .unwrap();
    RetentionMutationEpoch::gc_dry_run_epoch_version_bounded(&fixture.storage, &mut fixture.budget)
        .await
        .unwrap()
        .expect("version");
    let kind = RetentionMutationKind::MaintenanceRootPublish;
    let epoch = fixture.claim(kind, "job").await;
    let ids = BTreeSet::from(["job".to_owned()]);
    assert!(
        RetentionMutationEpoch::terminal_match_is_in_flight(&fixture.root, kind, &ids)
            .await
            .unwrap()
    );
    assert!(
        RetentionMutationEpoch::terminal_match_is_in_flight_bounded(
            &fixture.storage,
            kind,
            &ids,
            &mut fixture.budget,
        )
        .await
        .unwrap()
    );
    let started = epoch.record.started_at;
    assert!(
        RetentionMutationEpoch::maintenance_root_submitted_before(
            &fixture.root,
            "job",
            started,
            started + Duration::seconds(1),
        )
        .await
        .unwrap()
    );
    assert!(
        settled_epoch_version(&fixture.storage, &mut fixture.budget)
            .await
            .is_err()
    );
}

const HOLD: RetentionMutationKind = RetentionMutationKind::ManagedDeltaHoldPublish;
const BATCH: &str = "01ARZ3NDEKTSV4RRFFQ69G5014";
const ARMED_HOLDS: [(&str, &str); 3] = [
    ("epoch-v4-armed-hold.json", "intent-release.json"),
    (
        "epoch-v4-armed-hold-32-members.json",
        "intent-32-members.json",
    ),
    (
        "epoch-v4-armed-hold-escaped-etag.json",
        "intent-escaped-etag.json",
    ),
];

fn hold_intent(name: &str) -> ArmedHoldPublicationIntent {
    serde_json::from_slice(&vector(name)).unwrap()
}

fn armed_hold(intent: ArmedHoldPublicationIntent) -> RetentionMutationEpochRecord {
    RetentionMutationEpochRecord {
        armed_hold_publication: Some(Box::new(intent)),
        ..with_witness(claimed(11, HOLD, BATCH))
    }
}

#[test]
fn hold_publications_have_their_exact_bytes() {
    let claim = with_witness(claimed(11, HOLD, BATCH));
    let mut cases = vec![("epoch-v4-claimed.json", claim)];
    for (name, intent) in ARMED_HOLDS {
        cases.push((name, armed_hold(hold_intent(intent))));
    }
    for (name, record) in cases {
        assert_eq!(
            String::from_utf8(encode_record(&record).unwrap()).unwrap(),
            String::from_utf8(vector(name)).unwrap(),
            "{name}"
        );
        assert_eq!(decode_record(&vector(name)).unwrap(), record, "{name}");
    }
}

#[test]
fn an_armed_hold_is_legal_only_in_its_own_in_flight_epoch() {
    const ALONE: &str =
        "hold publication intent requires an exclusive in-flight hold epoch with a witness";
    for (name, _) in ARMED_HOLDS {
        let idle = changed(name, |value| {
            value["state"] = "IDLE".into();
            value["completed_at"] = "2027-01-15T08:00:07Z".into();
        });
        assert_refused(&idle, ALONE);
        for kind in [
            "managed_delta_reader_hold",
            "workspace_snapshot_finalize",
            "workspace_restore_apply",
            "control_gc",
        ] {
            let other = changed(name, |value| value["operation_kind"] = kind.into());
            assert_refused(&other, ALONE);
        }
        for (other, field) in [
            ("epoch-v4-armed-pointer.json", "armed_retained_pointer"),
            ("epoch-v4-armed-restore.json", "armed_restore_publication"),
        ] {
            let second: Value = serde_json::from_slice(&vector(other)).unwrap();
            let both = changed(name, |value| value[field] = second[field].clone());
            assert!(decode_record(&both).is_err(), "{name} with {field}");
        }
        for version in [1, 2, 4] {
            let bare = changed(name, |value| {
                value.as_object_mut().unwrap().remove("hold_set_witness");
                value["version"] = version.into();
            });
            assert!(decode_record(&bare).is_err(), "{name} version {version}");
        }
    }
}

#[test]
fn an_armed_hold_must_have_a_valid_intent() {
    type Edit = fn(&mut Value);

    let name = "epoch-v4-armed-hold-32-members.json";
    let edit = |change: Edit| changed(name, |value| change(&mut value["armed_hold_publication"]));
    let cases: [(Edit, &str); 7] = [
        (
            |intent| intent["barrier"] = intent["candidate"].clone(),
            "two distinct",
        ),
        (
            |intent| {
                let extra = Value::from("ff".repeat(32));
                intent["request_ids"].as_array_mut().unwrap().push(extra);
            },
            "members",
        ),
        (
            |intent| intent["request_ids"].as_array_mut().unwrap().reverse(),
            "members",
        ),
        (
            |intent| intent["observed_ms"] = 1_799_999_999_999_u64.into(),
            "before its floor",
        ),
        (
            |intent| intent["observed_ms"] = (MAX_INTEGER + 1).into(),
            "above 2^53 - 1",
        ),
        (|intent| intent["version"] = 2.into(), "unsupported hold"),
        (|intent| intent["note"] = 1.into(), "unknown field `note`"),
    ];
    for (change, expected) in cases {
        assert_refused(&edit(change), expected);
    }
}

/// The operation ID is the batch ID of the root, so recovery can rebuild a legal barrier
/// only from a canonical ULID.
#[tokio::test]
async fn a_hold_publication_needs_a_canonical_ulid_as_its_operation() {
    const INVALID: &str = "hold publication needs a canonical ULID";
    let lowercase = BATCH.to_lowercase();
    for id in ["batch-1", lowercase.as_str()] {
        for name in ["epoch-v4-claimed.json", "epoch-v4-armed-hold.json"] {
            let bytes = changed(name, |value| value["operation_id"] = id.into());
            assert_refused(&bytes, INVALID);
        }
        let mut record = claimed(11, HOLD, BATCH);
        record.operation_id = id.to_owned();
        for record in [
            record.clone(),
            idle(record.clone()),
            with_witness(record.clone()),
        ] {
            let error = encode_record(&record).unwrap_err().to_string();
            assert!(error.contains(INVALID), "{id}: {error}");
        }

        let mut fixture = Enrolled::new().await;
        let before = stored_bytes(&fixture.root).await;
        let claim = RetentionMutationEpoch::claim_bounded(
            fixture.storage.clone(),
            &mut fixture.guard,
            HOLD,
            id,
            &mut fixture.budget,
        )
        .await;
        assert!(claim.is_err(), "{id} was claimed");
        assert_eq!(stored_bytes(&fixture.root).await, before);

        // Other kinds keep their free-form identifiers.
        let other = claimed(11, RetentionMutationKind::ManagedDeltaReaderHold, id);
        encode_record(&other).unwrap();
    }
}

/// An unarmed hold claim sent nothing. Each ordinary settlement may end it, but nothing
/// adopts it automatically.
#[tokio::test]
async fn an_unarmed_hold_claim_settles_and_keeps_the_witness() {
    let ids = BTreeSet::from([BATCH.to_owned()]);
    for path in ["settle", "bounded", "terminal", "override"] {
        let mut fixture = Enrolled::new().await;
        let epoch = fixture.claim(HOLD, BATCH).await;
        fixture.assert_kept(IN_FLIGHT, false).await;
        match path {
            "settle" => epoch.settle().await.unwrap(),
            "bounded" => epoch
                .settle_bounded(&mut fixture.guard, &mut fixture.budget)
                .await
                .unwrap(),
            "terminal" => assert!(
                RetentionMutationEpoch::settle_terminal_matching_bounded(
                    &fixture.storage,
                    &mut fixture.guard,
                    HOLD,
                    &ids,
                    &mut fixture.budget,
                )
                .await
                .unwrap()
            ),
            _ => {
                let root = fixture.root.clone();
                fixture.guard.release().await.unwrap();
                recover_stale_retention_epoch(&root, "nothing was sent")
                    .await
                    .unwrap()
                    .expect("recovered");
                let record = stored(&root).await;
                assert_eq!((record.version, record.state), (4, IDLE));
                assert_eq!(record.hold_set_witness, Some(witness()));
                continue;
            }
        }
        fixture.assert_kept(IDLE, false).await;
    }

    let (_, storage) = workspace();
    let root = RootStorage::from(storage.clone());
    store(
        &root,
        RETENTION_MUTATION_EPOCH_PATH,
        vector("epoch-v4-claimed.json"),
    )
    .await;
    store(&root, ENROLLMENT_PATH, vector("enrollment-r2.json")).await;
    make_stale(&root).await;
    let before = stored_bytes(&root).await;
    assert!(Claim::Root.run(&storage).await.is_err());
    assert_eq!(stored_bytes(&root).await, before);
}

/// Armed to claimed is forbidden, and armed to idle needs the recovery of PR 2. So no path
/// that exists today may change a single byte of an armed hold epoch.
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one list of every path that writes an epoch"
)]
async fn no_existing_path_changes_an_armed_hold() {
    let ids = BTreeSet::from([BATCH.to_owned()]);
    for (name, _) in ARMED_HOLDS {
        for path in [
            "settle",
            "settle_bounded",
            "settle_terminal_matching",
            "settle_terminal_matching_bounded",
            "claim",
            "claim_bounded",
            "claim_maintenance_root",
            "load_armed_restore",
            "load_snapshot",
            "arm_restore",
            "arm_pointer",
            "clear_pointer",
            "settle_recovered_restore",
            "settle_recovered_snapshot",
            "adopt",
            "override",
        ] {
            let case = format!("{path} on {name}");
            let fixture = Enrolled::with_epoch(vector(name)).await;
            make_stale(&fixture.root).await;
            let mut record = stored(&fixture.root).await;
            if path != "adopt" {
                // The caller holds the lease of the epoch, which is the strongest case.
                record.holder_id = fixture.guard.holder_id().into();
            }
            let before = Bytes::from(encode_record(&record).unwrap());
            store(
                &fixture.root,
                RETENTION_MUTATION_EPOCH_PATH,
                before.to_vec(),
            )
            .await;
            let version = fixture
                .root
                .head_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .unwrap()
                .unwrap()
                .version;
            let mut epoch = RetentionMutationEpoch {
                storage: fixture.root.clone(),
                record: record.clone(),
                claimed_version: version.clone(),
                uncertain_mutation: false,
            };
            assert!(!epoch.can_settle_bounded(), "{case}");
            let Enrolled {
                storage,
                root,
                mut budget,
                mut guard,
                ..
            } = fixture;
            let refused = match path {
                "settle" => epoch.settle().await.is_err(),
                "settle_bounded" => epoch.settle_bounded(&mut guard, &mut budget).await.is_err(),
                "settle_terminal_matching" => {
                    RetentionMutationEpoch::settle_terminal_matching_workspace(
                        storage, &mut guard, HOLD, &ids,
                    )
                    .await
                    .is_err()
                }
                "settle_terminal_matching_bounded" => {
                    RetentionMutationEpoch::settle_terminal_matching_bounded(
                        &storage,
                        &mut guard,
                        HOLD,
                        &ids,
                        &mut budget,
                    )
                    .await
                    .is_err()
                }
                "claim" => {
                    RetentionMutationEpoch::claim_workspace(storage, &mut guard, HOLD, BATCH)
                        .await
                        .is_err()
                }
                "claim_bounded" => RetentionMutationEpoch::claim_bounded(
                    storage,
                    &mut guard,
                    HOLD,
                    BATCH,
                    &mut budget,
                )
                .await
                .is_err(),
                "claim_maintenance_root" => {
                    guard.release().await.unwrap();
                    let mut guard = lease(&root).await;
                    RetentionMutationEpoch::claim_maintenance_root(
                        root.clone(),
                        &mut guard,
                        BATCH,
                        None,
                    )
                    .await
                    .is_err()
                }
                "load_armed_restore" => {
                    RetentionMutationEpoch::load_armed_restore_bounded(storage, &ids, &mut budget)
                        .await
                        .unwrap()
                        .is_none()
                }
                "load_snapshot" => {
                    RetentionMutationEpoch::load_snapshot_bounded(storage, BATCH, &mut budget)
                        .await
                        .is_err()
                }
                "arm_restore" => epoch
                    .begin_bounded_mutation()
                    .arm_restore_publication(restore_intent(), &mut guard, &mut budget)
                    .await
                    .is_err(),
                "arm_pointer" => epoch
                    .arm_retained_pointer(pointer_intent(), &mut guard, &mut budget)
                    .await
                    .is_err(),
                "clear_pointer" => epoch
                    .clear_retained_pointer(
                        VerifiedRetainedPointer::for_epoch_test(&pointer_intent()),
                        &mut guard,
                        &mut budget,
                    )
                    .await
                    .is_err(),
                "settle_recovered_restore" => epoch
                    .settle_recovered_restore_bounded(
                        None,
                        &format!("sha256:{}", "11".repeat(32)),
                        BATCH,
                        &mut guard,
                        &mut budget,
                    )
                    .await
                    .is_err(),
                "settle_recovered_snapshot" => epoch
                    .settle_recovered_snapshot_bounded(None, &mut guard, &mut budget)
                    .await
                    .is_err(),
                "adopt" => {
                    guard.release().await.unwrap();
                    let guard = lease(&root).await;
                    adopt_stale_reclamation_epoch(&root, &guard, &record, &version, wall_clock())
                        .await
                        .unwrap()
                        .is_none()
                }
                _ => {
                    guard.release().await.unwrap();
                    let error = recover_stale_retention_epoch(&root, "operator")
                        .await
                        .unwrap_err()
                        .to_string();
                    assert!(error.contains("hold recovery"), "{case}: {error}");
                    true
                }
            };
            assert!(refused, "{case}");
            assert_eq!(stored_bytes(&root).await.unwrap(), before, "{case}");
        }
    }
}

/// Section 6 of the format documents these sizes.
#[test]
fn the_largest_hold_epochs_have_their_documented_sizes() {
    let record = |intent: Option<ArmedHoldPublicationIntent>| {
        let mut record = with_witness(claimed(MAX_INTEGER, HOLD, BATCH));
        record.holder_id = "h".repeat(128);
        record.started_at = time("2027-01-15T08:00:00.123456789Z");
        record.hold_set_witness.as_mut().unwrap().generation = MAX_INTEGER;
        record.armed_hold_publication = intent.map(Box::new);
        encode_record(&record).unwrap().len()
    };
    // Settlement adds the completion time.
    let mut settled = with_witness(claimed(MAX_INTEGER, HOLD, BATCH));
    settled.holder_id = "h".repeat(128);
    settled.started_at = time("2027-01-15T08:00:00.123456789Z");
    settled.hold_set_witness.as_mut().unwrap().generation = MAX_INTEGER;
    settled = idle(settled);
    settled.completed_at = Some(time("2027-01-15T08:00:07.123456789Z"));
    assert_eq!(encode_record(&settled).unwrap().len(), 659);
    let largest = |members: usize| {
        let mut intent = hold_intent("intent-escaped-etag.json");
        for planned in [&mut intent.candidate, &mut intent.barrier] {
            planned.byte_size = 1024 * 1024;
        }
        intent.time_floor_ms = MAX_INTEGER;
        intent.observed_ms = MAX_INTEGER;
        intent.request_ids = (0..members).map(|id| format!("{id:064x}")).collect();
        intent
    };
    assert_eq!(
        [
            record(None),
            record(Some(largest(0))),
            record(Some(largest(32)))
        ],
        [636, 3317, 5460]
    );
}

/// The epoch decoder of every binary before PR 1A, copied from commit ed305beec with its
/// intents as plain JSON. It ignores unknown fields and then checks the version.
mod released {
    use chrono::{DateTime, Utc};
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Kind {
        CatalogCheckpointPublish,
        WorkspaceSnapshotFinalize,
        WorkspaceSnapshotRetry,
        WorkspaceExportFinalize,
        WorkspaceExportRetry,
        WorkspaceRestoreApply,
        CatalogGc,
        ControlGc,
        IdentityReferencePublish,
        MaintenanceRootPublish,
        ManagedDeltaReaderHold,
        ManagedDeltaReaderHoldReclamation,
        CatalogRepair,
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "SCREAMING_SNAKE_CASE")]
    enum State {
        InFlight,
        Idle,
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[allow(clippy::struct_field_names, reason = "the stored field names")]
    pub struct Record {
        record_type: String,
        version: u32,
        epoch: u64,
        state: State,
        holder_id: String,
        operation_kind: Kind,
        operation_id: String,
        started_at: DateTime<Utc>,
        completed_at: Option<DateTime<Utc>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        armed_retained_pointer: Option<serde_json::Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        armed_restore_publication: Option<serde_json::Value>,
    }

    pub fn decode(bytes: &[u8]) -> Result<Record, String> {
        let record: Record = serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        let expected = if record.armed_restore_publication.is_some() {
            2
        } else {
            1
        };
        if record.record_type != "arco.retention_mutation_epoch" || record.version != expected {
            return Err("unsupported retention mutation epoch envelope".into());
        }
        Ok(record)
    }
}

/// Section 1 of the format: what an older kernel does with each epoch.
#[test]
fn a_released_kernel_reads_its_own_epochs_and_refuses_version_4() {
    for (name, outcome) in [
        ("epoch-v1-claimed.json", None),
        ("epoch-v1-idle.json", None),
        ("epoch-v1-armed-pointer.json", None),
        ("epoch-v2-armed-restore.json", None),
        ("epoch-v4-idle.json", Some("unsupported")),
        ("epoch-v4-armed-restore.json", Some("unsupported")),
        ("epoch-v4-armed-pointer.json", Some("unsupported")),
        ("epoch-v4-claimed.json", Some("unknown variant")),
        ("epoch-v4-armed-hold.json", Some("unknown variant")),
        (
            "epoch-v4-armed-hold-32-members.json",
            Some("unknown variant"),
        ),
        (
            "epoch-v4-armed-hold-escaped-etag.json",
            Some("unknown variant"),
        ),
    ] {
        match (released::decode(&vector(name)), outcome) {
            // Both directions of a rolling upgrade keep the bytes.
            (Ok(record), None) => {
                assert_eq!(serde_jcs::to_vec(&record).unwrap(), vector(name), "{name}");
            }
            (Err(error), Some(expected)) => {
                assert!(error.contains(expected), "{name}: {error}");
            }
            (result, _) => panic!("{name}: {result:?}"),
        }
    }
}
