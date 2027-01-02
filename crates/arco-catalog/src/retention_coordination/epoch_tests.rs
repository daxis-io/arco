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
    assert_eq!(sums.len(), 7);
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
/// a write, as a competing process would.
#[derive(Debug, Default)]
struct Recorder {
    inner: MemoryBackend,
    requests: Mutex<Vec<String>>,
    competing_epoch: Mutex<Option<Bytes>>,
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
}

#[async_trait::async_trait]
impl StorageBackend for Recorder {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.note("GET", path);
        self.inner.get(path).await
    }
    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.note("GET", path);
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
    fn requests(self, previous: bool, enrollment: bool) -> Vec<&'static str> {
        let mut requests = vec!["HEAD epoch"];
        if previous {
            requests.push("GET epoch");
            if matches!(self, Self::Bounded) {
                requests.push("HEAD epoch");
            }
        }
        if enrollment {
            requests.push("HEAD enrollment");
        }
        requests.push("PUT epoch");
        requests
    }
}

/// A claim copies the witness. Without one it makes exactly one more request, for the
/// enrollment, and refuses an enrolled workspace without writing.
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
                store(&root, ENROLLMENT_PATH, vector("enrollment-memory.json")).await;
            }
            let before = stored_bytes(&root).await;
            backend.take();

            let claimed = claim.run(&storage).await;
            let requests = backend.take();
            if enrolled && !has_witness {
                let Err(error) = claimed else {
                    panic!("{case}: claimed");
                };
                // Never a deferral: the worker must report this as a failure.
                assert!(
                    matches!(&error, CatalogError::InvariantViolation { message }
                        if message.contains("enrolled for managed Delta holds")),
                    "{case}: {error}"
                );
                assert!(!requests.contains(&"PUT epoch".to_owned()), "{case}");
                assert_eq!(stored_bytes(&root).await, before, "{case}");
                continue;
            }
            let claimed = claimed.unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(
                requests,
                claim.requests(previous.is_some(), !has_witness),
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

/// The bounded claim charges the enrollment request to its budget.
#[tokio::test]
async fn claim_bounded_admits_the_enrollment_request() {
    let operations = |name: &'static str| async move {
        let (_, storage) = workspace();
        let root = RootStorage::from(storage.clone());
        store(&root, RETENTION_MUTATION_EPOCH_PATH, vector(name)).await;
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
    let with_witness = operations("epoch-v4-idle.json").await;
    assert_eq!(operations("epoch-v1-idle.json").await, with_witness + 1);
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
    store(&root, ENROLLMENT_PATH, vector("enrollment-memory.json")).await;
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
            Claim::Root.requests(false, false),
            Claim::Root.requests(true, false),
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
