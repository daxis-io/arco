//! Each test proves one rule of the record.

use std::ops::Range;
use std::sync::{Arc, Mutex};

use arco_core::{ControlPlaneScope, MemoryBackend, ObjectMeta, StorageBackend};
use arco_worker_contract::PublicationOwnerEvidence;
use serde_json::json;
use tokio::sync::Barrier;

use super::*;
use crate::orchestration::callbacks::{ErrorCategory, TaskError, TaskMetrics, TaskOutput};
use crate::orchestration::events::OutputVisibilityUpdate;
use crate::orchestration::ledger::LedgerWriter;

const TENANT: &str = "tenant";
const WORKSPACE: &str = "workspace";
const ROW_VERSION: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
/// Text that a provider or a worker might send, and no error may repeat.
const SENSITIVE: &str = "sensitive";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// The write fails and stores nothing.
    Put(Refusal),
    /// The write is stored, but its answer is lost.
    PutAnswer,
    /// Every read fails.
    Read(Refusal),
    /// The write and every read fail, each in its own way.
    Both(Refusal, Refusal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    Outage,
    Denied,
    Unauthenticated,
    Unsupported,
}

impl Refusal {
    /// The errors that the object-store adapter returns.
    fn error(self) -> arco_core::Error {
        let path = SENSITIVE.to_string();
        let source = SENSITIVE.into();
        match self {
            Self::Outage => arco_core::Error::storage_with_source(
                "object store error",
                object_store::Error::Generic {
                    store: "test",
                    source,
                },
            ),
            Self::Denied => arco_core::Error::storage_with_source(
                "permission denied",
                object_store::Error::PermissionDenied { path, source },
            ),
            Self::Unauthenticated => arco_core::Error::storage_with_source(
                "unauthenticated",
                object_store::Error::Unauthenticated { path, source },
            ),
            Self::Unsupported => arco_core::Error::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            },
        }
    }
}

#[derive(Default)]
struct FaultyBackend {
    objects: MemoryBackend,
    fault: Mutex<Option<Fault>>,
    /// Every call that reached storage.
    calls: Mutex<Vec<String>>,
    /// Holds each write until all expected writers have arrived.
    writers: Option<Barrier>,
}

impl FaultyBackend {
    fn record(&self, call: String) {
        self.calls.lock().expect("calls").push(call);
    }

    fn set(&self, fault: Option<Fault>) {
        *self.fault.lock().expect("fault") = fault;
    }

    fn check_read(&self, path: &str) -> arco_core::Result<()> {
        self.record(format!("read {path}"));
        let fault = *self.fault.lock().expect("fault");
        match fault {
            Some(Fault::Read(refusal) | Fault::Both(_, refusal)) => Err(refusal.error()),
            _ => Ok(()),
        }
    }
}

#[async_trait::async_trait]
impl StorageBackend for FaultyBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.check_read(path)?;
        self.objects.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.check_read(path)?;
        self.objects.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.check_read(path)?;
        self.objects.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.record(format!("put {precondition:?} {path}"));
        if let Some(writers) = &self.writers {
            writers.wait().await;
        }
        let fault = *self.fault.lock().expect("fault");
        if let Some(Fault::Put(refusal) | Fault::Both(refusal, _)) = fault {
            return Err(refusal.error());
        }
        let result = self.objects.put(path, data, precondition).await?;
        if fault == Some(Fault::PutAnswer) {
            return Err(Refusal::Outage.error());
        }
        Ok(result)
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.objects.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.objects.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.check_read(path)?;
        self.objects.head(path).await
    }

    async fn signed_url(
        &self,
        path: &str,
        expiry: std::time::Duration,
    ) -> arco_core::Result<String> {
        self.objects.signed_url(path, expiry).await
    }
}

fn faulty_storage() -> (Arc<FaultyBackend>, ScopedStorage) {
    let backend = Arc::new(FaultyBackend::default());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scope");
    (backend, storage)
}

fn storage() -> ScopedStorage {
    faulty_storage().1
}

fn key() -> AttemptKey {
    AttemptKey {
        history_id: Ulid::from_parts(1, 1),
        run_id: "run".to_string(),
        task_key: "task".to_string(),
        attempt: 1,
        attempt_id: "attempt".to_string(),
    }
}

fn now() -> DateTime<Utc> {
    DateTime::from_timestamp(1_798_761_600, 123_456_789).expect("time")
}

/// A successful completion of `key`'s attempt, without an output.
fn completion(key: &AttemptKey) -> OrchestrationEventData {
    OrchestrationEventData::TaskCompletionRecorded {
        run_id: key.run_id.clone(),
        task_key: key.task_key.clone(),
        attempt: key.attempt,
        attempt_id: key.attempt_id.clone(),
        worker_id: "worker".to_string(),
        outcome: TaskOutcome::Succeeded,
        materialization_id: None,
        error_message: None,
        output: None,
        error: None,
        metrics: None,
        cancelled_during_phase: None,
        partial_progress_json: None,
        asset_key: None,
        partition_key: None,
        code_version: None,
        output_visibility: None,
    }
}

fn event(data: OrchestrationEventData) -> OrchestrationEvent {
    // A fixed time keeps the encoded length of an event predictable.
    OrchestrationEvent::new_with_timestamp(TENANT, WORKSPACE, data, now())
}

fn report(key: &AttemptKey) -> OrchestrationEvent {
    event(completion(key))
}

fn reported(event: &OrchestrationEvent) -> Decision {
    Decision::Reported(Box::new(event.clone()))
}

fn mark(component: ExpiryComponent) -> Decision {
    Decision::Expiring(ExpiringMark {
        component,
        observed_row_version: ROW_VERSION.to_string(),
        observed_last_heartbeat_at: None,
        heartbeat_timeout_sec: 300,
    })
}

fn output(publication: Option<PublicationDescriptor>) -> TaskOutput {
    TaskOutput {
        materialization_id: None,
        row_count: Some(3),
        byte_size: None,
        output_path: None,
        delta_table: None,
        delta_version: None,
        delta_partition: None,
        output_visibility_state: None,
        published_at: None,
        publish_error: None,
        publication,
    }
}

/// The payload that the server builds for a success with `publication`.
fn published(key: &AttemptKey, publication: &PublicationDescriptor) -> Value {
    let mut output = output(Some(publication.clone()));
    output.output_visibility_state = Some(TaskOutputVisibilityState::Pending);
    let visibility = pending(Some(publication.clone()));
    let changes = json!({"output": output, "output_visibility": visibility});
    serde_json::to_value(changed(&completion(key), &changes)).expect("serialize")
}

fn pending(publication: Option<PublicationDescriptor>) -> OutputVisibilityUpdate {
    OutputVisibilityUpdate {
        visibility_state: OutputVisibilityState::Pending,
        published_at: None,
        publish_error: None,
        publication,
    }
}

fn publication(path: &str) -> PublicationDescriptor {
    PublicationDescriptor::parquet_v1(path, "1", "a".repeat(64), 4)
}

/// `base` with some of its payload fields replaced. `null` removes a field.
fn changed(base: &OrchestrationEventData, changes: &Value) -> OrchestrationEventData {
    let mut data = serde_json::to_value(base).expect("serialize");
    let fields = data.as_object_mut().expect("object");
    for (name, value) in changes.as_object().expect("changes") {
        if value.is_null() {
            fields.remove(name);
        } else {
            fields.insert(name.clone(), value.clone());
        }
    }
    serde_json::from_value(data).expect("event data")
}

async fn stored_bytes(storage: &ScopedStorage, key: &AttemptKey) -> Option<Bytes> {
    match storage.get_raw(&key.path()).await {
        Ok(bytes) => Some(bytes),
        Err(arco_core::Error::NotFound(_)) => None,
        Err(error) => panic!("unexpected error: {error}"),
    }
}

async fn plant(storage: &ScopedStorage, key: &AttemptKey, bytes: impl Into<Bytes>) {
    storage
        .put_raw(&key.path(), bytes.into(), WritePrecondition::None)
        .await
        .expect("plant");
}

/// A record as written for `event`, as JSON.
fn document(storage: &ScopedStorage, key: &AttemptKey, event: &OrchestrationEvent) -> Value {
    let bytes = encode(storage, key, &reported(event), now()).expect("encode");
    serde_json::from_slice(&bytes).expect("JSON")
}

/// Stores `document` as canonical JSON, with the digest its event needs.
async fn plant_document(storage: &ScopedStorage, key: &AttemptKey, mut document: Value) {
    if let Some(saved) = document.pointer("/decision/reported/event") {
        let digest = sha256(&to_canonical_bytes(saved).expect("canonical"));
        document["decision"]["reported"]["event_sha256"] = json!(digest);
    }
    plant(
        storage,
        key,
        to_canonical_bytes(&document).expect("canonical"),
    )
    .await;
}

async fn read_class(storage: &ScopedStorage, key: &AttemptKey) -> &'static str {
    read(storage, key).await.expect_err("unusable").class()
}

/// Format version 1. These bytes must never change: records outlive the build
/// that wrote them. Neither they nor the digests come from this library.
const V1_KEY: &str =
    "claims/orchestration/attempts/00000000010000000000000001/run/task/attempt-1-attempt.json";
const V1_REPORTED: &str = concat!(
    r#"{"attempt":1,"attempt_id":"attempt","decision":{"reported":{"event":{"correlation_id":"r"#,
    r#"un","data":{"attempt":1,"attempt_id":"attempt","outcome":"succeeded","output":{"outputVi"#,
    r#"sibilityState":"PENDING","publication":{"byteSize":4,"checksumSha256":"aaaaaaaaaaaaaaaaa"#,
    r#"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","format":"parquet","manifestId":"sha256"#,
    r#":aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","objectPath":"outputs"#,
    r#"/run/task/attempt-1-attempt/part-00000.parquet","objectVersion":"1","schemaRef":"sha256:"#,
    r#"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa#parquet-schema","versio"#,
    r#"n":1},"rowCount":3},"output_visibility":{"publication":{"byteSize":4,"checksumSha256":"a"#,
    r#"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","format":"parquet","man"#,
    r#"ifestId":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","obje"#,
    r#"ctPath":"outputs/run/task/attempt-1-attempt/part-00000.parquet","objectVersion":"1","sch"#,
    r#"emaRef":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa#parquet"#,
    r#"-schema","version":1},"visibility_state":"pending"},"run_id":"run","task_key":"task","ty"#,
    r#"pe":"task_completion_recorded","worker_id":"worker"},"event_id":"01ARZ3NDEKTSV4RRFFQ69G5"#,
    r#"FAV","event_type":"TaskCompletionRecorded","event_version":1,"idempotency_key":"finished"#,
    r#":run:task:1","source":"arco-flow/tenant/workspace","tenant_id":"tenant","timestamp":"202"#,
    r#"7-01-01T00:00:00.123456789Z","workspace_id":"workspace"},"event_sha256":"00f51b180cc6a8c"#,
    r#"ebb8ab59b4380898c3119085f9805010c9c497d81c38aa6c6"}},"format_version":1,"history_id":"00"#,
    r#"000000010000000000000001","recorded_at":"2027-01-01T00:00:00.123456789Z","run_id":"run","#,
    r#""task_key":"task","tenant_id":"tenant","workspace_id":"workspace"}"#,
);
const V1_REPORTED_EVENT_SHA256: &str =
    "00f51b180cc6a8cebb8ab59b4380898c3119085f9805010c9c497d81c38aa6c6";
const V1_REPORTED_SHA256: &str = "4df210687630c0c1311642eaab0d9d374f41361ee44056c7df8ec6c0ac79c020";
const V1_EXPIRING: &str = concat!(
    r#"{"attempt":1,"attempt_id":"attempt","decision":{"expiring":{"component":"sweeper","heart"#,
    r#"beat_timeout_sec":300,"observed_last_heartbeat_at":"2026-12-31T23:55:00Z","observed_row_"#,
    r#"version":"01ARZ3NDEKTSV4RRFFQ69G5FAV"}},"format_version":1,"history_id":"000000000100000"#,
    r#"00000000001","recorded_at":"2027-01-01T00:00:00.123456789Z","run_id":"run","task_key":"t"#,
    r#"ask","tenant_id":"tenant","workspace_id":"workspace"}"#,
);
const V1_EXPIRING_SHA256: &str = "0fe1ee343c7f3fd0b339b094e719e3d5bef93db708a86e723e2cafa3dc55177d";

#[tokio::test]
async fn version_one_is_frozen() {
    let key = key();
    assert_eq!(key.path(), V1_KEY);
    let output = publication(&task_output_path("run", "task", 1, "attempt"));
    let event = OrchestrationEvent {
        event_id: ROW_VERSION.to_string(),
        ..event(serde_json::from_value(published(&key, &output)).expect("event data"))
    };
    assert_eq!(
        event_sha256(&event).as_deref(),
        Ok(V1_REPORTED_EVENT_SHA256)
    );
    let mark = ExpiringMark {
        component: ExpiryComponent::Sweeper,
        observed_row_version: ROW_VERSION.to_string(),
        observed_last_heartbeat_at: DateTime::from_timestamp(1_798_761_300, 0),
        heartbeat_timeout_sec: 300,
    };
    for (decision, literal, digest) in [
        (reported(&event), V1_REPORTED, V1_REPORTED_SHA256),
        (Decision::Expiring(mark), V1_EXPIRING, V1_EXPIRING_SHA256),
    ] {
        let storage = storage();
        let claim = create(&storage, &key, &decision, now()).await;
        assert!(matches!(claim, Ok(Claim::Won)), "{claim:?}");
        let stored = stored_bytes(&storage, &key).await.expect("stored");
        assert_eq!(std::str::from_utf8(&stored), Ok(literal));
        assert_eq!(sha256(&stored), digest);

        // A later build must still read what this one wrote.
        let storage = self::storage();
        plant(&storage, &key, literal).await;
        let record = read(&storage, &key).await.expect("valid").expect("stored");
        assert_eq!(record.recorded_at, now());
        match (record.decision, decision) {
            (Decision::Reported(read), Decision::Reported(written)) => {
                assert_eq!(event_sha256(&read), event_sha256(&written));
            }
            (Decision::Expiring(read), Decision::Expiring(written)) => assert_eq!(read, written),
            other => panic!("another decision: {other:?}"),
        }
    }
}

#[test]
fn different_attempts_never_share_a_key() {
    let names = ["a", "a/b", "@a", "@YQ", "", ".", "..", "a%2Fb", "é", "a\n"];
    let mut paths = std::collections::BTreeSet::new();
    for run_id in names {
        for task_key in names {
            for attempt_id in names {
                let path = AttemptKey {
                    run_id: run_id.to_string(),
                    task_key: task_key.to_string(),
                    attempt_id: attempt_id.to_string(),
                    ..key()
                }
                .path();
                ScopedStorage::validate_path(&path).expect("valid path");
                assert_eq!(path.split('/').count(), 7, "{path}");
                paths.insert(path);
            }
        }
    }
    assert_eq!(paths.len(), names.len().pow(3));
    for other in [
        AttemptKey {
            history_id: Ulid::from_parts(1, 2),
            ..key()
        },
        AttemptKey {
            attempt: 2,
            ..key()
        },
    ] {
        assert_ne!(other.path(), key().path());
    }
}

#[tokio::test]
async fn the_first_creator_wins_in_either_order() {
    let key = key();
    let report = report(&key);

    let storage = storage();
    let first = create(&storage, &key, &reported(&report), now()).await;
    assert!(matches!(first, Ok(Claim::Won)));
    let second = create(&storage, &key, &mark(ExpiryComponent::Sweeper), now()).await;
    let Ok(Claim::Lost(record)) = second else {
        panic!("the mark must lose: {second:?}");
    };
    let Decision::Reported(saved) = record.decision else {
        panic!("the report must decide");
    };
    assert_eq!(event_sha256(&saved).ok(), event_sha256(&report).ok());
    assert_eq!(record.recorded_at, now());

    let storage = self::storage();
    let first = create(&storage, &key, &mark(ExpiryComponent::Reconciler), now()).await;
    assert!(matches!(first, Ok(Claim::Won)));
    let second = create(&storage, &key, &reported(&report), now()).await;
    let Ok(Claim::Lost(record)) = second else {
        panic!("the report must lose: {second:?}");
    };
    let Decision::Expiring(stored) = record.decision else {
        panic!("the mark must decide");
    };
    assert_eq!(stored.component, ExpiryComponent::Reconciler);
    assert_eq!(stored.observed_last_heartbeat_at, None);
}

/// Both creators have passed every check of their own and reach storage before
/// either write is applied, so only the create-only condition can decide.
#[tokio::test]
async fn two_creators_at_the_write_boundary_have_one_winner() {
    let key = key();
    let report = reported(&report(&key));
    let mark = mark(ExpiryComponent::Sweeper);
    for report_first in [true, false] {
        let backend = Arc::new(FaultyBackend {
            writers: Some(Barrier::new(2)),
            ..FaultyBackend::default()
        });
        let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scope");
        let (first, second) = if report_first {
            (&report, &mark)
        } else {
            (&mark, &report)
        };
        let claims = tokio::join!(
            create(&storage, &key, first, now()),
            create(&storage, &key, second, now()),
        );
        let claims = [claims.0.expect("decided"), claims.1.expect("decided")];
        let won = claims.iter().filter(|claim| matches!(claim, Claim::Won));
        assert_eq!(won.count(), 1, "{claims:?}");

        let calls = backend.calls.lock().expect("calls").clone();
        let create = format!(
            "put DoesNotExist tenant={TENANT}/workspace={WORKSPACE}/{}",
            key.path()
        );
        assert_eq!(calls[..2], [create.clone(), create], "{calls:?}");
        assert!(
            calls[2..].iter().all(|call| call.starts_with("read ")),
            "{calls:?}"
        );
    }
}

/// Storage under a metastore root still names a workspace as its context.
#[tokio::test]
async fn only_a_workspace_root_can_hold_records() {
    let key = key();
    let backend = Arc::new(FaultyBackend::default());
    let scope = ControlPlaneScope::new(TENANT, WORKSPACE, "metastore").expect("scope");
    let metastore =
        ScopedStorage::new_metastore_scoped(backend.clone(), &scope).expect("metastore root");
    assert_eq!(metastore.workspace_id(), WORKSPACE);
    for decision in [reported(&report(&key)), mark(ExpiryComponent::Sweeper)] {
        let error = create(&metastore, &key, &decision, now()).await;
        assert_eq!(error.expect_err("refused").class(), "invalid");
    }
    assert_eq!(read_class(&metastore, &key).await, "invalid");
    assert_eq!(*backend.calls.lock().expect("calls"), Vec::<String>::new());
}

#[tokio::test]
async fn workspaces_on_one_backend_do_not_share_records() {
    let key = key();
    let backend = Arc::new(FaultyBackend::default());
    let [first, second] = [WORKSPACE, "other"]
        .map(|workspace| ScopedStorage::new(backend.clone(), TENANT, workspace).expect("scope"));
    for storage in [&first, &second] {
        assert!(read(storage, &key).await.expect("absent").is_none());
        let claim = create(storage, &key, &mark(ExpiryComponent::Sweeper), now()).await;
        assert!(matches!(claim, Ok(Claim::Won)), "{claim:?}");
    }
}

#[tokio::test]
async fn a_create_whose_answer_was_lost_is_recognised() {
    let key = key();
    let (backend, storage) = faulty_storage();
    let report = reported(&report(&key));
    backend.set(Some(Fault::PutAnswer));
    let claim = create(&storage, &key, &report, now()).await;
    assert!(matches!(claim, Ok(Claim::Won)), "{claim:?}");

    // The storage client can also repeat the create and be told of a conflict.
    backend.set(None);
    let claim = create(&storage, &key, &report, now()).await;
    assert!(matches!(claim, Ok(Claim::Won)), "{claim:?}");
}

#[tokio::test]
async fn a_failed_create_still_yields_to_an_existing_record() {
    let key = key();
    let (backend, storage) = faulty_storage();
    create(&storage, &key, &mark(ExpiryComponent::Sweeper), now())
        .await
        .expect("mark");
    backend.set(Some(Fault::Put(Refusal::Outage)));
    let claim = create(&storage, &key, &reported(&report(&key)), now()).await;
    assert!(matches!(claim, Ok(Claim::Lost(_))), "{claim:?}");
}

#[tokio::test]
async fn a_failed_create_without_a_record_decides_nothing() {
    let key = key();
    for (refusal, class) in [
        (Refusal::Outage, "outage"),
        (Refusal::Denied, "denied"),
        (Refusal::Unauthenticated, "denied"),
    ] {
        let (backend, storage) = faulty_storage();
        backend.set(Some(Fault::Put(refusal)));
        let error = create(&storage, &key, &reported(&report(&key)), now())
            .await
            .expect_err("undecided");
        assert_eq!(error.class(), class);
        assert_eq!(stored_bytes(&storage, &key).await, None);
    }
}

/// The error that a retry helps least is reported; the create wins a tie.
#[tokio::test]
async fn when_the_create_and_the_read_fail_the_lasting_problem_is_reported() {
    use Refusal::{Denied, Outage, Unauthenticated, Unsupported};
    let key = key();
    for (put, get, class) in [
        (Outage, Outage, "outage"),
        (Outage, Denied, "denied"),
        (Denied, Outage, "denied"),
        (Denied, Unauthenticated, "denied"),
        (Outage, Unsupported, "unsupported"),
        (Denied, Unsupported, "denied"),
        (Unsupported, Outage, "unsupported"),
    ] {
        let (backend, storage) = faulty_storage();
        backend.set(Some(Fault::Both(put, get)));
        let error = create(&storage, &key, &mark(ExpiryComponent::Sweeper), now()).await;
        assert_eq!(
            error.expect_err("undecided").class(),
            class,
            "{put:?} {get:?}"
        );
    }

    // A damaged record is a finding, so it also outranks the failed create.
    let (backend, storage) = faulty_storage();
    for damaged in [vec![b' '; MAX_RECORD_BYTES + 1], b"{".to_vec()] {
        plant(&storage, &key, damaged).await;
        backend.set(Some(Fault::Put(Denied)));
        let error = create(&storage, &key, &mark(ExpiryComponent::Sweeper), now()).await;
        assert_eq!(error.expect_err("damaged").class(), "corrupt");
        backend.set(None);
    }
}

#[test]
fn a_tie_keeps_the_error_of_the_create() {
    let (create, read) = (RecordError::Outage("create"), RecordError::Outage("read"));
    assert_eq!(RecordError::least_transient(create, read), create);
}

#[tokio::test]
async fn absent_outage_and_denied_are_told_apart() {
    let key = key();
    let (backend, storage) = faulty_storage();
    assert!(read(&storage, &key).await.expect("absent").is_none());
    for (refusal, class) in [
        (Refusal::Outage, "outage"),
        (Refusal::Denied, "denied"),
        (Refusal::Unauthenticated, "denied"),
        (Refusal::Unsupported, "unsupported"),
    ] {
        backend.set(Some(Fault::Read(refusal)));
        assert_eq!(read_class(&storage, &key).await, class);
    }
}

#[tokio::test]
async fn the_size_limit_covers_the_whole_record() {
    let key = key();
    let storage = storage();
    let sized = |length: usize| {
        event(changed(
            &completion(&key),
            &json!({"outcome": "failed", "error_message": "x".repeat(length)}),
        ))
    };
    let overhead = encode(&storage, &key, &reported(&sized(1)), now())
        .expect("encode")
        .len()
        - 1;
    let largest = MAX_RECORD_BYTES - overhead;

    let error = create(&storage, &key, &reported(&sized(largest + 1)), now())
        .await
        .expect_err("too large");
    assert!(matches!(error, RecordError::TooLarge(size) if size == MAX_RECORD_BYTES + 1));
    assert_eq!(stored_bytes(&storage, &key).await, None);

    create(&storage, &key, &reported(&sized(largest)), now())
        .await
        .expect("fits");
    let stored = stored_bytes(&storage, &key).await.expect("stored");
    assert_eq!(stored.len(), MAX_RECORD_BYTES);
    assert!(read(&storage, &key).await.expect("readable").is_some());
}

/// A report that is too large to save can still end its attempt: the server can
/// save a small failure of its own in its place, without a new record format.
#[tokio::test]
async fn a_final_refusal_fits_the_record_of_a_report() {
    let key = key();
    let storage = storage();
    let refusal = || {
        let error = TaskError {
            category: ErrorCategory::Configuration,
            message: "the completion report was refused: too large".to_string(),
            stack_trace: None,
            retryable: Some(false),
        };
        event(changed(
            &completion(&key),
            &json!({"outcome": "failed", "error_message": error.message, "error": error}),
        ))
    };
    let first = refusal();
    let claim = create(&storage, &key, &reported(&first), now()).await;
    assert!(matches!(claim, Ok(Claim::Won)), "{claim:?}");

    // A repeated refusal is a new event, and it finds the first one.
    let repeated = refusal();
    let claim = create(&storage, &key, &reported(&repeated), now()).await;
    let Ok(Claim::Lost(record)) = claim else {
        panic!("{claim:?}");
    };
    let Decision::Reported(stored) = record.decision else {
        panic!("{record:?}");
    };
    assert_eq!(stored.event_id, first.event_id);
    assert_eq!(compare_reports(&stored, &repeated), Ok(ReportMatch::Same));
    let OrchestrationEventData::TaskCompletionRecorded { error, .. } = &stored.data else {
        panic!("{stored:?}");
    };
    assert_eq!(
        error.as_ref().map(TaskError::effective_retryable),
        Some(false)
    );
}

/// A record that is valid in every other way is refused for one byte.
#[tokio::test]
async fn a_valid_record_over_the_limit_is_corrupt() {
    let key = key();
    let storage = storage();
    let sized = |length: usize| {
        let event = event(changed(
            &completion(&key),
            &json!({"outcome": "failed", "error_message": "x".repeat(length)}),
        ));
        encode_unbounded(&storage, &key, &reported(&event), now()).expect("encode")
    };
    let largest = MAX_RECORD_BYTES - (sized(1).len() - 1);

    plant(&storage, &key, sized(largest)).await;
    assert!(read(&storage, &key).await.expect("fits").is_some());

    let oversized = sized(largest + 1);
    assert_eq!(oversized.len(), MAX_RECORD_BYTES + 1);
    assert!(decode(&storage, &key, &oversized).is_ok());
    plant(&storage, &key, oversized).await;
    assert_eq!(read_class(&storage, &key).await, "corrupt");
}

#[tokio::test]
async fn the_digest_covers_the_bytes_the_ledger_stores() {
    let key = key();
    let storage = storage();
    let report = report(&key);
    LedgerWriter::new(storage.clone())
        .append(report.clone())
        .await
        .expect("append");
    let in_ledger = storage
        .get_raw(&LedgerWriter::event_path(&report))
        .await
        .expect("ledger event");
    let document = document(&storage, &key, &report);
    let recorded = &document["decision"]["reported"]["event_sha256"];
    assert_eq!(recorded, &json!(sha256(&in_ledger)));
    assert_eq!(recorded, &json!(event_sha256(&report).expect("digest")));
}

#[tokio::test]
async fn damaged_bytes_are_corrupt() {
    let key = key();
    let storage = storage();
    let document = document(&storage, &key, &report(&key));
    let canonical = to_canonical_bytes(&document).expect("canonical");

    let mut changed_event = document.clone();
    changed_event["decision"]["reported"]["event"]["data"]["worker_id"] = json!("other");
    let mut extra_field = document.clone();
    extra_field["extra"] = json!(1);
    let mut missing_version = document.clone();
    missing_version
        .as_object_mut()
        .expect("object")
        .remove("format_version");
    let mut unknown_decision = document.clone();
    unknown_decision["decision"] = json!({"unknown": {}});

    for (case, bytes) in [
        ("empty", Vec::new()),
        ("truncated", canonical[..canonical.len() - 1].to_vec()),
        (
            "spaces",
            serde_json::to_vec_pretty(&document).expect("JSON"),
        ),
        (
            "changed event",
            to_canonical_bytes(&changed_event).expect("canonical"),
        ),
        (
            "extra field",
            to_canonical_bytes(&extra_field).expect("canonical"),
        ),
        (
            "missing version",
            to_canonical_bytes(&missing_version).expect("canonical"),
        ),
        (
            "unknown decision",
            to_canonical_bytes(&unknown_decision).expect("canonical"),
        ),
    ] {
        plant(&storage, &key, bytes).await;
        assert_eq!(read_class(&storage, &key).await, "corrupt", "{case}");
    }

    // A damaged record also decides nothing for a later creator.
    let error = create(&storage, &key, &mark(ExpiryComponent::Sweeper), now())
        .await
        .expect_err("damaged");
    assert_eq!(error.class(), "corrupt");
}

#[tokio::test]
async fn another_format_version_is_unknown_whatever_it_contains() {
    let key = key();
    let storage = storage();
    plant(&storage, &key, r#"{"format_version": 2, "new": [1.5]}"#).await;
    let error = read(&storage, &key).await.expect_err("unknown");
    assert!(matches!(error, RecordError::UnknownVersion(2)), "{error:?}");
}

/// An event field that this build does not know must not be dropped silently.
#[tokio::test]
async fn an_event_with_an_unknown_field_needs_a_newer_build() {
    let key = key();
    let storage = storage();
    for pointer in ["/decision/reported/event", "/decision/reported/event/data"] {
        let mut document = document(&storage, &key, &report(&key));
        document.pointer_mut(pointer).expect("object")["new_field"] = json!("value");
        plant_document(&storage, &key, document).await;
        assert_eq!(
            read_class(&storage, &key).await,
            "unknown_version",
            "{pointer}"
        );
    }
}

/// The event version tells a newer event from a damaged one. The digest fits
/// in every case, so nothing else could.
#[tokio::test]
async fn a_damaged_known_event_is_not_a_newer_one() {
    let key = key();
    let storage = storage();
    for (case, pointer, value, class) in [
        (
            "newer version",
            "/event_version",
            json!(2),
            "unknown_version",
        ),
        ("no version", "/event_version", json!("1"), "corrupt"),
        ("wrong type", "/data/attempt", json!("1"), "corrupt"),
        ("unknown outcome", "/data/outcome", json!("lost"), "corrupt"),
        ("unknown kind", "/data/type", json!("other"), "corrupt"),
        ("missing data", "/data", json!({}), "corrupt"),
        (
            "other form of the same time",
            "/timestamp",
            json!("2027-01-01T00:00:00.123456789+00:00"),
            "corrupt",
        ),
    ] {
        let mut document = document(&storage, &key, &report(&key));
        let saved = &mut document["decision"]["reported"]["event"];
        *saved.pointer_mut(pointer).expect(case) = value;
        plant_document(&storage, &key, document).await;
        assert_eq!(read_class(&storage, &key).await, class, "{case}");
    }

    let newer = OrchestrationEvent {
        event_version: 2,
        ..report(&key)
    };
    let error = create(&storage, &key, &reported(&newer), now()).await;
    assert_eq!(error.expect_err("refused").class(), "invalid");
}

#[tokio::test]
async fn a_mark_must_be_plausible_when_written_and_when_read() {
    let key = key();
    let valid = ExpiringMark {
        component: ExpiryComponent::Sweeper,
        observed_row_version: ROW_VERSION.to_string(),
        observed_last_heartbeat_at: Some(now() - Duration::seconds(300)),
        heartbeat_timeout_sec: 300,
    };
    let no_timeout = ExpiringMark {
        observed_last_heartbeat_at: Some(now()),
        heartbeat_timeout_sec: 0,
        ..valid.clone()
    };
    for mark in [&valid, &no_timeout] {
        let storage = storage();
        let claim = create(&storage, &key, &Decision::Expiring(mark.clone()), now()).await;
        assert!(matches!(claim, Ok(Claim::Won)), "{mark:?}: {claim:?}");
        let record = read(&storage, &key).await.expect("valid").expect("stored");
        assert!(matches!(record.decision, Decision::Expiring(stored) if stored == *mark));
    }
    for (case, mark) in [
        (
            "no row version",
            ExpiringMark {
                observed_row_version: String::new(),
                ..valid.clone()
            },
        ),
        (
            "row version in lower case",
            ExpiringMark {
                observed_row_version: ROW_VERSION.to_lowercase(),
                ..valid.clone()
            },
        ),
        (
            "heartbeat within the timeout",
            ExpiringMark {
                observed_last_heartbeat_at: Some(now() - Duration::seconds(299)),
                ..valid.clone()
            },
        ),
        (
            "heartbeat after the mark",
            ExpiringMark {
                observed_last_heartbeat_at: Some(now() + Duration::seconds(1)),
                heartbeat_timeout_sec: 0,
                ..valid.clone()
            },
        ),
    ] {
        let storage = storage();
        let mut document: Value = serde_json::from_slice(
            &encode(&storage, &key, &Decision::Expiring(valid.clone()), now()).expect("encode"),
        )
        .expect("JSON");
        document["decision"]["expiring"] = serde_json::to_value(&mark).expect("mark");
        let error = create(&storage, &key, &Decision::Expiring(mark), now()).await;
        assert_eq!(error.expect_err(case).class(), "invalid", "{case}");
        assert_eq!(stored_bytes(&storage, &key).await, None, "{case}");
        plant_document(&storage, &key, document).await;
        assert_eq!(read_class(&storage, &key).await, "corrupt", "{case}");
    }
}

#[tokio::test]
async fn a_record_from_elsewhere_is_foreign() {
    let key = key();
    let storage = storage();
    let scope = |tenant: &str, workspace: &str| {
        ScopedStorage::new(Arc::new(MemoryBackend::new()), tenant, workspace).expect("scope")
    };
    let mark = mark(ExpiryComponent::Sweeper);
    for (what, origin, origin_key) in [
        ("tenant", scope("other", WORKSPACE), key.clone()),
        ("workspace", scope(TENANT, "other"), key.clone()),
        (
            "workspace history",
            storage.clone(),
            AttemptKey {
                history_id: Ulid::from_parts(1, 2),
                ..key.clone()
            },
        ),
        (
            "run",
            storage.clone(),
            AttemptKey {
                run_id: "other".to_string(),
                ..key.clone()
            },
        ),
        (
            "task",
            storage.clone(),
            AttemptKey {
                task_key: "other".to_string(),
                ..key.clone()
            },
        ),
        (
            "attempt",
            storage.clone(),
            AttemptKey {
                attempt: 2,
                ..key.clone()
            },
        ),
        (
            "attempt",
            storage.clone(),
            AttemptKey {
                attempt_id: "other".to_string(),
                ..key.clone()
            },
        ),
    ] {
        let bytes = encode(&origin, &origin_key, &mark, now()).expect("encode");
        plant(&storage, &key, bytes).await;
        let error = read(&storage, &key).await.expect_err(what);
        assert!(
            matches!(error, RecordError::Foreign(found) if found == what),
            "{what}: {error:?}"
        );
    }
}

/// The same rules hold for a record about to be written and for a stored one.
#[tokio::test]
async fn the_event_must_be_the_completion_of_this_attempt() {
    let key = key();
    let valid = report(&key);
    let other = AttemptKey {
        attempt: 2,
        attempt_id: "other".to_string(),
        ..key.clone()
    };
    let with_output = |path: &str| {
        event(serde_json::from_value(published(&key, &publication(path))).expect("event data"))
    };
    let own = publication(&task_output_path("run", "task", 1, "attempt"));
    let foreign = publication(&task_output_path("run", "task", 2, "other"));
    let verified = PublicationDescriptor {
        owner_evidence: Some(PublicationOwnerEvidence {
            verified_at: now(),
            object_version: "1".to_string(),
            etag: None,
        }),
        ..own.clone()
    };
    // Starts from a valid published success and changes one of its fields.
    let published_but = |changes: Value| {
        let data = serde_json::from_value(published(&key, &own)).expect("event data");
        event(changed(&data, &changes))
    };
    let mut claims_visible = output(Some(own.clone()));
    claims_visible.output_visibility_state = Some(TaskOutputVisibilityState::Visible);
    // Only the nested state is wrong here: there is no top-level update.
    let nested_pending = |outcome: &str, publication: Option<PublicationDescriptor>| {
        let mut output = output(publication);
        output.output_visibility_state = Some(TaskOutputVisibilityState::Pending);
        let changes = json!({"outcome": outcome, "output": output});
        event(changed(&completion(&key), &changes))
    };
    let visible = OutputVisibilityUpdate {
        visibility_state: OutputVisibilityState::Visible,
        ..pending(Some(own.clone()))
    };
    let invalid = vec![
        (
            "event ID",
            OrchestrationEvent {
                event_id: "../event".to_string(),
                ..valid.clone()
            },
        ),
        (
            "tenant",
            OrchestrationEvent {
                tenant_id: "other".to_string(),
                ..valid.clone()
            },
        ),
        (
            "workspace",
            OrchestrationEvent {
                workspace_id: "other".to_string(),
                ..valid.clone()
            },
        ),
        (
            "kind of event",
            event(OrchestrationEventData::RunCancelRequested {
                run_id: key.run_id.clone(),
                reason: None,
                requested_by: "user".to_string(),
            }),
        ),
        (
            "event type",
            OrchestrationEvent {
                event_type: "TaskFinished".to_string(),
                ..valid.clone()
            },
        ),
        ("attempt", report(&other)),
        (
            "idempotency key",
            OrchestrationEvent {
                idempotency_key: "other".to_string(),
                ..valid.clone()
            },
        ),
        (
            "output of another attempt",
            with_output(&foreign.object_path),
        ),
        (
            "second descriptor of another attempt",
            published_but(json!({"output_visibility": pending(Some(foreign.clone()))})),
        ),
        (
            "first descriptor missing",
            published_but(json!({"output": null})),
        ),
        (
            "second descriptor missing",
            published_but(json!({"output_visibility": pending(None)})),
        ),
        (
            "visibility missing",
            published_but(json!({"output_visibility": null})),
        ),
        (
            "output already visible",
            published_but(json!({"output_visibility": visible})),
        ),
        (
            "output claims to be visible",
            published_but(json!({"output": claims_visible})),
        ),
        (
            "pending output of a failure",
            nested_pending("failed", Some(own.clone())),
        ),
        (
            "pending output of a failure without a descriptor",
            nested_pending("failed", None),
        ),
        (
            "pending output of a cancellation",
            nested_pending("cancelled", Some(own.clone())),
        ),
        (
            "pending output of a success without a descriptor",
            nested_pending("succeeded", None),
        ),
        (
            "published output without a state",
            published_but(json!({"output": output(Some(own.clone()))})),
        ),
        (
            "visibility of a failure",
            published_but(json!({"outcome": "failed"})),
        ),
        (
            "evidence in both descriptors",
            event(serde_json::from_value(published(&key, &verified)).expect("event data")),
        ),
    ];
    for (case, event) in invalid {
        let storage = storage();
        let error = create(&storage, &key, &reported(&event), now())
            .await
            .expect_err(case);
        assert_eq!(error.class(), "invalid", "{case}");
        assert_eq!(stored_bytes(&storage, &key).await, None, "{case}");

        let mut document = document(&storage, &key, &valid);
        document["decision"]["reported"]["event"] = serde_json::to_value(&event).expect("event");
        plant_document(&storage, &key, document).await;
        assert_eq!(read_class(&storage, &key).await, "corrupt", "{case}");
    }

    for path in [
        task_output_path("run", "task", 1, "attempt").as_str(),
        "elsewhere/result.parquet",
    ] {
        let claim = create(&storage(), &key, &reported(&with_output(path)), now()).await;
        assert!(matches!(claim, Ok(Claim::Won)), "{path}: {claim:?}");
    }
    // A required output can still be missing when the success is reported, and
    // a failure can name an output that nothing will publish.
    let awaited = changed(
        &completion(&key),
        &json!({"output_visibility": pending(None)}),
    );
    let awaited_with_output = changed(&awaited, &json!({"output": output(None)}));
    let inert = |outcome: &str| {
        changed(
            &completion(&key),
            &json!({"outcome": outcome, "output": output(Some(foreign.clone()))}),
        )
    };
    for data in [
        awaited,
        awaited_with_output,
        inert("failed"),
        inert("cancelled"),
    ] {
        let claim = create(&storage(), &key, &reported(&event(data)), now()).await;
        assert!(matches!(claim, Ok(Claim::Won)), "{claim:?}");
    }
}

/// Error texts reach logs. Stored reports and provider texts can be sensitive.
#[tokio::test]
async fn errors_repeat_neither_the_record_nor_the_provider() {
    let key = key();
    let mut errors = Vec::new();
    for refusal in [Refusal::Outage, Refusal::Denied, Refusal::Unauthenticated] {
        assert!(format!("{:?}", refusal.error()).contains(SENSITIVE));
        let (backend, storage) = faulty_storage();
        for fault in [Fault::Put(refusal), Fault::Read(refusal)] {
            backend.set(Some(fault));
            let created = create(&storage, &key, &mark(ExpiryComponent::Sweeper), now()).await;
            errors.extend(created.err());
            errors.extend(read(&storage, &key).await.err());
        }
    }
    let storage = storage();
    for pointer in ["/attempt", "/decision/reported/event/data/attempt"] {
        let mut document = document(&storage, &key, &report(&key));
        *document.pointer_mut(pointer).expect("field") = json!(SENSITIVE);
        plant_document(&storage, &key, document).await;
        errors.push(read(&storage, &key).await.expect_err("corrupt"));
    }
    assert!(errors.len() >= 8, "{errors:?}");
    for error in errors {
        assert!(!format!("{error} {error:?}").contains(SENSITIVE), "{error}");
        assert!(std::error::Error::source(&error).is_none());
    }
}

/// A failed report that fills every field a worker controls.
fn full_report(key: &AttemptKey) -> OrchestrationEventData {
    changed(
        &completion(key),
        &json!({
            "outcome": "failed",
            "materialization_id": "materialization",
            "error_message": "message",
            "output": output(None),
            "error": TaskError {
                category: ErrorCategory::UserCode,
                message: "message".to_string(),
                stack_trace: None,
                retryable: Some(true),
            },
            "metrics": TaskMetrics {
                cpu_time_ms: Some(1),
                peak_memory_bytes: None,
                io_read_bytes: None,
                io_write_bytes: None,
            },
            "cancelled_during_phase": "phase",
            "partial_progress_json": "{}",
        }),
    )
}

fn compare(stored: &OrchestrationEventData, incoming: &OrchestrationEventData) -> ReportMatch {
    compare_reports(&event(stored.clone()), &event(incoming.clone())).expect("comparable")
}

#[test]
fn a_repeated_report_is_the_same_in_a_new_event() {
    let data = full_report(&key());
    let (first, second) = (event(data.clone()), event(data));
    assert_ne!(first.event_id, second.event_id);
    assert_ne!(event_sha256(&first).ok(), event_sha256(&second).ok());
    assert_eq!(compare_reports(&first, &second), Ok(ReportMatch::Same));
}

#[test]
fn fields_that_the_server_adds_do_not_count() {
    let base = full_report(&key());
    for changes in [
        json!({"asset_key": "asset"}),
        json!({"partition_key": "partition"}),
        json!({"code_version": "version"}),
        json!({"output_visibility": pending(None)}),
    ] {
        let other = changed(&base, &changes);
        assert_eq!(compare(&base, &other), ReportMatch::Same, "{changes}");
    }
}

#[test]
fn every_field_of_the_worker_counts() {
    let base = full_report(&key());
    for changes in [
        json!({"worker_id": "other"}),
        json!({"outcome": "succeeded"}),
        json!({"outcome": "cancelled"}),
        json!({"materialization_id": "other"}),
        json!({"materialization_id": null}),
        json!({"error_message": "other"}),
        json!({"error_message": null}),
        json!({"output": null}),
        json!({"output": {}}),
        json!({"output": {"rowCount": 4}}),
        json!({"output": {"rowCount": 3, "materializationId": "other"}}),
        json!({"output": {"rowCount": 3, "byteSize": 1}}),
        json!({"output": {"rowCount": 3, "outputPath": "other"}}),
        json!({"output": {"rowCount": 3, "deltaTable": "other"}}),
        json!({"output": {"rowCount": 3, "deltaVersion": 1}}),
        json!({"output": {"rowCount": 3, "deltaPartition": "other"}}),
        json!({"error": null}),
        json!({"error": {"category": "TIMEOUT", "message": "message", "retryable": true}}),
        json!({"error": {"category": "USER_CODE", "message": "other", "retryable": true}}),
        json!({"error": {"category": "USER_CODE", "message": "message", "retryable": false}}),
        json!({"error": {
            "category": "USER_CODE",
            "message": "message",
            "stackTrace": "other",
            "retryable": true,
        }}),
        json!({"metrics": null}),
        json!({"metrics": {"cpuTimeMs": 2}}),
        json!({"metrics": {"cpuTimeMs": 1, "peakMemoryBytes": 1}}),
        json!({"metrics": {"cpuTimeMs": 1, "ioReadBytes": 1}}),
        json!({"metrics": {"cpuTimeMs": 1, "ioWriteBytes": 1}}),
        json!({"cancelled_during_phase": "other"}),
        json!({"cancelled_during_phase": null}),
        json!({"partial_progress_json": "[]"}),
        json!({"partial_progress_json": null}),
    ] {
        let other = changed(&base, &changes);
        assert_eq!(compare(&base, &other), ReportMatch::Different, "{changes}");
        assert_eq!(compare(&other, &base), ReportMatch::Different, "{changes}");
    }
}

#[test]
fn only_adding_a_publication_to_the_same_success_is_an_addition() {
    let base = completion(&key());
    let plain = changed(&base, &json!({"output": output(None)}));
    let published = |path: &str| {
        let mut output = output(Some(publication(path)));
        output.output_visibility_state = Some(TaskOutputVisibilityState::Pending);
        changed(&base, &json!({"output": output}))
    };
    let first = published("outputs/first.parquet");

    assert_eq!(compare(&plain, &first), ReportMatch::PublicationAdded);
    assert_eq!(compare(&first, &first), ReportMatch::Same);
    // Taking a publication back or replacing it is another report.
    assert_eq!(compare(&first, &plain), ReportMatch::Different);
    assert_eq!(
        compare(&first, &published("outputs/second.parquet")),
        ReportMatch::Different
    );
    // So is an addition that changes anything else.
    for changes in [
        json!({"worker_id": "other"}),
        json!({"materialization_id": "other"}),
        json!({"metrics": {"cpuTimeMs": 1}}),
    ] {
        let other = changed(&first, &changes);
        assert_eq!(compare(&plain, &other), ReportMatch::Different, "{changes}");
    }
    // Only a success has an output to publish.
    let failed = json!({"outcome": "failed"});
    assert_eq!(
        compare(&changed(&plain, &failed), &changed(&first, &failed)),
        ReportMatch::Different
    );
}

/// An output that holds nothing but the publication equals no output at all.
#[test]
fn a_publication_can_be_added_to_a_success_without_an_output() {
    let base = completion(&key());
    let mut only_publication = output(Some(publication("outputs/first.parquet")));
    only_publication.row_count = None;
    let published = changed(&base, &json!({"output": only_publication}));
    assert_eq!(compare(&base, &published), ReportMatch::PublicationAdded);
}

/// Older histories hold `TaskFinished`. It never equals a completion, but it
/// can receive a late publication.
#[test]
fn a_legacy_finish_can_only_receive_a_publication() {
    let base = changed(&completion(&key()), &json!({"output": output(None)}));
    let legacy = changed(&base, &json!({"type": "task_finished"}));
    assert_eq!(legacy.event_type(), "TaskFinished");
    assert_eq!(compare(&legacy, &base), ReportMatch::Different);
    let published = changed(
        &base,
        &json!({"output": output(Some(publication("outputs/first.parquet")))}),
    );
    assert_eq!(compare(&legacy, &published), ReportMatch::PublicationAdded);
}
