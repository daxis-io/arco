//! Each test proves one rule of the record.

use std::ops::Range;
use std::sync::{Arc, Mutex};

use arco_core::{MemoryBackend, ObjectMeta, StorageBackend};
use serde_json::json;

use super::*;
use crate::orchestration::callbacks::{ErrorCategory, TaskError, TaskMetrics, TaskOutput};
use crate::orchestration::events::{OutputVisibilityState, OutputVisibilityUpdate};
use crate::orchestration::ledger::LedgerWriter;

const TENANT: &str = "tenant";
const WORKSPACE: &str = "workspace";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// The write fails and stores nothing.
    Put(Refusal),
    /// The write is stored, but its answer is lost.
    PutAnswer,
    /// Every read fails.
    Read(Refusal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    Outage,
    Denied,
    Unauthenticated,
}

impl Refusal {
    /// The errors that the object-store adapter returns.
    fn error(self) -> arco_core::Error {
        let path = "path".to_string();
        let source = "injected".into();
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
        }
    }
}

#[derive(Default)]
struct FaultyBackend {
    objects: MemoryBackend,
    fault: Mutex<Option<Fault>>,
}

impl FaultyBackend {
    fn set(&self, fault: Option<Fault>) {
        *self.fault.lock().expect("fault") = fault;
    }

    fn check_read(&self) -> arco_core::Result<()> {
        let fault = *self.fault.lock().expect("fault");
        match fault {
            Some(Fault::Read(refusal)) => Err(refusal.error()),
            _ => Ok(()),
        }
    }
}

#[async_trait::async_trait]
impl StorageBackend for FaultyBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.check_read()?;
        self.objects.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.check_read()?;
        self.objects.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.check_read()?;
        self.objects.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let fault = *self.fault.lock().expect("fault");
        if let Some(Fault::Put(refusal)) = fault {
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
        self.check_read()?;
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
        observed_row_version: "row".to_string(),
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
    let saved = document["decision"]["reported"]["event"].clone();
    if !saved.is_null() {
        let digest = sha256(&to_canonical_bytes(&saved).expect("canonical"));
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

#[tokio::test]
async fn concurrent_creators_have_one_winner() {
    let key = key();
    let storage = storage();
    let report = reported(&report(&key));
    let mark = mark(ExpiryComponent::Sweeper);
    let (report, mark) = tokio::join!(
        create(&storage, &key, &report, now()),
        create(&storage, &key, &mark, now()),
    );
    let won = [report, mark]
        .into_iter()
        .map(|claim| claim.expect("decided"))
        .filter(|claim| matches!(claim, Claim::Won))
        .count();
    assert_eq!(won, 1);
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

#[tokio::test]
async fn absent_outage_and_denied_are_told_apart() {
    let key = key();
    let (backend, storage) = faulty_storage();
    assert!(read(&storage, &key).await.expect("absent").is_none());
    for (refusal, class) in [
        (Refusal::Outage, "outage"),
        (Refusal::Denied, "denied"),
        (Refusal::Unauthenticated, "denied"),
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

#[tokio::test]
async fn a_stored_object_over_the_limit_is_corrupt() {
    let key = key();
    let storage = storage();
    plant(&storage, &key, vec![b' '; MAX_RECORD_BYTES + 1]).await;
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
        event(changed(
            &completion(&key),
            &json!({"output": output(Some(publication(path)))}),
        ))
    };
    let invalid = [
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
            with_output(&task_output_path("run", "task", 2, "other")),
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
}

/// Error texts reach logs, and stored reports can hold sensitive text.
#[tokio::test]
async fn errors_do_not_quote_the_record() {
    let key = key();
    let storage = storage();
    let mut document = document(&storage, &key, &report(&key));
    document["attempt"] = json!("sensitive");
    plant_document(&storage, &key, document).await;
    let error = read(&storage, &key).await.expect_err("corrupt");
    assert!(!format!("{error} {error:?}").contains("sensitive"));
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
    let visibility = OutputVisibilityUpdate {
        visibility_state: OutputVisibilityState::Pending,
        published_at: None,
        publish_error: None,
        publication: None,
    };
    for changes in [
        json!({"asset_key": "asset"}),
        json!({"partition_key": "partition"}),
        json!({"code_version": "version"}),
        json!({"output_visibility": visibility}),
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
        json!({"outcome": "cancelled"}),
        json!({"materialization_id": null}),
        json!({"error_message": "other"}),
        json!({"output": null}),
        json!({"output": {"rowCount": 4}}),
        json!({"error": {"category": "USER_CODE", "message": "other", "retryable": true}}),
        json!({"error": {"category": "USER_CODE", "message": "message", "retryable": false}}),
        json!({"metrics": {"cpuTimeMs": 2}}),
        json!({"cancelled_during_phase": "other"}),
        json!({"partial_progress_json": "[]"}),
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
        output.output_visibility_state =
            Some(crate::orchestration::callbacks::TaskOutputVisibilityState::Pending);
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
    let other_worker = changed(&first, &json!({"worker_id": "other"}));
    assert_eq!(compare(&plain, &other_worker), ReportMatch::Different);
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
