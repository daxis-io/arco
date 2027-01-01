//! Create-only record of how one push attempt ended.
//!
//! Each attempt has at most one record. Either the API saves the worker's
//! report in it before publishing, or a controller marks the attempt as
//! expiring before failing it for silence. The object is created only if it is
//! absent, so storage picks the winner and nothing ever replaces it.
//!
//! Creating a record needs no lock. It changes no orchestration state: the
//! caller still has to publish the event.
//!
//! Nothing calls [`create`] or [`read`] yet.

#[cfg(test)]
mod tests;

use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use ulid::Ulid;

use arco_core::canonical_json::to_canonical_bytes;
use arco_core::{ScopedStorage, WritePrecondition, WriteResult};
use arco_worker_contract::{PublicationDescriptor, TaskOutputVisibilityState};

use super::callbacks::{key_segment, resolves_into_task_output_family, task_output_path};
use super::events::{
    OrchestrationEvent, OrchestrationEventData, OutputVisibilityState, TaskOutcome,
};

/// The only record format this build writes and understands.
///
/// Any change to the record's own fields needs a new number. A change to the
/// saved event needs a new [`EVENT_VERSION`].
pub const FORMAT_VERSION: u32 = 1;

/// The only version of a saved completion event that this build understands.
/// It is the version that the server gives every event it builds.
pub const EVENT_VERSION: u32 = 1;

/// Limit for a whole encoded record. Writer and reader share it, so no writer
/// can create a record that a reader refuses for its size.
pub const MAX_RECORD_BYTES: usize = 4 * 1024 * 1024;

/// Identifies the attempt a record belongs to, within one workspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptKey {
    /// The workspace history the attempt ran in. A restored workspace gets a
    /// new one, so it cannot find records from the history it lost.
    pub history_id: Ulid,
    /// Run identifier.
    pub run_id: String,
    /// Task name within the run.
    pub task_key: String,
    /// Attempt number.
    pub attempt: u32,
    /// Attempt identifier.
    pub attempt_id: String,
}

impl AttemptKey {
    /// Returns the scope-relative object key. Different attempts never share one.
    #[must_use]
    pub fn path(&self) -> String {
        format!(
            "claims/orchestration/attempts/{}/{}/{}/attempt-{}-{}.json",
            self.history_id,
            key_segment(&self.run_id),
            key_segment(&self.task_key),
            self.attempt,
            key_segment(&self.attempt_id),
        )
    }
}

/// How an attempt ended.
#[derive(Debug, Clone)]
pub enum Decision {
    /// The worker reported. Holds the complete event the server built from it.
    Reported(Box<OrchestrationEvent>),
    /// A controller is about to fail the attempt for silence.
    Expiring(ExpiringMark),
}

/// What a controller saw when it decided to expire an attempt.
///
/// The mark has to be plausible on its own. It does not have to match the
/// current task row, which can change after the mark was made.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpiringMark {
    /// The controller that made the mark.
    pub component: ExpiryComponent,
    /// Version of the observed task row: the ULID of the event that wrote it.
    pub observed_row_version: String,
    /// Last observed heartbeat. It must be at least the timeout before the
    /// record's own time.
    pub observed_last_heartbeat_at: Option<DateTime<Utc>>,
    /// Observed heartbeat timeout, in seconds.
    pub heartbeat_timeout_sec: u32,
}

/// A controller that may expire attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpiryComponent {
    /// The sweeper service.
    Sweeper,
    /// The automation reconciler.
    Reconciler,
}

/// A valid stored record.
#[derive(Debug, Clone)]
pub struct AttemptRecord {
    /// Server time at which the record was written.
    pub recorded_at: DateTime<Utc>,
    /// How the attempt ended.
    pub decision: Decision,
}

/// Who decided the attempt.
#[derive(Debug, Clone)]
pub enum Claim {
    /// The stored record is the one this call proposed.
    Won,
    /// Another record was there first. It is valid, and it decides.
    Lost(Box<AttemptRecord>),
}

/// Why a record could not be created or read.
///
/// An absent record is not an error: [`read`] returns `None` for it. Errors
/// hold fixed words only. Stored content and a provider's own text can be
/// sensitive, so neither reaches `Display`, `Debug` or an error source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RecordError {
    /// Storage did not answer. A later attempt can succeed.
    #[error("completion record storage is unavailable: {0}")]
    Outage(&'static str),
    /// Storage refused this identity, so the record may or may not exist.
    #[error("completion record access was denied")]
    Denied,
    /// This storage adapter cannot do what a record needs. Retrying is useless.
    #[error("completion records are not supported by this storage adapter")]
    Unsupported,
    /// The stored bytes are damaged or contradict themselves.
    #[error("completion record is corrupt: {0}")]
    Corrupt(&'static str),
    /// The record has a format version that this build does not know.
    #[error("completion record has unknown format version {0}")]
    UnknownVersion(u64),
    /// The record is intact, but a newer build wrote the event in it.
    #[error("completion record holds an event from a newer build: {0}")]
    UnknownEvent(&'static str),
    /// The record is well formed but belongs somewhere else.
    #[error("completion record belongs to another {0}")]
    Foreign(&'static str),
    /// The request is invalid. Storage was not touched.
    #[error("completion record request is invalid: {0}")]
    Invalid(&'static str),
    /// The proposed record exceeds [`MAX_RECORD_BYTES`]. Nothing was written.
    #[error("completion record of {0} bytes exceeds the limit")]
    TooLarge(usize),
}

impl RecordError {
    /// Returns a fixed name for logs and metrics.
    #[must_use]
    pub const fn class(&self) -> &'static str {
        match self {
            Self::Outage(_) => "outage",
            Self::Denied => "denied",
            Self::Unsupported => "unsupported",
            Self::Corrupt(_) => "corrupt",
            Self::UnknownVersion(_) | Self::UnknownEvent(_) => "unknown_version",
            Self::Foreign(_) => "foreign",
            Self::Invalid(_) => "invalid",
            Self::TooLarge(_) => "too_large",
        }
    }

    fn from_storage(error: arco_core::Error) -> Self {
        match &error {
            arco_core::Error::UnsupportedOperation { .. } => return Self::Unsupported,
            arco_core::Error::Storage {
                source: Some(source),
                ..
            } if matches!(
                source.downcast_ref(),
                Some(
                    object_store::Error::PermissionDenied { .. }
                        | object_store::Error::Unauthenticated { .. }
                )
            ) =>
            {
                return Self::Denied;
            }
            _ => {}
        }
        Self::Outage(crate::error::Error::from(error).log_safe_cause())
    }

    /// Picks the error to report when a create and the read after it both
    /// failed: the one that a retry helps least. The create wins a tie.
    fn least_transient(create: Self, read: Self) -> Self {
        let rank = |error: &Self| match error {
            Self::Outage(_) => 0,
            Self::Unsupported => 1,
            Self::Denied => 2,
            // Anything else was found in a stored record.
            _ => 3,
        };
        if rank(&read) > rank(&create) {
            read
        } else {
            create
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    format_version: u32,
    tenant_id: String,
    workspace_id: String,
    history_id: Ulid,
    run_id: String,
    task_key: String,
    attempt: u32,
    attempt_id: String,
    recorded_at: DateTime<Utc>,
    decision: StoredDecision,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum StoredDecision {
    // The event stays raw JSON here, so that its digest also covers fields
    // this build does not know.
    Reported { event: Value, event_sha256: String },
    // A mark has no digest. It decides only by existing, its identity is
    // checked against the key, and the rest of it is diagnostic.
    Expiring(ExpiringMark),
}

/// Proposes a decision for an attempt and returns who decided it.
///
/// On an error nothing is decided. In particular, a create that failed can
/// still take effect later.
///
/// # Errors
///
/// Returns an error if the proposal is invalid or too large, if the outcome of
/// the create cannot be determined, or if the record that won is unusable. If
/// the create and the read after it both fail, a damaged record is reported
/// first, then a denial, then an unsupported adapter, then an outage.
pub async fn create(
    storage: &ScopedStorage,
    key: &AttemptKey,
    decision: &Decision,
    recorded_at: DateTime<Utc>,
) -> Result<Claim, RecordError> {
    let proposed = encode(storage, key, decision, recorded_at)?;
    let path = key.path();
    let create_error = match storage
        .put_raw(&path, proposed.clone(), WritePrecondition::DoesNotExist)
        .await
    {
        Ok(WriteResult::Success { .. }) => return Ok(Claim::Won),
        Ok(WriteResult::PreconditionFailed { .. }) => None,
        Err(error) => Some(RecordError::from_storage(error)),
    };
    // The record may be this call's own: the answer to a create can be lost,
    // and a storage client can repeat a create that had already succeeded.
    match (read_bytes(storage, &path).await, create_error) {
        (Ok(Some(stored)), _) if stored == proposed => Ok(Claim::Won),
        (Ok(Some(stored)), _) => {
            decode(storage, key, &stored).map(|record| Claim::Lost(Box::new(record)))
        }
        (Err(read), Some(create)) => Err(RecordError::least_transient(create, read)),
        (Err(error), None) | (Ok(None), Some(error)) => Err(error),
        (Ok(None), None) => Err(RecordError::Outage(
            "a create conflicted with a record that cannot be found",
        )),
    }
}

/// Reads the record of an attempt. Returns `None` if storage says that there
/// is none.
///
/// # Errors
///
/// Returns an error if storage does not answer or refuses, or if the record is
/// not a valid one for this attempt.
pub async fn read(
    storage: &ScopedStorage,
    key: &AttemptKey,
) -> Result<Option<AttemptRecord>, RecordError> {
    require_workspace_root(storage)?;
    read_bytes(storage, &key.path())
        .await?
        .map(|stored| decode(storage, key, &stored))
        .transpose()
}

/// Returns the lowercase SHA-256 of the bytes the ledger stores for `event`.
///
/// # Errors
///
/// Returns an error if the event cannot be serialized. The ledger refuses the
/// same events.
pub fn event_sha256(event: &OrchestrationEvent) -> Result<String, RecordError> {
    to_canonical_bytes(event)
        .map(|bytes| sha256(&bytes))
        .map_err(|_| RecordError::Invalid("the event cannot be serialized"))
}

/// Push attempts belong to a workspace. Storage with another root would place
/// their records outside it, while still naming a workspace as its context.
fn require_workspace_root(storage: &ScopedStorage) -> Result<(), RecordError> {
    if storage.scope().workspace_id().is_none() {
        return Err(RecordError::Invalid("storage has no workspace root"));
    }
    Ok(())
}

async fn read_bytes(storage: &ScopedStorage, path: &str) -> Result<Option<Bytes>, RecordError> {
    let error = match storage.get_bounded_with_meta(path, MAX_RECORD_BYTES).await {
        Ok((stored, _)) => return Ok(Some(stored)),
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
            return Ok(None);
        }
        Err(error) => RecordError::from_storage(error),
    };
    // Adapters report an object over the limit as a plain storage error.
    if matches!(error, RecordError::Outage(_))
        && let Ok(Some(meta)) = storage.head_raw(path).await
        && !usize::try_from(meta.size).is_ok_and(|size| size <= MAX_RECORD_BYTES)
    {
        return Err(RecordError::Corrupt("it exceeds the size limit"));
    }
    Err(error)
}

fn encode(
    storage: &ScopedStorage,
    key: &AttemptKey,
    decision: &Decision,
    recorded_at: DateTime<Utc>,
) -> Result<Bytes, RecordError> {
    let encoded = encode_unbounded(storage, key, decision, recorded_at)?;
    if encoded.len() > MAX_RECORD_BYTES {
        return Err(RecordError::TooLarge(encoded.len()));
    }
    Ok(encoded)
}

fn encode_unbounded(
    storage: &ScopedStorage,
    key: &AttemptKey,
    decision: &Decision,
    recorded_at: DateTime<Utc>,
) -> Result<Bytes, RecordError> {
    require_workspace_root(storage)?;
    let decision = match decision {
        Decision::Reported(event) => {
            check_event(storage, key, event).map_err(RecordError::Invalid)?;
            StoredDecision::Reported {
                event_sha256: event_sha256(event)?,
                event: serde_json::to_value(event)
                    .map_err(|_| RecordError::Invalid("the event cannot be serialized"))?,
            }
        }
        Decision::Expiring(mark) => {
            check_mark(mark, recorded_at).map_err(RecordError::Invalid)?;
            StoredDecision::Expiring(mark.clone())
        }
    };
    to_canonical_bytes(&Document {
        format_version: FORMAT_VERSION,
        tenant_id: storage.tenant_id().to_owned(),
        workspace_id: storage.workspace_id().to_owned(),
        history_id: key.history_id,
        run_id: key.run_id.clone(),
        task_key: key.task_key.clone(),
        attempt: key.attempt,
        attempt_id: key.attempt_id.clone(),
        recorded_at,
        decision,
    })
    .map(Bytes::from)
    .map_err(|_| RecordError::Invalid("the record cannot be serialized"))
}

fn decode(
    storage: &ScopedStorage,
    key: &AttemptKey,
    stored: &[u8],
) -> Result<AttemptRecord, RecordError> {
    let value: Value =
        serde_json::from_slice(stored).map_err(|_| RecordError::Corrupt("it is not JSON"))?;
    // The version comes first: nothing else in an unknown format has a meaning.
    let version = value
        .get("format_version")
        .and_then(Value::as_u64)
        .ok_or(RecordError::Corrupt("it has no format version"))?;
    if version != u64::from(FORMAT_VERSION) {
        return Err(RecordError::UnknownVersion(version));
    }
    let document: Document = serde_json::from_value(value)
        .map_err(|_| RecordError::Corrupt("its fields do not match its format version"))?;
    if !to_canonical_bytes(&document).is_ok_and(|canonical| canonical == stored) {
        return Err(RecordError::Corrupt("it is not canonical JSON"));
    }
    for (matches, what) in [
        (document.tenant_id == storage.tenant_id(), "tenant"),
        (document.workspace_id == storage.workspace_id(), "workspace"),
        (document.history_id == key.history_id, "workspace history"),
        (document.run_id == key.run_id, "run"),
        (document.task_key == key.task_key, "task"),
        (
            document.attempt == key.attempt && document.attempt_id == key.attempt_id,
            "attempt",
        ),
    ] {
        if !matches {
            return Err(RecordError::Foreign(what));
        }
    }
    let decision = match document.decision {
        StoredDecision::Expiring(mark) => {
            check_mark(&mark, document.recorded_at).map_err(RecordError::Corrupt)?;
            Decision::Expiring(mark)
        }
        StoredDecision::Reported {
            event,
            event_sha256,
        } => {
            let saved = to_canonical_bytes(&event)
                .map_err(|_| RecordError::Corrupt("its event is not canonical JSON"))?;
            if sha256(&saved) != event_sha256 {
                return Err(RecordError::Corrupt("its event does not match its digest"));
            }
            let event = decode_event(&event)?;
            check_event(storage, key, &event).map_err(RecordError::Corrupt)?;
            Decision::Reported(Box::new(event))
        }
    };
    Ok(AttemptRecord {
        recorded_at: document.recorded_at,
        decision,
    })
}

/// Parses an event whose digest matched, so it is exactly as it was written.
///
/// The event version tells a newer event from a damaged one. A field that this
/// build does not know is also a newer event, even under a known version:
/// calling it damaged would invite a repair that throws finished work away,
/// and publishing it from here would silently drop the field.
fn decode_event(saved: &Value) -> Result<OrchestrationEvent, RecordError> {
    let version = saved
        .get("event_version")
        .and_then(Value::as_u64)
        .ok_or(RecordError::Corrupt("its event has no version"))?;
    if version != u64::from(EVENT_VERSION) {
        return Err(RecordError::UnknownEvent("its event version is unknown"));
    }
    let event: OrchestrationEvent = serde_json::from_value(saved.clone())
        .map_err(|_| RecordError::Corrupt("its event does not match its version"))?;
    let known = serde_json::to_value(&event)
        .map_err(|_| RecordError::Corrupt("its event cannot be serialized"))?;
    if known == *saved {
        Ok(event)
    } else if only_adds_fields(saved, &known) {
        Err(RecordError::UnknownEvent("its event has unknown fields"))
    } else {
        Err(RecordError::Corrupt("its event is not in the written form"))
    }
}

/// Whether `saved` equals `known` except for additional object fields.
fn only_adds_fields(saved: &Value, known: &Value) -> bool {
    match (saved, known) {
        (Value::Object(saved), Value::Object(known)) => known.iter().all(|(name, known)| {
            saved
                .get(name)
                .is_some_and(|saved| only_adds_fields(saved, known))
        }),
        _ => saved == known,
    }
}

/// Checks that a mark could have been made by a controller at `recorded_at`.
///
/// A timeout of zero is allowed, because push plans allow it.
fn check_mark(mark: &ExpiringMark, recorded_at: DateTime<Utc>) -> Result<(), &'static str> {
    if !is_canonical_ulid(&mark.observed_row_version) {
        return Err("the observed row version is not a ULID");
    }
    let timeout = Duration::seconds(i64::from(mark.heartbeat_timeout_sec));
    if mark
        .observed_last_heartbeat_at
        .is_some_and(|heartbeat| recorded_at.signed_duration_since(heartbeat) < timeout)
    {
        return Err("the observed heartbeat had not timed out");
    }
    Ok(())
}

fn is_canonical_ulid(value: &str) -> bool {
    Ulid::from_string(value).is_ok_and(|id| id.to_string() == value)
}

/// Checks that `event` is the completion of exactly this attempt, in the form
/// in which the server builds it.
fn check_event(
    storage: &ScopedStorage,
    key: &AttemptKey,
    event: &OrchestrationEvent,
) -> Result<(), &'static str> {
    if !is_canonical_ulid(&event.event_id) {
        return Err("the event ID is not a ULID");
    }
    if event.event_version != EVENT_VERSION {
        return Err("the event version is unknown");
    }
    if event.tenant_id != storage.tenant_id() || event.workspace_id != storage.workspace_id() {
        return Err("the event belongs to another workspace");
    }
    let OrchestrationEventData::TaskCompletionRecorded {
        run_id,
        task_key,
        attempt,
        attempt_id,
        outcome,
        output,
        output_visibility,
        ..
    } = &event.data
    else {
        return Err("the event is not a completion");
    };
    if event.event_type != event.data.event_type() {
        return Err("the event type does not match the event");
    }
    if (run_id, task_key, *attempt, attempt_id)
        != (&key.run_id, &key.task_key, key.attempt, &key.attempt_id)
    {
        return Err("the event belongs to another attempt");
    }
    if event.idempotency_key != event.data.idempotency_key() {
        return Err("the idempotency key does not match the event");
    }
    let reported = output
        .as_ref()
        .and_then(|output| output.publication.as_ref());
    // A worker cannot vouch for its own output. The server marks it as pending
    // exactly when a success publishes it.
    let claim = publication_claim(&event.data);
    let state = claim.map(|_| TaskOutputVisibilityState::Pending);
    if output.as_ref().is_some_and(|output| {
        output.published_at.is_some()
            || output.publish_error.is_some()
            || output.output_visibility_state != state
    }) || reported.is_some_and(|publication| publication.owner_evidence.is_some())
    {
        return Err("the event claims an output state that the server did not set");
    }
    // The fold takes the publication from either field, so they must agree.
    let consistent = output_visibility.as_ref().map_or_else(
        || claim.is_none(),
        |update| {
            *outcome == TaskOutcome::Succeeded
                && update.visibility_state == OutputVisibilityState::Pending
                && update.published_at.is_none()
                && update.publish_error.is_none()
                && update.publication.as_ref() == claim
        },
    );
    if !consistent {
        return Err("the output visibility does not match the report");
    }
    if claim.is_some_and(|claim| {
        resolves_into_task_output_family(&claim.object_path)
            && claim.object_path != task_output_path(run_id, task_key, *attempt, attempt_id)
    }) {
        return Err("the event publishes another attempt's output");
    }
    Ok(())
}

fn sha256(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// How two reports about the same attempt relate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportMatch {
    /// The worker said the same thing twice.
    Same,
    /// The later report only adds the output publication of a success that was
    /// first reported without one.
    PublicationAdded,
    /// The reports differ in some other way.
    Different,
}

/// Compares what the worker said in two events that the server built.
///
/// This is neither event identity nor integrity: a repeated report arrives in
/// a new event with its own ID and time. Fields that the server adds from its
/// own state are ignored.
///
/// # Errors
///
/// Returns an error if an event cannot be serialized.
pub fn compare_reports(
    stored: &OrchestrationEvent,
    incoming: &OrchestrationEvent,
) -> Result<ReportMatch, String> {
    let actual = worker_report(&stored.data, false)?;
    if stored.event_type == incoming.event_type && actual == worker_report(&incoming.data, false)? {
        return Ok(ReportMatch::Same);
    }
    let added = publication_claim(&incoming.data).is_some()
        && actual
            .get("output")
            .and_then(|output| output.get("publication"))
            .is_none()
        && worker_report(&stored.data, true)? == worker_report(&incoming.data, true)?;
    Ok(if added {
        ReportMatch::PublicationAdded
    } else {
        ReportMatch::Different
    })
}

/// The output publication that a successful completion claims.
fn publication_claim(data: &OrchestrationEventData) -> Option<&PublicationDescriptor> {
    match data {
        OrchestrationEventData::TaskCompletionRecorded {
            outcome: TaskOutcome::Succeeded,
            output: Some(output),
            ..
        } => output.publication.as_ref(),
        _ => None,
    }
}

/// Compare persisted worker fields independently of state-derived enrichment.
fn worker_report(data: &OrchestrationEventData, without_claim: bool) -> Result<Value, String> {
    let mut report = serde_json::to_value(data).map_err(|e| e.to_string())?;
    let fields = report
        .as_object_mut()
        .ok_or("invalid callback event data")?;
    for key in [
        "asset_key",
        "partition_key",
        "code_version",
        "output_visibility",
    ] {
        fields.remove(key);
    }
    if without_claim {
        // A legacy TaskFinished can also be the source of a late publication.
        fields.remove("type");
        if let Some(output) = fields.get_mut("output").and_then(Value::as_object_mut) {
            output.remove("publication");
            output.remove("outputVisibilityState");
            if output.is_empty() {
                fields.remove("output");
            }
        }
    }
    Ok(report)
}
