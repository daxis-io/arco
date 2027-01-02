//! Versioned worker protocol contracts for embedded Arco deployments.
//!
//! This crate owns the JSON/OpenAPI worker wire surface. Runtime crates may
//! re-export these types, but they should not redefine callback or dispatch
//! payloads locally.
//!
//! Responses can gain optional fields within a version. Readers must ignore
//! response fields they do not know; a reader that rejects them can fail.

#![forbid(unsafe_code)]

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};
use serde::de::{self, Deserializer};
use serde::ser::SerializeStruct as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use utoipa::ToSchema;

const CALLBACK_TASK_ID_PREFIX: &str = "ct1_";

/// Parsed components of an opaque worker callback task identifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCallbackTaskId {
    /// Run identifier embedded in the callback task id.
    pub run_id: String,
    /// Task key embedded in the callback task id.
    pub task_key: String,
}

/// Error returned when a callback task id cannot be parsed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallbackTaskIdError {
    /// Identifier does not use the supported callback task id prefix.
    #[error("callback task id must start with {CALLBACK_TASK_ID_PREFIX}")]
    MissingPrefix,
    /// Identifier payload is not valid URL-safe base64.
    #[error("callback task id payload is not valid base64: {0}")]
    InvalidBase64(String),
    /// Identifier payload does not contain exactly one run/task separator.
    #[error("callback task id payload must encode run_id and task_key")]
    InvalidPayload,
    /// Identifier payload is not valid UTF-8.
    #[error("callback task id payload is not valid UTF-8")]
    InvalidUtf8,
}

/// Returns a stable opaque task id for worker callback paths.
#[must_use]
pub fn callback_task_id(run_id: &str, task_key: &str) -> String {
    let mut payload = Vec::with_capacity(run_id.len() + task_key.len() + 1);
    payload.extend_from_slice(run_id.as_bytes());
    payload.push(0);
    payload.extend_from_slice(task_key.as_bytes());
    format!(
        "{CALLBACK_TASK_ID_PREFIX}{}",
        URL_SAFE_NO_PAD.encode(payload)
    )
}

/// Parses an opaque callback task id into its run and task-key components.
///
/// # Errors
///
/// Returns an error if the id does not use the supported format.
pub fn parse_callback_task_id(task_id: &str) -> Result<ParsedCallbackTaskId, CallbackTaskIdError> {
    let Some(encoded) = task_id.strip_prefix(CALLBACK_TASK_ID_PREFIX) else {
        return Err(CallbackTaskIdError::MissingPrefix);
    };
    let decoded = URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|err| CallbackTaskIdError::InvalidBase64(err.to_string()))?;
    let mut parts = decoded.split(|byte| *byte == 0);
    let Some(run_id_bytes) = parts.next() else {
        return Err(CallbackTaskIdError::InvalidPayload);
    };
    let Some(task_key_bytes) = parts.next() else {
        return Err(CallbackTaskIdError::InvalidPayload);
    };
    if parts.next().is_some() {
        return Err(CallbackTaskIdError::InvalidPayload);
    }
    let run_id =
        String::from_utf8(run_id_bytes.to_vec()).map_err(|_| CallbackTaskIdError::InvalidUtf8)?;
    let task_key =
        String::from_utf8(task_key_bytes.to_vec()).map_err(|_| CallbackTaskIdError::InvalidUtf8)?;
    if run_id.is_empty() || task_key.is_empty() {
        return Err(CallbackTaskIdError::InvalidPayload);
    }
    Ok(ParsedCallbackTaskId { run_id, task_key })
}

/// Generates a deterministic attempt id from a dispatch id.
#[must_use]
pub fn deterministic_attempt_id(dispatch_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"attempt:");
    hasher.update(dispatch_id.as_bytes());
    let hash = hasher.finalize();
    let hex_encoded = hex::encode(hash.get(..12).unwrap_or(&hash));
    format!("att_{hex_encoded}")
}

/// Canonical dispatch envelope sent to external workers.
#[derive(Clone, Serialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkerDispatchEnvelope {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Opaque task identifier workers use in callback URLs.
    pub task_id: String,
    /// Semantic task key workers use to select work.
    pub task_key: String,
    /// Run identifier.
    pub run_id: String,
    /// Attempt number, starting at one.
    #[schema(minimum = 1)]
    pub attempt: u32,
    /// Attempt identifier used for stale-worker protection.
    pub attempt_id: String,
    /// Dispatch identifier.
    pub dispatch_id: String,
    /// Optional execution location selected by orchestration planning.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_location_id: Option<String>,
    /// Partition key planned for this task attempt, exactly as recorded by the
    /// control plane. Workers must execute against this partition scope; the
    /// catalog records materialization identity for the same value. Absent for
    /// unpartitioned tasks and for envelopes from older control planes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_key: Option<String>,
    /// Heartbeat timeout the orchestrator enforces for this attempt, in
    /// seconds. Workers should send heartbeats at a small fraction of this
    /// value (the reference worker uses `timeout / 5`, clamped to at most 60s)
    /// so anti-entropy never force-fails a live task. Absent for envelopes
    /// from older control planes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heartbeat_timeout_sec: Option<u32>,
    /// Whether the control plane holds this task's success as `RUNNING` until
    /// an owner-verified publication is recorded for the attempt. When `true`,
    /// a worker must upload the task's output through
    /// `PUT /api/v1/tasks/{taskId}/output` and send the returned descriptor
    /// in its completion callback, or report the attempt as failed. Absent for
    /// envelopes from older control planes, which do not say.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_visible_output: Option<bool>,
    /// Upstream inputs the accepted plan binds to this task in the same run.
    /// The worker reads each one through
    /// `GET /api/v1/tasks/{taskId}/inputs/{name}`. Present for runs with an
    /// accepted plan, even when it binds no input; absent for envelopes from
    /// older control planes and for legacy runs, which do not say.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inputs: Option<TaskInputs>,
    /// Target worker queue.
    pub worker_queue: String,
    /// Base URL workers use for task callbacks.
    pub callback_base_url: String,
    /// Per-task callback bearer token.
    pub task_token: String,
    /// Token expiry timestamp.
    pub token_expires_at: DateTime<Utc>,
    /// Optional traceparent for distributed tracing.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traceparent: Option<String>,
    /// Engine-specific payload for worker execution.
    #[serde(default)]
    pub payload: Value,
}

/// Version of the [`TaskInputs`] binding format this crate writes.
pub const TASK_INPUTS_VERSION: u32 = 1;

/// Upstream inputs bound to one task attempt, as carried by the dispatch
/// envelope.
///
/// The bindings are a pure function of the run's accepted, frozen plan: one
/// per planned dependency of the task on an asset task in the same run. A
/// worker that does not understand `version` keeps the input section opaque
/// and must not use its bindings.
#[derive(Debug, Clone, PartialEq, Eq, ToSchema)]
pub struct TaskInputs {
    /// Binding format version; [`TASK_INPUTS_VERSION`] for this crate.
    pub version: u32,
    /// Bound inputs, sorted by name. Empty when the task reads no input in
    /// this run.
    pub bindings: Vec<TaskInputBinding>,
    #[schema(ignore)]
    opaque: Option<Value>,
}

/// One upstream input of a task, bound to an upstream task in the same run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskInputBinding {
    /// Input name used in `GET /api/v1/tasks/{taskId}/inputs/{name}`. In
    /// version 1 it is the upstream asset's canonical key (`namespace.name`).
    pub name: String,
    /// Canonical key of the upstream asset.
    #[serde(alias = "asset_key")]
    pub asset_key: String,
    /// Upstream task key in the same run.
    #[serde(alias = "task_key")]
    pub task_key: String,
}

impl TaskInputs {
    /// Constructs version-1 bindings.
    #[must_use]
    pub const fn v1(bindings: Vec<TaskInputBinding>) -> Self {
        Self {
            version: TASK_INPUTS_VERSION,
            bindings,
            opaque: None,
        }
    }

    /// Returns the binding named `name`, if the plan binds one.
    #[must_use]
    pub fn binding(&self, name: &str) -> Option<&TaskInputBinding> {
        if self.version != TASK_INPUTS_VERSION {
            return None;
        }
        self.bindings.iter().find(|binding| binding.name == name)
    }
}

impl Serialize for TaskInputs {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if let Some(opaque) = &self.opaque {
            return opaque.serialize(serializer);
        }
        let mut wire = serializer.serialize_struct("TaskInputs", 2)?;
        wire.serialize_field("version", &self.version)?;
        wire.serialize_field("bindings", &self.bindings)?;
        wire.end()
    }
}

impl<'de> Deserialize<'de> for TaskInputs {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = Value::deserialize(deserializer)?;
        let version = wire
            .get("version")
            .and_then(Value::as_u64)
            .and_then(|version| u32::try_from(version).ok())
            .ok_or_else(|| de::Error::custom("inputs.version must be a u32"))?;
        if version != TASK_INPUTS_VERSION {
            return Ok(Self {
                version,
                bindings: Vec::new(),
                opaque: Some(wire),
            });
        }
        let bindings = wire
            .get("bindings")
            .map(Vec::deserialize)
            .transpose()
            .map_err(de::Error::custom)?
            .unwrap_or_default();
        Ok(Self::v1(bindings))
    }
}

/// Query parameters of `GET /api/v1/tasks/{taskId}/inputs/{inputName}`.
///
/// The attempt identity is fenced against current orchestration state exactly
/// like the callbacks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskInputReadQuery {
    /// One-indexed attempt number reading the input.
    #[schema(minimum = 1)]
    pub attempt: u32,
    /// Attempt identifier used for stale-worker protection.
    #[serde(alias = "attempt_id")]
    pub attempt_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawWorkerDispatchEnvelope {
    #[serde(alias = "tenant_id")]
    tenant_id: String,
    #[serde(alias = "workspace_id")]
    workspace_id: String,
    #[serde(default, alias = "task_id")]
    task_id: Option<String>,
    #[serde(alias = "task_key")]
    task_key: String,
    #[serde(alias = "run_id")]
    run_id: String,
    attempt: u32,
    #[serde(alias = "attempt_id")]
    attempt_id: String,
    #[serde(alias = "dispatch_id")]
    dispatch_id: String,
    #[serde(default, alias = "execution_location_id")]
    execution_location_id: Option<String>,
    #[serde(default, alias = "partition_key")]
    partition_key: Option<String>,
    #[serde(default, alias = "heartbeat_timeout_sec")]
    heartbeat_timeout_sec: Option<u32>,
    #[serde(default, alias = "requires_visible_output")]
    requires_visible_output: Option<bool>,
    #[serde(default)]
    inputs: Option<TaskInputs>,
    #[serde(alias = "worker_queue")]
    worker_queue: String,
    #[serde(alias = "callback_base_url")]
    callback_base_url: String,
    #[serde(alias = "task_token")]
    task_token: String,
    #[serde(alias = "token_expires_at")]
    token_expires_at: DateTime<Utc>,
    traceparent: Option<String>,
    #[serde(default)]
    payload: Value,
}

impl std::fmt::Debug for WorkerDispatchEnvelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerDispatchEnvelope")
            .field("tenant_id", &self.tenant_id)
            .field("workspace_id", &self.workspace_id)
            .field("task_id", &self.task_id)
            .field("task_key", &self.task_key)
            .field("run_id", &self.run_id)
            .field("attempt", &self.attempt)
            .field("dispatch_id", &self.dispatch_id)
            .field("task_token", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for RawWorkerDispatchEnvelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawWorkerDispatchEnvelope")
            .field("tenant_id", &self.tenant_id)
            .field("workspace_id", &self.workspace_id)
            .field("task_id", &self.task_id)
            .field("task_key", &self.task_key)
            .field("run_id", &self.run_id)
            .field("attempt", &self.attempt)
            .field("dispatch_id", &self.dispatch_id)
            .field("task_token", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl<'de> Deserialize<'de> for WorkerDispatchEnvelope {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawWorkerDispatchEnvelope::deserialize(deserializer)?;
        let task_id = raw.task_id.unwrap_or_else(|| raw.task_key.clone());
        Ok(Self {
            tenant_id: raw.tenant_id,
            workspace_id: raw.workspace_id,
            task_id,
            task_key: raw.task_key,
            run_id: raw.run_id,
            attempt: raw.attempt,
            attempt_id: raw.attempt_id,
            dispatch_id: raw.dispatch_id,
            execution_location_id: raw.execution_location_id,
            partition_key: raw.partition_key,
            heartbeat_timeout_sec: raw.heartbeat_timeout_sec,
            requires_visible_output: raw.requires_visible_output,
            inputs: raw.inputs,
            worker_queue: raw.worker_queue,
            callback_base_url: raw.callback_base_url,
            task_token: raw.task_token,
            token_expires_at: raw.token_expires_at,
            traceparent: raw.traceparent,
            payload: raw.payload,
        })
    }
}

impl WorkerDispatchEnvelope {
    /// Serializes the envelope to JSON.
    ///
    /// # Errors
    ///
    /// Returns an error if serialization fails.
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    /// Deserializes the envelope from JSON.
    ///
    /// # Errors
    ///
    /// Returns an error if deserialization fails.
    pub fn from_json(json: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(json)
    }
}

/// Request body for task-started callbacks.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskStartedRequest {
    /// Attempt number.
    #[schema(minimum = 1)]
    pub attempt: u32,
    /// Attempt identifier.
    pub attempt_id: String,
    /// Worker identifier.
    pub worker_id: String,
    /// Optional W3C traceparent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traceparent: Option<String>,
    /// Worker-reported start timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
}

/// Response body for task-started callbacks.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskStartedResponse {
    /// Whether the callback was acknowledged.
    pub acknowledged: bool,
    /// Server timestamp.
    pub server_time: DateTime<Utc>,
}

/// Request body for heartbeat callbacks.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct HeartbeatRequest {
    /// Attempt number.
    #[schema(minimum = 1)]
    pub attempt: u32,
    /// Attempt identifier.
    pub attempt_id: String,
    /// Worker identifier.
    pub worker_id: String,
    /// Optional W3C traceparent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traceparent: Option<String>,
    /// Worker-reported heartbeat timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heartbeat_at: Option<DateTime<Utc>>,
    /// Optional progress percentage from zero to one hundred.
    #[schema(minimum = 0, maximum = 100)]
    #[serde(
        default,
        deserialize_with = "deserialize_progress_pct",
        skip_serializing_if = "Option::is_none"
    )]
    pub progress_pct: Option<u8>,
    /// Optional status message.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Response body for heartbeat callbacks.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct HeartbeatResponse {
    /// Whether the heartbeat was acknowledged.
    pub acknowledged: bool,
    /// Whether the worker should cancel.
    pub should_cancel: bool,
    /// Optional cancellation reason.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cancel_reason: Option<String>,
    /// Server timestamp.
    pub server_time: DateTime<Utc>,
}

/// Request body for task-completed callbacks.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletedRequest {
    /// Attempt number.
    #[schema(minimum = 1)]
    pub attempt: u32,
    /// Attempt identifier.
    pub attempt_id: String,
    /// Worker identifier.
    pub worker_id: String,
    /// Optional W3C traceparent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traceparent: Option<String>,
    /// Worker-reported outcome.
    pub outcome: WorkerOutcome,
    /// Worker-reported completion timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    /// Output for successful tasks.
    #[serde(alias = "result", skip_serializing_if = "Option::is_none")]
    pub output: Option<TaskOutput>,
    /// Error details for failed tasks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<TaskError>,
    /// Execution metrics.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<TaskMetrics>,
    /// Phase when cancellation occurred.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cancelled_during_phase: Option<String>,
    /// Partial progress at cancellation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_progress: Option<Value>,
}

/// Response body for task-completed callbacks.
///
/// Readers must ignore fields they do not know: later versions can add optional ones.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletedResponse {
    /// Whether the completion callback was acknowledged.
    pub acknowledged: bool,
    /// Worker outcome acknowledged by the callback. It says that the report was
    /// accepted, not what the task came to: see `taskState`. For retryable failures,
    /// the durable orchestration projection may move the task into retry state even
    /// though this field remains `FAILED`.
    pub final_state: String,
    /// State of the task, observed after everything this callback published:
    /// `SUCCEEDED`, `FAILED`, `CANCELLED`, `SKIPPED` or `RETRY_WAIT`. It is not a record
    /// of what this report caused; another request can have changed the task since.
    /// A rejected required output makes it `FAILED` if the run is bound to
    /// verified-output release; on other runs the task stays `SUCCEEDED`. Absent when
    /// the state could not be read in time or does not show how this attempt ended, and
    /// on worker-pull hosts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_state: Option<String>,
    /// Visibility of this attempt's output in the same observation. Present only with
    /// `taskState`, when the task records one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_visibility_state: Option<TaskOutputVisibilityState>,
    /// Server timestamp.
    pub server_time: DateTime<Utc>,
}

/// Worker-reported task outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkerOutcome {
    /// Task completed successfully.
    Succeeded,
    /// Task failed and may be retryable.
    Failed,
    /// Task was cancelled.
    Cancelled,
}

/// Worker-reported output visibility state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskOutputVisibilityState {
    /// Output exists but is not consumable yet.
    Pending,
    /// Output is published and consumable.
    Visible,
    /// Output failed to become visible.
    Failed,
}

/// Immutable publication claim supplied by a worker and verified by the
/// workspace storage owner before it becomes readable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PublicationDescriptor {
    /// Descriptor schema version. Version 1 is the only supported value.
    pub version: u32,
    /// Content-addressed manifest identity (`sha256:<checksumSha256>`).
    pub manifest_id: String,
    /// Scope-relative immutable object path.
    pub object_path: String,
    /// Exact opaque object-store version observed by the worker.
    pub object_version: String,
    /// Lowercase hexadecimal SHA-256 digest of the object bytes.
    pub checksum_sha256: String,
    /// Exact object size in bytes.
    pub byte_size: u64,
    /// Output encoding, such as `parquet`.
    pub format: String,
    /// Immutable reference to the embedded schema. Version 1 requires
    /// `<manifestId>#parquet-schema`.
    pub schema_ref: String,
    /// Storage-owner evidence. Worker-supplied values are discarded and this
    /// field is populated only after owner-side verification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_evidence: Option<PublicationOwnerEvidence>,
}

impl PublicationDescriptor {
    /// Builds the version-1 Parquet descriptor for one stored object.
    ///
    /// `object_version` must be the storage adapter's own opaque version for
    /// the object, and `checksum_sha256` the lowercase hex digest of its exact
    /// bytes. The manifest identity and schema reference are derived from the
    /// checksum as the version-1 profile requires. Owner evidence is absent:
    /// only the storage owner's verifier mints it.
    #[must_use]
    pub fn parquet_v1(
        object_path: impl Into<String>,
        object_version: impl Into<String>,
        checksum_sha256: impl Into<String>,
        byte_size: u64,
    ) -> Self {
        let checksum_sha256 = checksum_sha256.into();
        let manifest_id = format!("sha256:{checksum_sha256}");
        Self {
            version: 1,
            schema_ref: format!("{manifest_id}#parquet-schema"),
            manifest_id,
            object_path: object_path.into(),
            object_version: object_version.into(),
            checksum_sha256,
            byte_size,
            format: "parquet".to_string(),
            owner_evidence: None,
        }
    }

    /// Returns whether two descriptors name the same immutable publication.
    ///
    /// Owner evidence is deliberately excluded because it is minted after the
    /// immutable worker claim has already been bound to an attempt.
    #[must_use]
    pub fn same_immutable_claim(&self, other: &Self) -> bool {
        self.version == other.version
            && self.manifest_id == other.manifest_id
            && self.object_path == other.object_path
            && self.object_version == other.object_version
            && self.checksum_sha256 == other.checksum_sha256
            && self.byte_size == other.byte_size
            && self.format == other.format
            && self.schema_ref == other.schema_ref
    }
}

/// Query parameters of `PUT /api/v1/tasks/{taskId}/output`.
///
/// The request body is the task's single Parquet object. The attempt identity
/// is fenced against current orchestration state exactly like the callbacks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskOutputUploadQuery {
    /// One-indexed attempt number the upload belongs to.
    #[schema(minimum = 1)]
    pub attempt: u32,
    /// Attempt identifier used for stale-worker protection.
    #[serde(alias = "attempt_id")]
    pub attempt_id: String,
}

/// Response of `PUT /api/v1/tasks/{taskId}/output`.
///
/// The server chooses the object key from the task token's scope, writes the
/// object create-only through the workspace storage adapter, and reports the
/// adapter's own version for it. The worker sends `publication` unchanged in
/// its successful completion callback; Arco then verifies it like any other
/// descriptor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskOutputUploadResponse {
    /// `true` when this request stored the object, `false` when an identical
    /// object was already stored for the same attempt.
    pub created: bool,
    /// Unverified version-1 descriptor for the stored object.
    pub publication: PublicationDescriptor,
}

/// Evidence minted by the workspace storage owner after exact verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PublicationOwnerEvidence {
    /// Server time when verification completed.
    pub verified_at: DateTime<Utc>,
    /// Exact opaque object-store version verified by the owner.
    pub object_version: String,
    /// Object-store entity tag, when the adapter supplies one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
}

/// Output from a successful task.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskOutput {
    /// Materialization identifier.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materialization_id: Option<String>,
    /// Number of rows produced.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    /// Size in bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub byte_size: Option<u64>,
    /// Output path.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_path: Option<String>,
    /// Delta table identifier for lineage correlation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_table: Option<String>,
    /// Delta version for lineage correlation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_version: Option<i64>,
    /// Delta partition for lineage correlation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_partition: Option<String>,
    /// Output visibility state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_visibility_state: Option<TaskOutputVisibilityState>,
    /// Timestamp when output became visible.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub published_at: Option<DateTime<Utc>>,
    /// Publish failure details.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub publish_error: Option<String>,
    /// Versioned immutable publication claim and owner verification evidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<PublicationDescriptor>,
}

/// Error details from a failed task.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskError {
    /// Error category.
    pub category: ErrorCategory,
    /// Error message.
    pub message: String,
    /// Optional stack trace.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack_trace: Option<String>,
    /// Optional retryability override.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
}

impl TaskError {
    /// Returns retryability, falling back to the category default.
    #[must_use]
    pub fn effective_retryable(&self) -> bool {
        self.retryable
            .unwrap_or_else(|| self.category.default_retryable())
    }
}

/// Worker error category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCategory {
    /// Error in user code.
    UserCode,
    /// Input data failed validation.
    DataQuality,
    /// Infrastructure failure.
    Infrastructure,
    /// Configuration failure.
    Configuration,
    /// Execution timeout.
    Timeout,
    /// Task cancellation.
    Cancelled,
}

impl ErrorCategory {
    /// Returns the default retryability for this category.
    #[must_use]
    pub fn default_retryable(self) -> bool {
        matches!(self, Self::UserCode | Self::Infrastructure | Self::Timeout)
    }
}

/// Execution metrics reported by the worker.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskMetrics {
    /// CPU time in milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_time_ms: Option<u64>,
    /// Peak memory usage in bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_memory_bytes: Option<u64>,
    /// I/O read bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub io_read_bytes: Option<u64>,
    /// I/O write bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub io_write_bytes: Option<u64>,
}

/// Error response for callback failures.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CallbackErrorResponse {
    /// Stable error code.
    pub error: String,
    /// Human-readable message.
    pub message: String,
    /// Current task state, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Expected attempt, when relevant.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<u32>,
    /// Received attempt, when relevant.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub received_attempt: Option<u32>,
    /// Expected attempt id, when relevant.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_attempt_id: Option<String>,
    /// Received attempt id, when relevant.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub received_attempt_id: Option<String>,
    /// Size limit in bytes, on a `payload_too_large` (413) rejection: the
    /// largest task output upload, or the largest task input read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_bytes: Option<u64>,
    /// Why the attempt named by the callback no longer holds the task's
    /// lease, on a lease-lost 409 or 410: one of [`LeaseLostReason`]'s codes.
    ///
    /// A worker that receives a reason must stop the attempt, abandon its
    /// uncommitted output and not retry the callback. Absent on every other
    /// rejection, and on responses from servers that predate the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<LeaseLostReason>,
}

/// Machine-readable reason a callback's attempt lost the task's lease.
///
/// Sent as `reason` on a lease-lost callback rejection. Callbacks report lease
/// loss with 409 Conflict, except heartbeats, which keep their documented 410
/// Gone for an attempt that is no longer active, and any callback for an
/// attempt newer than every attempt the task has recorded, which is 410.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum LeaseLostReason {
    /// An accepted lease expiry consumed the attempt. Its later reports are
    /// stale; a retry, if any, runs as a new attempt.
    LeaseExpired,
    /// The task moved on to another attempt.
    AttemptSuperseded,
    /// The attempt is not running: it already finished, or the control plane
    /// has no record of it.
    NotRunning,
}

fn deserialize_progress_pct<'de, D>(deserializer: D) -> Result<Option<u8>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<u8>::deserialize(deserializer)?;
    if let Some(progress) = value
        && progress > 100
    {
        return Err(de::Error::custom("progressPct must be between 0 and 100"));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_dispatch_debug_redacts_token_with_wire_roundtrip() {
        let sentinel = "worker-envelope-token-sentinel";
        let wire = serde_json::json!({
            "tenantId": "tenant",
            "workspaceId": "workspace",
            "taskKey": "task",
            "runId": "run",
            "attempt": 1,
            "attemptId": "attempt",
            "dispatchId": "dispatch",
            "workerQueue": "default",
            "callbackBaseUrl": "https://callbacks.example",
            "taskToken": sentinel,
            "tokenExpiresAt": "2026-11-29T00:00:00Z",
        });
        let raw: RawWorkerDispatchEnvelope =
            serde_json::from_value(wire.clone()).expect("raw envelope");
        let envelope: WorkerDispatchEnvelope =
            serde_json::from_value(wire).expect("worker envelope");
        assert!(
            !format!("{raw:?}").contains(sentinel),
            "task_token leaked in raw envelope Debug"
        );
        assert!(
            !format!("{envelope:?}").contains(sentinel),
            "task_token leaked in envelope Debug"
        );
        assert_eq!(envelope.task_id, "task");
        assert_eq!(
            serde_json::to_value(&envelope).unwrap()["taskToken"],
            sentinel
        );
    }
}
