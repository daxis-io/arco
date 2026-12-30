//! Orchestration API routes for M1.
//!
//! Provides run management endpoints per the execution prompt.
//!
//! ## Routes
//!
//! - `POST   /workspaces/{workspace_id}/runs` - Trigger a new run
//! - `POST   /workspaces/{workspace_id}/runs/preview-selection` - Preview omitted upstreams
//! - `GET    /workspaces/{workspace_id}/runs/{run_id}` - Get run by ID
//! - `GET    /workspaces/{workspace_id}/runs` - List runs
//! - `POST   /workspaces/{workspace_id}/runs/{run_id}/cancel` - Cancel a run
//! - `POST   /workspaces/{workspace_id}/runs/{run_id}/logs` - Retired task log upload (410)
//! - `GET    /workspaces/{workspace_id}/runs/{run_id}/logs` - Get run logs
//! - `POST   /workspaces/{workspace_id}/sensors/{sensor_id}/evaluate` - Manual sensor evaluate
//! - `POST   /workspaces/{workspace_id}/backfills/preview` - Preview a fresh backfill plan
//!
//! ## Worker Callbacks
//!
//! - `POST   /tasks/{task_id}/started` - Worker started execution
//! - `POST   /tasks/{task_id}/heartbeat` - Worker heartbeat
//! - `POST   /tasks/{task_id}/completed` - Worker finished execution

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::str::FromStr;
use std::sync::Arc;

use axum::extract::Query as AxumQuery;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use utoipa::{IntoParams, ToSchema};

use crate::context::RequestContext;
use crate::error::{ApiError, ApiErrorBody};
use crate::orchestration_compaction::{append_event_and_compact, append_events_and_compact};
use crate::paths::{
    MANIFEST_IDEMPOTENCY_PREFIX, MANIFEST_LATEST_INDEX_PATH, MANIFEST_PREFIX,
    backfill_idempotency_path,
};
use crate::routes::manifests::StoredManifest;
use crate::server::AppState;
use crate::worker_pull_pilot::require_legacy_flow_writes;
use arco_core::{
    Error as CoreError, ScopedStorage, StorageBackend, WritePrecondition, WriteResult,
};
use arco_flow::error::Error as FlowError;
use arco_flow::orchestration::compactor::{
    BackfillChunkRow, BackfillRow, FoldState, MicroCompactor, PartitionStatusRow, RunRow,
    RunState as FoldRunState, ScheduleDefinitionRow, ScheduleStateRow, ScheduleTickRow,
    SensorEvalRow, SensorStateRow, TaskRow, TaskState as FoldTaskState,
};
use arco_flow::orchestration::controllers::{PubSubMessage, PushSensorHandler};
use arco_flow::orchestration::events::{
    BackfillState, ChunkState, OrchestrationEvent, OrchestrationEventData, OutputVisibilityState,
    PartitionSelector, RunRequest, SensorEvalStatus, SensorStatus, TaskDef, TickStatus,
    TriggerInfo,
};
use arco_flow::orchestration::interim_manifest_planning::DependencyRelease;
use arco_flow::orchestration::run_key::{
    FingerprintPolicy, ReservationResult, RunKeyReservation, get_reservation, reservation_path,
    reserve_run_key,
};
use arco_flow::orchestration::state::{
    self as flow_state, CancelRunRequest as FlowCancelRunRequest,
    OrchestrationStateService as FlowOrchestrationStateService,
    StateServiceError as FlowStateServiceError,
};
use ulid::Ulid;

// ============================================================================
// Request/Response Types
// ============================================================================

/// Request to trigger a new run.
#[derive(Debug, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase")]
pub struct TriggerRunRequest {
    /// Asset selection (asset keys to materialize).
    #[serde(default)]
    pub selection: Vec<String>,
    /// Include upstream dependencies of the selection.
    #[serde(default)]
    pub include_upstream: bool,
    /// Include downstream dependents of the selection.
    #[serde(default)]
    pub include_downstream: bool,
    /// Partition overrides (key=value strings). Backward-compatible with older clients.
    #[serde(default)]
    pub partitions: Vec<PartitionValue>,
    /// Canonical partition key string (ADR-011). Preferred; cannot be combined with `partitions`.
    #[schema(min_length = 1)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_key: Option<String>,
    /// Idempotency key for deduplication (409 if reused with different payload).
    /// Reservations created before the fingerprint cutoff remain lenient.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_key: Option<String>,
    /// Additional labels for the run.
    #[serde(default)]
    pub labels: HashMap<String, String>,
}

/// Asset selection for a fresh manual run.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PreviewSelectionRequest {
    /// Root asset keys, in dotted or slash form.
    #[serde(default)]
    #[schema(required = true, min_items = 1, max_items = 10000)]
    selection: Vec<String>,
    /// Include upstream dependencies of the selection.
    #[serde(default)]
    include_upstream: bool,
    /// Include downstream dependents of the selection.
    #[serde(default)]
    include_downstream: bool,
}

/// Direct dependency outside the expanded selection, in canonical dotted keys.
#[derive(Debug, Serialize, ToSchema, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OmittedUpstream {
    /// Selected task.
    task_key: String,
    /// Direct upstream asset omitted from the selection.
    upstream_asset_key: String,
}

/// Advisory result for the currently deployed workspace manifest.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PreviewSelectionResponse {
    /// Deployed manifest identifier.
    manifest_id: String,
    /// SHA-256 of the exact stored manifest bytes.
    manifest_sha256: String,
    /// Code version of the deployed manifest.
    code_version_id: String,
    /// Unique pairs sorted by task key, then upstream asset key.
    omitted_upstreams: BTreeSet<OmittedUpstream>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct TriggerRunRequestWithPartitionKey {
    /// Asset selection (asset keys to materialize).
    #[serde(default)]
    pub selection: Vec<String>,
    /// Include upstream dependencies of the selection.
    #[serde(default)]
    pub include_upstream: bool,
    /// Include downstream dependents of the selection.
    #[serde(default)]
    pub include_downstream: bool,
    /// Canonical partition key string (ADR-011).
    #[schema(min_length = 1)]
    pub partition_key: String,
    /// Idempotency key for deduplication (409 if reused with different payload).
    /// Reservations created before the fingerprint cutoff remain lenient.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_key: Option<String>,
    /// Additional labels for the run.
    #[serde(default)]
    pub labels: HashMap<String, String>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct TriggerRunRequestWithPartitions {
    /// Asset selection (asset keys to materialize).
    #[serde(default)]
    pub selection: Vec<String>,
    /// Include upstream dependencies of the selection.
    #[serde(default)]
    pub include_upstream: bool,
    /// Include downstream dependents of the selection.
    #[serde(default)]
    pub include_downstream: bool,
    /// Partition overrides (key=value strings). Backward-compatible with older clients.
    pub partitions: Vec<PartitionValue>,
    /// Idempotency key for deduplication (409 if reused with different payload).
    /// Reservations created before the fingerprint cutoff remain lenient.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_key: Option<String>,
    /// Additional labels for the run.
    #[serde(default)]
    pub labels: HashMap<String, String>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct TriggerRunRequestUnpartitioned {
    /// Asset selection (asset keys to materialize).
    #[serde(default)]
    pub selection: Vec<String>,
    /// Include upstream dependencies of the selection.
    #[serde(default)]
    pub include_upstream: bool,
    /// Include downstream dependents of the selection.
    #[serde(default)]
    pub include_downstream: bool,
    /// Idempotency key for deduplication (409 if reused with different payload).
    /// Reservations created before the fingerprint cutoff remain lenient.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_key: Option<String>,
    /// Additional labels for the run.
    #[serde(default)]
    pub labels: HashMap<String, String>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize, ToSchema, Clone)]
#[serde(untagged)]
pub(crate) enum TriggerRunRequestOpenApi {
    WithPartitionKey(TriggerRunRequestWithPartitionKey),
    WithPartitions(TriggerRunRequestWithPartitions),
    Unpartitioned(TriggerRunRequestUnpartitioned),
}

/// Rerun mode values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub enum RerunMode {
    /// Rerun all tasks that did not succeed in the parent run.
    FromFailure,
    /// Rerun a user-chosen subset of tasks from the parent plan.
    Subset,
}

/// Rerun kind values exposed in responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RerunKindResponse {
    /// Rerun tasks that did not succeed.
    FromFailure,
    /// Rerun a selected subset.
    Subset,
}

/// Request to rerun a prior run.
#[derive(Debug, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase")]
pub struct RerunRunRequest {
    /// Rerun mode.
    pub mode: RerunMode,
    /// Selection roots for subset reruns.
    #[serde(default)]
    pub selection: Vec<String>,
    /// Include upstream dependencies of the subset.
    #[serde(default)]
    pub include_upstream: bool,
    /// Include downstream dependents of the subset.
    #[serde(default)]
    pub include_downstream: bool,
    /// Optional run key override.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_key: Option<String>,
    /// Additional labels for the rerun.
    #[serde(default)]
    pub labels: HashMap<String, String>,
}

/// Response after triggering a rerun.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RerunRunResponse {
    /// Run ID (ULID).
    pub run_id: String,
    /// Plan ID for this run.
    pub plan_id: String,
    /// Current run state.
    pub state: RunStateResponse,
    /// Whether this is a new run or an existing one (`run_key` deduplication).
    pub created: bool,
    /// Run creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Parent run ID.
    pub parent_run_id: String,
    /// Rerun kind.
    pub rerun_kind: RerunKindResponse,
    /// Deterministic operator-facing reason for this rerun.
    pub rerun_reason: String,
}

/// Request to backfill a `run_key` reservation fingerprint.
#[derive(Debug, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase")]
pub struct RunKeyBackfillRequest {
    /// Idempotency key to backfill.
    pub run_key: String,
    /// Asset selection (asset keys to materialize).
    #[serde(default)]
    pub selection: Vec<String>,
    /// Include upstream dependencies of the selection.
    #[serde(default)]
    pub include_upstream: bool,
    /// Include downstream dependents of the selection.
    #[serde(default)]
    pub include_downstream: bool,
    /// Partition overrides (key=value pairs). Backward-compatible with older clients.
    /// Cannot be combined with `partitionKey`.
    #[serde(default)]
    pub partitions: Vec<PartitionValue>,
    /// Canonical partition key string (ADR-011). Preferred; cannot be combined with `partitions`.
    #[schema(min_length = 1)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_key: Option<String>,
    /// Additional labels for the run.
    #[serde(default)]
    pub labels: HashMap<String, String>,
}

/// Partition key-value pair.
#[derive(Debug, Deserialize, Serialize, ToSchema, Clone)]
pub struct PartitionValue {
    /// Partition dimension name.
    pub key: String,
    /// Partition value.
    pub value: String,
}

/// Response after triggering a run.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TriggerRunResponse {
    /// Run ID (ULID).
    pub run_id: String,
    /// Plan ID for this run.
    pub plan_id: String,
    /// Current run state.
    pub state: RunStateResponse,
    /// True when an accepted keyed worker-pull replay could not observe run state and returned the legacy PENDING fallback.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub state_unavailable: bool,
    /// Whether this is a new run or an existing one (`run_key` deduplication).
    pub created: bool,
    /// Run creation timestamp.
    pub created_at: DateTime<Utc>,
}

impl TriggerRunResponse {
    fn replayed(reservation: RunKeyReservation, state: Option<RunStateResponse>) -> Self {
        Self {
            run_id: reservation.run_id,
            plan_id: reservation.plan_id,
            state: state.unwrap_or(RunStateResponse::Pending),
            state_unavailable: state.is_none(),
            created: false,
            created_at: reservation.created_at,
        }
    }
}

/// Response after backfilling a `run_key` reservation.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RunKeyBackfillResponse {
    /// Run key that was updated.
    pub run_key: String,
    /// Run ID associated with the reservation.
    pub run_id: String,
    /// Fingerprint stored on the reservation.
    pub request_fingerprint: String,
    /// Whether the reservation was updated.
    pub updated: bool,
    /// Reservation creation timestamp.
    pub created_at: DateTime<Utc>,
}

/// Run state values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RunStateResponse {
    /// Run is pending (waiting to start).
    Pending,
    /// Run is actively executing.
    Running,
    /// Run cancellation has been requested.
    Cancelling,
    /// Run completed successfully.
    Succeeded,
    /// Run failed.
    Failed,
    /// Run was cancelled.
    Cancelled,
    /// Run timed out.
    TimedOut,
}

/// Task output visibility summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskOutputVisibilityStateResponse {
    /// Output exists but is not consumable yet.
    Pending,
    /// Output is visible and consumable.
    Visible,
    /// Output permanently failed to become visible.
    Failed,
}

/// Full run details response.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RunResponse {
    /// Run ID.
    pub run_id: String,
    /// Workspace ID.
    pub workspace_id: String,
    /// Plan ID.
    pub plan_id: String,
    /// Current state.
    pub state: RunStateResponse,
    /// Run creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Run start timestamp (when first task started).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    /// Run completion timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    /// Task execution summaries.
    pub tasks: Vec<TaskSummary>,
    /// Task counts by state.
    pub task_counts: TaskCounts,
    /// Run labels.
    #[serde(default)]
    pub labels: HashMap<String, String>,
    /// Parent run ID (for reruns).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_run_id: Option<String>,
    /// Rerun kind (for reruns).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rerun_kind: Option<RerunKindResponse>,
    /// Deterministic operator-facing reason for rerun creation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rerun_reason: Option<String>,
}

/// Task execution summary.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskSummary {
    /// Task key.
    pub task_key: String,
    /// Asset key (if asset task).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_key: Option<String>,
    /// Task state.
    pub state: TaskStateResponse,
    /// Whether successful completion requires a visible output.
    pub requires_visible_output: bool,
    /// Current attempt number.
    pub attempt: u32,
    /// Task start time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    /// Task completion time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    /// Error message (if failed).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    /// Deterministic execution lineage reference for successful materializations.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_lineage_ref: Option<String>,
    /// Delta table recorded for this materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_table: Option<String>,
    /// Delta version recorded for this materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_version: Option<i64>,
    /// Delta partition recorded for this materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_partition: Option<String>,
    /// Retry attribution for tasks that consumed retries.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_attribution: Option<TaskRetryAttributionResponse>,
    /// Skip attribution for tasks skipped due to upstream outcomes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skip_attribution: Option<TaskSkipAttributionResponse>,
    /// Output visibility state for required-output tasks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_visibility_state: Option<TaskOutputVisibilityStateResponse>,
    /// When output became visible.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub published_at: Option<DateTime<Utc>>,
    /// Publish failure details for output visibility failures.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub publish_error: Option<String>,
}

/// Retry attribution details for a task.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskRetryAttributionResponse {
    /// Number of retries consumed before current attempt.
    pub retries: u32,
    /// Deterministic reason code.
    pub reason: String,
}

/// Skip attribution details for a task.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskSkipAttributionResponse {
    /// Upstream task that caused this skip.
    pub upstream_task_key: String,
    /// Upstream resolution that propagated the skip.
    pub upstream_resolution: String,
}

/// Task state values.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskStateResponse {
    /// Task is pending (waiting for dependencies).
    Pending,
    /// Task is queued (ready to execute).
    Queued,
    /// Task is running.
    Running,
    /// Task succeeded.
    Succeeded,
    /// Task failed.
    Failed,
    /// Task was skipped (upstream failure).
    Skipped,
    /// Task was cancelled.
    Cancelled,
}

/// Task counts by state.
#[derive(Debug, Default, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskCounts {
    /// Total tasks.
    pub total: u32,
    /// Pending tasks.
    pub pending: u32,
    /// Queued tasks.
    pub queued: u32,
    /// Running tasks.
    pub running: u32,
    /// Succeeded tasks.
    pub succeeded: u32,
    /// Failed tasks.
    pub failed: u32,
    /// Skipped tasks.
    pub skipped: u32,
    /// Cancelled tasks.
    pub cancelled: u32,
}

/// Query parameters for listing runs.
#[derive(Debug, Default, Deserialize, ToSchema, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListRunsQuery {
    /// Maximum number of runs to return.
    #[serde(default = "default_limit")]
    pub limit: u32,
    /// Cursor for pagination.
    pub cursor: Option<String>,
    /// Filter by state.
    pub state: Option<RunStateResponse>,
}

fn default_limit() -> u32 {
    20
}

const MAX_LIST_LIMIT: u32 = 200;
const DEFAULT_LIMIT: u32 = 50;
const DEFAULT_LOG_PAGE_LIMIT: u32 = 50;
const MAX_LOG_PAGE_LIMIT: u32 = 200;
const MAX_AGGREGATED_LOG_BYTES: usize = 8 * 1024 * 1024;
const LOG_ENTRY_FRAMING_BYTES: usize = 10;
const NEXT_LOG_CURSOR_HEADER: &str = "x-arco-next-cursor";

fn default_log_page_limit() -> u32 {
    DEFAULT_LOG_PAGE_LIMIT
}

// Input size limits (defense-in-depth; avoid pathological CPU/memory in validation/fingerprinting).
const MAX_RUN_KEY_LEN: usize = 256;
const MAX_PARTITION_KEY_LEN: usize = 1024;
const MAX_SELECTION_ITEMS: usize = 10_000;
const MAX_SELECTION_ITEM_LEN: usize = 256;
const MAX_LABELS: usize = 128;
const MAX_LABEL_KEY_LEN: usize = 128;
const MAX_LABEL_VALUE_LEN: usize = 2048;
const MAX_PARTITIONS: usize = 128;
const MAX_PARTITION_DIM_LEN: usize = 64;
const MAX_PARTITION_VALUE_LEN: usize = 256;

/// Response for listing runs.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListRunsResponse {
    /// List of runs.
    pub runs: Vec<RunListItem>,
    /// Next page cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Run list item (summary).
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RunListItem {
    /// Run ID.
    pub run_id: String,
    /// Current state.
    pub state: RunStateResponse,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Completion timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    /// Total task count.
    pub task_count: u32,
    /// Tasks succeeded.
    pub tasks_succeeded: u32,
    /// Tasks failed.
    pub tasks_failed: u32,
    /// Parent run ID (for reruns).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_run_id: Option<String>,
    /// Rerun kind (for reruns).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rerun_kind: Option<RerunKindResponse>,
}

/// Request to cancel a run.
#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CancelRunRequest {
    /// Reason for cancellation.
    pub reason: Option<String>,
}

/// Response after cancelling a run.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CancelRunResponse {
    /// Run ID.
    pub run_id: String,
    /// New state (should be CANCELLED or CANCELLING).
    pub state: RunStateResponse,
    /// Cancellation timestamp.
    pub cancelled_at: DateTime<Utc>,
}

/// Legacy request format for the retired workspace log upload endpoint.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RunLogsRequest {
    /// Task key that produced the logs.
    pub task_key: String,
    /// Attempt number (1-indexed).
    pub attempt: u32,
    /// Captured stdout.
    #[serde(default)]
    pub stdout: String,
    /// Captured stderr.
    #[serde(default)]
    pub stderr: String,
}

/// Response after uploading logs.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RunLogsResponse {
    /// Stored log path (relative to workspace scope).
    pub path: String,
    /// Size of the stored log payload in bytes.
    pub size_bytes: u64,
}

/// Query parameters for retrieving logs.
#[derive(Debug, Deserialize, ToSchema, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct RunLogsQuery {
    /// Filter by task key.
    pub task_key: Option<String>,
    /// Maximum number of log objects to aggregate.
    #[serde(default = "default_log_page_limit")]
    #[schema(minimum = 1, maximum = 200, default = 50)]
    pub limit: u32,
    /// Opaque cursor returned in the `x-arco-next-cursor` response header.
    pub cursor: Option<String>,
}

impl Default for RunLogsQuery {
    fn default() -> Self {
        Self {
            task_key: None,
            limit: default_log_page_limit(),
            cursor: None,
        }
    }
}

/// Request to manually evaluate a sensor.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ManualSensorEvaluateRequest {
    /// Raw payload to pass to the sensor evaluator.
    pub payload: serde_json::Value,
    /// Message attributes to pass to the evaluator.
    #[serde(default)]
    pub attributes: HashMap<String, String>,
    /// Optional message identifier for idempotency.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
}

/// Response after manually evaluating a sensor.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ManualSensorEvaluateResponse {
    /// Evaluation identifier.
    pub eval_id: String,
    /// Message identifier used for idempotency.
    pub message_id: String,
    /// Evaluation status.
    #[serde(flatten)]
    pub status: SensorEvalStatusResponse,
    /// Run requests produced by the evaluation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub run_requests: Vec<RunRequestResponse>,
    /// Number of events written to the ledger.
    pub events_written: u32,
    /// Warning if manual evaluate bypassed sensor status (paused/error).
    /// Manual evaluate always runs regardless of sensor operational state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
}

/// Sensor evaluation status (API response).
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SensorEvalStatusResponse {
    /// Sensor triggered one or more runs.
    Triggered,
    /// Sensor evaluated but no new data found.
    NoNewData,
    /// Sensor evaluation failed.
    Error {
        /// Error message describing the failure.
        message: String,
    },
    /// Sensor evaluation was skipped due to stale cursor (CAS failed).
    SkippedStaleCursor,
}

/// Sensor evaluation status filter (query parameter).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SensorEvalStatusFilter {
    /// Sensor triggered one or more runs.
    Triggered,
    /// Sensor evaluated but no new data found.
    NoNewData,
    /// Sensor evaluation failed.
    Error,
    /// Sensor evaluation was skipped due to stale cursor (CAS failed).
    SkippedStaleCursor,
}

/// Run request returned from sensor evaluation.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RunRequestResponse {
    /// Stable run key for idempotency.
    pub run_key: String,
    /// Fingerprint of the request payload for conflict detection.
    pub request_fingerprint: String,
    /// Assets to materialize.
    pub asset_selection: Vec<String>,
    /// Optional partition selection.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_selection: Option<Vec<String>>,
    /// Code version used to evaluate the run request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code_version: Option<String>,
}

// ============================================================================
// Schedule API Types
// ============================================================================

/// Schedule state response.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleResponse {
    /// Schedule identifier.
    pub schedule_id: String,
    /// Cron expression for the schedule.
    pub cron_expression: String,
    /// IANA timezone used for evaluation.
    pub timezone: String,
    /// Maximum time window for catchup.
    pub catchup_window_minutes: u32,
    /// Maximum number of ticks to catch up per evaluation.
    pub max_catchup_ticks: u32,
    /// Asset selection snapshot stored with the definition.
    pub asset_selection: Vec<String>,
    /// Whether the schedule is enabled.
    pub enabled: bool,
    /// Current definition version.
    pub definition_version: String,
    /// Last `scheduled_for` timestamp that was processed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_scheduled_for: Option<DateTime<Utc>>,
    /// Last tick ID that was processed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_tick_id: Option<String>,
    /// Last run key generated.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_run_key: Option<String>,
}

/// Response for listing schedules.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListSchedulesResponse {
    /// List of schedules.
    pub schedules: Vec<ScheduleResponse>,
    /// Next page cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Request body for creating/updating a schedule definition.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpsertScheduleRequest {
    /// Cron expression for the schedule.
    pub cron_expression: String,
    /// IANA timezone used for evaluation.
    pub timezone: String,
    /// Maximum time window for catchup.
    pub catchup_window_minutes: u32,
    /// Maximum number of ticks to catch up per evaluation.
    pub max_catchup_ticks: u32,
    /// Asset selection snapshot stored with the definition.
    #[serde(default)]
    pub asset_selection: Vec<String>,
    /// Whether the schedule is enabled.
    pub enabled: bool,
}

/// Schedule tick response.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleTickResponse {
    /// Unique tick ID.
    pub tick_id: String,
    /// Schedule identifier.
    pub schedule_id: String,
    /// When this tick was scheduled for.
    pub scheduled_for: DateTime<Utc>,
    /// Asset selection at tick time.
    pub asset_selection: Vec<String>,
    /// Tick status.
    pub status: TickStatusResponse,
    /// Skip reason when status is `SKIPPED`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skip_reason: Option<String>,
    /// Error message when status is `FAILED`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    /// Run key if a run was requested.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_key: Option<String>,
    /// Run ID if resolved.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
}

/// Tick status values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TickStatusResponse {
    /// Tick triggered a run.
    Triggered,
    /// Tick was skipped.
    Skipped,
    /// Tick failed to evaluate.
    Failed,
}

/// Response for listing schedule ticks.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListScheduleTicksResponse {
    /// List of ticks.
    pub ticks: Vec<ScheduleTickResponse>,
    /// Next page cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Query parameters for listing schedule ticks.
#[derive(Debug, Default, Deserialize, ToSchema, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListTicksQuery {
    /// Maximum ticks to return.
    pub limit: Option<u32>,
    /// Cursor for pagination.
    pub cursor: Option<String>,
    /// Filter by tick status.
    pub status: Option<TickStatusResponse>,
}

/// Query parameters for listing sensor evaluations.
#[derive(Debug, Default, Deserialize, ToSchema, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListSensorEvalsQuery {
    /// Maximum evaluations to return.
    pub limit: Option<u32>,
    /// Cursor for pagination.
    pub cursor: Option<String>,
    /// Filter evaluations after this timestamp (inclusive).
    pub since: Option<DateTime<Utc>>,
    /// Filter evaluations before this timestamp (inclusive).
    pub until: Option<DateTime<Utc>>,
    /// Filter by evaluation status.
    pub status: Option<SensorEvalStatusFilter>,
}

// ============================================================================
// Sensor API Types
// ============================================================================

/// Sensor state response.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SensorResponse {
    /// Sensor identifier.
    pub sensor_id: String,
    /// Current cursor value (poll sensors).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Last successful evaluation time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_evaluation_at: Option<DateTime<Utc>>,
    /// Sensor status.
    pub status: SensorStatusResponse,
    /// State version (for CAS).
    pub state_version: u32,
}

/// Sensor status values.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SensorStatusResponse {
    /// Sensor is active.
    Active,
    /// Sensor is paused.
    Paused,
    /// Sensor is in error state.
    Error,
}

/// Response for listing sensors.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListSensorsResponse {
    /// List of sensors.
    pub sensors: Vec<SensorResponse>,
    /// Next page cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Sensor evaluation history response.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SensorEvalResponse {
    /// Evaluation identifier.
    pub eval_id: String,
    /// Sensor identifier.
    pub sensor_id: String,
    /// Cursor before evaluation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor_before: Option<String>,
    /// Cursor after evaluation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor_after: Option<String>,
    /// Evaluation timestamp.
    pub evaluated_at: DateTime<Utc>,
    /// Evaluation status.
    pub status: SensorEvalStatusResponse,
    /// Number of run requests generated.
    pub run_requests_count: u32,
}

/// Response for listing sensor evaluations.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListSensorEvalsResponse {
    /// List of evaluations.
    pub evals: Vec<SensorEvalResponse>,
    /// Next page cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

// ============================================================================
// Backfill API Types
// ============================================================================

const DEFAULT_BACKFILL_CHUNK_SIZE: u32 = 10;
const DEFAULT_BACKFILL_MAX_CONCURRENT_RUNS: u32 = 2;

/// Request to create a backfill.
#[derive(Debug, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase")]
pub struct CreateBackfillRequest {
    /// Assets to backfill.
    #[serde(default)]
    pub asset_selection: Vec<String>,
    /// Partition selector.
    pub partition_selector: PartitionSelectorRequest,
    /// Client request ID for idempotency.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_request_id: Option<String>,
    /// Number of partitions per chunk (0 uses default).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chunk_size: Option<u32>,
    /// Maximum concurrent partition runs (0 uses default).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrent_runs: Option<u32>,
}

/// Response after creating a backfill.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateBackfillResponse {
    /// Backfill identifier.
    pub backfill_id: String,
    /// Event ID that was accepted.
    pub accepted_event_id: String,
    /// Time the event was accepted.
    pub accepted_at: DateTime<Utc>,
}

/// Maximum partition keys listed by a backfill preview.
const BACKFILL_PREVIEW_PARTITION_KEY_LIMIT: usize = 100;

/// Planning inputs of a backfill create request, without its idempotency key.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PreviewBackfillRequest {
    /// Assets to backfill.
    #[serde(default)]
    pub asset_selection: Vec<String>,
    /// Partition selector.
    pub partition_selector: PartitionSelectorRequest,
    /// Number of partitions per chunk (0 uses default).
    #[serde(default)]
    #[schema(format = Int64, minimum = 0, maximum = 4_294_967_295_u32)]
    pub chunk_size: Option<u32>,
    /// Maximum concurrent partition runs (0 uses default).
    #[serde(default)]
    #[schema(format = Int64, minimum = 0, maximum = 4_294_967_295_u32)]
    pub max_concurrent_runs: Option<u32>,
}

/// Bounded plan of a fresh backfill against the currently deployed manifest.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PreviewBackfillResponse {
    /// Deployed manifest identifier.
    pub manifest_id: String,
    /// SHA-256 of the exact stored manifest bytes.
    pub manifest_sha256: String,
    /// Code version of the deployed manifest.
    pub code_version_id: String,
    /// Number of partitions per chunk, after defaults.
    #[schema(format = Int64, minimum = 0, maximum = 4_294_967_295_u32)]
    pub chunk_size: u32,
    /// Maximum concurrent partition runs, after defaults.
    #[schema(format = Int64, minimum = 0, maximum = 4_294_967_295_u32)]
    pub max_concurrent_runs: u32,
    /// Partitions the backfill selects.
    #[schema(format = Int64, minimum = 0, maximum = 4_294_967_295_u32)]
    pub total_partitions: u32,
    /// Chunks the backfill plans: `totalPartitions` divided by `chunkSize`, rounded up.
    #[schema(format = Int64, minimum = 0, maximum = 4_294_967_295_u32)]
    pub total_chunks: u32,
    /// Partition runs the backfill requests, one per partition.
    #[schema(format = Int64, minimum = 0, maximum = 4_294_967_295_u32)]
    pub total_runs: u32,
    /// Leading partition keys in planning order, at most 100.
    pub partition_keys: Vec<String>,
    /// Whether `partitionKeys` omits later keys.
    pub truncated: bool,
    /// Final partition key in planning order.
    pub last_partition_key: String,
}

/// Partition selector request.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PartitionSelectorRequest {
    /// Range of partitions.
    Range {
        /// Start partition (inclusive).
        start: String,
        /// End partition (inclusive).
        end: String,
    },
    /// Explicit list of partitions.
    Explicit {
        /// Partition keys.
        partitions: Vec<String>,
    },
    /// Filter-based selection.
    Filter {
        /// Filter bounds. Supported keys: `start`, `end`, `partition_start`, `partition_end`.
        filters: HashMap<String, String>,
    },
}

/// Backfill response.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BackfillResponse {
    /// Backfill identifier.
    pub backfill_id: String,
    /// Assets to backfill.
    pub asset_selection: Vec<String>,
    /// Partition selector.
    pub partition_selector: PartitionSelectorResponse,
    /// Number of partitions per chunk.
    pub chunk_size: u32,
    /// Maximum concurrent partition runs.
    pub max_concurrent_runs: u32,
    /// Current state.
    pub state: BackfillStateResponse,
    /// State version (for CAS).
    pub state_version: u32,
    /// Stable reason when a legacy backfill cannot be planned.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
    /// When the backfill was created.
    pub created_at: DateTime<Utc>,
    /// Chunk counts by state.
    pub chunk_counts: ChunkCounts,
}

/// Partition selector response.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PartitionSelectorResponse {
    /// Range of partitions.
    Range {
        /// Start partition (inclusive).
        start: String,
        /// End partition (inclusive).
        end: String,
    },
    /// Explicit list of partitions.
    Explicit {
        /// Partition keys.
        partitions: Vec<String>,
    },
    /// Filter-based selection.
    Filter {
        /// Filter bounds (`start`/`end`) captured on the backfill.
        filters: HashMap<String, String>,
    },
}

/// Backfill state values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BackfillStateResponse {
    /// Backfill created but not yet started.
    Pending,
    /// Backfill is actively processing chunks.
    Running,
    /// Backfill is paused.
    Paused,
    /// All chunks completed successfully.
    Succeeded,
    /// At least one chunk failed after retries.
    Failed,
    /// Backfill was cancelled.
    Cancelled,
}

/// Chunk counts by state.
#[derive(Debug, Clone, Default, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ChunkCounts {
    /// Total chunks.
    pub total: u32,
    /// Pending chunks.
    pub pending: u32,
    /// Running chunks.
    pub running: u32,
    /// Succeeded chunks.
    pub succeeded: u32,
    /// Failed chunks.
    pub failed: u32,
}

/// Response for listing backfills.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListBackfillsResponse {
    /// List of backfills.
    pub backfills: Vec<BackfillResponse>,
    /// Next page cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Backfill chunk response.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BackfillChunkResponse {
    /// Chunk identifier.
    pub chunk_id: String,
    /// Backfill identifier.
    pub backfill_id: String,
    /// Zero-indexed chunk number.
    pub chunk_index: u32,
    /// Partition keys in this chunk.
    pub partition_keys: Vec<String>,
    /// Legacy run key, or a versioned prefix for per-partition run keys.
    pub run_key: String,
    /// Legacy chunk run ID if resolved; omitted for run-per-partition chunks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Per-partition run keys and their resolved IDs for run-per-partition chunks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub partition_runs: Vec<BackfillPartitionRunResponse>,
    /// First partition planning failure, when present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
    /// Chunk state.
    pub state: ChunkStateResponse,
}

/// Run associated with one partition in a backfill chunk.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BackfillPartitionRunResponse {
    /// Partition key included in this run.
    pub partition_key: String,
    /// Deterministic run key.
    pub run_key: String,
    /// Run ID once the request has been folded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Planning rejection reason, when the request was rejected.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
}

/// Chunk state values.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ChunkStateResponse {
    /// Chunk is pending.
    Pending,
    /// Chunk has been planned.
    Planned,
    /// Chunk run is in progress.
    Running,
    /// Chunk completed successfully.
    Succeeded,
    /// Chunk failed.
    Failed,
}

/// Response for listing backfill chunks.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListBackfillChunksResponse {
    /// List of chunks.
    pub chunks: Vec<BackfillChunkResponse>,
    /// Next page cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

// ============================================================================
// Partition Status API Types
// ============================================================================

/// Partition status response.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PartitionStatusApiResponse {
    /// Asset key.
    pub asset_key: String,
    /// Partition key.
    pub partition_key: String,
    /// Run that last materialized (success only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_materialization_run_id: Option<String>,
    /// Timestamp of last successful materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_materialization_at: Option<DateTime<Utc>>,
    /// Whether this partition is stale.
    pub is_stale: bool,
    /// Why the partition is stale.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stale_reason: Option<String>,
    /// Dimension key-values for the partition.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub partition_values: HashMap<String, String>,
    /// Delta table recorded for the latest successful materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_table: Option<String>,
    /// Delta version recorded for the latest successful materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_version: Option<i64>,
    /// Delta partition recorded for the latest successful materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_partition: Option<String>,
    /// Deterministic execution lineage reference.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_lineage_ref: Option<String>,
}

/// Response for listing partitions.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListPartitionsResponse {
    /// List of partitions.
    pub partitions: Vec<PartitionStatusApiResponse>,
    /// Next page cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Asset partition summary response.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetPartitionSummaryResponse {
    /// Asset key.
    pub asset_key: String,
    /// Total partition count.
    pub total_partitions: u32,
    /// Materialized partition count.
    pub materialized_partitions: u32,
    /// Stale partition count.
    pub stale_partitions: u32,
    /// Missing partition count.
    pub missing_partitions: u32,
}

// ============================================================================
// Query Parameter Types
// ============================================================================

/// Common list query parameters.
#[derive(Debug, Default, Deserialize, ToSchema, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListQuery {
    /// Maximum items to return.
    pub limit: Option<u32>,
    /// Cursor for pagination.
    pub cursor: Option<String>,
}

/// Query parameters for listing backfills.
#[derive(Debug, Default, Deserialize, ToSchema, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListBackfillsQuery {
    /// Maximum backfills to return.
    pub limit: Option<u32>,
    /// Cursor for pagination.
    pub cursor: Option<String>,
    /// Filter by state.
    pub state: Option<BackfillStateResponse>,
}

/// Query parameters for listing backfill chunks.
#[derive(Debug, Default, Deserialize, ToSchema, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListChunksQuery {
    /// Maximum chunks to return.
    pub limit: Option<u32>,
    /// Cursor for pagination.
    pub cursor: Option<String>,
    /// Filter by state.
    pub state: Option<ChunkStateResponse>,
}

/// Query parameters for listing partitions.
#[derive(Debug, Default, Deserialize, ToSchema, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListPartitionsQuery {
    /// Maximum partitions to return.
    pub limit: Option<u32>,
    /// Cursor for pagination.
    pub cursor: Option<String>,
    /// Filter by asset key.
    pub asset_key: Option<String>,
    /// Filter to stale partitions only.
    pub stale_only: Option<bool>,
}

// ============================================================================
// Helpers
// ============================================================================

fn ensure_workspace(ctx: &RequestContext, workspace_id: &str) -> Result<(), ApiError> {
    if workspace_id != ctx.workspace {
        return Err(ApiError::not_found("workspace not found"));
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LatestManifestIndex {
    latest_manifest_id: String,
    deployed_at: DateTime<Utc>,
}

#[cfg(test)]
use arco_flow::orchestration::interim_manifest_planning::DimensionSpec;
use arco_flow::orchestration::interim_manifest_planning::PartitioningSpec;

#[derive(Debug, Clone)]
struct ResolvedPartitionKey {
    canonical: Option<String>,
    legacy_canonical: Option<String>,
}

impl ResolvedPartitionKey {
    fn canonical(&self) -> Option<&str> {
        self.canonical.as_deref()
    }
}

struct ManifestContext {
    known_assets: HashSet<String>,
    partitioning_specs: HashMap<String, PartitioningSpec>,
}

struct RunPlanContext {
    accepted_manifest: arco_flow::orchestration::accepted_plan::AcceptedManifestRef,
    task_payloads: BTreeMap<String, serde_json::Value>,
    code_version_id: String,
    graph: arco_flow::orchestration::AssetGraph,
    /// Partition declarations of the accepted manifest, keyed by canonical asset key.
    partitioning: BTreeMap<String, serde_json::Value>,
    root_assets: Vec<String>,
    partitioning_spec: PartitioningSpec,
}

async fn load_latest_manifest(storage: &ScopedStorage) -> Result<Option<StoredManifest>, ApiError> {
    match storage.get_raw(MANIFEST_LATEST_INDEX_PATH).await {
        Ok(bytes) => match serde_json::from_slice::<LatestManifestIndex>(&bytes) {
            Ok(index) => {
                let path = crate::paths::manifest_path(&index.latest_manifest_id);
                match storage.get_raw(&path).await {
                    Ok(bytes) => match serde_json::from_slice::<StoredManifest>(&bytes) {
                        Ok(stored) => return Ok(Some(stored)),
                        Err(err) => {
                            tracing::warn!(
                                manifest_id = %index.latest_manifest_id,
                                error = ?err,
                                "failed to parse manifest referenced by latest index; falling back to scan"
                            );
                        }
                    },
                    Err(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. }) => {
                        tracing::warn!(
                            manifest_id = %index.latest_manifest_id,
                            "latest manifest index referenced missing manifest; falling back to scan"
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            manifest_id = %index.latest_manifest_id,
                            error = ?err,
                            "failed to read manifest referenced by latest index; falling back to scan"
                        );
                    }
                }
            }
            Err(err) => {
                tracing::warn!(
                    error = ?err,
                    "failed to parse latest manifest index; falling back to scan"
                );
            }
        },
        Err(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. }) => {}
        Err(err) => {
            tracing::warn!(
                error = ?err,
                "failed to read latest manifest index; falling back to scan"
            );
        }
    }

    let entries = storage
        .list_meta(MANIFEST_PREFIX)
        .await
        .map_err(|e| ApiError::internal(format!("failed to list manifests: {e}")))?;

    let mut latest: Option<StoredManifest> = None;

    for entry in entries {
        let path = entry.path.as_str();
        // The ADR-045 format-capability marker shares the prefix but is no
        // deploy manifest.
        if path.starts_with(MANIFEST_IDEMPOTENCY_PREFIX)
            || path.ends_with("_index.json")
            || path == arco_catalog::authz::formats::FORMAT_MARKER_PATH
        {
            continue;
        }
        if !std::path::Path::new(path)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
        {
            continue;
        }

        let bytes = match storage.get_raw(path).await {
            Ok(b) => b,
            Err(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. }) => continue,
            Err(err) => {
                tracing::warn!(path = %path, error = ?err, "failed to read manifest; skipping");
                continue;
            }
        };

        let stored: StoredManifest = match serde_json::from_slice(&bytes) {
            Ok(stored) => stored,
            Err(err) => {
                tracing::warn!(path = %path, error = ?err, "failed to parse manifest; skipping");
                continue;
            }
        };

        let should_replace = latest
            .as_ref()
            .is_none_or(|existing| stored.deployed_at > existing.deployed_at);

        if should_replace {
            latest = Some(stored);
        }
    }

    Ok(latest)
}

fn build_manifest_context(stored: &StoredManifest) -> Result<ManifestContext, ApiError> {
    let mut known_assets = HashSet::new();
    let mut partitioning_specs = HashMap::with_capacity(stored.assets.len());

    for asset in &stored.assets {
        let key = arco_flow::orchestration::canonicalize_asset_key(&format!(
            "{}/{}",
            asset.key.namespace, asset.key.name
        ))
        .map_err(|err| {
            ApiError::internal(format!(
                "invalid asset key in manifest {}: {err}",
                stored.manifest_id
            ))
        })?;

        known_assets.insert(key.clone());
        partitioning_specs.insert(key, PartitioningSpec::from_value(&asset.partitioning));
    }

    Ok(ManifestContext {
        known_assets,
        partitioning_specs,
    })
}

fn resolve_root_assets(
    request: &TriggerRunRequest,
    known_assets: &HashSet<String>,
) -> Result<Vec<String>, ApiError> {
    let mut roots = BTreeSet::new();
    let mut unknown_roots = BTreeSet::new();

    for root in &request.selection {
        let canonical = arco_flow::orchestration::canonicalize_asset_key(root)
            .map_err(ApiError::bad_request)?;

        if known_assets.contains(&canonical) {
            roots.insert(canonical);
        } else {
            unknown_roots.insert(canonical);
        }
    }

    if !unknown_roots.is_empty() {
        return Err(ApiError::bad_request(format!(
            "unknown asset keys: {}",
            unknown_roots.into_iter().collect::<Vec<_>>().join(", ")
        )));
    }

    Ok(roots.into_iter().collect())
}

fn derive_run_partitioning_spec(
    root_assets: &[String],
    partitioning_specs: &HashMap<String, PartitioningSpec>,
    has_partition_request: bool,
) -> Result<PartitioningSpec, ApiError> {
    let mut base_spec: Option<PartitioningSpec> = None;

    for root in root_assets {
        let spec = partitioning_specs.get(root).cloned().unwrap_or_default();

        if has_partition_request && !spec.is_partitioned {
            return Err(ApiError::bad_request(format!(
                "partition key provided for unpartitioned asset: {root}"
            )));
        }

        if let Some(existing) = base_spec.as_ref() {
            if has_partition_request && !existing.matches(&spec) {
                return Err(ApiError::bad_request(
                    "partitioned root assets must share identical partitioning".to_string(),
                ));
            }
        } else {
            base_spec = Some(spec);
        }
    }

    Ok(base_spec.unwrap_or_default())
}

async fn load_run_plan_context(
    storage: &ScopedStorage,
    request: &TriggerRunRequest,
) -> Result<RunPlanContext, ApiError> {
    let stored = load_latest_manifest(storage).await?;
    let Some(stored) = stored else {
        return Err(ApiError::bad_request(
            "no manifest deployed for workspace; deploy a manifest before triggering a run",
        ));
    };

    let bytes = storage
        .get_raw(&crate::paths::manifest_path(&stored.manifest_id))
        .await?;
    let immutable: StoredManifest = serde_json::from_slice(&bytes)
        .map_err(|e| ApiError::internal(format!("invalid accepted manifest: {e}")))?;
    if immutable.manifest_id != stored.manifest_id
        || immutable.tenant_id != storage.tenant_id()
        || immutable.workspace_id != storage.workspace_id()
    {
        return Err(ApiError::internal(
            "deployed manifest identity or scope mismatch",
        ));
    }
    run_plan_context_from_manifest(&immutable, &bytes, request)
}

fn run_plan_context_from_manifest(
    stored: &StoredManifest,
    bytes: &[u8],
    request: &TriggerRunRequest,
) -> Result<RunPlanContext, ApiError> {
    let manifest_context = build_manifest_context(stored)?;
    let snapshot =
        arco_flow::orchestration::interim_manifest_planning::ManifestSnapshot::from_bytes(
            &stored.tenant_id,
            &stored.workspace_id,
            &stored.manifest_id,
            bytes,
        )
        .map_err(|error| match error {
            arco_flow::error::Error::Configuration { message } => ApiError::internal(message),
            other => ApiError::internal(format!("invalid accepted manifest: {other}")),
        })?;
    let root_assets = resolve_root_assets(request, &manifest_context.known_assets)?;
    let has_partition_request = request.partition_key.is_some() || !request.partitions.is_empty();
    let partitioning_spec = derive_run_partitioning_spec(
        &root_assets,
        &manifest_context.partitioning_specs,
        has_partition_request,
    )?;
    Ok(RunPlanContext {
        accepted_manifest: snapshot.manifest,
        task_payloads: snapshot.task_payloads,
        code_version_id: snapshot.code_version_id,
        graph: snapshot.graph,
        partitioning: snapshot.partitioning,
        root_assets,
        partitioning_spec,
    })
}

/// Plans a manual run through the shared manifest planner.
///
/// The selected partition key reaches only partitioned assets that accept it;
/// unpartitioned upstreams and downstreams run unpartitioned.
fn build_task_defs_for_request(
    context: &RunPlanContext,
    request: &TriggerRunRequest,
    partition_key: Option<&str>,
    partition_time_string_cutoff: Option<DateTime<Utc>>,
) -> Result<Vec<TaskDef>, ApiError> {
    let options = arco_flow::orchestration::SelectionOptions {
        include_upstream: request.include_upstream,
        include_downstream: request.include_downstream,
    };

    arco_flow::orchestration::interim_manifest_planning::plan_manifest_tasks(
        &context.graph,
        &context.partitioning,
        &context.root_assets,
        options,
        partition_key,
        partition_time_string_cutoff,
        Utc::now(),
    )
    .map_err(|error| ApiError::bad_request(error.to_string()))
}

type PlanGraph = (
    HashMap<String, TaskRow>,
    HashMap<String, Vec<String>>,
    HashMap<String, Vec<String>>,
);

fn build_plan_graph_for_run(fold_state: &FoldState, run_id: &str) -> PlanGraph {
    let mut tasks_by_key = HashMap::new();
    for row in fold_state.tasks.values().filter(|row| row.run_id == run_id) {
        tasks_by_key.insert(row.task_key.clone(), row.clone());
    }

    let mut upstream_by_task: HashMap<String, Vec<String>> = HashMap::new();
    let mut downstream_by_task: HashMap<String, Vec<String>> = HashMap::new();

    for task_key in tasks_by_key.keys() {
        upstream_by_task.insert(task_key.clone(), Vec::new());
        downstream_by_task.insert(task_key.clone(), Vec::new());
    }

    for edge in fold_state
        .dep_satisfaction
        .values()
        .filter(|edge| edge.run_id == run_id)
    {
        if !tasks_by_key.contains_key(&edge.upstream_task_key)
            || !tasks_by_key.contains_key(&edge.downstream_task_key)
        {
            continue;
        }

        upstream_by_task
            .entry(edge.downstream_task_key.clone())
            .or_default()
            .push(edge.upstream_task_key.clone());
        downstream_by_task
            .entry(edge.upstream_task_key.clone())
            .or_default()
            .push(edge.downstream_task_key.clone());
    }

    for value in upstream_by_task.values_mut() {
        value.sort();
        value.dedup();
    }
    for value in downstream_by_task.values_mut() {
        value.sort();
        value.dedup();
    }

    (tasks_by_key, upstream_by_task, downstream_by_task)
}

fn close_task_selection(
    roots: &[String],
    include_upstream: bool,
    include_downstream: bool,
    upstream_by_task: &HashMap<String, Vec<String>>,
    downstream_by_task: &HashMap<String, Vec<String>>,
) -> BTreeSet<String> {
    let mut selected: BTreeSet<String> = roots.iter().cloned().collect();

    if include_upstream {
        let mut queue: VecDeque<String> = roots.iter().cloned().collect();
        while let Some(current) = queue.pop_front() {
            let upstream = upstream_by_task.get(&current).cloned().unwrap_or_default();
            for upstream_key in upstream {
                if selected.insert(upstream_key.clone()) {
                    queue.push_back(upstream_key);
                }
            }
        }
    }

    if include_downstream {
        let mut queue: VecDeque<String> = roots.iter().cloned().collect();
        while let Some(current) = queue.pop_front() {
            let downstream = downstream_by_task
                .get(&current)
                .cloned()
                .unwrap_or_default();
            for downstream_key in downstream {
                if selected.insert(downstream_key.clone()) {
                    queue.push_back(downstream_key);
                }
            }
        }
    }

    selected
}

fn task_defs_for_rerun(
    tasks_by_key: &HashMap<String, TaskRow>,
    selected: &BTreeSet<String>,
    upstream_by_task: &HashMap<String, Vec<String>>,
) -> Vec<TaskDef> {
    let mut tasks = Vec::new();

    for task_key in selected {
        let Some(task_row) = tasks_by_key.get(task_key) else {
            continue;
        };

        let mut depends_on: Vec<String> = upstream_by_task
            .get(task_key)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|upstream| selected.contains(upstream))
            .collect();
        depends_on.sort();

        tasks.push(TaskDef {
            key: task_key.clone(),
            depends_on,
            asset_key: task_row.asset_key.clone(),
            partition_key: task_row.partition_key.clone(),
            max_attempts: task_row.max_attempts,
            heartbeat_timeout_sec: task_row.heartbeat_timeout_sec,
            requires_visible_output: task_row.requires_visible_output,
        });
    }

    tasks.sort_by(|a, b| a.key.cmp(&b.key));
    tasks
}

fn compute_rerun_run_key(
    parent_run_id: &str,
    rerun_kind: RerunKindResponse,
    selected_tasks: &BTreeSet<String>,
    partition_keys: &BTreeSet<String>,
) -> Result<String, ApiError> {
    #[derive(Serialize)]
    struct Payload {
        parent_run_id: String,
        rerun_kind: RerunKindResponse,
        selected_tasks: Vec<String>,
        partition_keys: Vec<String>,
    }

    let payload = Payload {
        parent_run_id: parent_run_id.to_string(),
        rerun_kind,
        selected_tasks: selected_tasks.iter().cloned().collect(),
        partition_keys: partition_keys.iter().cloned().collect(),
    };

    let json = serde_json::to_vec(&payload).map_err(|e| {
        ApiError::internal(format!("failed to serialize rerun run_key payload: {e}"))
    })?;
    let hash = Sha256::digest(&json);
    let hex_hash = hex::encode(hash);

    let kind = match rerun_kind {
        RerunKindResponse::FromFailure => "from_failure",
        RerunKindResponse::Subset => "subset",
    };

    Ok(format!("rerun:{parent_run_id}:{kind}:{}", &hex_hash[..16]))
}

#[allow(clippy::too_many_arguments)]
fn compute_rerun_request_fingerprint(
    parent_run_id: &str,
    rerun_kind: RerunKindResponse,
    roots: &[String],
    include_upstream: bool,
    include_downstream: bool,
    selected_tasks: &BTreeSet<String>,
    partition_keys: &BTreeSet<String>,
    labels: &HashMap<String, String>,
) -> Result<String, ApiError> {
    #[derive(Serialize)]
    struct Payload {
        parent_run_id: String,
        rerun_kind: RerunKindResponse,
        roots: Vec<String>,
        include_upstream: bool,
        include_downstream: bool,
        selected_tasks: Vec<String>,
        partition_keys: Vec<String>,
        labels: BTreeMap<String, String>,
    }

    let labels = labels
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<BTreeMap<_, _>>();

    let payload = Payload {
        parent_run_id: parent_run_id.to_string(),
        rerun_kind,
        roots: roots.to_vec(),
        include_upstream,
        include_downstream,
        selected_tasks: selected_tasks.iter().cloned().collect(),
        partition_keys: partition_keys.iter().cloned().collect(),
        labels,
    };

    let json = serde_json::to_vec(&payload).map_err(|e| {
        ApiError::internal(format!(
            "failed to serialize rerun request fingerprint: {e}"
        ))
    })?;
    let hash = Sha256::digest(&json);
    Ok(hex::encode(hash))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DecodedListCursor {
    Start,
    LegacyOffset(usize),
    Key(ListCursorKey),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct ListCursorKey(Vec<String>);

impl ListCursorKey {
    fn single(value: impl Into<String>) -> Self {
        Self(vec![value.into()])
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct EncodedListCursor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keys: Option<Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CursorSort {
    Asc,
    Desc,
}

fn parse_pagination(
    limit: u32,
    cursor: Option<&str>,
) -> Result<(usize, DecodedListCursor), ApiError> {
    if limit == 0 || limit > MAX_LIST_LIMIT {
        return Err(ApiError::bad_request(format!(
            "limit must be between 1 and {MAX_LIST_LIMIT}"
        )));
    }

    let cursor = match cursor {
        Some(value) => decode_list_cursor(value)?,
        None => DecodedListCursor::Start,
    };

    Ok((limit as usize, cursor))
}

fn decode_list_cursor(cursor: &str) -> Result<DecodedListCursor, ApiError> {
    if let Ok(offset) = cursor.parse::<usize>() {
        return Ok(DecodedListCursor::LegacyOffset(offset));
    }

    let decoded = URL_SAFE_NO_PAD
        .decode(cursor.as_bytes())
        .map_err(|_| ApiError::bad_request("invalid cursor"))?;
    let cursor: EncodedListCursor =
        serde_json::from_slice(&decoded).map_err(|_| ApiError::bad_request("invalid cursor"))?;
    match (cursor.keys, cursor.key) {
        (Some(keys), _) if !keys.is_empty() => Ok(DecodedListCursor::Key(ListCursorKey(keys))),
        (None, Some(key)) => Ok(DecodedListCursor::Key(ListCursorKey::single(key))),
        _ => Err(ApiError::bad_request("invalid cursor")),
    }
}

fn encode_list_cursor(key: ListCursorKey) -> Result<String, ApiError> {
    let cursor = EncodedListCursor {
        key: None,
        keys: Some(key.0),
    };
    let encoded = serde_json::to_vec(&cursor)
        .map_err(|e| ApiError::internal(format!("failed to serialize list cursor: {e}")))?;
    Ok(URL_SAFE_NO_PAD.encode(encoded))
}

fn cursor_key(parts: impl IntoIterator<Item = String>) -> ListCursorKey {
    ListCursorKey(parts.into_iter().collect())
}

fn time_cursor_key(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

fn number_cursor_key(value: impl std::fmt::Display) -> String {
    format!("{value:020}")
}

fn compare_cursor_keys(
    left: &ListCursorKey,
    right: &ListCursorKey,
    sort: &[CursorSort],
) -> Result<Ordering, ApiError> {
    if left.0.len() != sort.len() || right.0.len() != sort.len() {
        return Err(ApiError::bad_request("invalid cursor"));
    }

    for ((left_part, right_part), direction) in left.0.iter().zip(&right.0).zip(sort) {
        let ordering = match direction {
            CursorSort::Asc => left_part.cmp(right_part),
            CursorSort::Desc => right_part.cmp(left_part),
        };
        if ordering != Ordering::Equal {
            return Ok(ordering);
        }
    }

    Ok(Ordering::Equal)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum BackfillIdempotencyStatus {
    InProgress,
    Accepted,
}

const fn default_backfill_idempotency_status() -> BackfillIdempotencyStatus {
    BackfillIdempotencyStatus::Accepted
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BackfillIdempotencyRecord {
    idempotency_key: String,
    backfill_id: String,
    accepted_event_id: String,
    accepted_at: DateTime<Utc>,
    fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input: Option<BackfillCreateInput>,
    #[serde(default = "default_backfill_idempotency_status")]
    status: BackfillIdempotencyStatus,
}

#[derive(Debug)]
struct BackfillIdempotencyRecordWithVersion {
    record: BackfillIdempotencyRecord,
    version: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BackfillFingerprintPayload {
    asset_selection: Vec<String>,
    partition_selector: BackfillFingerprintPartitionSelector,
    chunk_size: u32,
    max_concurrent_runs: u32,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum BackfillFingerprintPartitionSelector {
    Range { start: String, end: String },
    Explicit { partition_keys: Vec<String> },
    Filter { filters: BTreeMap<String, String> },
}

impl From<&PartitionSelector> for BackfillFingerprintPartitionSelector {
    fn from(selector: &PartitionSelector) -> Self {
        match selector {
            PartitionSelector::Range { start, end } => Self::Range {
                start: start.clone(),
                end: end.clone(),
            },
            PartitionSelector::Explicit { partition_keys } => Self::Explicit {
                partition_keys: partition_keys.clone(),
            },
            PartitionSelector::Filter { filters } => Self::Filter {
                filters: filters
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            },
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LegacyBackfillFingerprintPayload {
    asset_selection: Vec<String>,
    partitions: Vec<String>,
    chunk_size: u32,
    max_concurrent_runs: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BackfillCreateInput {
    asset_selection: Vec<String>,
    code_version: Option<String>,
    partition_selector: PartitionSelector,
    total_partitions: u32,
    chunk_size: u32,
    max_concurrent_runs: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    partition_manifest: Option<arco_flow::orchestration::accepted_plan::AcceptedManifestRef>,
}

fn compute_backfill_fingerprint(
    asset_selection: &[String],
    partition_selector: &PartitionSelector,
    chunk_size: u32,
    max_concurrent_runs: u32,
) -> Result<String, ApiError> {
    let payload = BackfillFingerprintPayload {
        asset_selection: asset_selection.to_vec(),
        partition_selector: partition_selector.into(),
        chunk_size,
        max_concurrent_runs,
    };
    let json = serde_json::to_vec(&payload).map_err(|e| {
        ApiError::internal(format!("failed to serialize backfill fingerprint: {e}"))
    })?;
    let hash = Sha256::digest(&json);
    Ok(hex::encode(hash))
}

fn compute_legacy_backfill_fingerprint(
    asset_selection: &[String],
    partition_selector: &PartitionSelector,
    chunk_size: u32,
    max_concurrent_runs: u32,
) -> Result<Option<String>, ApiError> {
    let PartitionSelector::Explicit { partition_keys } = partition_selector else {
        return Ok(None);
    };
    let payload = LegacyBackfillFingerprintPayload {
        asset_selection: asset_selection.to_vec(),
        partitions: partition_keys.clone(),
        chunk_size,
        max_concurrent_runs,
    };
    let json = serde_json::to_vec(&payload).map_err(|e| {
        ApiError::internal(format!(
            "failed to serialize legacy backfill fingerprint: {e}"
        ))
    })?;
    let hash = Sha256::digest(&json);
    Ok(Some(hex::encode(hash)))
}

fn backfill_fingerprint_matches(
    record: &BackfillIdempotencyRecord,
    fingerprint: &str,
    compatibility_fingerprints: &[String],
) -> bool {
    record.fingerprint == fingerprint
        || compatibility_fingerprints
            .iter()
            .any(|value| value == &record.fingerprint)
}

fn backfill_response_from_record(record: &BackfillIdempotencyRecord) -> CreateBackfillResponse {
    CreateBackfillResponse {
        backfill_id: record.backfill_id.clone(),
        accepted_event_id: record.accepted_event_id.clone(),
        accepted_at: record.accepted_at,
    }
}

async fn backfill_record_is_visible(
    storage: &ScopedStorage,
    record: &BackfillIdempotencyRecord,
) -> Result<bool, ApiError> {
    let compactor = MicroCompactor::new(storage.clone());
    let (_manifest, fold_state) =
        compactor
            .load_state_for_legacy_effects()
            .await
            .map_err(|error| {
                crate::orchestration_compaction::map_flow_state_load_error(error, |error| {
                    ApiError::internal(format!(
                        "failed to verify backfill idempotency visibility: {error}"
                    ))
                })
            })?;
    Ok(fold_state
        .backfills
        .get(&record.backfill_id)
        .is_some_and(|row| row.row_version == record.accepted_event_id))
}

fn backfill_created_event_from_record(
    ctx: &RequestContext,
    workspace_id: &str,
    input: BackfillCreateInput,
    record: &BackfillIdempotencyRecord,
) -> OrchestrationEvent {
    let mut event = OrchestrationEvent::new(
        &ctx.tenant,
        workspace_id,
        OrchestrationEventData::BackfillCreated {
            backfill_id: record.backfill_id.clone(),
            client_request_id: record.idempotency_key.clone(),
            asset_selection: input.asset_selection,
            code_version: input.code_version,
            partition_selector: input.partition_selector,
            total_partitions: input.total_partitions,
            chunk_size: input.chunk_size,
            max_concurrent_runs: input.max_concurrent_runs,
            parent_backfill_id: None,
        },
    );
    event.event_id.clone_from(&record.accepted_event_id);
    event.timestamp = record.accepted_at;
    event
}

async fn load_backfill_idempotency_record_with_version(
    storage: &ScopedStorage,
    idempotency_key: &str,
) -> Result<Option<BackfillIdempotencyRecordWithVersion>, ApiError> {
    let path = backfill_idempotency_path(idempotency_key);
    match storage.get_raw(&path).await {
        Ok(bytes) => {
            let record: BackfillIdempotencyRecord =
                serde_json::from_slice(&bytes).map_err(|e| {
                    ApiError::internal(format!("failed to parse backfill idempotency record: {e}"))
                })?;
            let metadata = storage.head_raw(&path).await.map_err(|e| {
                ApiError::internal(format!("failed to read backfill idempotency metadata: {e}"))
            })?;
            let version = metadata
                .ok_or_else(|| {
                    ApiError::internal(
                        "backfill idempotency record disappeared after read".to_string(),
                    )
                })?
                .version;
            Ok(Some(BackfillIdempotencyRecordWithVersion {
                record,
                version,
            }))
        }
        Err(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. }) => Ok(None),
        Err(err) => Err(ApiError::internal(format!(
            "failed to read backfill idempotency record: {err}"
        ))),
    }
}

async fn load_backfill_idempotency_record(
    storage: &ScopedStorage,
    idempotency_key: &str,
) -> Result<Option<BackfillIdempotencyRecord>, ApiError> {
    Ok(
        load_backfill_idempotency_record_with_version(storage, idempotency_key)
            .await?
            .map(|entry| entry.record),
    )
}

async fn write_backfill_idempotency_record(
    storage: &ScopedStorage,
    record: &BackfillIdempotencyRecord,
    precondition: WritePrecondition,
) -> Result<WriteResult, ApiError> {
    let record_json = serde_json::to_string(record).map_err(|e| {
        ApiError::internal(format!(
            "failed to serialize backfill idempotency record: {e}"
        ))
    })?;
    let record_path = backfill_idempotency_path(&record.idempotency_key);
    storage
        .put_raw(&record_path, Bytes::from(record_json), precondition)
        .await
        .map_err(|e| {
            ApiError::internal(format!("failed to store backfill idempotency record: {e}"))
        })
}

async fn store_backfill_idempotency_record(
    storage: &ScopedStorage,
    record: &BackfillIdempotencyRecord,
) -> Result<WriteResult, ApiError> {
    let result =
        write_backfill_idempotency_record(storage, record, WritePrecondition::DoesNotExist).await?;

    if matches!(result, WriteResult::PreconditionFailed { .. }) {
        tracing::warn!(
            idempotency_key = %record.idempotency_key,
            backfill_id = %record.backfill_id,
            "backfill idempotency record already exists after write"
        );
    }

    Ok(result)
}

async fn finalize_backfill_idempotency_record(
    storage: &ScopedStorage,
    record: &BackfillIdempotencyRecord,
    expected_version: Option<&str>,
) -> Result<(), ApiError> {
    let mut accepted = record.clone();
    accepted.status = BackfillIdempotencyStatus::Accepted;
    let precondition = expected_version.map_or(WritePrecondition::None, |version| {
        WritePrecondition::MatchesVersion(version.to_string())
    });
    let result = write_backfill_idempotency_record(storage, &accepted, precondition).await?;
    match result {
        WriteResult::Success { .. } => Ok(()),
        WriteResult::PreconditionFailed { .. } => {
            let Some(existing) =
                load_backfill_idempotency_record(storage, &accepted.idempotency_key).await?
            else {
                return Err(ApiError::conflict(
                    "backfill idempotency claim changed before finalization",
                ));
            };
            if existing.status == BackfillIdempotencyStatus::Accepted
                && existing.fingerprint == accepted.fingerprint
                && existing.backfill_id == accepted.backfill_id
                && existing.accepted_event_id == accepted.accepted_event_id
            {
                return Ok(());
            }
            Err(ApiError::conflict(
                "backfill idempotency claim changed before finalization",
            ))
        }
    }
}

fn parse_partition_bound_date(raw: &str) -> Result<NaiveDate, ApiError> {
    NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        .map_err(|_| ApiError::bad_request("partition selector bounds must use YYYY-MM-DD"))
}

fn normalize_partition_bounds(start: &str, end: &str) -> Result<(String, String), ApiError> {
    if let (Ok(start_date), Ok(end_date)) = (
        parse_partition_bound_date(start),
        parse_partition_bound_date(end),
    ) && start_date > end_date
    {
        return Err(ApiError::bad_request(
            "partition selector start must be less than or equal to end",
        ));
    }
    Ok((start.to_string(), end.to_string()))
}

fn inclusive_partition_bound_count(start: &str, end: &str) -> Result<u32, ApiError> {
    let start_date = parse_partition_bound_date(start)?;
    let end_date = parse_partition_bound_date(end)?;
    if start_date > end_date {
        return Err(ApiError::bad_request(
            "partition selector start must be less than or equal to end",
        ));
    }
    let inclusive_days = (end_date - start_date).num_days() + 1;
    Ok(u32::try_from(inclusive_days).unwrap_or(u32::MAX))
}

fn normalize_filter_bounds(
    filters: &HashMap<String, String>,
) -> Result<(String, String), ApiError> {
    const START: &str = "start";
    const END: &str = "end";
    const PARTITION_START: &str = "partition_start";
    const PARTITION_END: &str = "partition_end";

    if filters
        .keys()
        .any(|key| !matches!(key.as_str(), START | END | PARTITION_START | PARTITION_END))
    {
        return Err(ApiError::bad_request(
            "filter selector supports only start/end bounds",
        ));
    }

    let start = filters.get(START).map(|value| value.trim());
    let start_alias = filters.get(PARTITION_START).map(|value| value.trim());
    let end = filters.get(END).map(|value| value.trim());
    let end_alias = filters.get(PARTITION_END).map(|value| value.trim());

    if let (Some(primary), Some(alias)) = (start, start_alias)
        && primary != alias
    {
        return Err(ApiError::bad_request(
            "filter selector start bounds are conflicting",
        ));
    }
    if let (Some(primary), Some(alias)) = (end, end_alias)
        && primary != alias
    {
        return Err(ApiError::bad_request(
            "filter selector end bounds are conflicting",
        ));
    }

    let start = start
        .or(start_alias)
        .ok_or_else(|| ApiError::bad_request("filter selector requires start/end bounds"))?;
    let end = end
        .or(end_alias)
        .ok_or_else(|| ApiError::bad_request("filter selector requires start/end bounds"))?;
    normalize_partition_bounds(start, end)
}

fn parse_partition_selector(
    selector: PartitionSelectorRequest,
) -> Result<(PartitionSelector, u32), ApiError> {
    match selector {
        PartitionSelectorRequest::Explicit { partitions } => {
            if partitions.is_empty() {
                return Err(ApiError::bad_request("partition selector cannot be empty"));
            }
            if partitions.iter().any(String::is_empty) {
                return Err(ApiError::bad_request("partition key cannot be empty"));
            }
            Ok((
                PartitionSelector::Explicit {
                    partition_keys: partitions.clone(),
                },
                u32::try_from(partitions.len()).unwrap_or(u32::MAX),
            ))
        }
        PartitionSelectorRequest::Range { start, end } => {
            if start.trim().is_empty() || end.trim().is_empty() {
                return Err(ApiError::bad_request(
                    "range selector requires start and end",
                ));
            }
            let (start, end) = normalize_partition_bounds(start.trim(), end.trim())?;
            let total_partitions = inclusive_partition_bound_count(&start, &end).unwrap_or(0);
            Ok((PartitionSelector::Range { start, end }, total_partitions))
        }
        PartitionSelectorRequest::Filter { filters } => {
            if filters.is_empty() {
                return Err(ApiError::bad_request("filter selector cannot be empty"));
            }
            if filters
                .iter()
                .any(|(key, value)| key.trim().is_empty() || value.trim().is_empty())
            {
                return Err(ApiError::bad_request(
                    "filter selector keys and values must be non-empty",
                ));
            }
            let (start, end) = normalize_filter_bounds(&filters)?;
            let total_partitions = inclusive_partition_bound_count(&start, &end).unwrap_or(0);
            let filters = HashMap::from([("start".to_string(), start), ("end".to_string(), end)]);
            Ok((PartitionSelector::Filter { filters }, total_partitions))
        }
    }
}

fn validate_explicit_partition_keys(partitions: &[String]) -> Result<(), ApiError> {
    for raw in partitions {
        if raw.len() > MAX_PARTITION_KEY_LEN {
            return Err(ApiError::bad_request(format!(
                "partitionKey exceeds max length ({MAX_PARTITION_KEY_LEN})"
            )));
        }
        let key = arco_core::partition::PartitionKey::parse(raw)
            .map_err(|error| ApiError::bad_request(format!("invalid partition key: {error}")))?;
        if key.is_empty() || key.canonical_string() != *raw {
            return Err(ApiError::bad_request("partition key must be canonical"));
        }
    }
    if partitions.iter().collect::<HashSet<_>>().len() != partitions.len() {
        return Err(ApiError::bad_request(
            "partition selector contains duplicate keys",
        ));
    }
    Ok(())
}

async fn resolve_backfill_idempotency(
    storage: &ScopedStorage,
    idempotency_key: &str,
    fingerprint: &str,
    compatibility_fingerprints: &[String],
) -> Result<Option<CreateBackfillResponse>, ApiError> {
    if let Some(existing) =
        load_backfill_idempotency_record_with_version(storage, idempotency_key).await?
    {
        if !backfill_fingerprint_matches(&existing.record, fingerprint, compatibility_fingerprints)
        {
            return Err(ApiError::conflict(
                "idempotency key already used for a different backfill",
            ));
        }

        if existing.record.status == BackfillIdempotencyStatus::Accepted {
            return Ok(Some(backfill_response_from_record(&existing.record)));
        }

        if backfill_record_is_visible(storage, &existing.record).await? {
            finalize_backfill_idempotency_record(
                storage,
                &existing.record,
                Some(&existing.version),
            )
            .await?;
            return Ok(Some(backfill_response_from_record(&existing.record)));
        }
    }

    Ok(None)
}

async fn append_backfill_created_event(
    state: &AppState,
    ctx: &RequestContext,
    workspace_id: &str,
    input: BackfillCreateInput,
    idempotency_key: &str,
    storage: &ScopedStorage,
    fingerprint: String,
) -> Result<CreateBackfillResponse, ApiError> {
    let backfill_id = Ulid::new().to_string();
    let event = OrchestrationEvent::new(
        &ctx.tenant,
        workspace_id,
        OrchestrationEventData::BackfillCreated {
            backfill_id: backfill_id.clone(),
            client_request_id: idempotency_key.to_string(),
            asset_selection: input.asset_selection.clone(),
            code_version: input.code_version.clone(),
            partition_selector: input.partition_selector.clone(),
            total_partitions: input.total_partitions,
            chunk_size: input.chunk_size,
            max_concurrent_runs: input.max_concurrent_runs,
            parent_backfill_id: None,
        },
    );

    let accepted_event_id = event.event_id.clone();
    let accepted_at = event.timestamp;

    let record = BackfillIdempotencyRecord {
        idempotency_key: idempotency_key.to_string(),
        backfill_id: backfill_id.clone(),
        accepted_event_id: accepted_event_id.clone(),
        accepted_at,
        fingerprint,
        input: Some(input.clone()),
        status: BackfillIdempotencyStatus::InProgress,
    };

    let store_result = store_backfill_idempotency_record(storage, &record).await?;
    let (event, record, record_version) = match store_result {
        WriteResult::Success { version } => (event, record, Some(version)),
        WriteResult::PreconditionFailed { .. } => {
            let Some(existing) =
                load_backfill_idempotency_record_with_version(storage, idempotency_key).await?
            else {
                return Err(ApiError::conflict(
                    "idempotency key was claimed concurrently; retry request",
                ));
            };
            if !backfill_fingerprint_matches(&existing.record, &record.fingerprint, &[]) {
                return Err(ApiError::conflict(
                    "idempotency key already used for a different backfill",
                ));
            }
            if existing.record.status == BackfillIdempotencyStatus::Accepted {
                return Ok(backfill_response_from_record(&existing.record));
            }
            if backfill_record_is_visible(storage, &existing.record).await? {
                finalize_backfill_idempotency_record(
                    storage,
                    &existing.record,
                    Some(&existing.version),
                )
                .await?;
                return Ok(backfill_response_from_record(&existing.record));
            }
            (
                backfill_created_event_from_record(
                    ctx,
                    workspace_id,
                    existing.record.input.clone().unwrap_or(input),
                    &existing.record,
                ),
                existing.record,
                Some(existing.version),
            )
        }
    };

    if let Some(manifest) = record
        .input
        .as_ref()
        .and_then(|input| input.partition_manifest.as_ref())
    {
        let pinned = arco_flow::orchestration::interim_manifest_planning::pin_backfill_manifest(
            storage,
            &record.backfill_id,
            manifest,
        )
        .await
        .map_err(|error| {
            ApiError::internal(format!("failed to freeze backfill manifest: {error}"))
        })?;
        if pinned.manifest_id != manifest.manifest_id || pinned.sha256 != manifest.sha256 {
            return Err(ApiError::conflict("backfill manifest reference mismatch"));
        }
    }

    append_event_and_compact(
        &state.config,
        storage.clone(),
        event,
        Some(ctx.request_id.as_str()),
    )
    .await?;

    finalize_backfill_idempotency_record(storage, &record, record_version.as_deref()).await?;

    Ok(backfill_response_from_record(&record))
}

fn user_id_for_events(ctx: &RequestContext) -> String {
    ctx.user_id.clone().unwrap_or_else(|| {
        arco_flow::orchestration::events::MANUAL_TRIGGER_FALLBACK_USER_ID.to_string()
    })
}

async fn load_orchestration_state(
    ctx: &RequestContext,
    state: &AppState,
) -> Result<FoldState, ApiError> {
    load_orchestration_projection(ctx, state, false)
        .await
        .map(|(_, fold)| fold)
}

async fn load_orchestration_state_for_legacy_effects(
    ctx: &RequestContext,
    state: &AppState,
) -> Result<FoldState, ApiError> {
    load_orchestration_projection(ctx, state, true)
        .await
        .map(|(_, fold)| fold)
}

async fn load_orchestration_projection(
    ctx: &RequestContext,
    state: &AppState,
    legacy_effects: bool,
) -> Result<
    (
        arco_flow::orchestration::compactor::OrchestrationManifest,
        FoldState,
    ),
    ApiError,
> {
    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    let compactor = MicroCompactor::new(storage);
    let result = if legacy_effects {
        compactor.load_state_for_legacy_effects().await
    } else {
        compactor.load_state().await
    };
    result.map_err(|error| {
        crate::orchestration_compaction::map_flow_state_load_error(error, |error| {
            ApiError::internal(format!("failed to load orchestration state: {error}"))
        })
    })
}

struct RunEventOverrides {
    run_event_id: String,
    plan_event_id: String,
    created_at: DateTime<Utc>,
}

#[allow(clippy::too_many_arguments)]
fn build_run_events(
    tenant_id: &str,
    workspace_id: &str,
    user_id: String,
    run_id: &str,
    plan_id: &str,
    run_key: Option<String>,
    labels: HashMap<String, String>,
    code_version: Option<String>,
    root_assets: Vec<String>,
    tasks: Vec<TaskDef>,
    overrides: Option<&RunEventOverrides>,
) -> Vec<OrchestrationEvent> {
    let mut events = Vec::with_capacity(2);
    let mut run_triggered = OrchestrationEvent::new(
        tenant_id,
        workspace_id,
        OrchestrationEventData::RunTriggered {
            run_id: run_id.to_string(),
            plan_id: plan_id.to_string(),
            trigger: TriggerInfo::Manual { user_id },
            root_assets,
            run_key,
            labels,
            code_version,
        },
    );

    if let Some(overrides) = overrides {
        apply_event_metadata(
            &mut run_triggered,
            &overrides.run_event_id,
            overrides.created_at,
        );
    }

    events.push(run_triggered);

    let mut plan_created = OrchestrationEvent::new(
        tenant_id,
        workspace_id,
        OrchestrationEventData::PlanCreated {
            run_id: run_id.to_string(),
            plan_id: plan_id.to_string(),
            tasks,
        },
    );

    if let Some(overrides) = overrides {
        apply_event_metadata(
            &mut plan_created,
            &overrides.plan_event_id,
            overrides.created_at,
        );
    }

    events.push(plan_created);
    events
}

fn map_run_state(state: FoldRunState) -> RunStateResponse {
    match state {
        FoldRunState::Triggered => RunStateResponse::Pending,
        FoldRunState::Running => RunStateResponse::Running,
        FoldRunState::Succeeded => RunStateResponse::Succeeded,
        FoldRunState::Failed => RunStateResponse::Failed,
        FoldRunState::Cancelled => RunStateResponse::Cancelled,
    }
}

fn task_has_failed_required_output(task: &TaskRow) -> bool {
    task.requires_visible_output
        && task.state == FoldTaskState::Succeeded
        && task.output_visibility_state == Some(OutputVisibilityState::Failed)
}

fn task_has_pending_required_output(task: &TaskRow) -> bool {
    task.requires_visible_output
        && task.state == FoldTaskState::Succeeded
        && matches!(
            task.output_visibility_state,
            None | Some(OutputVisibilityState::Pending)
        )
}

fn map_run_row_state(run: &RunRow, tasks: &[&TaskRow]) -> RunStateResponse {
    if run.cancel_requested && !run.state.is_terminal() {
        return RunStateResponse::Cancelling;
    }
    if run.state == FoldRunState::Cancelled {
        return RunStateResponse::Cancelled;
    }
    if run.state == FoldRunState::Failed
        || tasks
            .iter()
            .any(|task| task_has_failed_required_output(task))
    {
        return RunStateResponse::Failed;
    }
    if run.state == FoldRunState::Succeeded
        && tasks
            .iter()
            .any(|task| task_has_pending_required_output(task))
    {
        return RunStateResponse::Running;
    }
    map_run_state(run.state)
}

#[cfg(test)]
fn public_run_completed_at(
    state: RunStateResponse,
    completed_at: Option<DateTime<Utc>>,
) -> Option<DateTime<Utc>> {
    match state {
        RunStateResponse::Pending | RunStateResponse::Running | RunStateResponse::Cancelling => {
            None
        }
        RunStateResponse::Succeeded
        | RunStateResponse::Failed
        | RunStateResponse::Cancelled
        | RunStateResponse::TimedOut => completed_at,
    }
}

const LABEL_PARENT_RUN_ID: &str = "arco.parent_run_id";
const LABEL_RERUN_KIND: &str = "arco.rerun.kind";

fn rerun_kind_from_label(value: &str) -> Option<RerunKindResponse> {
    match value {
        "FROM_FAILURE" => Some(RerunKindResponse::FromFailure),
        "SUBSET" => Some(RerunKindResponse::Subset),
        _ => None,
    }
}

fn rerun_reason_for_kind(kind: RerunKindResponse) -> &'static str {
    match kind {
        RerunKindResponse::FromFailure => "from_failure_unsucceeded_tasks",
        RerunKindResponse::Subset => "subset_selection",
    }
}

fn run_response_from_flow(workspace_id: String, run: flow_state::RunDetail) -> RunResponse {
    RunResponse {
        run_id: run.run_id,
        workspace_id,
        plan_id: run.plan_id,
        state: run_state_from_flow(run.state),
        created_at: run.created_at,
        started_at: run.started_at,
        completed_at: run.completed_at,
        tasks: run.tasks.into_iter().map(task_summary_from_flow).collect(),
        task_counts: task_counts_from_flow(&run.task_counts),
        labels: run.labels,
        parent_run_id: run.parent_run_id,
        rerun_kind: run.rerun_kind.as_deref().and_then(rerun_kind_from_label),
        rerun_reason: run.rerun_reason,
    }
}

fn list_runs_response_from_flow(page: flow_state::RunListPage) -> ListRunsResponse {
    ListRunsResponse {
        runs: page.runs.into_iter().map(run_list_item_from_flow).collect(),
        next_cursor: page.next_cursor,
    }
}

fn run_list_item_from_flow(item: flow_state::RunListItem) -> RunListItem {
    RunListItem {
        run_id: item.run_id,
        state: run_state_from_flow(item.state),
        created_at: item.created_at,
        completed_at: item.completed_at,
        task_count: item.task_count,
        tasks_succeeded: item.tasks_succeeded,
        tasks_failed: item.tasks_failed,
        parent_run_id: item.parent_run_id,
        rerun_kind: item.rerun_kind.as_deref().and_then(rerun_kind_from_label),
    }
}

fn cancel_run_response_from_flow(
    outcome: flow_state::CancelRunOutcome,
    cancelled_at: DateTime<Utc>,
) -> CancelRunResponse {
    CancelRunResponse {
        run_id: outcome.run_id,
        state: run_state_from_flow(outcome.state),
        cancelled_at,
    }
}

fn task_summary_from_flow(task: flow_state::TaskSummary) -> TaskSummary {
    TaskSummary {
        task_key: task.task_key,
        asset_key: task.asset_key,
        state: task_state_from_flow(task.state),
        requires_visible_output: task.requires_visible_output,
        attempt: task.attempt,
        started_at: task.started_at,
        completed_at: task.completed_at,
        error_message: task.error_message,
        execution_lineage_ref: task.execution_lineage_ref,
        delta_table: task.delta_table,
        delta_version: task.delta_version,
        delta_partition: task.delta_partition,
        retry_attribution: task.retry_attribution.map(retry_attribution_from_flow),
        skip_attribution: task.skip_attribution.map(skip_attribution_from_flow),
        output_visibility_state: task
            .output_visibility_state
            .map(output_visibility_from_flow),
        published_at: task.published_at,
        publish_error: task.publish_error,
    }
}

fn task_counts_from_flow(counts: &flow_state::TaskCounts) -> TaskCounts {
    TaskCounts {
        total: counts.total,
        pending: counts.pending,
        queued: counts.queued,
        running: counts.running,
        succeeded: counts.succeeded,
        failed: counts.failed,
        skipped: counts.skipped,
        cancelled: counts.cancelled,
    }
}

fn retry_attribution_from_flow(
    attribution: flow_state::TaskRetryAttribution,
) -> TaskRetryAttributionResponse {
    TaskRetryAttributionResponse {
        retries: attribution.retries,
        reason: attribution.reason,
    }
}

fn skip_attribution_from_flow(
    attribution: flow_state::TaskSkipAttribution,
) -> TaskSkipAttributionResponse {
    TaskSkipAttributionResponse {
        upstream_task_key: attribution.upstream_task_key,
        upstream_resolution: attribution.upstream_resolution,
    }
}

fn run_state_from_flow(state: flow_state::RunStateView) -> RunStateResponse {
    match state {
        flow_state::RunStateView::Pending => RunStateResponse::Pending,
        flow_state::RunStateView::Running => RunStateResponse::Running,
        flow_state::RunStateView::Cancelling => RunStateResponse::Cancelling,
        flow_state::RunStateView::Succeeded => RunStateResponse::Succeeded,
        flow_state::RunStateView::Failed => RunStateResponse::Failed,
        flow_state::RunStateView::Cancelled => RunStateResponse::Cancelled,
        flow_state::RunStateView::TimedOut => RunStateResponse::TimedOut,
    }
}

fn run_state_to_flow_query(state: RunStateResponse) -> flow_state::RunStateView {
    match state {
        RunStateResponse::Pending => flow_state::RunStateView::Pending,
        RunStateResponse::Running => flow_state::RunStateView::Running,
        RunStateResponse::Cancelling => flow_state::RunStateView::Cancelling,
        RunStateResponse::Succeeded => flow_state::RunStateView::Succeeded,
        RunStateResponse::Failed => flow_state::RunStateView::Failed,
        RunStateResponse::Cancelled => flow_state::RunStateView::Cancelled,
        RunStateResponse::TimedOut => flow_state::RunStateView::TimedOut,
    }
}

fn task_state_from_flow(state: flow_state::TaskStateView) -> TaskStateResponse {
    match state {
        flow_state::TaskStateView::Pending => TaskStateResponse::Pending,
        flow_state::TaskStateView::Queued => TaskStateResponse::Queued,
        flow_state::TaskStateView::Running => TaskStateResponse::Running,
        flow_state::TaskStateView::Succeeded => TaskStateResponse::Succeeded,
        flow_state::TaskStateView::Failed => TaskStateResponse::Failed,
        flow_state::TaskStateView::Skipped => TaskStateResponse::Skipped,
        flow_state::TaskStateView::Cancelled => TaskStateResponse::Cancelled,
    }
}

fn output_visibility_from_flow(
    state: flow_state::OutputVisibilityStateView,
) -> TaskOutputVisibilityStateResponse {
    match state {
        flow_state::OutputVisibilityStateView::Pending => {
            TaskOutputVisibilityStateResponse::Pending
        }
        flow_state::OutputVisibilityStateView::Visible => {
            TaskOutputVisibilityStateResponse::Visible
        }
        flow_state::OutputVisibilityStateView::Failed => TaskOutputVisibilityStateResponse::Failed,
    }
}

fn state_service_for_request(
    ctx: &RequestContext,
    state: &AppState,
) -> Result<FlowOrchestrationStateService, ApiError> {
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    Ok(
        FlowOrchestrationStateService::new(storage)
            .with_max_run_list_limit(MAX_LIST_LIMIT as usize),
    )
}

fn state_service_for_cancel(
    ctx: &RequestContext,
    state: &AppState,
) -> Result<FlowOrchestrationStateService, ApiError> {
    let mut service =
        state_service_for_request(ctx, state)?.with_request_id(ctx.request_id.clone());
    if let Some(url) = state.config.orchestration_compactor_url.clone() {
        service = service.with_orchestration_compactor_url(url);
    }
    Ok(service)
}

fn api_error_from_state_service_error(error: FlowStateServiceError) -> ApiError {
    match error {
        FlowStateServiceError::RunNotFound { run_id } => {
            ApiError::not_found(format!("run not found: {run_id}"))
        }
        FlowStateServiceError::TerminalRun { run_id, state } => ApiError::conflict(format!(
            "run {} is already in terminal state {:?}",
            run_id,
            run_state_from_flow(state)
        )),
        FlowStateServiceError::AwaitingPublication { run_id } => {
            ApiError::run_awaiting_publication(format!(
                "run {run_id} has finished executing and awaits owner verification of its output; it cannot be cancelled"
            ))
        }
        FlowStateServiceError::InvalidRunListCursor { .. } => {
            ApiError::bad_request("invalid cursor")
        }
        FlowStateServiceError::ZeroRunListLimit { max }
        | FlowStateServiceError::RunListLimitTooLarge { max, .. } => {
            ApiError::bad_request(format!("limit must be between 1 and {max}"))
        }
        FlowStateServiceError::Flow(error) => api_error_from_flow_error(error),
    }
}

fn api_error_from_flow_error(error: FlowError) -> ApiError {
    match error {
        FlowError::RunNotFound { run_id } => {
            ApiError::not_found(format!("run not found: {run_id}"))
        }
        FlowError::TaskNotFound { task_id } => {
            ApiError::not_found(format!("task not found: {task_id}"))
        }
        FlowError::MissingManifestPointer { .. }
        | FlowError::StaleFencingToken { .. }
        | FlowError::FencingLockUnavailable { .. }
        | FlowError::Core(CoreError::PreconditionFailed { .. }) => {
            ApiError::conflict(error.to_string())
        }
        FlowError::Core(
            CoreError::InvalidInput(_) | CoreError::InvalidId { .. } | CoreError::Validation { .. },
        ) => ApiError::bad_request(error.to_string()),
        FlowError::Core(error) => ApiError::from(error),
        _ => ApiError::internal(format!("orchestration state service failed: {error}")),
    }
}

/// Establishes the verified-output dependency barrier when freezing a push rerun.
fn dependency_release<'a>(
    config: &'a crate::config::Config,
    compactor: &'a MicroCompactor,
) -> DependencyRelease<'a> {
    DependencyRelease::Barrier {
        compactor,
        orch_compactor_url: config
            .orchestration_compactor_url
            .as_ref()
            .map(arco_core::Redacted::expose_str),
    }
}

fn reject_reserved_lineage_labels(labels: &HashMap<String, String>) -> Result<(), ApiError> {
    let forbidden = [
        LABEL_PARENT_RUN_ID,
        LABEL_RERUN_KIND,
        arco_flow::orchestration::accepted_plan::ACCEPTED_PLAN_SHA256_LABEL,
    ]
    .into_iter()
    .filter(|key| labels.contains_key(*key))
    .collect::<Vec<_>>();

    if forbidden.is_empty() {
        return Ok(());
    }

    Err(ApiError::bad_request(format!(
        "labels cannot include reserved keys: {}",
        forbidden.join(", ")
    )))
}

fn validate_selection_limits(selection: &[String]) -> Result<(), ApiError> {
    if selection.len() > MAX_SELECTION_ITEMS {
        return Err(ApiError::bad_request(format!(
            "selection exceeds max items ({MAX_SELECTION_ITEMS})"
        )));
    }
    for value in selection {
        if value.len() > MAX_SELECTION_ITEM_LEN {
            return Err(ApiError::bad_request(format!(
                "selection item exceeds max length ({MAX_SELECTION_ITEM_LEN})"
            )));
        }
    }
    Ok(())
}

fn validate_labels_limits(labels: &HashMap<String, String>) -> Result<(), ApiError> {
    if labels.len() > MAX_LABELS {
        return Err(ApiError::bad_request(format!(
            "labels exceed max properties ({MAX_LABELS})"
        )));
    }

    for (key, value) in labels {
        if key.len() > MAX_LABEL_KEY_LEN {
            return Err(ApiError::bad_request(format!(
                "label key exceeds max length ({MAX_LABEL_KEY_LEN})"
            )));
        }
        if value.len() > MAX_LABEL_VALUE_LEN {
            return Err(ApiError::bad_request(format!(
                "label value exceeds max length ({MAX_LABEL_VALUE_LEN})"
            )));
        }
    }

    Ok(())
}

fn validate_partitions_limits(partitions: &[PartitionValue]) -> Result<(), ApiError> {
    if partitions.len() > MAX_PARTITIONS {
        return Err(ApiError::bad_request(format!(
            "partitions exceed max items ({MAX_PARTITIONS})"
        )));
    }

    for partition in partitions {
        if partition.key.len() > MAX_PARTITION_DIM_LEN {
            return Err(ApiError::bad_request(format!(
                "partition key exceeds max length ({MAX_PARTITION_DIM_LEN})"
            )));
        }
        if partition.value.len() > MAX_PARTITION_VALUE_LEN {
            return Err(ApiError::bad_request(format!(
                "partition value exceeds max length ({MAX_PARTITION_VALUE_LEN})"
            )));
        }
    }

    Ok(())
}

fn validate_trigger_run_request_limits(request: &TriggerRunRequest) -> Result<(), ApiError> {
    if request.selection.is_empty() {
        return Err(ApiError::bad_request("selection cannot be empty"));
    }
    validate_selection_limits(&request.selection)?;
    validate_labels_limits(&request.labels)?;
    validate_partitions_limits(&request.partitions)?;

    if let Some(run_key) = request.run_key.as_deref()
        && run_key.len() > MAX_RUN_KEY_LEN
    {
        return Err(ApiError::bad_request(format!(
            "runKey exceeds max length ({MAX_RUN_KEY_LEN})"
        )));
    }

    if let Some(partition_key) = request.partition_key.as_deref()
        && partition_key.len() > MAX_PARTITION_KEY_LEN
    {
        return Err(ApiError::bad_request(format!(
            "partitionKey exceeds max length ({MAX_PARTITION_KEY_LEN})"
        )));
    }

    Ok(())
}

fn parse_partition_values(
    partitions: &[PartitionValue],
) -> Result<BTreeMap<String, String>, ApiError> {
    if partitions.is_empty() {
        return Ok(BTreeMap::new());
    }

    if partitions.len() > MAX_PARTITIONS {
        return Err(ApiError::bad_request(format!(
            "partitions exceed max items ({MAX_PARTITIONS})"
        )));
    }

    let mut seen = HashSet::new();
    let mut values = BTreeMap::new();

    for partition in partitions {
        let key = partition.key.trim();
        if key.is_empty() {
            return Err(ApiError::bad_request("partition key cannot be empty"));
        }
        if key.len() > MAX_PARTITION_DIM_LEN {
            return Err(ApiError::bad_request(format!(
                "partition key exceeds max length ({MAX_PARTITION_DIM_LEN})"
            )));
        }
        if !is_valid_partition_key(key) {
            return Err(ApiError::bad_request(format!(
                "invalid partition key: {key}"
            )));
        }
        if !seen.insert(key.to_string()) {
            return Err(ApiError::bad_request(format!(
                "duplicate partition key: {key}"
            )));
        }

        if partition.value.len() > MAX_PARTITION_VALUE_LEN {
            return Err(ApiError::bad_request(format!(
                "partition value exceeds max length ({MAX_PARTITION_VALUE_LEN})"
            )));
        }

        values.insert(key.to_string(), partition.value.clone());
    }

    Ok(values)
}

fn resolve_partition_key(
    request: &TriggerRunRequest,
    partitioning: &PartitioningSpec,
    cutoff: Option<DateTime<Utc>>,
) -> Result<ResolvedPartitionKey, ApiError> {
    let evaluation_time = Utc::now();
    if request.partition_key.is_some() && !request.partitions.is_empty() {
        return Err(ApiError::bad_request(
            "use either partitionKey or partitions, not both",
        ));
    }

    let has_partition_request = request.partition_key.is_some() || !request.partitions.is_empty();
    if has_partition_request && !partitioning.is_partitioned {
        return Err(ApiError::bad_request(
            "partition key provided for unpartitioned assets",
        ));
    }

    if let Some(raw) = request.partition_key.as_deref() {
        if raw.is_empty() {
            return Err(ApiError::bad_request("partitionKey cannot be empty"));
        }

        let parsed = arco_core::partition::PartitionKey::parse(raw)
            .map_err(|err| ApiError::bad_request(format!("invalid partitionKey: {err}")))?;
        let canonical = parsed.canonical_string();
        if canonical != raw {
            return Err(ApiError::bad_request(format!(
                "partitionKey must be canonical: expected '{canonical}'"
            )));
        }

        let raw_dimensions = parsed
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<HashMap<_, _>>();
        let (normalized_key, normalized) =
            normalize_partition_key(&raw_dimensions, partitioning, cutoff, evaluation_time)?;
        let normalized_canonical = normalized_key.canonical_string();

        // Validate that normalization produced a fully canonical, ADR-011 compliant key.
        arco_core::partition::PartitionKey::parse(&normalized_canonical)
            .map_err(|err| ApiError::bad_request(format!("invalid partitionKey: {err}")))?;

        if normalized_canonical.len() > MAX_PARTITION_KEY_LEN {
            return Err(ApiError::bad_request(format!(
                "partitionKey exceeds max length ({MAX_PARTITION_KEY_LEN})"
            )));
        }

        let legacy_canonical = if normalized && normalized_canonical != raw {
            Some(raw.to_string())
        } else {
            None
        };

        return Ok(ResolvedPartitionKey {
            canonical: Some(normalized_canonical),
            legacy_canonical,
        });
    }

    let raw_values = parse_partition_values(&request.partitions)?;
    if raw_values.is_empty() {
        return Ok(ResolvedPartitionKey {
            canonical: None,
            legacy_canonical: None,
        });
    }

    let raw_dimensions = raw_values
        .iter()
        .map(|(key, value)| {
            (
                key.clone(),
                arco_core::partition::ScalarValue::String(value.clone()),
            )
        })
        .collect::<HashMap<_, _>>();
    let (normalized_key, normalized) =
        normalize_partition_key(&raw_dimensions, partitioning, cutoff, evaluation_time)?;
    let normalized_canonical = normalized_key.canonical_string();

    // Validate that normalization produced a fully canonical, ADR-011 compliant key.
    arco_core::partition::PartitionKey::parse(&normalized_canonical)
        .map_err(|err| ApiError::bad_request(format!("invalid partitionKey: {err}")))?;

    if normalized_canonical.len() > MAX_PARTITION_KEY_LEN {
        return Err(ApiError::bad_request(format!(
            "partitionKey exceeds max length ({MAX_PARTITION_KEY_LEN})"
        )));
    }

    let legacy_canonical = if normalized {
        let legacy = build_partition_key(&request.partitions)?;
        legacy.filter(|legacy| legacy != &normalized_canonical)
    } else {
        None
    };

    Ok(ResolvedPartitionKey {
        canonical: Some(normalized_canonical),
        legacy_canonical,
    })
}

fn build_partition_key(partitions: &[PartitionValue]) -> Result<Option<String>, ApiError> {
    let values = parse_partition_values(partitions)?;
    if values.is_empty() {
        return Ok(None);
    }

    let mut partition_key = arco_core::partition::PartitionKey::new();
    for (key, value) in values {
        partition_key.insert(key, arco_core::partition::ScalarValue::String(value));
    }

    let canonical = partition_key.canonical_string();
    if canonical.len() > MAX_PARTITION_KEY_LEN {
        return Err(ApiError::bad_request(format!(
            "partitionKey exceeds max length ({MAX_PARTITION_KEY_LEN})"
        )));
    }

    Ok(Some(canonical))
}

fn normalize_partition_key(
    raw_dimensions: &HashMap<String, arco_core::partition::ScalarValue>,
    partitioning: &PartitioningSpec,
    cutoff: Option<DateTime<Utc>>,
    evaluation_time: DateTime<Utc>,
) -> Result<(arco_core::partition::PartitionKey, bool), ApiError> {
    arco_flow::orchestration::interim_manifest_planning::normalize_partition_key(
        raw_dimensions,
        partitioning,
        cutoff,
        evaluation_time,
    )
    .map_err(|error| ApiError::bad_request(error.message))
}

fn is_valid_partition_key(key: &str) -> bool {
    let mut chars = key.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_lowercase() {
        return false;
    }
    chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn is_valid_task_key(task_key: &str) -> bool {
    if task_key.is_empty() {
        return false;
    }
    task_key
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '.')
}

fn build_request_fingerprint(
    request: &TriggerRunRequest,
    resolved_partition_key: &ResolvedPartitionKey,
) -> Result<String, ApiError> {
    #[derive(Serialize)]
    struct FingerprintPayload {
        selection: Vec<String>,
        include_upstream: bool,
        include_downstream: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        partition_key: Option<String>,
        labels: BTreeMap<String, String>,
    }

    let mut selection: Vec<String> = request
        .selection
        .iter()
        .map(|value| {
            arco_flow::orchestration::canonicalize_asset_key(value).map_err(ApiError::bad_request)
        })
        .collect::<Result<_, _>>()?;
    selection.sort();
    selection.dedup();

    let partition_key = resolved_partition_key.canonical.clone();

    let labels = request
        .labels
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<BTreeMap<_, _>>();

    let payload = FingerprintPayload {
        selection,
        include_upstream: request.include_upstream,
        include_downstream: request.include_downstream,
        partition_key,
        labels,
    };
    let json = serde_json::to_vec(&payload).map_err(|e| {
        ApiError::internal(format!(
            "failed to serialize trigger request fingerprint: {e}"
        ))
    })?;
    let hash = Sha256::digest(&json);
    Ok(hex::encode(hash))
}

#[allow(clippy::too_many_lines)]
fn build_request_fingerprint_variants(
    request: &TriggerRunRequest,
    resolved_partition_key: &ResolvedPartitionKey,
) -> Result<(String, Vec<String>), ApiError> {
    #[derive(Serialize)]
    struct FingerprintPayload {
        selection: Vec<String>,
        include_upstream: bool,
        include_downstream: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        partition_key: Option<String>,
        labels: BTreeMap<String, String>,
    }

    #[derive(Serialize)]
    struct LegacyFingerprintPayload {
        selection: Vec<String>,
        include_upstream: bool,
        include_downstream: bool,
        partitions: Vec<PartitionValue>,
        #[serde(skip_serializing_if = "Option::is_none")]
        partition_key: Option<String>,
        labels: BTreeMap<String, String>,
    }

    fn hash_payload<T: Serialize>(payload: &T) -> Result<String, ApiError> {
        let json = serde_json::to_vec(payload).map_err(|e| {
            ApiError::internal(format!(
                "failed to serialize trigger request fingerprint: {e}"
            ))
        })?;
        let hash = Sha256::digest(&json);
        Ok(hex::encode(hash))
    }

    let primary = build_request_fingerprint(request, resolved_partition_key)?;

    let mut selection: Vec<String> = request
        .selection
        .iter()
        .map(|value| {
            arco_flow::orchestration::canonicalize_asset_key(value).map_err(ApiError::bad_request)
        })
        .collect::<Result<_, _>>()?;
    selection.sort();
    selection.dedup();

    let labels = request
        .labels
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<BTreeMap<_, _>>();

    let partition_key = resolved_partition_key.canonical.as_ref();
    let legacy_partition_key = resolved_partition_key.legacy_canonical.as_ref();
    let mut partition_key_variants: Vec<String> = Vec::new();
    if let Some(pk) = partition_key {
        partition_key_variants.push(pk.clone());
        partition_key_variants.extend(time_string_partition_key_variants(pk)?);
    }
    if let Some(pk) = legacy_partition_key {
        partition_key_variants.push(pk.clone());
    }
    partition_key_variants.sort();
    partition_key_variants.dedup();

    let mut variants = vec![primary.clone()];

    for partition_key in &partition_key_variants {
        let fingerprint_payload = FingerprintPayload {
            selection: selection.clone(),
            include_upstream: request.include_upstream,
            include_downstream: request.include_downstream,
            partition_key: Some(partition_key.clone()),
            labels: labels.clone(),
        };
        variants.push(hash_payload(&fingerprint_payload)?);

        let legacy_partition_key_payload = LegacyFingerprintPayload {
            selection: selection.clone(),
            include_upstream: request.include_upstream,
            include_downstream: request.include_downstream,
            partitions: Vec::new(),
            partition_key: Some(partition_key.clone()),
            labels: labels.clone(),
        };
        variants.push(hash_payload(&legacy_partition_key_payload)?);
    }

    if request.partitions.is_empty() {
        for partition_key in &partition_key_variants {
            let Some(mut partitions) = partitions_from_string_only_partition_key(partition_key)?
            else {
                continue;
            };

            partitions.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| a.value.cmp(&b.value)));

            let legacy_partitions_payload = LegacyFingerprintPayload {
                selection: selection.clone(),
                include_upstream: request.include_upstream,
                include_downstream: request.include_downstream,
                partitions,
                partition_key: None,
                labels: labels.clone(),
            };
            variants.push(hash_payload(&legacy_partitions_payload)?);
        }
    } else {
        let mut partitions = request.partitions.clone();
        partitions.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| a.value.cmp(&b.value)));

        let legacy_partitions_payload = LegacyFingerprintPayload {
            selection,
            include_upstream: request.include_upstream,
            include_downstream: request.include_downstream,
            partitions,
            partition_key: None,
            labels,
        };
        variants.push(hash_payload(&legacy_partitions_payload)?);
    }

    variants.sort();
    variants.dedup();

    Ok((primary, variants))
}

fn time_string_partition_key_variants(partition_key: &str) -> Result<Vec<String>, ApiError> {
    let parsed = arco_core::partition::PartitionKey::parse(partition_key).map_err(|err| {
        ApiError::internal(format!(
            "failed to parse canonical partitionKey for fingerprint normalization: {err}"
        ))
    })?;

    let mut base = arco_core::partition::PartitionKey::new();
    let mut trimmed_timestamp_keys: Vec<(String, String)> = Vec::new();

    for (key, value) in parsed.iter() {
        match value {
            arco_core::partition::ScalarValue::String(s) => {
                base.insert(
                    key.clone(),
                    arco_core::partition::ScalarValue::String(s.clone()),
                );
            }
            arco_core::partition::ScalarValue::Date(date) => {
                base.insert(
                    key.clone(),
                    arco_core::partition::ScalarValue::String(date.clone()),
                );
            }
            arco_core::partition::ScalarValue::Timestamp(timestamp) => {
                base.insert(
                    key.clone(),
                    arco_core::partition::ScalarValue::String(timestamp.clone()),
                );
                if let Some(prefix) = timestamp.strip_suffix(".000000Z") {
                    trimmed_timestamp_keys.push((key.clone(), format!("{prefix}Z")));
                }
            }
            _ => return Ok(Vec::new()),
        }
    }

    let mut variants = vec![base];
    for (key, trimmed) in trimmed_timestamp_keys {
        let mut next = Vec::with_capacity(variants.len() * 2);
        for existing in &variants {
            next.push(existing.clone());

            let mut adjusted = existing.clone();
            adjusted.insert(
                key.clone(),
                arco_core::partition::ScalarValue::String(trimmed.clone()),
            );
            next.push(adjusted);
        }
        variants = next;
    }

    let mut rendered: Vec<String> = variants
        .into_iter()
        .map(|pk| pk.canonical_string())
        .collect();
    rendered.sort();
    rendered.dedup();
    Ok(rendered)
}

fn partitions_from_string_only_partition_key(
    partition_key: &str,
) -> Result<Option<Vec<PartitionValue>>, ApiError> {
    let parsed = arco_core::partition::PartitionKey::parse(partition_key).map_err(|err| {
        ApiError::internal(format!(
            "failed to parse canonical partitionKey for fingerprint normalization: {err}"
        ))
    })?;

    let mut result = Vec::with_capacity(parsed.len());
    for (key, value) in parsed.iter() {
        match value {
            arco_core::partition::ScalarValue::String(s) => result.push(PartitionValue {
                key: key.clone(),
                value: s.clone(),
            }),
            _ => return Ok(None),
        }
    }

    Ok(Some(result))
}

fn normalize_trigger_run_reservation_result(
    result: ReservationResult,
    fingerprint_variants: &[String],
) -> ReservationResult {
    match result {
        ReservationResult::FingerprintMismatch {
            existing,
            requested_fingerprint,
        } => {
            let is_equivalent = existing
                .request_fingerprint
                .as_deref()
                .is_some_and(|fp| fingerprint_variants.iter().any(|v| v == fp));
            if is_equivalent {
                ReservationResult::AlreadyExists(existing)
            } else {
                ReservationResult::FingerprintMismatch {
                    existing,
                    requested_fingerprint,
                }
            }
        }
        other => other,
    }
}

fn run_key_conflict_details(
    existing: &RunKeyReservation,
    requested_fingerprint: Option<&str>,
) -> serde_json::Value {
    serde_json::json!({
        "conflictType": "RUN_KEY_FINGERPRINT_MISMATCH",
        "runKey": existing.run_key,
        "existingRunId": existing.run_id,
        "existingPlanId": existing.plan_id,
        "existingFingerprint": existing.request_fingerprint,
        "requestedFingerprint": requested_fingerprint,
        "existingCreatedAt": existing.created_at.to_rfc3339(),
    })
}

fn run_key_conflict_error(
    existing: &RunKeyReservation,
    requested_fingerprint: Option<&str>,
) -> ApiError {
    ApiError::conflict(format!(
        "run_key '{}' already reserved with different trigger payload",
        existing.run_key
    ))
    .with_details(run_key_conflict_details(existing, requested_fingerprint))
}

fn apply_event_metadata(event: &mut OrchestrationEvent, event_id: &str, timestamp: DateTime<Utc>) {
    event.event_id = event_id.to_string();
    event.timestamp = timestamp;
}

fn map_sensor_eval_status(status: &SensorEvalStatus) -> SensorEvalStatusResponse {
    match status {
        SensorEvalStatus::Triggered => SensorEvalStatusResponse::Triggered,
        SensorEvalStatus::NoNewData => SensorEvalStatusResponse::NoNewData,
        SensorEvalStatus::Error { message } => SensorEvalStatusResponse::Error {
            message: message.clone(),
        },
        SensorEvalStatus::SkippedStaleCursor => SensorEvalStatusResponse::SkippedStaleCursor,
    }
}

fn map_run_requests(run_requests: &[RunRequest]) -> Vec<RunRequestResponse> {
    run_requests
        .iter()
        .map(|req| RunRequestResponse {
            run_key: req.run_key.clone(),
            request_fingerprint: req.request_fingerprint.clone(),
            asset_selection: req.asset_selection.clone(),
            partition_selection: req.partition_selection.clone(),
            code_version: req.code_version.clone(),
        })
        .collect()
}

// ============================================================================
// Schedule/Sensor/Backfill/Partition Mapping Helpers
// ============================================================================

fn map_schedule(def: &ScheduleDefinitionRow, state: Option<&ScheduleStateRow>) -> ScheduleResponse {
    ScheduleResponse {
        schedule_id: def.schedule_id.clone(),
        cron_expression: def.cron_expression.clone(),
        timezone: def.timezone.clone(),
        catchup_window_minutes: def.catchup_window_minutes,
        max_catchup_ticks: def.max_catchup_ticks,
        asset_selection: def.asset_selection.clone(),
        enabled: def.enabled,
        definition_version: def.row_version.clone(),
        last_scheduled_for: state.and_then(|row| row.last_scheduled_for),
        last_tick_id: state.and_then(|row| row.last_tick_id.clone()),
        last_run_key: state.and_then(|row| row.last_run_key.clone()),
    }
}

fn normalize_asset_selection(values: &[String]) -> Vec<String> {
    let mut values = values.to_vec();
    values.sort();
    values
}

fn schedule_definition_matches_request(
    def: &ScheduleDefinitionRow,
    request: &UpsertScheduleRequest,
) -> bool {
    def.cron_expression == request.cron_expression
        && def.timezone == request.timezone
        && def.catchup_window_minutes == request.catchup_window_minutes
        && def.max_catchup_ticks == request.max_catchup_ticks
        && def.enabled == request.enabled
        && normalize_asset_selection(&def.asset_selection)
            == normalize_asset_selection(&request.asset_selection)
}

fn ensure_schedule_idempotency_key_unused(
    fold_state: &FoldState,
    idempotency_key: &str,
) -> Result<(), ApiError> {
    if fold_state.idempotency_keys.contains_key(idempotency_key) {
        return Err(schedule_idempotency_conflict());
    }

    Ok(())
}

fn schedule_idempotency_conflict() -> ApiError {
    ApiError::conflict("idempotency key already used for a different schedule mutation")
}

fn validate_schedule_upsert(
    schedule_id: &str,
    request: &UpsertScheduleRequest,
) -> Result<(), ApiError> {
    if schedule_id.is_empty() {
        return Err(ApiError::bad_request("schedule_id cannot be empty"));
    }

    if request.asset_selection.is_empty() {
        return Err(ApiError::bad_request("assetSelection cannot be empty"));
    }

    for asset in &request.asset_selection {
        if asset.is_empty() {
            return Err(ApiError::bad_request(
                "assetSelection items cannot be empty",
            ));
        }
    }

    if request.max_catchup_ticks == 0 {
        return Err(ApiError::bad_request("maxCatchupTicks must be >= 1"));
    }

    let field_count = request.cron_expression.split_whitespace().count();
    if field_count != 5 && field_count != 6 {
        return Err(ApiError::bad_request(
            "cronExpression must have 5 fields (min..dow) or 6 fields (sec..dow)",
        ));
    }

    let normalized = if field_count == 5 {
        format!("0 {}", request.cron_expression)
    } else {
        request.cron_expression.clone()
    };

    if cron::Schedule::from_str(&normalized).is_err() {
        return Err(ApiError::bad_request("invalid cronExpression"));
    }

    if request.timezone.parse::<chrono_tz::Tz>().is_err() {
        return Err(ApiError::bad_request("invalid timezone"));
    }

    Ok(())
}

fn map_tick_status(status: &TickStatus) -> TickStatusResponse {
    match status {
        TickStatus::Triggered => TickStatusResponse::Triggered,
        TickStatus::Skipped { .. } => TickStatusResponse::Skipped,
        TickStatus::Failed { .. } => TickStatusResponse::Failed,
    }
}

fn map_schedule_tick(row: &ScheduleTickRow) -> ScheduleTickResponse {
    let (skip_reason, error_message) = match &row.status {
        TickStatus::Skipped { reason } => (Some(reason.clone()), None),
        TickStatus::Failed { error } => (None, Some(error.clone())),
        TickStatus::Triggered => (None, None),
    };

    ScheduleTickResponse {
        tick_id: row.tick_id.clone(),
        schedule_id: row.schedule_id.clone(),
        scheduled_for: row.scheduled_for,
        asset_selection: row.asset_selection.clone(),
        status: map_tick_status(&row.status),
        skip_reason,
        error_message,
        run_key: row.run_key.clone(),
        run_id: row.run_id.clone(),
    }
}

fn map_sensor_status(status: SensorStatus) -> SensorStatusResponse {
    match status {
        SensorStatus::Active => SensorStatusResponse::Active,
        SensorStatus::Paused => SensorStatusResponse::Paused,
        SensorStatus::Error => SensorStatusResponse::Error,
    }
}

fn map_sensor_state(row: &SensorStateRow) -> SensorResponse {
    SensorResponse {
        sensor_id: row.sensor_id.clone(),
        cursor: row.cursor.clone(),
        last_evaluation_at: row.last_evaluation_at,
        status: map_sensor_status(row.status),
        state_version: row.state_version,
    }
}

fn map_sensor_eval(row: &SensorEvalRow) -> SensorEvalResponse {
    SensorEvalResponse {
        eval_id: row.eval_id.clone(),
        sensor_id: row.sensor_id.clone(),
        cursor_before: row.cursor_before.clone(),
        cursor_after: row.cursor_after.clone(),
        evaluated_at: row.evaluated_at,
        status: map_sensor_eval_status(&row.status),
        run_requests_count: u32::try_from(row.run_requests.len()).unwrap_or(u32::MAX),
    }
}

fn map_backfill_state(state: BackfillState) -> BackfillStateResponse {
    match state {
        BackfillState::Pending => BackfillStateResponse::Pending,
        BackfillState::Running => BackfillStateResponse::Running,
        BackfillState::Paused => BackfillStateResponse::Paused,
        BackfillState::Succeeded => BackfillStateResponse::Succeeded,
        BackfillState::Failed => BackfillStateResponse::Failed,
        BackfillState::Cancelled => BackfillStateResponse::Cancelled,
    }
}

fn map_partition_selector(selector: &PartitionSelector) -> PartitionSelectorResponse {
    match selector {
        PartitionSelector::Range { start, end } => PartitionSelectorResponse::Range {
            start: start.clone(),
            end: end.clone(),
        },
        PartitionSelector::Explicit { partition_keys } => PartitionSelectorResponse::Explicit {
            partitions: partition_keys.clone(),
        },
        PartitionSelector::Filter { filters } => PartitionSelectorResponse::Filter {
            filters: filters.clone(),
        },
    }
}

fn build_chunk_counts(chunks: &[&BackfillChunkRow]) -> ChunkCounts {
    let mut counts = ChunkCounts {
        total: u32::try_from(chunks.len()).unwrap_or(u32::MAX),
        ..Default::default()
    };

    for chunk in chunks {
        match chunk.state {
            ChunkState::Pending | ChunkState::Planned => counts.pending += 1,
            ChunkState::Running => counts.running += 1,
            ChunkState::Succeeded => counts.succeeded += 1,
            ChunkState::Failed => counts.failed += 1,
        }
    }

    counts
}

fn build_chunk_counts_index<'a, I>(chunks: I) -> HashMap<String, ChunkCounts>
where
    I: IntoIterator<Item = &'a BackfillChunkRow>,
{
    let mut counts = HashMap::new();

    for chunk in chunks {
        let entry = counts
            .entry(chunk.backfill_id.clone())
            .or_insert_with(ChunkCounts::default);

        entry.total = entry.total.saturating_add(1);

        match chunk.state {
            ChunkState::Pending | ChunkState::Planned => {
                entry.pending = entry.pending.saturating_add(1);
            }
            ChunkState::Running => {
                entry.running = entry.running.saturating_add(1);
            }
            ChunkState::Succeeded => {
                entry.succeeded = entry.succeeded.saturating_add(1);
            }
            ChunkState::Failed => {
                entry.failed = entry.failed.saturating_add(1);
            }
        }
    }

    counts
}

fn map_backfill_with_counts(row: &BackfillRow, counts: ChunkCounts) -> BackfillResponse {
    BackfillResponse {
        backfill_id: row.backfill_id.clone(),
        asset_selection: row.asset_selection.clone(),
        partition_selector: map_partition_selector(&row.partition_selector),
        chunk_size: row.chunk_size,
        max_concurrent_runs: row.max_concurrent_runs,
        state: map_backfill_state(row.state),
        state_version: row.state_version,
        failure_reason: None,
        created_at: row.created_at,
        chunk_counts: counts,
    }
}

fn partition_rejection_reason(state: &FoldState, run_key: &str) -> Option<String> {
    state
        .idempotency_keys
        .get(&format!("run_request_rejected:{run_key}"))
        .and_then(|row| row.event_type.strip_prefix("RunRequestRejected:"))
        .map(str::to_string)
}

fn backfill_failure_reason(state: &FoldState, backfill_id: &str) -> Option<String> {
    state
        .idempotency_keys
        .get(&format!("backfill_legacy_rejected:{backfill_id}"))
        .and_then(|row| row.event_type.strip_prefix("BackfillLegacyRejected:"))
        .map(str::to_string)
        .or_else(|| {
            state
                .idempotency_keys
                .get(&format!("backfill_planning_failed:{backfill_id}"))
                .and_then(|row| row.event_type.strip_prefix("BackfillPlanningFailed:"))
                .map(str::to_string)
        })
        .or_else(|| {
            let mut chunks: Vec<_> = state
                .backfill_chunks
                .values()
                .filter(|chunk| chunk.backfill_id == backfill_id)
                .collect();
            chunks.sort_by_key(|chunk| chunk.chunk_index);
            chunks
                .into_iter()
                .find_map(|chunk| chunk_failure_reason(chunk, state))
        })
}

fn map_backfill(row: &BackfillRow, chunks: &[&BackfillChunkRow]) -> BackfillResponse {
    map_backfill_with_counts(row, build_chunk_counts(chunks))
}

fn map_chunk_state(state: ChunkState) -> ChunkStateResponse {
    match state {
        ChunkState::Pending => ChunkStateResponse::Pending,
        ChunkState::Planned => ChunkStateResponse::Planned,
        ChunkState::Running => ChunkStateResponse::Running,
        ChunkState::Succeeded => ChunkStateResponse::Succeeded,
        ChunkState::Failed => ChunkStateResponse::Failed,
    }
}

fn chunk_failure_reason(row: &BackfillChunkRow, state: &FoldState) -> Option<String> {
    let reason = row
        .run_keys()
        .iter()
        .find_map(|key| partition_rejection_reason(state, key))?;
    if reason == "legacy_shape_unsupported"
        && !state
            .backfills
            .get(&row.backfill_id)
            .is_some_and(|parent| parent.state == BackfillState::Failed)
    {
        return None;
    }
    Some(reason)
}

fn map_backfill_chunk(row: &BackfillChunkRow, state: &FoldState) -> BackfillChunkResponse {
    BackfillChunkResponse {
        chunk_id: row.chunk_id.clone(),
        backfill_id: row.backfill_id.clone(),
        chunk_index: row.chunk_index,
        partition_keys: row.partition_keys.clone(),
        run_key: row.run_key.clone(),
        run_id: row.run_id.clone(),
        partition_runs: if row.is_partitioned_run_format() {
            row.partition_keys
                .iter()
                .zip(row.run_keys())
                .map(|(partition_key, run_key)| {
                    let run_id = state
                        .run_key_index
                        .get(&run_key)
                        .map(|index| index.run_id.clone());
                    BackfillPartitionRunResponse {
                        partition_key: partition_key.clone(),
                        failure_reason: partition_rejection_reason(state, &run_key),
                        run_key,
                        run_id,
                    }
                })
                .collect()
        } else {
            Vec::new()
        },
        failure_reason: chunk_failure_reason(row, state),
        state: map_chunk_state(row.state),
    }
}

fn map_partition_status(row: &PartitionStatusRow) -> PartitionStatusApiResponse {
    PartitionStatusApiResponse {
        asset_key: row.asset_key.clone(),
        partition_key: row.partition_key.clone(),
        last_materialization_run_id: row.last_materialization_run_id.clone(),
        last_materialization_at: row.last_materialization_at,
        is_stale: row.stale_since.is_some(),
        stale_reason: row.stale_reason_code.clone(),
        partition_values: row.partition_values.clone(),
        delta_table: row.delta_table.clone(),
        delta_version: row.delta_version,
        delta_partition: row.delta_partition.clone(),
        execution_lineage_ref: row.execution_lineage_ref.clone(),
    }
}

fn paginate<T: Clone>(
    items: &[T],
    limit: usize,
    cursor: &DecodedListCursor,
    key: impl Fn(&T) -> ListCursorKey,
    sort: &[CursorSort],
) -> Result<(Vec<T>, Option<String>), ApiError> {
    let offset = match cursor {
        DecodedListCursor::Start => 0,
        DecodedListCursor::LegacyOffset(offset) => *offset,
        DecodedListCursor::Key(cursor_key) => {
            let mut offset = items.len();
            for (position, item) in items.iter().enumerate() {
                if compare_cursor_keys(&key(item), cursor_key, sort)? == Ordering::Greater {
                    offset = position;
                    break;
                }
            }
            offset
        }
    };

    let end = (offset + limit).min(items.len());
    let page = items.get(offset..end).unwrap_or_default().to_vec();
    let next_cursor = if end < items.len() {
        page.last()
            .map(|item| encode_list_cursor(key(item)))
            .transpose()?
    } else {
        None
    };
    Ok((page, next_cursor))
}

fn filter_ticks_by_status(
    ticks: &mut Vec<ScheduleTickResponse>,
    status: Option<TickStatusResponse>,
) {
    if let Some(filter) = status {
        ticks.retain(|tick| tick.status == filter);
    }
}

fn filter_sensor_evals_by_status(
    evals: &mut Vec<SensorEvalResponse>,
    status: Option<SensorEvalStatusFilter>,
) {
    let Some(filter) = status else {
        return;
    };

    evals.retain(|eval| {
        matches!(
            (&eval.status, filter),
            (
                SensorEvalStatusResponse::Triggered,
                SensorEvalStatusFilter::Triggered
            ) | (
                SensorEvalStatusResponse::NoNewData,
                SensorEvalStatusFilter::NoNewData
            ) | (
                SensorEvalStatusResponse::Error { .. },
                SensorEvalStatusFilter::Error
            ) | (
                SensorEvalStatusResponse::SkippedStaleCursor,
                SensorEvalStatusFilter::SkippedStaleCursor
            )
        )
    });
}

fn filter_sensor_evals_by_time_range(
    evals: &mut Vec<SensorEvalResponse>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
) {
    if since.is_none() && until.is_none() {
        return;
    }

    evals.retain(|eval| {
        let after_since = since.is_none_or(|since| eval.evaluated_at >= since);
        let before_until = until.is_none_or(|until| eval.evaluated_at <= until);
        after_since && before_until
    });
}

// ============================================================================
// Route Handlers
// ============================================================================

async fn load_reserved_plan(
    storage: &ScopedStorage,
    reservation: &RunKeyReservation,
) -> Result<arco_flow::orchestration::accepted_plan::AcceptedRunPlan, ApiError> {
    let sha256 = reservation.accepted_plan_sha256.as_deref().ok_or_else(|| {
        ApiError::conflict("run reservation lacks frozen execution proof; recovery is blocked")
    })?;
    let plan = arco_flow::orchestration::accepted_plan::load_accepted_run_plan(
        storage,
        &reservation.run_id,
        &reservation.plan_id,
        sha256,
    )
    .await
    .map_err(|e| ApiError::conflict(format!("accepted execution proof unavailable: {e}")))?;
    let [run_event, plan_event] = plan.events.as_slice() else {
        return Err(ApiError::conflict("accepted plan event count mismatch"));
    };
    let OrchestrationEventData::RunTriggered { run_key, .. } = &run_event.data else {
        return Err(ApiError::conflict("accepted plan lacks trigger"));
    };
    if run_key.as_deref() != Some(reservation.run_key.as_str()) {
        return Err(ApiError::conflict("accepted run key mismatch"));
    }
    if run_event.event_id != reservation.event_id
        || Some(&plan_event.event_id) != reservation.plan_event_id.as_ref()
        || plan
            .events
            .iter()
            .any(|e| e.timestamp != reservation.created_at)
    {
        return Err(ApiError::conflict("accepted event identity mismatch"));
    }
    Ok(plan)
}

async fn recover_reserved_plan(
    state: &AppState,
    ctx: &RequestContext,
    storage: &ScopedStorage,
    reservation: &RunKeyReservation,
) -> Result<arco_flow::orchestration::accepted_plan::AcceptedRunPlan, ApiError> {
    let plan = load_reserved_plan(storage, reservation).await?;
    publish_accepted_plan(
        state,
        ctx,
        storage,
        &plan,
        reservation
            .accepted_plan_sha256
            .as_deref()
            .unwrap_or_default(),
    )
    .await?;
    Ok(plan)
}

async fn publish_accepted_plan(
    state: &AppState,
    ctx: &RequestContext,
    storage: &ScopedStorage,
    plan: &arco_flow::orchestration::accepted_plan::AcceptedRunPlan,
    sha256: &str,
) -> Result<(), ApiError> {
    if let Some(pilot) = state.worker_pull_pilot() {
        if plan.version != 2 {
            return Err(ApiError::conflict(
                "worker-pull reservation lacks a bound retry policy",
            ));
        }
        return Box::pin(pilot.host.accept_plan(plan))
            .await
            .map(|_| ())
            .map_err(|error| pilot_admission_error(&error, Some(plan)));
    }
    append_events_and_compact(
        &state.config,
        storage.clone(),
        arco_flow::orchestration::interim_manifest_planning::publication_events(plan, sha256),
        Some(&ctx.request_id),
    )
    .await
    .map(|_| ())
}

// Distinguish this request's preflight from a known reservation that lost
// selection. Neither outcome says that another caller can safely reuse the key.
fn pilot_admission_error(
    error: &arco_flow::orchestration::worker_pull::PullError,
    reserved: Option<&arco_flow::orchestration::accepted_plan::AcceptedRunPlan>,
) -> ApiError {
    let response = pilot_acceptance_error(error);
    if !error.task_budget_exhausted() {
        return response;
    }
    let conflict_type = "WORKSPACE_TASK_BUDGET_EXHAUSTED";
    let details = if let Some(OrchestrationEventData::RunTriggered {
        run_id, plan_id, ..
    }) = reserved
        .and_then(|plan| plan.events.first())
        .map(|event| &event.data)
    {
        serde_json::json!({
            "conflictType": conflict_type,
            "admissionStage": "RESERVED_UNSELECTED",
            "runId": run_id,
            "planId": plan_id,
        })
    } else {
        serde_json::json!({
            "conflictType": conflict_type,
            "admissionStage": "PREFLIGHT",
        })
    };
    response.with_details(details)
}

pub(crate) fn pilot_acceptance_error(
    error: &arco_flow::orchestration::worker_pull::PullError,
) -> ApiError {
    use arco_flow::orchestration::worker_pull::PullError;
    if let Some(message) = error.missing_manifest_pointer_message() {
        return ApiError::conflict(message);
    }
    match error {
        PullError::Invalid(message) => ApiError::bad_request(*message),
        PullError::RunNotFound => ApiError::not_found("run not found"),
        PullError::Conflict(message) => ApiError::conflict(*message),
        PullError::Unauthorized => ApiError::unauthorized("worker-pull acceptance is unauthorized"),
        PullError::Authority(error) if error.refuses_legacy_pointer_effects() => {
            ApiError::conflict(error.to_string())
        }
        PullError::Retryable(_) | PullError::Authority(_) => {
            tracing::warn!(%error, "worker-pull acceptance needs a keyed retry");
            ApiError::from_status_and_message(
                StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                "worker-pull acceptance needs a retry with the same run key",
            )
        }
    }
}

/// Claim-aware reads apply only when the pilot's host takes the pointer claim.
fn pilot_pointer_claims(state: &AppState) -> bool {
    state
        .worker_pull_pilot()
        .is_some_and(|pilot| pilot.host.pointer_claims_enabled())
}

// None denotes the PENDING fallback after successful worker-pull acceptance.
async fn reconcile_reserved_plan(
    state: &AppState,
    ctx: &RequestContext,
    storage: &ScopedStorage,
    reservation: &RunKeyReservation,
) -> Result<Option<RunStateResponse>, ApiError> {
    let claims = pilot_pointer_claims(state);
    let accepted = if state.worker_pull_pilot().is_some() {
        crate::worker_pull_pilot::require_submission_pointer(storage, claims).await?;
        // Validate the reservation's immutable bytes and exact event IDs even after publication.
        Some(recover_reserved_plan(state, ctx, storage, reservation).await?)
    } else {
        None
    };
    let projection = load_orchestration_projection(ctx, state, !claims);
    #[cfg(all(test, feature = "test-utils"))]
    let projection = crate::worker_pull_pilot_tests::REPLAY_STATUS_LOOKUP.scope((), projection);
    match projection.await {
        Ok((selected, folded)) => {
            if let Some(run) = folded.runs.get(&reservation.run_id) {
                let tasks: Vec<_> = folded
                    .tasks
                    .values()
                    .filter(|task| task.run_id == reservation.run_id)
                    .collect();
                if !tasks.is_empty() {
                    return Ok(Some(map_run_row_state(run, &tasks)));
                }
            }
            if let (Some(pilot), Some(plan), Some(digest)) = (
                state.worker_pull_pilot(),
                accepted.as_ref(),
                reservation.accepted_plan_sha256.as_deref(),
            ) && let Some(terminal) = pilot
                .host
                .selected_terminal_state(&selected, &folded, plan, digest)
            {
                return Ok(Some(map_run_state(terminal)));
            }
        }
        Err(error) if error.status() == StatusCode::CONFLICT => return Err(error),
        Err(_) => {}
    }
    if accepted.is_none() {
        recover_reserved_plan(state, ctx, storage, reservation).await?;
        return Ok(Some(RunStateResponse::Pending));
    }
    Ok(None)
}

/// Preview the direct upstreams omitted by a fresh manual selection.
///
/// Reads the deployed manifest without creating a run or checking input availability.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/runs/preview-selection",
    params(("workspace_id" = String, Path, description = "Workspace ID")),
    request_body = PreviewSelectionRequest,
    responses(
        (status = 200, description = "Selection preview", body = PreviewSelectionResponse),
        (status = 400, description = "Invalid selection, missing manifest, query parameters, or Idempotency-Key", body = ApiErrorBody),
        (status = 401, description = "Authentication required", body = ApiErrorBody),
        (status = 404, description = "Workspace not found", body = ApiErrorBody),
        (status = 422, description = "Unsupported or invalid request field")
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn preview_selection(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    Json(preview): Json<PreviewSelectionRequest>,
) -> Result<Json<PreviewSelectionResponse>, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    if query.is_some_and(|value| !value.is_empty()) || headers.contains_key("Idempotency-Key") {
        return Err(ApiError::bad_request(
            "selection preview does not accept query parameters or Idempotency-Key",
        ));
    }

    let request = TriggerRunRequest {
        selection: preview.selection,
        include_upstream: preview.include_upstream,
        include_downstream: preview.include_downstream,
        partitions: Vec::new(),
        partition_key: None,
        run_key: None,
        labels: HashMap::new(),
    };
    validate_trigger_run_request_limits(&request)?;
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let context = load_run_plan_context(&storage, &request).await?;
    let tasks = build_task_defs_for_request(
        &context,
        &request,
        None,
        state.config.partition_time_string_cutoff,
    )?;
    let selected: HashSet<&str> = tasks.iter().map(|task| task.key.as_str()).collect();
    let mut omitted_upstreams = BTreeSet::new();
    for task in &tasks {
        for upstream in context.graph.upstream_of(&task.key) {
            if !selected.contains(upstream.as_str()) {
                omitted_upstreams.insert(OmittedUpstream {
                    task_key: task.key.clone(),
                    upstream_asset_key: upstream.clone(),
                });
            }
        }
    }
    Ok(Json(PreviewSelectionResponse {
        manifest_id: context.accepted_manifest.manifest_id,
        manifest_sha256: context.accepted_manifest.sha256,
        code_version_id: context.code_version_id,
        omitted_upstreams,
    }))
}

/// Trigger a new run.
///
/// Creates an execution plan and starts a new run for the selected assets.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/runs",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("Idempotency-Key" = Option<String>, Header, description = "Optional idempotency key used as runKey when the request body omits runKey")
    ),
    request_body = TriggerRunRequestOpenApi,
    responses(
        (status = 201, description = "Run created", body = TriggerRunResponse),
        (status = 200, description = "Existing run returned (run_key match). A worker-pull replay with unavailable run state returns PENDING with stateUnavailable true.", body = TriggerRunResponse),
        (status = 400, description = "Invalid request", body = ApiErrorBody),
        (status = 409, description = "run_key conflict (payload mismatch)", body = ApiErrorBody),
        (status = 404, description = "Workspace not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(
        ("bearerAuth" = [])
    )
)]
#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
pub(crate) async fn trigger_run(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
    Json(request): Json<TriggerRunRequest>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        workspace_id = %workspace_id,
        selection = ?request.selection,
        run_key = ?request.run_key,
        "Triggering run"
    );

    ensure_workspace(&ctx, &workspace_id)?;
    let user_id = user_id_for_events(&ctx);

    let mut request = request;
    if request.run_key.is_none() {
        request.run_key.clone_from(&ctx.idempotency_key);
    }

    validate_trigger_run_request_limits(&request)?;

    reject_reserved_lineage_labels(&request.labels)?;
    let pilot = state.worker_pull_pilot().is_some();
    if pilot {
        if !request.run_key.as_deref().is_some_and(|key| {
            !key.is_empty() && key.trim() == key && !key.chars().any(char::is_control)
        }) {
            return Err(ApiError::bad_request(
                "worker-pull submission requires a valid runKey or Idempotency-Key",
            ));
        }
        if request
            .labels
            .contains_key(arco_flow::orchestration::accepted_plan::RETRY_POLICY_LABEL)
        {
            return Err(ApiError::bad_request(
                "retry policy is a reserved run label",
            ));
        }
    }
    let fingerprint_policy = if pilot {
        FingerprintPolicy::with_cutoff(DateTime::<Utc>::MIN_UTC)
    } else {
        FingerprintPolicy::from_cutoff(state.config.run_key_fingerprint_cutoff)
    };

    // Generate IDs upfront (needed for reservation)
    let run_id = Ulid::new().to_string();
    let plan_id = Ulid::new().to_string();
    let now = Utc::now();

    // Create storage for reservation and ledger
    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    let existing_reservation = if let Some(run_key) = &request.run_key {
        get_reservation(&storage, run_key)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
    } else {
        None
    };

    let has_partition_request = request.partition_key.is_some() || !request.partitions.is_empty();
    let mut plan_context: Option<RunPlanContext> = None;
    let partitioning_spec = if has_partition_request {
        let context = if let Some(existing) = existing_reservation
            .as_ref()
            .filter(|r| r.accepted_plan_sha256.is_some())
        {
            let accepted = load_reserved_plan(&storage, existing).await?;
            let manifest = accepted
                .manifest
                .as_ref()
                .ok_or_else(|| ApiError::conflict("accepted plan lacks manifest proof"))?;
            let bytes = storage
                .get_raw(&crate::paths::manifest_path(&manifest.manifest_id))
                .await?;
            let stored: StoredManifest =
                serde_json::from_slice(&bytes).map_err(|e| ApiError::internal(e.to_string()))?;
            run_plan_context_from_manifest(&stored, &bytes, &request)?
        } else {
            load_run_plan_context(&storage, &request).await?
        };
        let spec = context.partitioning_spec.clone();
        plan_context = Some(context);
        spec
    } else {
        PartitioningSpec::default()
    };

    let resolved_partition_key = resolve_partition_key(
        &request,
        &partitioning_spec,
        state.config.partition_time_string_cutoff,
    )?;

    let (request_fingerprint, request_fingerprint_variants) = if request.run_key.is_some() {
        let (primary, variants) =
            build_request_fingerprint_variants(&request, &resolved_partition_key)?;
        (Some(primary), variants)
    } else {
        (None, Vec::new())
    };

    if request.run_key.is_some() {
        let existing = existing_reservation;

        if let Some(existing) = existing {
            let fingerprints_match = match (
                existing.request_fingerprint.as_deref(),
                request_fingerprint.as_deref(),
            ) {
                (Some(existing_fp), Some(_)) => request_fingerprint_variants
                    .iter()
                    .any(|fp| fp == existing_fp),
                (None, None) => true,
                (None, Some(_)) => match fingerprint_policy.cutoff {
                    None => true,
                    Some(cutoff) => existing.created_at < cutoff,
                },
                (Some(_), None) => false,
            };

            if !fingerprints_match {
                tracing::warn!(
                    run_key = %existing.run_key,
                    run_id = %existing.run_id,
                    existing_fingerprint = ?existing.request_fingerprint,
                    requested_fingerprint = ?request_fingerprint,
                    existing_created_at = %existing.created_at,
                    fingerprint_cutoff = ?fingerprint_policy.cutoff,
                    "run_key reused with different trigger payload (fingerprint mismatch)"
                );

                return Err(run_key_conflict_error(
                    &existing,
                    request_fingerprint.as_deref(),
                ));
            }

            let run_state = reconcile_reserved_plan(&state, &ctx, &storage, &existing).await?;

            return Ok((
                StatusCode::OK,
                Json(TriggerRunResponse::replayed(existing, run_state)),
            ));
        }
    }

    if plan_context.is_none() {
        plan_context = Some(load_run_plan_context(&storage, &request).await?);
    }
    let context = plan_context
        .as_ref()
        .ok_or_else(|| ApiError::internal("missing plan context"))?;
    let mut tasks = build_task_defs_for_request(
        context,
        &request,
        resolved_partition_key.canonical(),
        state.config.partition_time_string_cutoff,
    )?;
    let mut native_table = None;
    let mut snapshot_input = None;
    let mut task_payloads = tasks
        .iter_mut()
        .map(|task| {
            let payload = context
                .task_payloads
                .get(&task.key)
                .cloned()
                .ok_or_else(|| ApiError::internal("accepted task lacks execution declaration"))?;
            if let Some(pull) = state.worker_pull_pilot() {
                let asset = payload
                    .get("asset")
                    .ok_or_else(|| ApiError::internal("accepted task lacks asset declaration"))?;
                let io = asset.get("io").unwrap_or(&serde_json::Value::Null);
                if let Some(snapshot) = crate::worker_pull_pilot::snapshot::declaration(
                    io,
                    !task.requires_visible_output,
                )? {
                    if snapshot_input
                        .replace((task.key.clone(), snapshot))
                        .is_some()
                    {
                        return Err(ApiError::bad_request(
                            "accept exactly one managed Delta read task",
                        ));
                    }
                } else {
                    let output = crate::worker_pull_pilot::validate_pilot_output(
                        io,
                        pull.native_delta_table_id,
                        task.requires_visible_output,
                    )?;
                    native_table = output.or(native_table);
                }
                crate::worker_pull_pilot::ExecutionLimits::parse(
                    asset.get("execution").unwrap_or(&serde_json::Value::Null),
                )?
                .apply(task);
            }
            Ok((task.key.clone(), payload))
        })
        .collect::<Result<BTreeMap<_, _>, ApiError>>()?;
    // Replays have already resolved their reservation above. Refuse a visibly full
    // pilot before taking a reader hold, persisting a plan or reserving a new key.
    if let Some(pull) = state.worker_pull_pilot() {
        let key = request.run_key.as_deref().ok_or_else(|| {
            ApiError::bad_request(
                "worker-pull submission requires a valid runKey or Idempotency-Key",
            )
        })?;
        pull.host
            .preflight_new_run(key, tasks.len())
            .await
            .map_err(|error| pilot_admission_error(&error, None))?;
    }
    let snapshot_binding = if let Some((task_key, input)) = snapshot_input {
        if !matches!(tasks.as_slice(), [task] if task.depends_on.is_empty())
            || request.run_key.is_none()
        {
            return Err(ApiError::bad_request(
                "managed Delta input requires a keyed run with one dependency-free task",
            ));
        }
        let binding =
            crate::worker_pull_pilot::snapshot::bind(&state, &ctx, &plan_id, input).await?;
        let payload = task_payloads
            .get_mut(&task_key)
            .ok_or_else(|| ApiError::internal("missing Delta task payload"))?;
        *payload
            .pointer_mut("/asset/io")
            .ok_or_else(|| ApiError::internal("missing Delta task declaration"))? =
            serde_json::Value::Null;
        let frozen_binding = serde_json::to_value(&binding)
            .map_err(|error| ApiError::internal(error.to_string()))?;
        payload
            .as_object_mut()
            .ok_or_else(|| ApiError::internal("invalid Delta task payload"))?
            .insert(
                arco_core::managed_delta_snapshot::MANAGED_DELTA_SNAPSHOT_PAYLOAD.into(),
                frozen_binding,
            );
        Some(binding)
    } else {
        None
    };
    let native_delta = if let Some(table_id) = native_table {
        if tasks
            .iter()
            .filter(|task| task.requires_visible_output)
            .count()
            != 1
        {
            return Err(ApiError::bad_request(
                "configure exactly one native Delta output",
            ));
        }
        let bound = super::delta::resolve_native_delta_table(
            &state,
            &ctx,
            table_id,
            super::delta::DeltaPublicationAccess::Authorize,
        )
        .await?;
        Some(arco_flow::orchestration::accepted_plan::NativeDeltaTarget {
            table_id: table_id.to_string(),
            table_root: bound.paths.table_root().to_owned(),
            analytical_location: bound.analytical_location,
            principal: ctx
                .user_id
                .clone()
                .ok_or_else(|| ApiError::forbidden("delta_modify_required"))?,
        })
    } else {
        None
    };
    let run_event_id = Ulid::new().to_string();
    let plan_event_id = Ulid::new().to_string();
    let mut accepted = arco_flow::orchestration::accepted_plan::AcceptedRunPlan {
        version: 1,
        manifest: Some(context.accepted_manifest.clone()),
        native_delta,
        task_payloads,
        events: build_run_events(
            &ctx.tenant,
            &workspace_id,
            user_id,
            &run_id,
            &plan_id,
            request.run_key.clone(),
            request.labels.clone(),
            Some(context.code_version_id.clone()),
            context.root_assets.clone(),
            tasks,
            Some(&RunEventOverrides {
                run_event_id,
                plan_event_id,
                created_at: now,
            }),
        ),
    };
    if snapshot_binding.is_some()
        && let Some(event) = accepted.events.first_mut()
    {
        event
            .server_managed_snapshot_submitter
            .clone_from(&ctx.user_id);
    }
    let mut accepted = if pilot {
        let plan = accepted
            .with_rivers_retry_policy()
            .map_err(|e| ApiError::bad_request(e.to_string()))?;
        arco_flow::orchestration::worker_pull::WorkerPull::validate_plan(&plan)
            .map_err(|error| pilot_acceptance_error(&error))?;
        plan
    } else {
        accepted
    };
    if accepted.events.len() != 2 {
        return Err(ApiError::internal(
            "execution plan must have two accepted events",
        ));
    }
    let release = if pilot {
        DependencyRelease::Atomic
    } else {
        require_legacy_flow_writes(&state.config)?;
        let compactor = MicroCompactor::new(storage.clone());
        DependencyRelease::preflight_push_submission(
            &storage,
            &compactor,
            state
                .config
                .orchestration_compactor_url
                .as_ref()
                .map(arco_core::Redacted::expose_str),
        )
        .await
        .map_err(|error| {
            crate::orchestration_compaction::map_flow_state_load_error(
                error,
                api_error_from_flow_error,
            )
        })?
    };
    let sha256 = arco_flow::orchestration::interim_manifest_planning::persist_plan(
        &storage,
        &run_id,
        &plan_id,
        &mut accepted,
        release,
    )
    .await
    .map_err(|e| ApiError::internal(format!("failed to freeze execution plan: {e}")))?;
    let [run_event, plan_event] = accepted.events.as_slice() else {
        return Err(ApiError::internal(
            "execution plan must have two accepted events",
        ));
    };
    if let Some(run_key) = &request.run_key {
        let reservation = RunKeyReservation {
            run_key: run_key.clone(),
            run_id: run_id.clone(),
            plan_id: plan_id.clone(),
            event_id: run_event.event_id.clone(),
            plan_event_id: Some(plan_event.event_id.clone()),
            request_fingerprint: request_fingerprint.clone(),
            accepted_plan_sha256: Some(sha256.clone()),
            created_at: now,
        };
        let result = reserve_run_key(&storage, &reservation, fingerprint_policy)
            .await
            .map_err(|e| ApiError::internal(format!("failed to reserve run_key: {e}")))?;
        let result =
            normalize_trigger_run_reservation_result(result, &request_fingerprint_variants);
        if let Some(binding) = &snapshot_binding
            && let ReservationResult::AlreadyExists(existing)
            | ReservationResult::FingerprintMismatch { existing, .. } = &result
            && existing.plan_id != plan_id
        {
            let retention = state
                .worker_pull_pilot()
                .and_then(|pilot| pilot.snapshot_retention_r2.as_deref());
            crate::worker_pull_pilot::snapshot::release_unselected(
                &storage, &plan_id, binding, retention,
            )
            .await;
        }
        match result {
            ReservationResult::Reserved => {}
            ReservationResult::AlreadyExists(existing) => {
                // The concurrent winner's immutable plan owns this identity.
                let run_state = reconcile_reserved_plan(&state, &ctx, &storage, &existing).await?;
                return Ok((
                    StatusCode::OK,
                    Json(TriggerRunResponse::replayed(existing, run_state)),
                ));
            }
            ReservationResult::FingerprintMismatch {
                existing,
                requested_fingerprint,
            } => {
                return Err(run_key_conflict_error(
                    &existing,
                    requested_fingerprint.as_deref(),
                ));
            }
        }
    }
    publish_accepted_plan(&state, &ctx, &storage, &accepted, &sha256).await?;

    Ok((
        StatusCode::CREATED,
        Json(TriggerRunResponse {
            run_id,
            plan_id,
            state: RunStateResponse::Pending,
            state_unavailable: false,
            created: true,
            created_at: now,
        }),
    ))
}

#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/runs/{run_id}/rerun",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("run_id" = String, Path, description = "Run ID")
    ),
    request_body = RerunRunRequest,
    responses(
        (status = 201, description = "Rerun created", body = RerunRunResponse),
        (status = 200, description = "Existing rerun returned (run_key match)", body = RerunRunResponse),
        (status = 400, description = "Invalid request", body = ApiErrorBody),
        (status = 409, description = "Conflict", body = ApiErrorBody),
        (status = 404, description = "Run not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(
        ("bearerAuth" = [])
    )
)]
#[allow(clippy::too_many_lines)]
pub(crate) async fn rerun_run(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, parent_run_id)): Path<(String, String)>,
    Json(request): Json<RerunRunRequest>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    if state.worker_pull_pilot().is_some() {
        // Pilot reruns still require the legacy writer, but report pointer loss first.
        let storage = ctx.scoped_storage(state.storage_backend()?)?;
        if let Err(error) = MicroCompactor::new(storage)
            .load_current_manifest_only()
            .await
            && let Some(message) = error.missing_manifest_pointer_message()
        {
            return Err(ApiError::conflict(message));
        }
    }
    require_legacy_flow_writes(&state.config)?;

    validate_labels_limits(&request.labels)?;
    validate_selection_limits(&request.selection)?;
    if let Some(run_key) = request.run_key.as_deref()
        && run_key.len() > MAX_RUN_KEY_LEN
    {
        return Err(ApiError::bad_request(format!(
            "runKey exceeds max length ({MAX_RUN_KEY_LEN})"
        )));
    }

    reject_reserved_lineage_labels(&request.labels)?;

    let fold_state = load_orchestration_state(&ctx, &state).await?;
    let parent_run = fold_state
        .runs
        .get(&parent_run_id)
        .ok_or_else(|| ApiError::not_found(format!("run not found: {parent_run_id}")))?;

    let rerun_kind = match request.mode {
        RerunMode::FromFailure => RerunKindResponse::FromFailure,
        RerunMode::Subset => RerunKindResponse::Subset,
    };

    if rerun_kind == RerunKindResponse::FromFailure && parent_run.state != FoldRunState::Failed {
        return Err(ApiError::conflict(
            "rerun-from-failure requires a FAILED parent run".to_string(),
        ));
    }

    let (tasks_by_key, upstream_by_task, downstream_by_task) =
        build_plan_graph_for_run(&fold_state, &parent_run_id);

    if tasks_by_key.is_empty() {
        return Err(ApiError::conflict(
            "parent run has no plan; cannot rerun".to_string(),
        ));
    }

    let (roots, selected, include_upstream, include_downstream) = match rerun_kind {
        RerunKindResponse::FromFailure => {
            let mut selected = BTreeSet::new();
            for (task_key, task_row) in &tasks_by_key {
                if task_row.state != FoldTaskState::Succeeded {
                    selected.insert(task_key.clone());
                }
            }

            let roots: Vec<String> = selected.iter().cloned().collect();
            (roots, selected, false, false)
        }
        RerunKindResponse::Subset => {
            if request.selection.is_empty() {
                return Err(ApiError::bad_request("selection cannot be empty"));
            }

            let mut roots = BTreeSet::new();
            let mut unknown = BTreeSet::new();
            for value in &request.selection {
                let canonical = arco_flow::orchestration::canonicalize_asset_key(value)
                    .map_err(ApiError::bad_request)?;

                if tasks_by_key.contains_key(&canonical) {
                    roots.insert(canonical);
                } else {
                    unknown.insert(canonical);
                }
            }

            if !unknown.is_empty() {
                return Err(ApiError::bad_request(format!(
                    "unknown task keys: {}",
                    unknown.into_iter().collect::<Vec<_>>().join(", ")
                )));
            }

            let roots_vec: Vec<String> = roots.iter().cloned().collect();
            let selected = close_task_selection(
                &roots_vec,
                request.include_upstream,
                request.include_downstream,
                &upstream_by_task,
                &downstream_by_task,
            );

            (
                roots_vec,
                selected,
                request.include_upstream,
                request.include_downstream,
            )
        }
    };

    if selected.is_empty() {
        return Err(ApiError::bad_request("rerun selection is empty"));
    }

    let mut partition_keys = BTreeSet::new();
    for task_key in &selected {
        let Some(row) = tasks_by_key.get(task_key) else {
            continue;
        };
        if let Some(partition_key) = row.partition_key.as_ref() {
            partition_keys.insert(partition_key.clone());
        }
    }

    let root_assets = roots.clone();
    let mut tasks = task_defs_for_rerun(&tasks_by_key, &selected, &upstream_by_task);

    let mut labels = request.labels.clone();
    labels.insert(LABEL_PARENT_RUN_ID.to_string(), parent_run_id.clone());
    labels.insert(
        LABEL_RERUN_KIND.to_string(),
        match rerun_kind {
            RerunKindResponse::FromFailure => "FROM_FAILURE".to_string(),
            RerunKindResponse::Subset => "SUBSET".to_string(),
        },
    );

    let run_key = match request.run_key.clone() {
        Some(value) => value,
        None => compute_rerun_run_key(&parent_run_id, rerun_kind, &selected, &partition_keys)?,
    };

    let request_fingerprint = Some(compute_rerun_request_fingerprint(
        &parent_run_id,
        rerun_kind,
        &root_assets,
        include_upstream,
        include_downstream,
        &selected,
        &partition_keys,
        &labels,
    )?);

    let now = Utc::now();
    let run_id = Ulid::new().to_string();
    let plan_id = Ulid::new().to_string();

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;

    let fingerprint_policy =
        FingerprintPolicy::from_cutoff(state.config.run_key_fingerprint_cutoff);

    // A retried rerun recovers its frozen plan before anything about a new
    // plan is validated: a rerun accepted before this release may carry a
    // key that a new plan would reject.
    if let Some(existing) = get_reservation(&storage, &run_key)
        .await
        .map_err(|e| ApiError::internal(format!("failed to read run_key reservation: {e}")))?
    {
        if !fingerprint_policy.matches_existing(&existing, request_fingerprint.as_deref()) {
            return Err(run_key_conflict_error(
                &existing,
                request_fingerprint.as_deref(),
            ));
        }
        let run_state = reconcile_reserved_plan(&state, &ctx, &storage, &existing).await?;
        return Ok((
            StatusCode::OK,
            Json(RerunRunResponse {
                run_id: existing.run_id,
                plan_id: existing.plan_id,
                state: run_state.unwrap_or(RunStateResponse::Pending),
                created: false,
                created_at: existing.created_at,
                parent_run_id,
                rerun_kind,
                rerun_reason: rerun_reason_for_kind(rerun_kind).to_string(),
            }),
        ));
    }

    let run_event_id = Ulid::new().to_string();
    let plan_event_id = Ulid::new().to_string();

    let parent_plan = if let Some(sha256) = parent_run
        .labels
        .get(arco_flow::orchestration::accepted_plan::ACCEPTED_PLAN_SHA256_LABEL)
    {
        Some(
            arco_flow::orchestration::accepted_plan::load_accepted_run_plan(
                &storage,
                &parent_run.run_id,
                &parent_run.plan_id,
                sha256,
            )
            .await
            .map_err(|e| ApiError::conflict(e.to_string()))?,
        )
    } else {
        None
    };
    // The rerun keeps the parent's frozen graph, but a new plan carries only
    // keys its assets' frozen declarations accept. Unpartitioned assets run
    // without a key, which drops the key that plans accepted before upstream
    // scoping stamped on them.
    let declarations =
        arco_flow::orchestration::interim_manifest_planning::rerun_partition_declarations(
            &storage,
            parent_plan.as_ref(),
            &tasks,
        )
        .await
        .map_err(|error| match error {
            FlowError::Configuration { .. } | FlowError::Serialization { .. } => {
                ApiError::conflict(format!(
                    "parent partition declarations unavailable: {error}"
                ))
            }
            other => ApiError::internal(format!(
                "failed to read parent partition declarations: {other}"
            )),
        })?;
    arco_flow::orchestration::interim_manifest_planning::scope_inherited_partition_keys(
        &mut tasks,
        &declarations,
        now,
    )
    .map_err(|error| ApiError::bad_request(error.message))?;
    let task_payloads = tasks
        .iter()
        .map(|task| {
            let payload = if let Some(parent) = &parent_plan {
                parent
                    .task_payloads
                    .get(&task.key)
                    .cloned()
                    .ok_or_else(|| ApiError::conflict("parent accepted payload missing"))?
            } else {
                serde_json::json!({})
            };
            Ok((task.key.clone(), payload))
        })
        .collect::<Result<BTreeMap<_, _>, ApiError>>()?;
    let mut accepted = arco_flow::orchestration::accepted_plan::AcceptedRunPlan {
        version: 1,
        manifest: parent_plan.and_then(|p| p.manifest),
        native_delta: None,
        task_payloads,
        events: build_run_events(
            &ctx.tenant,
            &workspace_id,
            user_id_for_events(&ctx),
            &run_id,
            &plan_id,
            Some(run_key.clone()),
            labels,
            parent_run.code_version.clone(),
            root_assets,
            tasks,
            Some(&RunEventOverrides {
                run_event_id: run_event_id.clone(),
                plan_event_id: plan_event_id.clone(),
                created_at: now,
            }),
        ),
    };
    let compactor = MicroCompactor::new(storage.clone());
    let sha256 = arco_flow::orchestration::interim_manifest_planning::persist_plan(
        &storage,
        &run_id,
        &plan_id,
        &mut accepted,
        dependency_release(&state.config, &compactor),
    )
    .await
    .map_err(|e| ApiError::internal(e.to_string()))?;
    let reservation = RunKeyReservation {
        run_key: run_key.clone(),
        run_id: run_id.clone(),
        plan_id: plan_id.clone(),
        event_id: run_event_id.clone(),
        plan_event_id: Some(plan_event_id.clone()),
        request_fingerprint: request_fingerprint.clone(),
        accepted_plan_sha256: Some(sha256.clone()),
        created_at: now,
    };

    match reserve_run_key(&storage, &reservation, fingerprint_policy)
        .await
        .map_err(|e| ApiError::internal(format!("failed to reserve run_key: {e}")))?
    {
        ReservationResult::Reserved => {}
        ReservationResult::AlreadyExists(existing) => {
            let run_state = reconcile_reserved_plan(&state, &ctx, &storage, &existing).await?;
            return Ok((
                StatusCode::OK,
                Json(RerunRunResponse {
                    run_id: existing.run_id,
                    plan_id: existing.plan_id,
                    state: run_state.unwrap_or(RunStateResponse::Pending),
                    created: false,
                    created_at: existing.created_at,
                    parent_run_id,
                    rerun_kind,
                    rerun_reason: rerun_reason_for_kind(rerun_kind).to_string(),
                }),
            ));
        }
        ReservationResult::FingerprintMismatch {
            existing,
            requested_fingerprint,
        } => {
            return Err(run_key_conflict_error(
                &existing,
                requested_fingerprint.as_deref(),
            ));
        }
    }

    append_events_and_compact(
        &state.config,
        storage,
        arco_flow::orchestration::interim_manifest_planning::publication_events(&accepted, &sha256),
        Some(ctx.request_id.as_str()),
    )
    .await?;

    Ok((
        StatusCode::CREATED,
        Json(RerunRunResponse {
            run_id,
            plan_id,
            state: RunStateResponse::Pending,
            created: true,
            created_at: now,
            parent_run_id,
            rerun_kind,
            rerun_reason: rerun_reason_for_kind(rerun_kind).to_string(),
        }),
    ))
}

/// Manually evaluate a sensor with an arbitrary payload.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/sensors/{sensor_id}/evaluate",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("sensor_id" = String, Path, description = "Sensor ID")
    ),
    request_body = ManualSensorEvaluateRequest,
    responses(
        (status = 200, description = "Sensor evaluated", body = ManualSensorEvaluateResponse),
        (status = 400, description = "Invalid request", body = ApiErrorBody),
        (status = 404, description = "Workspace not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn manual_evaluate_sensor(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, sensor_id)): Path<(String, String)>,
    Json(request): Json<ManualSensorEvaluateRequest>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    require_legacy_flow_writes(&state.config)?;

    let warning = match load_orchestration_state_for_legacy_effects(&ctx, &state).await {
        Ok(fold_state) => {
            fold_state
                .sensor_state
                .get(&sensor_id)
                .and_then(|row| match row.status {
                    SensorStatus::Active => None,
                    SensorStatus::Paused => {
                        Some("Sensor is paused but manual evaluate bypasses status".to_string())
                    }
                    SensorStatus::Error => {
                        Some("Sensor is in error but manual evaluate bypasses status".to_string())
                    }
                })
        }
        Err(err) if err.status() == StatusCode::CONFLICT => return Err(err),
        Err(err) => {
            tracing::warn!(
                sensor_id = %sensor_id,
                error = ?err,
                "failed to load sensor state for manual evaluate warning"
            );
            None
        }
    };

    let message_id = request
        .message_id
        .clone()
        .or_else(|| ctx.idempotency_key.clone())
        .unwrap_or_else(|| format!("manual_{}", Ulid::new()));

    let data = serde_json::to_vec(&request.payload)
        .map_err(|e| ApiError::bad_request(format!("failed to serialize sensor payload: {e}")))?;

    let message = PubSubMessage {
        message_id: message_id.clone(),
        data,
        attributes: request.attributes.clone(),
        publish_time: Utc::now(),
    };

    let handler = PushSensorHandler::with_evaluator(state.sensor_evaluator());
    let events = handler.handle_message(
        &sensor_id,
        &ctx.tenant,
        &workspace_id,
        SensorStatus::Active,
        &message,
    );

    let eval_summary = events.iter().find_map(|event| {
        if let OrchestrationEventData::SensorEvaluated {
            eval_id,
            status,
            run_requests,
            ..
        } = &event.data
        {
            Some((eval_id.clone(), status.clone(), run_requests.clone()))
        } else {
            None
        }
    });

    let Some((eval_id, status, run_requests)) = eval_summary else {
        return Err(ApiError::internal(
            "sensor evaluation did not emit SensorEvaluated",
        ));
    };

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    let events_written = events.len();
    append_events_and_compact(
        &state.config,
        storage,
        events,
        Some(ctx.request_id.as_str()),
    )
    .await?;

    Ok((
        StatusCode::OK,
        Json(ManualSensorEvaluateResponse {
            eval_id,
            message_id,
            status: map_sensor_eval_status(&status),
            run_requests: map_run_requests(&run_requests),
            events_written: u32::try_from(events_written).unwrap_or(u32::MAX),
            warning,
        }),
    ))
}

/// Backfill missing `run_key` fingerprints.
///
/// Allows updating legacy reservations that were created before fingerprints
/// were introduced, enabling strict payload validation moving forward.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/runs/run-key/backfill",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID")
    ),
    request_body = RunKeyBackfillRequest,
    responses(
        (status = 200, description = "Backfill result", body = RunKeyBackfillResponse),
        (status = 400, description = "Invalid request", body = ApiErrorBody),
        (status = 404, description = "run_key not found", body = ApiErrorBody),
        (status = 409, description = "run_key fingerprint conflict", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(
        ("bearerAuth" = [])
    )
)]
#[allow(clippy::too_many_lines)]
pub(crate) async fn backfill_run_key(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
    Json(request): Json<RunKeyBackfillRequest>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    require_legacy_flow_writes(&state.config)?;

    let fingerprint_request = TriggerRunRequest {
        selection: request.selection.clone(),
        include_upstream: request.include_upstream,
        include_downstream: request.include_downstream,
        partitions: request.partitions.clone(),
        partition_key: request.partition_key.clone(),
        run_key: Some(request.run_key.clone()),
        labels: request.labels.clone(),
    };

    validate_trigger_run_request_limits(&fingerprint_request)?;

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;

    let has_partition_request =
        fingerprint_request.partition_key.is_some() || !fingerprint_request.partitions.is_empty();
    let partitioning_spec = if has_partition_request {
        load_run_plan_context(&storage, &fingerprint_request)
            .await?
            .partitioning_spec
    } else {
        PartitioningSpec::default()
    };
    let resolved_partition_key = resolve_partition_key(
        &fingerprint_request,
        &partitioning_spec,
        state.config.partition_time_string_cutoff,
    )?;
    let request_fingerprint =
        build_request_fingerprint(&fingerprint_request, &resolved_partition_key)?;

    let existing = get_reservation(&storage, &request.run_key)
        .await
        .map_err(|e| ApiError::internal(format!("failed to read run_key reservation: {e}")))?;
    let Some(existing) = existing else {
        return Err(ApiError::not_found(format!(
            "run_key reservation not found: {}",
            request.run_key
        )));
    };

    if let Some(existing_fingerprint) = existing.request_fingerprint.as_deref() {
        if existing_fingerprint == request_fingerprint {
            return Ok(Json(RunKeyBackfillResponse {
                run_key: existing.run_key,
                run_id: existing.run_id,
                request_fingerprint,
                updated: false,
                created_at: existing.created_at,
            }));
        }

        return Err(ApiError::conflict(format!(
            "run_key '{}' already reserved with different fingerprint",
            existing.run_key
        )));
    }

    if let Some(cutoff) = state.config.run_key_fingerprint_cutoff
        && existing.created_at >= cutoff
    {
        return Err(ApiError::conflict(format!(
            "run_key '{}' missing fingerprint after cutoff",
            existing.run_key
        )));
    }

    let path = reservation_path(&request.run_key);
    let meta = storage
        .head_raw(&path)
        .await
        .map_err(|e| ApiError::internal(format!("failed to read run_key metadata: {e}")))?;
    let Some(meta) = meta else {
        return Err(ApiError::not_found(format!(
            "run_key reservation not found: {}",
            request.run_key
        )));
    };

    let mut updated = existing.clone();
    updated.request_fingerprint = Some(request_fingerprint.clone());
    let json = serde_json::to_string(&updated)
        .map_err(|e| ApiError::internal(format!("failed to serialize run_key reservation: {e}")))?;

    let result = storage
        .put_raw(
            &path,
            Bytes::from(json),
            WritePrecondition::MatchesVersion(meta.version),
        )
        .await
        .map_err(|e| ApiError::internal(format!("failed to update run_key reservation: {e}")))?;

    match result {
        WriteResult::Success { .. } => Ok(Json(RunKeyBackfillResponse {
            run_key: updated.run_key,
            run_id: updated.run_id,
            request_fingerprint,
            updated: true,
            created_at: updated.created_at,
        })),
        WriteResult::PreconditionFailed { .. } => Err(ApiError::conflict(
            "run_key reservation updated concurrently; retry".to_string(),
        )),
    }
}

/// Get run by ID.
///
/// Returns the current state and task details for a run.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/runs/{run_id}",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("run_id" = String, Path, description = "Run ID")
    ),
    responses(
        (status = 200, description = "Run details", body = RunResponse),
        (status = 404, description = "Run not found", body = ApiErrorBody),
        (status = 409, description = "Orchestration manifest pointer is missing", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn get_run(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, run_id)): Path<(String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        workspace_id = %workspace_id,
        run_id = %run_id,
        "Getting run"
    );

    ensure_workspace(&ctx, &workspace_id)?;
    let service = state_service_for_request(&ctx, &state)?;
    let run = service
        .get_run(&run_id)
        .await
        .map_err(api_error_from_state_service_error)?
        .ok_or_else(|| ApiError::not_found(format!("run not found: {run_id}")))?;
    let response = run_response_from_flow(workspace_id, run);

    Ok(Json(response))
}

/// List runs.
///
/// Returns a paginated list of runs for the workspace.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/runs",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("limit" = Option<u32>, Query, description = "Maximum runs to return"),
        ("cursor" = Option<String>, Query, description = "Pagination cursor"),
        ("state" = Option<RunStateResponse>, Query, description = "Filter by state"),
    ),
    responses(
        (status = 200, description = "List of runs", body = ListRunsResponse),
        (status = 400, description = "Invalid request", body = ApiErrorBody),
        (status = 404, description = "Workspace not found", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn list_runs(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
    AxumQuery(query): AxumQuery<ListRunsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        workspace_id = %workspace_id,
        limit = query.limit,
        cursor = ?query.cursor,
        state_filter = ?query.state,
        "Listing runs"
    );

    ensure_workspace(&ctx, &workspace_id)?;
    if query.limit == 0 || query.limit > MAX_LIST_LIMIT {
        return Err(ApiError::bad_request(format!(
            "limit must be between 1 and {MAX_LIST_LIMIT}"
        )));
    }
    let service = state_service_for_request(&ctx, &state)?;
    let page = service
        .list_runs(flow_state::RunListQuery {
            limit: query.limit as usize,
            cursor: query.cursor,
            state: query.state.map(run_state_to_flow_query),
        })
        .await
        .map_err(api_error_from_state_service_error)?;

    Ok(Json(list_runs_response_from_flow(page)))
}

/// Cancel a run.
///
/// Initiates cancellation of a running run.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/runs/{run_id}/cancel",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("run_id" = String, Path, description = "Run ID")
    ),
    request_body = CancelRunRequest,
    responses(
        (status = 200, description = "Run cancelled", body = CancelRunResponse),
        (status = 404, description = "Run not found", body = ApiErrorBody),
        (status = 409, description = "Run already completed, or code run_awaiting_publication: every task has finished and the run awaits owner verification of its output", body = ApiErrorBody),
        (status = 503, description = "Cancellation needs a retry", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn cancel_run(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, run_id)): Path<(String, String)>,
    Json(request): Json<CancelRunRequest>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        workspace_id = %workspace_id,
        run_id = %run_id,
        reason = ?request.reason,
        "Cancelling run"
    );

    ensure_workspace(&ctx, &workspace_id)?;
    let request = FlowCancelRunRequest {
        run_id,
        reason: request.reason,
        requested_by: user_id_for_events(&ctx),
    };
    let outcome = if let Some(pilot) = state.worker_pull_pilot() {
        use arco_flow::orchestration::worker_pull::PullError;

        Box::pin(pilot.host.cancel_run(request))
            .await
            .map_err(|error| match error {
                PullError::RunNotFound => ApiError::not_found("run not found"),
                PullError::Conflict(message) => ApiError::conflict(message),
                error => {
                    if let Some(message) = error.missing_manifest_pointer_message() {
                        return ApiError::conflict(message);
                    }
                    tracing::warn!(%error, "worker-pull cancellation needs a retry");
                    ApiError::from_status_and_message(
                        StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                        "worker-pull cancellation needs a retry",
                    )
                }
            })?
    } else {
        state_service_for_cancel(&ctx, &state)?
            .cancel_run(request)
            .await
            .map_err(api_error_from_state_service_error)?
    };

    Ok(Json(cancel_run_response_from_flow(outcome, Utc::now())))
}

/// Retired. Upload attempt logs to `POST /api/v1/tasks/{task_id}/logs` using a task token before completing the attempt.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/runs/{run_id}/logs",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("run_id" = String, Path, description = "Run ID")
    ),
    responses(
        (status = 401, description = "Invalid or missing bearer token", body = ApiErrorBody),
        (status = 404, description = "Workspace not found", body = ApiErrorBody),
        (status = 410, description = "Workspace log uploads are retired for all attempts", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(
        ("bearerAuth" = [])
    )
)]
#[deprecated]
pub(crate) async fn upload_run_logs(
    ctx: RequestContext,
    Path((workspace_id, _run_id)): Path<(String, String)>,
) -> Result<(), ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    Err(ApiError::gone(
        "Workspace log uploads are retired. Use POST /api/v1/tasks/{task_id}/logs with the active attempt's task token before completion.",
    ))
}

pub(super) const MAX_LOG_BYTES: usize = 2 * 1024 * 1024;

pub(super) fn prepare_run_log(
    run_id: &str,
    task_key: &str,
    attempt: u32,
    stdout: &str,
    stderr: &str,
) -> (RunLogsResponse, Bytes) {
    let body = format!("=== stdout ===\n{stdout}\n=== stderr ===\n{stderr}\n");
    let size_bytes = u64::try_from(body.len()).unwrap_or(u64::MAX);
    let path = format!("logs/{run_id}/{task_key}/attempt-{attempt}.log");
    (RunLogsResponse { path, size_bytes }, Bytes::from(body))
}

struct ReadRunLogPage {
    body: String,
    next_start_after: Option<String>,
}

fn parse_log_page_limit(limit: u32) -> Result<usize, ApiError> {
    if limit == 0 || limit > MAX_LOG_PAGE_LIMIT {
        return Err(ApiError::bad_request(format!(
            "limit must be between 1 and {MAX_LOG_PAGE_LIMIT}"
        )));
    }
    Ok(limit as usize)
}

fn encode_log_cursor(path: &str) -> Result<String, ApiError> {
    encode_list_cursor(ListCursorKey::single(path))
}

fn decode_log_cursor(cursor: &str) -> Result<String, ApiError> {
    let DecodedListCursor::Key(ListCursorKey(keys)) = decode_list_cursor(cursor)? else {
        return Err(ApiError::bad_request("invalid log cursor"));
    };
    let mut keys = keys.into_iter();
    let Some(path) = keys.next() else {
        return Err(ApiError::bad_request("invalid log cursor"));
    };
    if keys.next().is_some() {
        return Err(ApiError::bad_request("invalid log cursor"));
    }
    Ok(path)
}

async fn read_run_log_page(
    storage: &ScopedStorage,
    prefix: &str,
    start_after: Option<&str>,
    limit: usize,
    max_bytes: usize,
) -> Result<ReadRunLogPage, ApiError> {
    let page = storage
        .list_page_meta(prefix, start_after, limit)
        .await
        .map_err(|e| match e {
            CoreError::InvalidInput(_) if start_after.is_some() => {
                ApiError::bad_request("invalid log cursor")
            }
            _ => ApiError::internal(format!("failed to list logs: {e}")),
        })?;

    let mut body = String::new();
    let mut last_included_path = None;
    let mut stopped_for_byte_budget = false;
    for meta in page.objects {
        let path = meta.path.as_str();
        let object_bytes = usize::try_from(meta.size).map_err(|_| {
            ApiError::internal(format!("stored log '{path}' is too large to read safely"))
        })?;
        let entry_bytes = path
            .len()
            .saturating_add(object_bytes)
            .saturating_add(LOG_ENTRY_FRAMING_BYTES);
        if entry_bytes > max_bytes {
            if body.is_empty() {
                return Err(ApiError::internal(format!(
                    "stored log '{path}' exceeds the {max_bytes}-byte response budget"
                )));
            }
            stopped_for_byte_budget = true;
            break;
        }
        if body.len().saturating_add(entry_bytes) > max_bytes {
            stopped_for_byte_budget = true;
            break;
        }

        let bytes = storage
            .get_range(path, 0..meta.size)
            .await
            .map_err(|e| ApiError::internal(format!("failed to read log: {e}")))?;
        let chunk = std::str::from_utf8(&bytes)
            .map_err(|_| ApiError::internal(format!("stored log '{path}' is not valid UTF-8")))?;
        body.push_str("--- ");
        body.push_str(path);
        body.push_str(" ---\n");
        body.push_str(chunk);
        if !chunk.ends_with('\n') {
            body.push('\n');
        }
        last_included_path = Some(path.to_string());
    }

    let next_start_after = if stopped_for_byte_budget {
        last_included_path
    } else {
        page.next_start_after
    };
    Ok(ReadRunLogPage {
        body,
        next_start_after,
    })
}

/// Get logs for a run.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/runs/{run_id}/logs",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("run_id" = String, Path, description = "Run ID"),
        ("taskKey" = Option<String>, Query, description = "Filter by task key"),
        ("limit" = Option<u32>, Query, minimum = 1, maximum = 200, description = "Maximum log objects to aggregate (default 50, maximum 200)"),
        ("cursor" = Option<String>, Query, description = "Opaque cursor from x-arco-next-cursor")
    ),
    responses(
        (status = 200, description = "Aggregated log page", body = String, content_type = "text/plain",
            headers(("x-arco-next-cursor" = String, description = "Opaque cursor for the next log page"))
        ),
        (status = 404, description = "Logs not found", body = ApiErrorBody),
        (status = 400, description = "Invalid request", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn get_run_logs(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, run_id)): Path<(String, String)>,
    AxumQuery(query): AxumQuery<RunLogsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;

    let limit = parse_log_page_limit(query.limit)?;
    let start_after = query.cursor.as_deref().map(decode_log_cursor).transpose()?;

    if let Some(ref task_key) = query.task_key
        && !is_valid_task_key(task_key)
    {
        return Err(ApiError::bad_request("invalid task_key"));
    }

    let prefix = query.task_key.map_or_else(
        || format!("logs/{run_id}/"),
        |task_key| format!("logs/{run_id}/{task_key}/"),
    );

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    let page = read_run_log_page(
        &storage,
        &prefix,
        start_after.as_deref(),
        limit,
        MAX_AGGREGATED_LOG_BYTES,
    )
    .await?;

    if page.body.is_empty() && query.cursor.is_none() {
        return Err(ApiError::not_found("logs not found"));
    }

    let mut headers = HeaderMap::new();
    if let Some(next_start_after) = page.next_start_after {
        let cursor = encode_log_cursor(&next_start_after)?;
        let value = HeaderValue::from_str(&cursor)
            .map_err(|e| ApiError::internal(format!("failed to encode log cursor header: {e}")))?;
        headers.insert(
            header::HeaderName::from_static(NEXT_LOG_CURSOR_HEADER),
            value,
        );
    }

    Ok((StatusCode::OK, headers, page.body))
}

// ============================================================================
// Schedule Routes
// ============================================================================

/// List schedules.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/schedules",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("limit" = Option<u32>, Query, description = "Maximum schedules to return"),
        ("cursor" = Option<String>, Query, description = "Pagination cursor"),
    ),
    responses(
        (status = 200, description = "List of schedules", body = ListSchedulesResponse),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn list_schedules(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
    AxumQuery(query): AxumQuery<ListQuery>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let (limit, cursor) = parse_pagination(
        query.limit.unwrap_or(DEFAULT_LIMIT),
        query.cursor.as_deref(),
    )?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    let mut schedules: Vec<ScheduleResponse> = fold_state
        .schedule_definitions
        .values()
        .map(|def| {
            let state = fold_state.schedule_state.get(def.schedule_id.as_str());
            map_schedule(def, state)
        })
        .collect();
    schedules.sort_by(|a, b| a.schedule_id.cmp(&b.schedule_id));

    let (page, next_cursor) = paginate(
        &schedules,
        limit,
        &cursor,
        |schedule| ListCursorKey::single(schedule.schedule_id.clone()),
        &[CursorSort::Asc],
    )?;

    Ok(Json(ListSchedulesResponse {
        schedules: page,
        next_cursor,
    }))
}

/// Get schedule by ID.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/schedules/{schedule_id}",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("schedule_id" = String, Path, description = "Schedule ID")
    ),
    responses(
        (status = 200, description = "Schedule details", body = ScheduleResponse),
        (status = 404, description = "Schedule not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn get_schedule(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, schedule_id)): Path<(String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    let definition = fold_state
        .schedule_definitions
        .get(schedule_id.as_str())
        .ok_or_else(|| ApiError::not_found(format!("schedule not found: {schedule_id}")))?;

    let schedule_state = fold_state.schedule_state.get(schedule_id.as_str());

    Ok(Json(map_schedule(definition, schedule_state)))
}

/// Upsert a schedule definition.
#[utoipa::path(
    put,
    path = "/api/v1/workspaces/{workspace_id}/schedules/{schedule_id}",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("schedule_id" = String, Path, description = "Schedule ID"),
        ("Idempotency-Key" = Option<String>, Header, description = "Optional event idempotency discriminator for schedule mutation retries")
    ),
    request_body = UpsertScheduleRequest,
    responses(
        (status = 201, description = "Schedule created", body = ScheduleResponse),
        (status = 200, description = "Schedule updated or existing equivalent schedule returned", body = ScheduleResponse),
        (status = 400, description = "Invalid request", body = ApiErrorBody),
        (status = 409, description = "Idempotency key conflict", body = ApiErrorBody),
        (status = 404, description = "Workspace not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn upsert_schedule(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, schedule_id)): Path<(String, String)>,
    Json(request): Json<UpsertScheduleRequest>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    require_legacy_flow_writes(&state.config)?;
    validate_schedule_upsert(&schedule_id, &request)?;

    let fold_state = load_orchestration_state_for_legacy_effects(&ctx, &state).await?;
    let existing = fold_state.schedule_definitions.get(schedule_id.as_str());
    let schedule_state = fold_state.schedule_state.get(schedule_id.as_str());
    let requested_schedule = request.clone();

    if let Some(existing) = existing
        && schedule_definition_matches_request(existing, &request)
    {
        return Ok((StatusCode::OK, Json(map_schedule(existing, schedule_state))));
    }

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    let code_version = load_latest_manifest(&storage)
        .await?
        .map(|manifest| manifest.code_version_id);

    let existed = existing.is_some();

    let mut event = OrchestrationEvent::new(
        &ctx.tenant,
        &workspace_id,
        OrchestrationEventData::ScheduleDefinitionUpserted {
            schedule_id: schedule_id.clone(),
            cron_expression: request.cron_expression,
            timezone: request.timezone,
            catchup_window_minutes: request.catchup_window_minutes,
            asset_selection: request.asset_selection,
            code_version,
            max_catchup_ticks: request.max_catchup_ticks,
            enabled: request.enabled,
        },
    );

    if let Some(existing) = existing {
        while event.event_id <= existing.row_version {
            event.event_id = Ulid::new().to_string();
        }
    }

    let request_key = ctx
        .idempotency_key
        .clone()
        .unwrap_or_else(|| event.event_id.clone());
    event.idempotency_key = format!("sched_def_api:{schedule_id}:{request_key}");
    if ctx.idempotency_key.is_some() {
        ensure_schedule_idempotency_key_unused(&fold_state, &event.idempotency_key)?;
    }

    append_event_and_compact(&state.config, storage, event, Some(ctx.request_id.as_str())).await?;

    let fold_state = load_orchestration_state(&ctx, &state).await?;
    let definition = fold_state
        .schedule_definitions
        .get(schedule_id.as_str())
        .ok_or_else(|| ApiError::internal("schedule definition missing after upsert"))?;
    if ctx.idempotency_key.is_some()
        && !schedule_definition_matches_request(definition, &requested_schedule)
    {
        return Err(schedule_idempotency_conflict());
    }

    let schedule_state = fold_state.schedule_state.get(schedule_id.as_str());

    let status_code = if existed {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };

    Ok((status_code, Json(map_schedule(definition, schedule_state))))
}

/// Enable a schedule.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/schedules/{schedule_id}/enable",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("schedule_id" = String, Path, description = "Schedule ID"),
        ("Idempotency-Key" = Option<String>, Header, description = "Optional event idempotency discriminator for schedule mutation retries")
    ),
    request_body = serde_json::Value,
    responses(
        (status = 200, description = "Schedule enabled or already enabled", body = ScheduleResponse),
        (status = 409, description = "Idempotency key conflict", body = ApiErrorBody),
        (status = 404, description = "Schedule not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn enable_schedule(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, schedule_id)): Path<(String, String)>,
    Json(_body): Json<serde_json::Value>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    require_legacy_flow_writes(&state.config)?;

    let fold_state = load_orchestration_state_for_legacy_effects(&ctx, &state).await?;
    let existing = fold_state
        .schedule_definitions
        .get(schedule_id.as_str())
        .ok_or_else(|| ApiError::not_found(format!("schedule not found: {schedule_id}")))?;
    let schedule_state = fold_state.schedule_state.get(schedule_id.as_str());

    if existing.enabled {
        return Ok((StatusCode::OK, Json(map_schedule(existing, schedule_state))));
    }

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;

    let mut event = OrchestrationEvent::new(
        &ctx.tenant,
        &workspace_id,
        OrchestrationEventData::ScheduleDefinitionUpserted {
            schedule_id: schedule_id.clone(),
            cron_expression: existing.cron_expression.clone(),
            timezone: existing.timezone.clone(),
            catchup_window_minutes: existing.catchup_window_minutes,
            asset_selection: existing.asset_selection.clone(),
            code_version: existing.code_version.clone(),
            max_catchup_ticks: existing.max_catchup_ticks,
            enabled: true,
        },
    );

    while event.event_id <= existing.row_version {
        event.event_id = Ulid::new().to_string();
    }

    let request_key = ctx
        .idempotency_key
        .clone()
        .unwrap_or_else(|| event.event_id.clone());
    event.idempotency_key = format!("sched_enable:{schedule_id}:{request_key}");
    if ctx.idempotency_key.is_some() {
        ensure_schedule_idempotency_key_unused(&fold_state, &event.idempotency_key)?;
    }

    append_event_and_compact(&state.config, storage, event, Some(ctx.request_id.as_str())).await?;

    let fold_state = load_orchestration_state(&ctx, &state).await?;
    let definition = fold_state
        .schedule_definitions
        .get(schedule_id.as_str())
        .ok_or_else(|| ApiError::internal("schedule definition missing after enable"))?;
    if ctx.idempotency_key.is_some() && !definition.enabled {
        return Err(schedule_idempotency_conflict());
    }

    let schedule_state = fold_state.schedule_state.get(schedule_id.as_str());

    Ok((
        StatusCode::OK,
        Json(map_schedule(definition, schedule_state)),
    ))
}

/// Disable a schedule.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/schedules/{schedule_id}/disable",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("schedule_id" = String, Path, description = "Schedule ID"),
        ("Idempotency-Key" = Option<String>, Header, description = "Optional event idempotency discriminator for schedule mutation retries")
    ),
    request_body = serde_json::Value,
    responses(
        (status = 200, description = "Schedule disabled or already disabled", body = ScheduleResponse),
        (status = 409, description = "Idempotency key conflict", body = ApiErrorBody),
        (status = 404, description = "Schedule not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn disable_schedule(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, schedule_id)): Path<(String, String)>,
    Json(_body): Json<serde_json::Value>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    require_legacy_flow_writes(&state.config)?;

    let fold_state = load_orchestration_state_for_legacy_effects(&ctx, &state).await?;
    let existing = fold_state
        .schedule_definitions
        .get(schedule_id.as_str())
        .ok_or_else(|| ApiError::not_found(format!("schedule not found: {schedule_id}")))?;
    let schedule_state = fold_state.schedule_state.get(schedule_id.as_str());

    if !existing.enabled {
        return Ok((StatusCode::OK, Json(map_schedule(existing, schedule_state))));
    }

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;

    let mut event = OrchestrationEvent::new(
        &ctx.tenant,
        &workspace_id,
        OrchestrationEventData::ScheduleDefinitionUpserted {
            schedule_id: schedule_id.clone(),
            cron_expression: existing.cron_expression.clone(),
            timezone: existing.timezone.clone(),
            catchup_window_minutes: existing.catchup_window_minutes,
            asset_selection: existing.asset_selection.clone(),
            code_version: existing.code_version.clone(),
            max_catchup_ticks: existing.max_catchup_ticks,
            enabled: false,
        },
    );

    while event.event_id <= existing.row_version {
        event.event_id = Ulid::new().to_string();
    }

    let request_key = ctx
        .idempotency_key
        .clone()
        .unwrap_or_else(|| event.event_id.clone());
    event.idempotency_key = format!("sched_disable:{schedule_id}:{request_key}");
    if ctx.idempotency_key.is_some() {
        ensure_schedule_idempotency_key_unused(&fold_state, &event.idempotency_key)?;
    }

    append_event_and_compact(&state.config, storage, event, Some(ctx.request_id.as_str())).await?;

    let fold_state = load_orchestration_state(&ctx, &state).await?;
    let definition = fold_state
        .schedule_definitions
        .get(schedule_id.as_str())
        .ok_or_else(|| ApiError::internal("schedule definition missing after disable"))?;
    if ctx.idempotency_key.is_some() && definition.enabled {
        return Err(schedule_idempotency_conflict());
    }

    let schedule_state = fold_state.schedule_state.get(schedule_id.as_str());

    Ok((
        StatusCode::OK,
        Json(map_schedule(definition, schedule_state)),
    ))
}

pub(crate) async fn get_schedule_tick(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, schedule_id, tick_id)): Path<(String, String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    if !fold_state
        .schedule_definitions
        .contains_key(schedule_id.as_str())
    {
        return Err(ApiError::not_found(format!(
            "schedule not found: {schedule_id}"
        )));
    }

    let tick = fold_state
        .schedule_ticks
        .get(tick_id.as_str())
        .ok_or_else(|| ApiError::not_found(format!("tick not found: {tick_id}")))?;

    if tick.schedule_id != schedule_id {
        return Err(ApiError::not_found(format!("tick not found: {tick_id}")));
    }

    Ok(Json(map_schedule_tick(tick)))
}

/// List schedule ticks.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/schedules/{schedule_id}/ticks",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("schedule_id" = String, Path, description = "Schedule ID"),
        ("limit" = Option<u32>, Query, description = "Maximum ticks to return"),
        ("cursor" = Option<String>, Query, description = "Pagination cursor"),
        ("status" = Option<TickStatusResponse>, Query, description = "Filter by status"),
    ),
    responses(
        (status = 200, description = "List of ticks", body = ListScheduleTicksResponse),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn list_schedule_ticks(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, schedule_id)): Path<(String, String)>,
    AxumQuery(query): AxumQuery<ListTicksQuery>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let (limit, cursor) = parse_pagination(
        query.limit.unwrap_or(DEFAULT_LIMIT),
        query.cursor.as_deref(),
    )?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    let mut ticks: Vec<ScheduleTickResponse> = fold_state
        .schedule_ticks
        .values()
        .filter(|t| t.schedule_id == schedule_id)
        .map(map_schedule_tick)
        .collect();
    filter_ticks_by_status(&mut ticks, query.status);
    ticks.sort_by(|a, b| {
        b.scheduled_for
            .cmp(&a.scheduled_for)
            .then_with(|| b.tick_id.cmp(&a.tick_id))
    });

    let (page, next_cursor) = paginate(
        &ticks,
        limit,
        &cursor,
        |tick| cursor_key([time_cursor_key(tick.scheduled_for), tick.tick_id.clone()]),
        &[CursorSort::Desc, CursorSort::Desc],
    )?;

    Ok(Json(ListScheduleTicksResponse {
        ticks: page,
        next_cursor,
    }))
}

// ============================================================================
// Sensor Routes
// ============================================================================

/// List sensors.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/sensors",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("limit" = Option<u32>, Query, description = "Maximum sensors to return"),
        ("cursor" = Option<String>, Query, description = "Pagination cursor"),
    ),
    responses(
        (status = 200, description = "List of sensors", body = ListSensorsResponse),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn list_sensors(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
    AxumQuery(query): AxumQuery<ListQuery>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let (limit, cursor) = parse_pagination(
        query.limit.unwrap_or(DEFAULT_LIMIT),
        query.cursor.as_deref(),
    )?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    let mut sensors: Vec<SensorResponse> = fold_state
        .sensor_state
        .values()
        .map(map_sensor_state)
        .collect();
    sensors.sort_by(|a, b| a.sensor_id.cmp(&b.sensor_id));

    let (page, next_cursor) = paginate(
        &sensors,
        limit,
        &cursor,
        |sensor| ListCursorKey::single(sensor.sensor_id.clone()),
        &[CursorSort::Asc],
    )?;

    Ok(Json(ListSensorsResponse {
        sensors: page,
        next_cursor,
    }))
}

/// Get sensor by ID.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/sensors/{sensor_id}",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("sensor_id" = String, Path, description = "Sensor ID")
    ),
    responses(
        (status = 200, description = "Sensor details", body = SensorResponse),
        (status = 404, description = "Sensor not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn get_sensor(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, sensor_id)): Path<(String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    let sensor = fold_state
        .sensor_state
        .get(&sensor_id)
        .ok_or_else(|| ApiError::not_found(format!("sensor not found: {sensor_id}")))?;

    Ok(Json(map_sensor_state(sensor)))
}

/// List sensor evaluations.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/sensors/{sensor_id}/evals",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("sensor_id" = String, Path, description = "Sensor ID"),
        ("limit" = Option<u32>, Query, description = "Maximum evaluations to return"),
        ("cursor" = Option<String>, Query, description = "Pagination cursor"),
        ("since" = Option<DateTime<Utc>>, Query, description = "Filter evaluations after this timestamp (inclusive)"),
        ("until" = Option<DateTime<Utc>>, Query, description = "Filter evaluations before this timestamp (inclusive)"),
        ("status" = Option<SensorEvalStatusFilter>, Query, description = "Filter by status"),
    ),
    responses(
        (status = 200, description = "List of evaluations", body = ListSensorEvalsResponse),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn list_sensor_evals(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, sensor_id)): Path<(String, String)>,
    AxumQuery(query): AxumQuery<ListSensorEvalsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let (limit, cursor) = parse_pagination(
        query.limit.unwrap_or(DEFAULT_LIMIT),
        query.cursor.as_deref(),
    )?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    let mut evals: Vec<SensorEvalResponse> = fold_state
        .sensor_evals
        .values()
        .filter(|e| e.sensor_id == sensor_id)
        .map(map_sensor_eval)
        .collect();
    filter_sensor_evals_by_status(&mut evals, query.status);
    filter_sensor_evals_by_time_range(&mut evals, query.since, query.until);
    evals.sort_by(|a, b| {
        b.evaluated_at
            .cmp(&a.evaluated_at)
            .then_with(|| a.eval_id.cmp(&b.eval_id))
    });

    let (page, next_cursor) = paginate(
        &evals,
        limit,
        &cursor,
        |eval| cursor_key([time_cursor_key(eval.evaluated_at), eval.eval_id.clone()]),
        &[CursorSort::Desc, CursorSort::Asc],
    )?;

    Ok(Json(ListSensorEvalsResponse {
        evals: page,
        next_cursor,
    }))
}

// ============================================================================
// Backfill Routes
// ============================================================================

fn backfill_manifest_load_error(error: FlowError) -> ApiError {
    match error {
        error @ FlowError::MissingManifestPointer { .. } => ApiError::conflict(error.to_string()),
        FlowError::Configuration { message } | FlowError::Serialization { message } => {
            ApiError::bad_request(format!("cannot use deployed manifest: {message}"))
        }
        FlowError::Storage { .. }
        | FlowError::Core(arco_core::Error::Storage { .. } | arco_core::Error::NotFound(_)) => {
            ApiError::from_status_and_message(
                StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                "deployed manifest temporarily unavailable",
            )
        }
        other => {
            tracing::warn!(error = %other, "unexpected deployed manifest load failure");
            ApiError::internal("could not load deployed manifest")
        }
    }
}

/// Create a new backfill.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/backfills",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("Idempotency-Key" = Option<String>, Header, description = "Optional idempotency key used when the request body omits clientRequestId")
    ),
    request_body = CreateBackfillRequest,
    responses(
        (status = 202, description = "Backfill accepted", body = CreateBackfillResponse),
        (status = 200, description = "Existing backfill returned", body = CreateBackfillResponse),
        (status = 400, description = "Invalid request", body = ApiErrorBody),
        (status = 409, description = "Idempotency conflict", body = ApiErrorBody),
        (status = 404, description = "Workspace not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
#[allow(clippy::too_many_lines)]
pub(crate) async fn create_backfill(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
    Json(request): Json<CreateBackfillRequest>,
) -> Result<Response, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    require_legacy_flow_writes(&state.config)?;

    let CreateBackfillRequest {
        asset_selection,
        partition_selector,
        client_request_id,
        chunk_size,
        max_concurrent_runs,
    } = request;

    validate_backfill_asset_selection(&asset_selection)?;

    let idempotency_key = client_request_id
        .or_else(|| ctx.idempotency_key.clone())
        .ok_or_else(|| ApiError::bad_request("clientRequestId or Idempotency-Key is required"))?;

    let mut input = backfill_create_input(
        asset_selection,
        partition_selector,
        chunk_size,
        max_concurrent_runs,
    )?;

    let fingerprint = compute_backfill_fingerprint(
        &input.asset_selection,
        &input.partition_selector,
        input.chunk_size,
        input.max_concurrent_runs,
    )?;
    let compatibility_fingerprints = compute_legacy_backfill_fingerprint(
        &input.asset_selection,
        &input.partition_selector,
        input.chunk_size,
        input.max_concurrent_runs,
    )?
    .into_iter()
    .collect::<Vec<_>>();

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;

    if let Some(existing) = resolve_backfill_idempotency(
        &storage,
        &idempotency_key,
        &fingerprint,
        &compatibility_fingerprints,
    )
    .await?
    {
        return Ok((StatusCode::OK, Json(existing)).into_response());
    }

    let previous_input = load_backfill_idempotency_record_with_version(&storage, &idempotency_key)
        .await?
        .and_then(|record| record.record.input);
    if let Some(previous_input) = previous_input {
        input = previous_input;
    } else {
        plan_fresh_backfill(&state, &storage, &mut input).await?;
    }

    let response = Box::pin(append_backfill_created_event(
        state.as_ref(),
        &ctx,
        &workspace_id,
        input,
        &idempotency_key,
        &storage,
        fingerprint,
    ))
    .await?;

    Ok((StatusCode::ACCEPTED, Json(response)).into_response())
}

/// Rejects an asset selection that backfill creation does not support.
fn validate_backfill_asset_selection(asset_selection: &[String]) -> Result<(), ApiError> {
    if asset_selection.is_empty() {
        return Err(ApiError::bad_request("assetSelection cannot be empty"));
    }

    if asset_selection.len() > 1 {
        return Err(ApiError::bad_request(
            "multi-asset backfills are not supported yet",
        ));
    }
    Ok(())
}

/// Parses a backfill's planning inputs and applies the chunk and concurrency defaults.
fn backfill_create_input(
    asset_selection: Vec<String>,
    partition_selector: PartitionSelectorRequest,
    chunk_size: Option<u32>,
    max_concurrent_runs: Option<u32>,
) -> Result<BackfillCreateInput, ApiError> {
    let (partition_selector, total_partitions) = parse_partition_selector(partition_selector)?;

    let chunk_size = match chunk_size {
        Some(0) | None => DEFAULT_BACKFILL_CHUNK_SIZE,
        Some(value) => value,
    };
    let max_concurrent_runs = match max_concurrent_runs {
        Some(0) | None => DEFAULT_BACKFILL_MAX_CONCURRENT_RUNS,
        Some(value) => value,
    };
    Ok(BackfillCreateInput {
        asset_selection,
        code_version: None,
        partition_selector,
        total_partitions,
        chunk_size,
        max_concurrent_runs,
        partition_manifest: None,
    })
}

/// Partitions of a fresh backfill, resolved against the deployed manifest.
struct FreshBackfillPlan {
    /// Range or filter keys in the order chunks take them. `None` for an
    /// explicit selector, whose normalized keys replace the input's keys.
    range_keys: Option<Vec<String>>,
    /// Deployed manifest the keys were resolved against.
    manifest: arco_flow::orchestration::accepted_plan::AcceptedManifestRef,
    /// Code version of that manifest.
    code_version_id: String,
}

/// Resolves a backfill that has no idempotency record against the deployed manifest.
///
/// Create and preview share this planning. It records the code version on
/// `input`, normalizes explicit keys in place, and, for range and filter
/// selectors, records the manifest reference that create pins. It only reads
/// storage.
async fn plan_fresh_backfill(
    state: &AppState,
    storage: &ScopedStorage,
    input: &mut BackfillCreateInput,
) -> Result<FreshBackfillPlan, ApiError> {
    if storage
        .head_raw(MANIFEST_LATEST_INDEX_PATH)
        .await
        .map_err(|error| backfill_manifest_load_error(error.into()))?
        .is_none()
    {
        return Err(ApiError::bad_request(
            "no manifest deployed for workspace; deploy a manifest before triggering a run",
        ));
    }
    let snapshot =
        arco_flow::orchestration::interim_manifest_planning::load_deployed_manifest(storage)
            .await
            .map_err(backfill_manifest_load_error)?;
    let asset = input
        .asset_selection
        .first()
        .ok_or_else(|| ApiError::bad_request("assetSelection cannot be empty"))?;
    let canonical =
        arco_flow::orchestration::canonicalize_asset_key(asset).map_err(ApiError::bad_request)?;
    if !snapshot.task_payloads.contains_key(&canonical) {
        return Err(ApiError::bad_request(format!(
            "unknown asset key: {canonical}"
        )));
    }
    let range_keys = match &mut input.partition_selector {
        PartitionSelector::Explicit { partition_keys } => {
            validate_explicit_partition_keys(partition_keys)?;
            let roots = [canonical];
            let evaluation_time = Utc::now();
            let normalized = partition_keys
                .iter()
                .map(|key| {
                    snapshot
                        .validate_partition_key(
                            &roots,
                            key,
                            state.config.partition_time_string_cutoff,
                            evaluation_time,
                        )
                        .map_err(|error| ApiError::bad_request(error.to_string()))
                })
                .collect::<Result<Vec<_>, _>>()?;
            validate_explicit_partition_keys(&normalized)?;
            *partition_keys = normalized;
            None
        }
        selector => {
            let (start, end) = match selector {
                PartitionSelector::Range { start, end } => (start.as_str(), end.as_str()),
                PartitionSelector::Filter { filters } => {
                    arco_flow::orchestration::controllers::BackfillController::filter_start_end(
                        filters,
                    )
                    .ok_or_else(|| ApiError::bad_request("unsupported backfill filter selector"))?
                }
                PartitionSelector::Explicit { .. } => {
                    return Err(ApiError::internal("invalid range selector"));
                }
            };
            let keys =
                snapshot
                    .partition_range(asset, start, end)
                    .map_err(|error| match error {
                        arco_flow::error::Error::Configuration { message } => {
                            ApiError::bad_request(message)
                        }
                        other => ApiError::internal(other.to_string()),
                    })?;
            if keys.is_empty() {
                return Err(ApiError::bad_request(
                    "partition range resolves to zero partitions",
                ));
            }
            input.total_partitions = u32::try_from(keys.len())
                .map_err(|_| ApiError::bad_request("too many partitions"))?;
            input.partition_manifest = Some(snapshot.manifest.clone());
            Some(keys)
        }
    };
    input.code_version = Some(snapshot.code_version_id.clone());
    Ok(FreshBackfillPlan {
        range_keys,
        manifest: snapshot.manifest,
        code_version_id: snapshot.code_version_id,
    })
}

/// Preview a backfill.
///
/// Plans a fresh backfill against the currently deployed manifest with the
/// same validation as create, without creating it. The preview neither reads
/// nor reserves an idempotency key and writes nothing.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/backfills/preview",
    params(("workspace_id" = String, Path, description = "Workspace ID")),
    request_body = PreviewBackfillRequest,
    responses(
        (status = 200, description = "Backfill preview", body = PreviewBackfillResponse),
        (status = 400, description = "Invalid selection, unresolvable partitions, missing or invalid deployed manifest, or Idempotency-Key", body = ApiErrorBody),
        (status = 401, description = "Authentication required", body = ApiErrorBody),
        (status = 404, description = "Workspace not found", body = ApiErrorBody),
        (status = 409, description = "Legacy orchestration writes are disabled", body = ApiErrorBody),
        (status = 422, description = "Unknown top-level field, including clientRequestId, or a malformed body"),
        (status = 503, description = "Deployed manifest temporarily unavailable", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn preview_backfill(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
    Json(request): Json<PreviewBackfillRequest>,
) -> Result<Json<PreviewBackfillResponse>, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    require_legacy_flow_writes(&state.config)?;
    if ctx.idempotency_key.is_some() {
        return Err(ApiError::bad_request(
            "backfill preview does not accept Idempotency-Key",
        ));
    }

    let PreviewBackfillRequest {
        asset_selection,
        partition_selector,
        chunk_size,
        max_concurrent_runs,
    } = request;
    validate_backfill_asset_selection(&asset_selection)?;
    let mut input = backfill_create_input(
        asset_selection,
        partition_selector,
        chunk_size,
        max_concurrent_runs,
    )?;

    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let FreshBackfillPlan {
        range_keys,
        manifest,
        code_version_id,
    } = plan_fresh_backfill(&state, &storage, &mut input).await?;
    let BackfillCreateInput {
        partition_selector,
        total_partitions,
        chunk_size,
        max_concurrent_runs,
        ..
    } = input;
    let mut partition_keys = match (range_keys, partition_selector) {
        (Some(keys), _) => keys,
        (None, PartitionSelector::Explicit { partition_keys }) => partition_keys,
        (None, _) => return Err(ApiError::internal("backfill plan has no partitions")),
    };

    let last_partition_key = partition_keys
        .last()
        .cloned()
        .ok_or_else(|| ApiError::internal("backfill plan has no partitions"))?;
    let truncated = partition_keys.len() > BACKFILL_PREVIEW_PARTITION_KEY_LIMIT;
    partition_keys.truncate(BACKFILL_PREVIEW_PARTITION_KEY_LIMIT);

    Ok(Json(PreviewBackfillResponse {
        manifest_id: manifest.manifest_id,
        manifest_sha256: manifest.sha256,
        code_version_id,
        chunk_size,
        max_concurrent_runs,
        total_partitions,
        total_chunks: total_partitions.div_ceil(chunk_size),
        total_runs: total_partitions,
        partition_keys,
        truncated,
        last_partition_key,
    }))
}

/// List backfills.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/backfills",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("limit" = Option<u32>, Query, description = "Maximum backfills to return"),
        ("cursor" = Option<String>, Query, description = "Pagination cursor"),
        ("state" = Option<BackfillStateResponse>, Query, description = "Filter by state"),
    ),
    responses(
        (status = 200, description = "List of backfills", body = ListBackfillsResponse),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn list_backfills(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
    AxumQuery(query): AxumQuery<ListBackfillsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let (limit, cursor) = parse_pagination(
        query.limit.unwrap_or(DEFAULT_LIMIT),
        query.cursor.as_deref(),
    )?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    let counts_by_backfill = build_chunk_counts_index(fold_state.backfill_chunks.values());
    let mut backfills: Vec<BackfillResponse> = fold_state
        .backfills
        .values()
        .map(|b| {
            let counts = counts_by_backfill
                .get(&b.backfill_id)
                .cloned()
                .unwrap_or_default();
            let mut response = map_backfill_with_counts(b, counts);
            response.failure_reason = backfill_failure_reason(&fold_state, &b.backfill_id);
            response
        })
        .collect();

    if let Some(state_filter) = query.state {
        backfills.retain(|b| b.state == state_filter);
    }

    backfills.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| a.backfill_id.cmp(&b.backfill_id))
    });

    let (page, next_cursor) = paginate(
        &backfills,
        limit,
        &cursor,
        |backfill| {
            cursor_key([
                time_cursor_key(backfill.created_at),
                backfill.backfill_id.clone(),
            ])
        },
        &[CursorSort::Desc, CursorSort::Asc],
    )?;

    Ok(Json(ListBackfillsResponse {
        backfills: page,
        next_cursor,
    }))
}

/// Get backfill by ID.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/backfills/{backfill_id}",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("backfill_id" = String, Path, description = "Backfill ID")
    ),
    responses(
        (status = 200, description = "Backfill details", body = BackfillResponse),
        (status = 404, description = "Backfill not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn get_backfill(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, backfill_id)): Path<(String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    let backfill = fold_state
        .backfills
        .get(&backfill_id)
        .ok_or_else(|| ApiError::not_found(format!("backfill not found: {backfill_id}")))?;

    let chunks: Vec<&BackfillChunkRow> = fold_state
        .backfill_chunks
        .values()
        .filter(|c| c.backfill_id == backfill_id)
        .collect();

    let mut response = map_backfill(backfill, &chunks);
    response.failure_reason = backfill_failure_reason(&fold_state, &backfill_id);
    Ok(Json(response))
}

/// Pause new chunk and child-run admissions. In-flight runs continue.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/backfills/{backfill_id}/pause",
    params(("workspace_id" = String, Path), ("backfill_id" = String, Path)),
    responses((status = 200, description = "Resulting backfill", body = BackfillResponse),
              (status = 404, description = "Backfill or workspace not found", body = ApiErrorBody),
              (status = 409, description = "Backfill cannot be paused", body = ApiErrorBody)),
    tag = "Orchestration", security(("bearerAuth" = []))
)]
pub(crate) async fn pause_backfill(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, backfill_id)): Path<(String, String)>,
) -> Result<Json<BackfillResponse>, ApiError> {
    Box::pin(change_backfill_state(
        &state,
        &ctx,
        &workspace_id,
        &backfill_id,
        BackfillState::Paused,
    ))
    .await
}

/// Cancel the backfill and stop new admissions.
///
/// The backfill becomes `CANCELLED` immediately and requests cancellation of children still executing.
/// Children awaiting publication may finish publishing and their chunks settle normally.
/// A cancelled child's chunk shows `FAILED`. Requested chunks with no started child stay `PLANNED`.
/// A multi-partition chunk whose children were partly cancelled and partly never started stays
/// `RUNNING`. If a child cancellation request fails, retry this endpoint to finish outstanding
/// requests.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/backfills/{backfill_id}/cancel",
    params(("workspace_id" = String, Path), ("backfill_id" = String, Path)),
    responses((status = 200, description = "Resulting backfill", body = BackfillResponse),
              (status = 404, description = "Backfill or workspace not found", body = ApiErrorBody),
              (status = 409, description = "Backfill cannot be cancelled", body = ApiErrorBody),
              (status = 503, description = "Backfill is cancelled; retry outstanding child cancellations", body = ApiErrorBody)),
    tag = "Orchestration", security(("bearerAuth" = []))
)]
pub(crate) async fn cancel_backfill(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, backfill_id)): Path<(String, String)>,
) -> Result<Json<BackfillResponse>, ApiError> {
    Box::pin(change_backfill_state(
        &state,
        &ctx,
        &workspace_id,
        &backfill_id,
        BackfillState::Cancelled,
    ))
    .await
}

/// Resume a paused backfill from its existing chunks if its persisted shape remains supported.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/backfills/{backfill_id}/resume",
    params(("workspace_id" = String, Path), ("backfill_id" = String, Path)),
    responses((status = 200, description = "Resulting backfill", body = BackfillResponse),
              (status = 404, description = "Backfill or workspace not found", body = ApiErrorBody),
              (status = 409, description = "Backfill cannot be resumed", body = ApiErrorBody)),
    tag = "Orchestration", security(("bearerAuth" = []))
)]
pub(crate) async fn resume_backfill(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, backfill_id)): Path<(String, String)>,
) -> Result<Json<BackfillResponse>, ApiError> {
    Box::pin(change_backfill_state(
        &state,
        &ctx,
        &workspace_id,
        &backfill_id,
        BackfillState::Running,
    ))
    .await
}

async fn validate_backfill_resume(
    storage: &ScopedStorage,
    fold_state: &FoldState,
    backfill: &BackfillRow,
) -> Result<(), ApiError> {
    if let Some(reason) = backfill_failure_reason(fold_state, &backfill.backfill_id) {
        return Err(ApiError::conflict(reason));
    }
    if backfill.state != BackfillState::Paused {
        return Err(ApiError::conflict(format!(
            "cannot resume a {:?} backfill",
            backfill.state
        )));
    }
    let pin = match &backfill.partition_selector {
        PartitionSelector::Range { .. } | PartitionSelector::Filter { .. } => {
            arco_flow::orchestration::interim_manifest_planning::load_backfill_manifest(
                storage,
                &backfill.backfill_id,
            )
            .await
            .map_err(|error| {
                ApiError::from_status_and_message(
                    StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                    error.to_string(),
                )
            })?
        }
        PartitionSelector::Explicit { .. } => None,
    };
    if let Some(reason) = arco_flow::orchestration::interim_manifest_planning::legacy_backfill_shape(
        backfill,
        fold_state,
        pin.is_some(),
    ) {
        return Err(ApiError::conflict(format!(
            "legacy_shape_unsupported/{reason}"
        )));
    }
    Ok(())
}

async fn change_backfill_state(
    state: &AppState,
    ctx: &RequestContext,
    workspace_id: &str,
    backfill_id: &str,
    target: BackfillState,
) -> Result<Json<BackfillResponse>, ApiError> {
    ensure_workspace(ctx, workspace_id)?;
    require_legacy_flow_writes(&state.config)?;
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let mut projection = load_orchestration_state_for_legacy_effects(ctx, state).await?;
    let missing = || ApiError::not_found(format!("backfill not found: {backfill_id}"));
    let row = projection.backfills.get(backfill_id).ok_or_else(missing)?;
    if target == BackfillState::Running {
        validate_backfill_resume(&storage, &projection, row).await?;
    }
    let invalid_transition = |from| {
        ApiError::conflict(format!(
            "cannot change backfill from {from:?} to {target:?}"
        ))
    };
    if row.state != target {
        if !BackfillState::is_valid_transition(row.state, target) {
            return Err(invalid_transition(row.state));
        }
        let event = OrchestrationEvent::new(
            &ctx.tenant,
            workspace_id,
            OrchestrationEventData::BackfillStateChanged {
                backfill_id: backfill_id.to_string(),
                from_state: row.state,
                to_state: target,
                state_version: row.state_version.saturating_add(1),
                changed_by: ctx.user_id.clone(),
            },
        );
        append_event_and_compact(&state.config, storage, event, Some(ctx.request_id.as_str()))
            .await?;
        projection = load_orchestration_state(ctx, state).await?;
    }
    let row = projection.backfills.get(backfill_id).ok_or_else(missing)?;
    if row.state != target {
        return Err(invalid_transition(row.state));
    }
    if target == BackfillState::Cancelled {
        let requested = state_service_for_cancel(ctx, state)?
            .cancel_backfill_children(&projection, Some(backfill_id), &user_id_for_events(ctx))
            .await
            .map_err(|error| {
                tracing::warn!(%error, backfill_id, "child cancellation still pending");
                ApiError::from_status_and_message(
                    StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                    "Backfill is cancelled. Retry to finish outstanding child cancellations.",
                )
            })?;
        if requested > 0 {
            projection = load_orchestration_state(ctx, state).await?;
        }
    }
    let row = projection.backfills.get(backfill_id).ok_or_else(missing)?;
    let chunks = projection
        .backfill_chunks
        .values()
        .filter(|chunk| chunk.backfill_id == backfill_id)
        .collect::<Vec<_>>();
    let mut response = map_backfill(row, &chunks);
    response.failure_reason = backfill_failure_reason(&projection, backfill_id);
    Ok(Json(response))
}

/// List backfill chunks.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/backfills/{backfill_id}/chunks",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("backfill_id" = String, Path, description = "Backfill ID"),
        ("limit" = Option<u32>, Query, description = "Maximum chunks to return"),
        ("cursor" = Option<String>, Query, description = "Pagination cursor"),
        ("state" = Option<ChunkStateResponse>, Query, description = "Filter by state"),
    ),
    responses(
        (status = 200, description = "List of chunks", body = ListBackfillChunksResponse),
        (status = 404, description = "Backfill not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn list_backfill_chunks(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, backfill_id)): Path<(String, String)>,
    AxumQuery(query): AxumQuery<ListChunksQuery>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let (limit, cursor) = parse_pagination(
        query.limit.unwrap_or(DEFAULT_LIMIT),
        query.cursor.as_deref(),
    )?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    // Verify backfill exists
    if !fold_state.backfills.contains_key(&backfill_id) {
        return Err(ApiError::not_found(format!(
            "backfill not found: {backfill_id}"
        )));
    }

    let mut chunks: Vec<BackfillChunkResponse> = fold_state
        .backfill_chunks
        .values()
        .filter(|c| c.backfill_id == backfill_id)
        .map(|chunk| map_backfill_chunk(chunk, &fold_state))
        .collect();

    if let Some(state_filter) = query.state {
        chunks.retain(|c| c.state as u8 == state_filter as u8);
    }

    chunks.sort_by(|a, b| {
        a.chunk_index
            .cmp(&b.chunk_index)
            .then_with(|| a.chunk_id.cmp(&b.chunk_id))
    });

    let (page, next_cursor) = paginate(
        &chunks,
        limit,
        &cursor,
        |chunk| cursor_key([number_cursor_key(chunk.chunk_index), chunk.chunk_id.clone()]),
        &[CursorSort::Asc, CursorSort::Asc],
    )?;

    Ok(Json(ListBackfillChunksResponse {
        chunks: page,
        next_cursor,
    }))
}

// ============================================================================
// Partition Routes
// ============================================================================

/// List partitions.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/partitions",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("limit" = Option<u32>, Query, description = "Maximum partitions to return"),
        ("cursor" = Option<String>, Query, description = "Pagination cursor"),
        ("assetKey" = Option<String>, Query, description = "Filter by asset key"),
        ("staleOnly" = Option<bool>, Query, description = "Filter to stale partitions only"),
    ),
    responses(
        (status = 200, description = "List of partitions", body = ListPartitionsResponse),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn list_partitions(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
    AxumQuery(query): AxumQuery<ListPartitionsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let (limit, cursor) = parse_pagination(
        query.limit.unwrap_or(DEFAULT_LIMIT),
        query.cursor.as_deref(),
    )?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    let mut partitions: Vec<PartitionStatusApiResponse> = fold_state
        .partition_status
        .values()
        .filter(|p| {
            if let Some(ref asset_key) = query.asset_key
                && &p.asset_key != asset_key
            {
                return false;
            }
            if query.stale_only.unwrap_or(false) && p.stale_since.is_none() {
                return false;
            }
            true
        })
        .map(map_partition_status)
        .collect();

    partitions.sort_by(|a, b| {
        a.asset_key
            .cmp(&b.asset_key)
            .then_with(|| a.partition_key.cmp(&b.partition_key))
    });

    let (page, next_cursor) = paginate(
        &partitions,
        limit,
        &cursor,
        |partition| cursor_key([partition.asset_key.clone(), partition.partition_key.clone()]),
        &[CursorSort::Asc, CursorSort::Asc],
    )?;

    Ok(Json(ListPartitionsResponse {
        partitions: page,
        next_cursor,
    }))
}

/// Get partition summary for an asset.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/assets/{asset_key}/partitions/summary",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("asset_key" = String, Path, description = "Asset key (URL-encoded)")
    ),
    responses(
        (status = 200, description = "Partition summary", body = AssetPartitionSummaryResponse),
        (status = 404, description = "Asset not found", body = ApiErrorBody),
    ),
    tag = "Orchestration",
    security(("bearerAuth" = []))
)]
pub(crate) async fn get_asset_partition_summary(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, asset_key)): Path<(String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    ensure_workspace(&ctx, &workspace_id)?;
    let fold_state = load_orchestration_state(&ctx, &state).await?;

    let partitions: Vec<&PartitionStatusRow> = fold_state
        .partition_status
        .values()
        .filter(|p| p.asset_key == asset_key)
        .collect();

    if partitions.is_empty() {
        return Err(ApiError::not_found(format!(
            "no partitions found for asset: {asset_key}"
        )));
    }

    let total = u32::try_from(partitions.len()).unwrap_or(u32::MAX);
    let materialized = u32::try_from(
        partitions
            .iter()
            .filter(|p| p.last_materialization_run_id.is_some())
            .count(),
    )
    .unwrap_or(u32::MAX);
    let stale_count = u32::try_from(
        partitions
            .iter()
            .filter(|p| p.stale_since.is_some())
            .count(),
    )
    .unwrap_or(u32::MAX);
    let missing = total.saturating_sub(materialized);

    Ok(Json(AssetPartitionSummaryResponse {
        asset_key,
        total_partitions: total,
        materialized_partitions: materialized,
        stale_partitions: stale_count,
        missing_partitions: missing,
    }))
}

// ============================================================================
// Router
// ============================================================================

/// Creates the orchestration routes.
#[expect(
    deprecated,
    reason = "Keep the retired upload route mounted to return 410"
)]
pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        // Runs
        .route("/workspaces/:workspace_id/runs", post(trigger_run))
        .route(
            "/workspaces/:workspace_id/runs/preview-selection",
            post(preview_selection),
        )
        .route("/workspaces/:workspace_id/runs", get(list_runs))
        .route("/workspaces/:workspace_id/runs/:run_id", get(get_run))
        .route(
            "/workspaces/:workspace_id/runs/:run_id/rerun",
            post(rerun_run),
        )
        .route(
            "/workspaces/:workspace_id/runs/run-key/backfill",
            post(backfill_run_key),
        )
        .route(
            "/workspaces/:workspace_id/runs/:run_id/cancel",
            post(cancel_run),
        )
        .route(
            "/workspaces/:workspace_id/runs/:run_id/logs",
            post(upload_run_logs),
        )
        .route(
            "/workspaces/:workspace_id/runs/:run_id/logs",
            get(get_run_logs),
        )
        // Schedules
        .route("/workspaces/:workspace_id/schedules", get(list_schedules))
        .route(
            "/workspaces/:workspace_id/schedules/:schedule_id",
            get(get_schedule).put(upsert_schedule),
        )
        .route(
            "/workspaces/:workspace_id/schedules/:schedule_id/enable",
            post(enable_schedule),
        )
        .route(
            "/workspaces/:workspace_id/schedules/:schedule_id/disable",
            post(disable_schedule),
        )
        .route(
            "/workspaces/:workspace_id/schedules/:schedule_id/ticks",
            get(list_schedule_ticks),
        )
        .route(
            "/workspaces/:workspace_id/schedules/:schedule_id/ticks/:tick_id",
            get(get_schedule_tick),
        )
        // Sensors
        .route("/workspaces/:workspace_id/sensors", get(list_sensors))
        .route(
            "/workspaces/:workspace_id/sensors/:sensor_id",
            get(get_sensor),
        )
        .route(
            "/workspaces/:workspace_id/sensors/:sensor_id/evaluate",
            post(manual_evaluate_sensor),
        )
        .route(
            "/workspaces/:workspace_id/sensors/:sensor_id/evals",
            get(list_sensor_evals),
        )
        // Backfills
        .route(
            "/workspaces/:workspace_id/backfills",
            post(create_backfill).get(list_backfills),
        )
        .route(
            "/workspaces/:workspace_id/backfills/preview",
            post(preview_backfill),
        )
        .route(
            "/workspaces/:workspace_id/backfills/:backfill_id",
            get(get_backfill),
        )
        .route(
            "/workspaces/:workspace_id/backfills/:backfill_id/pause",
            post(pause_backfill),
        )
        .route(
            "/workspaces/:workspace_id/backfills/:backfill_id/cancel",
            post(cancel_backfill),
        )
        .route(
            "/workspaces/:workspace_id/backfills/:backfill_id/resume",
            post(resume_backfill),
        )
        .route(
            "/workspaces/:workspace_id/backfills/:backfill_id/chunks",
            get(list_backfill_chunks),
        )
        // Partitions
        .route("/workspaces/:workspace_id/partitions", get(list_partitions))
        .route(
            "/workspaces/:workspace_id/assets/:asset_key/partitions/summary",
            get(get_asset_partition_summary),
        )
}

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::large_futures, clippy::too_many_lines)]
mod tests {
    use super::*;
    use crate::routes::manifests::{AssetEntry, AssetKey, GitContext};
    use anyhow::{Result, anyhow};
    use arco_core::partition::{PartitionKey, ScalarValue};
    use arco_core::storage::{ListPage, MemoryBackend, ObjectMeta, StorageBackend, WriteResult};
    use arco_flow::orchestration::LedgerWriter;
    use async_trait::async_trait;
    use axum::http::StatusCode;
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use chrono::Duration;
    use serde_json::json;
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration as StdDuration;

    #[test]
    fn observed_pending_keyed_replay_omits_state_unavailable() -> Result<()> {
        let reservation = RunKeyReservation {
            run_key: "key".into(),
            run_id: "run".into(),
            plan_id: "plan".into(),
            event_id: "event".into(),
            plan_event_id: None,
            request_fingerprint: None,
            accepted_plan_sha256: None,
            created_at: Utc::now(),
        };
        let response =
            TriggerRunResponse::replayed(reservation, Some(map_run_state(FoldRunState::Triggered)));
        let body = serde_json::to_value(response)?;
        assert_eq!(body["state"], "PENDING");
        assert!(body.get("stateUnavailable").is_none());
        Ok(())
    }

    #[test]
    fn backfill_manifest_storage_failures_are_retryable() {
        let unavailable = backfill_manifest_load_error(arco_core::Error::storage("offline").into());
        let response = unavailable.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn repeated_backfill_cancel_retries_outstanding_children() -> Result<()> {
        use axum::{body::Body, http::Request};
        use tower::ServiceExt as _;

        let backend = Arc::new(FailLedgerPutsBackend::new());
        let router = crate::server::ServerBuilder::new()
            .debug(true)
            .storage_backend(backend.clone())
            .build()
            .test_router();
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace")?;
        MicroCompactor::provision_workspace(&storage).await?;
        let compactor = MicroCompactor::new(storage.clone());
        let event = |data| OrchestrationEvent::new("tenant", "workspace", data);
        let keys = vec!["a".to_string(), "b".to_string()];
        let mut events = vec![event(OrchestrationEventData::BackfillCreated {
            backfill_id: "bf".into(),
            client_request_id: "bf".into(),
            asset_selection: vec!["analytics.daily".into()],
            code_version: None,
            partition_selector: PartitionSelector::Explicit {
                partition_keys: keys.clone(),
            },
            total_partitions: 2,
            chunk_size: 1,
            max_concurrent_runs: 2,
            parent_backfill_id: None,
        })];
        for (index, key) in (0_u32..).zip(keys) {
            let run_key = format!("backfill:bf:chunk:{index}");
            events.push(event(OrchestrationEventData::BackfillChunkPlanned {
                backfill_id: "bf".into(),
                chunk_id: format!("bf:{index}"),
                chunk_index: index,
                partition_keys: vec![key.clone()],
                run_key: run_key.clone(),
                request_fingerprint: key.clone(),
            }));
            events.push(event(OrchestrationEventData::RunTriggered {
                run_id: key,
                plan_id: format!("plan-{index}"),
                trigger: TriggerInfo::Manual {
                    user_id: "operator".into(),
                },
                root_assets: vec![],
                run_key: Some(run_key),
                labels: HashMap::new(),
                code_version: None,
            }));
        }
        arco_flow::orchestration::flow_service::append_events_and_compact(
            &LedgerWriter::new(storage),
            None,
            events,
        )
        .await?;
        let post = |action: &str| {
            router.clone().oneshot(
                Request::post(format!(
                    "/api/v1/workspaces/workspace/backfills/bf/{action}"
                ))
                .header("X-Tenant-Id", "tenant")
                .header("X-Workspace-Id", "workspace")
                .body(Body::empty())
                .expect("request"),
            )
        };
        backend.fail_next_child_cancel.store(true, Ordering::SeqCst);
        assert_eq!(
            post("cancel").await?.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let (_, partial) = compactor.load_state().await?;
        assert_eq!(partial.backfills["bf"].state, BackfillState::Cancelled);
        assert_eq!(
            partial.runs.values().filter(|r| r.cancel_requested).count(),
            1
        );

        assert_eq!(post("cancel").await?.status(), StatusCode::OK);
        let (repaired, done) = compactor.load_state().await?;
        assert!(done.runs.values().all(|r| r.cancel_requested));
        assert_eq!(
            done.backfills["bf"].state_version,
            partial.backfills["bf"].state_version
        );
        assert_eq!(post("pause").await?.status(), StatusCode::CONFLICT);
        assert_eq!(
            compactor.load_current_manifest_only().await?.revision_ulid,
            repaired.revision_ulid
        );
        Ok(())
    }

    #[test]
    fn partitioned_backfill_chunk_exposes_each_run_key() {
        use arco_flow::orchestration::compactor::fold::RunKeyIndexRow;
        let chunk = BackfillChunkRow {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            chunk_id: "bf:0".into(),
            backfill_id: "bf".into(),
            chunk_index: 0,
            partition_keys: vec!["a".into(), "b".into()],
            run_key: "backfill:bf:chunk:0:v2".into(),
            run_id: None,
            state: ChunkState::Planned,
            row_version: "event".into(),
        };
        let mut state = FoldState::new();
        let first = chunk.run_keys()[0].clone();
        state.run_key_index.insert(
            first.clone(),
            RunKeyIndexRow {
                tenant_id: "tenant".into(),
                workspace_id: "workspace".into(),
                run_key: first,
                run_id: "run-a".into(),
                request_fingerprint: "fp".into(),
                code_version: None,
                created_at: Utc::now(),
                row_version: "event".into(),
            },
        );
        state.fold_event(&OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::RunRequestRejected {
                run_key: chunk.run_keys()[1].clone(),
                reason: "AssetNotInManifest".into(),
                message: "asset removed".into(),
                manifest_sha256: None,
                planner_version: 1,
            },
        ));
        let response = map_backfill_chunk(&chunk, &state);
        assert_eq!(
            response.failure_reason.as_deref(),
            Some("AssetNotInManifest")
        );
        assert_eq!(
            response.partition_runs[1].failure_reason.as_deref(),
            Some("AssetNotInManifest")
        );
        assert_eq!(response.partition_runs.len(), 2);
        assert_eq!(response.partition_runs[0].run_id.as_deref(), Some("run-a"));
        assert_eq!(response.partition_runs[1].partition_key, "b");
        assert!(response.partition_runs[1].run_id.is_none());
    }

    #[test]
    fn legacy_chunk_reports_rejection_only_after_parent_fails() {
        let mut state = FoldState::new();
        let event = |data| OrchestrationEvent::new("tenant", "workspace", data);
        state.fold_event(&event(OrchestrationEventData::BackfillCreated {
            backfill_id: "bf".into(),
            client_request_id: "req".into(),
            asset_selection: vec!["a.x".into()],
            code_version: None,
            partition_selector: PartitionSelector::Explicit {
                partition_keys: vec!["a".into()],
            },
            total_partitions: 1,
            chunk_size: 1,
            max_concurrent_runs: 1,
            parent_backfill_id: None,
        }));
        let chunk = BackfillChunkRow {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            chunk_id: "bf:0".into(),
            backfill_id: "bf".into(),
            chunk_index: 0,
            partition_keys: vec!["a".into()],
            run_key: "legacy".into(),
            run_id: None,
            state: ChunkState::Planned,
            row_version: "event".into(),
        };
        state.fold_event(&event(OrchestrationEventData::RunRequestRejected {
            run_key: "legacy".into(),
            reason: "legacy_shape_unsupported".into(),
            message: "recreate".into(),
            manifest_sha256: None,
            planner_version: 1,
        }));
        assert_eq!(map_backfill_chunk(&chunk, &state).failure_reason, None);
        state.fold_event(&event(OrchestrationEventData::BackfillLegacyRejected {
            backfill_id: "bf".into(),
            reason: "legacy_shape_unsupported/legacy_chunk_started".into(),
        }));
        assert_eq!(
            map_backfill_chunk(&chunk, &state).failure_reason.as_deref(),
            Some("legacy_shape_unsupported")
        );
    }

    struct FailLedgerPutsBackend {
        inner: MemoryBackend,
        fail_ledger_puts: AtomicBool,
        fail_next_child_cancel: AtomicBool,
    }

    #[derive(Debug, Default)]
    struct PagedLogsBackend {
        inner: MemoryBackend,
        full_list_calls: AtomicUsize,
        page_calls: AtomicUsize,
        range_reads: AtomicUsize,
    }

    #[async_trait]
    impl StorageBackend for PagedLogsBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
            self.range_reads.fetch_add(1, Ordering::SeqCst);
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, _prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            self.full_list_calls.fetch_add(1, Ordering::SeqCst);
            Err(CoreError::storage(
                "run-log reads must not use unbounded listing",
            ))
        }

        async fn list_page(
            &self,
            prefix: &str,
            start_after: Option<&str>,
            limit: usize,
        ) -> arco_core::Result<ListPage> {
            self.page_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.list_page(prefix, start_after, limit).await
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: StdDuration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    fn paged_logs_storage() -> (ScopedStorage, Arc<PagedLogsBackend>) {
        let backend = Arc::new(PagedLogsBackend::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace")
            .expect("valid log storage scope");
        (storage, backend)
    }

    #[tokio::test]
    async fn test_read_run_log_page_uses_one_bounded_page() -> Result<()> {
        let (storage, backend) = paged_logs_storage();
        for (path, body) in [
            ("logs/run-1/a/attempt-1.log", "alpha\n"),
            ("logs/run-1/b/attempt-1.log", "bravo\n"),
            ("logs/run-1/c/attempt-1.log", "charlie\n"),
        ] {
            storage
                .put_raw(path, Bytes::from(body), WritePrecondition::None)
                .await?;
        }

        let first = read_run_log_page(&storage, "logs/run-1/", None, 2, 1024)
            .await
            .map_err(|error| anyhow!("{error:?}"))?;
        assert!(first.body.contains("alpha"));
        assert!(first.body.contains("bravo"));
        assert!(!first.body.contains("charlie"));
        assert_eq!(
            first.next_start_after.as_deref(),
            Some("logs/run-1/b/attempt-1.log")
        );
        assert_eq!(backend.full_list_calls.load(Ordering::SeqCst), 0);
        assert_eq!(backend.page_calls.load(Ordering::SeqCst), 1);
        assert_eq!(backend.range_reads.load(Ordering::SeqCst), 2);

        let second = read_run_log_page(
            &storage,
            "logs/run-1/",
            first.next_start_after.as_deref(),
            2,
            1024,
        )
        .await
        .map_err(|error| anyhow!("{error:?}"))?;
        assert!(second.body.contains("charlie"));
        assert!(second.next_start_after.is_none());
        assert_eq!(backend.full_list_calls.load(Ordering::SeqCst), 0);
        assert_eq!(backend.page_calls.load(Ordering::SeqCst), 2);
        assert_eq!(backend.range_reads.load(Ordering::SeqCst), 3);
        Ok(())
    }

    #[tokio::test]
    async fn test_read_run_log_page_stops_before_byte_budget_read() -> Result<()> {
        let (storage, backend) = paged_logs_storage();
        let first_path = "logs/run-1/a/attempt-1.log";
        let second_path = "logs/run-1/b/attempt-1.log";
        storage
            .put_raw(
                first_path,
                Bytes::from_static(b"alpha\n"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                second_path,
                Bytes::from_static(b"bravo\n"),
                WritePrecondition::None,
            )
            .await?;
        let first_entry_budget = first_path
            .len()
            .saturating_add("alpha\n".len())
            .saturating_add(LOG_ENTRY_FRAMING_BYTES);

        let page = read_run_log_page(&storage, "logs/run-1/", None, 2, first_entry_budget)
            .await
            .map_err(|error| anyhow!("{error:?}"))?;

        assert!(page.body.contains("alpha"));
        assert!(!page.body.contains("bravo"));
        assert_eq!(page.next_start_after.as_deref(), Some(first_path));
        assert_eq!(backend.full_list_calls.load(Ordering::SeqCst), 0);
        assert_eq!(backend.page_calls.load(Ordering::SeqCst), 1);
        assert_eq!(backend.range_reads.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_read_run_log_page_rejects_oversized_first_object_before_read() -> Result<()> {
        let (storage, backend) = paged_logs_storage();
        storage
            .put_raw(
                "logs/run-1/a/attempt-1.log",
                Bytes::from_static(b"oversized"),
                WritePrecondition::None,
            )
            .await?;

        let result = read_run_log_page(&storage, "logs/run-1/", None, 1, 8).await;

        assert!(result.is_err());
        assert_eq!(backend.full_list_calls.load(Ordering::SeqCst), 0);
        assert_eq!(backend.page_calls.load(Ordering::SeqCst), 1);
        assert_eq!(backend.range_reads.load(Ordering::SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_read_run_log_page_rejects_cursor_outside_prefix_before_listing() -> Result<()> {
        let (storage, backend) = paged_logs_storage();

        let result = read_run_log_page(
            &storage,
            "logs/run-1/",
            Some("logs/run-2/a/attempt-1.log"),
            1,
            1024,
        )
        .await;

        assert!(result.is_err());
        assert_eq!(backend.full_list_calls.load(Ordering::SeqCst), 0);
        assert_eq!(backend.page_calls.load(Ordering::SeqCst), 0);
        assert_eq!(backend.range_reads.load(Ordering::SeqCst), 0);
        Ok(())
    }

    #[test]
    fn test_log_cursor_round_trip_rejects_legacy_offsets() -> Result<()> {
        let path = "logs/run-1/a/attempt-1.log";
        let encoded = encode_log_cursor(path).map_err(|error| anyhow!("{error:?}"))?;

        assert_eq!(
            decode_log_cursor(&encoded).map_err(|error| anyhow!("{error:?}"))?,
            path
        );
        assert!(decode_log_cursor("10").is_err());
        assert!(decode_log_cursor("not-a-cursor").is_err());
        let multi_key = encode_list_cursor(ListCursorKey(vec![
            path.to_string(),
            "unexpected-second-key".to_string(),
        ]))
        .map_err(|error| anyhow!("{error:?}"))?;
        assert!(decode_log_cursor(&multi_key).is_err());
        Ok(())
    }

    impl FailLedgerPutsBackend {
        fn new() -> Self {
            Self {
                inner: MemoryBackend::new(),
                fail_ledger_puts: AtomicBool::new(false),
                fail_next_child_cancel: AtomicBool::new(false),
            }
        }

        fn set_fail_ledger_puts(&self, fail: bool) {
            self.fail_ledger_puts.store(fail, Ordering::SeqCst);
        }
    }

    async fn seed_latest_manifest_code_version(
        storage: &ScopedStorage,
        ctx: &RequestContext,
        code_version: &str,
    ) -> Result<()> {
        let manifest_id = Ulid::new().to_string();
        let stored_manifest = StoredManifest {
            manifest_id: manifest_id.clone(),
            tenant_id: ctx.tenant.clone(),
            workspace_id: ctx.workspace.clone(),
            manifest_version: "1.0".to_string(),
            code_version_id: code_version.to_string(),
            fingerprint: format!("fp-{code_version}"),
            git: GitContext::default(),
            assets: vec![AssetEntry {
                key: AssetKey {
                    namespace: "analytics".to_string(),
                    name: "daily".to_string(),
                },
                id: "01HQXYZ123".to_string(),
                description: String::new(),
                owners: vec![],
                tags: serde_json::Value::Null,
                partitioning: serde_json::Value::Null,
                dependencies: vec![],
                code: serde_json::Value::Null,
                checks: vec![],
                execution: serde_json::Value::Null,
                resources: serde_json::Value::Null,
                io: serde_json::Value::Null,
                publishes_output: true,
                transform_fingerprint: String::new(),
            }],
            schedules: vec![],
            deployed_at: Utc::now(),
            deployed_by: "test".to_string(),
            metadata: serde_json::Value::Null,
        };

        storage
            .put_raw(
                &crate::paths::manifest_path(&manifest_id),
                Bytes::from(serde_json::to_vec(&stored_manifest)?),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                MANIFEST_LATEST_INDEX_PATH,
                Bytes::from(serde_json::to_vec(&LatestManifestIndex {
                    latest_manifest_id: manifest_id,
                    deployed_at: stored_manifest.deployed_at,
                })?),
                WritePrecondition::None,
            )
            .await?;
        Ok(())
    }

    #[async_trait::async_trait]
    impl StorageBackend for FailLedgerPutsBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            if self.fail_next_child_cancel.load(Ordering::SeqCst)
                && serde_json::from_slice::<OrchestrationEvent>(&data).is_ok_and(|event| {
                    matches!(
                        event.data,
                        OrchestrationEventData::RunCancelRequested { .. }
                    )
                })
                && self.fail_next_child_cancel.swap(false, Ordering::SeqCst)
            {
                return Err(CoreError::storage("injected run cancellation failure"));
            }
            if self.fail_ledger_puts.load(Ordering::SeqCst)
                && (path.contains("/ledger/orchestration/")
                    || path.starts_with("ledger/orchestration/"))
            {
                return Err(CoreError::storage(format!(
                    "injected orchestration ledger put failure for {path}"
                )));
            }
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: StdDuration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    fn hash_trigger_fingerprint_payload(
        request: &TriggerRunRequest,
        partition_key: Option<String>,
    ) -> Result<String> {
        #[derive(Serialize)]
        struct FingerprintPayload {
            selection: Vec<String>,
            include_upstream: bool,
            include_downstream: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            partition_key: Option<String>,
            labels: BTreeMap<String, String>,
        }

        let mut selection: Vec<String> = request
            .selection
            .iter()
            .map(|value| {
                arco_flow::orchestration::canonicalize_asset_key(value).map_err(anyhow::Error::msg)
            })
            .collect::<Result<_, _>>()?;
        selection.sort();
        selection.dedup();

        let labels = request
            .labels
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<BTreeMap<_, _>>();

        let payload = FingerprintPayload {
            selection,
            include_upstream: request.include_upstream,
            include_downstream: request.include_downstream,
            partition_key,
            labels,
        };

        let json = serde_json::to_vec(&payload)?;
        Ok(hex::encode(Sha256::digest(&json)))
    }

    fn partitioning_spec(dimensions: Vec<DimensionSpec>) -> PartitioningSpec {
        PartitioningSpec {
            is_partitioned: !dimensions.is_empty(),
            dimensions,
        }
    }

    fn time_dimension(name: &str, granularity: Option<&str>) -> DimensionSpec {
        DimensionSpec {
            name: name.to_string(),
            kind: "time".to_string(),
            granularity: granularity.map(str::to_string),
            values: None,
        }
    }

    fn static_dimension(name: &str) -> DimensionSpec {
        DimensionSpec {
            name: name.to_string(),
            kind: "static".to_string(),
            granularity: None,
            values: None,
        }
    }

    fn static_dimension_with_values(name: &str, values: Vec<&str>) -> DimensionSpec {
        DimensionSpec {
            name: name.to_string(),
            kind: "static".to_string(),
            granularity: None,
            values: Some(values.into_iter().map(str::to_string).collect()),
        }
    }

    fn tenant_dimension(name: &str) -> DimensionSpec {
        DimensionSpec {
            name: name.to_string(),
            kind: "tenant".to_string(),
            granularity: None,
            values: None,
        }
    }

    #[test]
    fn manual_and_automation_partition_normalization_match() {
        use arco_flow::orchestration::interim_manifest_planning::ManifestSnapshot;
        let bytes = br#"{"manifestId":"m1","tenantId":"tenant","workspaceId":"workspace","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"a","name":"monthly"},"id":"m","partitioning":{"dimensions":[{"name":"month","kind":"time","granularity":"month"}]}},{"key":{"namespace":"a","name":"daily"},"id":"d","partitioning":{"dimensions":[{"name":"date","kind":"time","granularity":"day"}]}}]}"#;
        let snapshot = ManifestSnapshot::from_bytes("tenant", "workspace", "m1", bytes).unwrap();
        let stored: StoredManifest = serde_json::from_slice(bytes).unwrap();
        for asset in &stored.assets {
            let key = format!("{}.{}", asset.key.namespace, asset.key.name);
            assert_eq!(
                snapshot.task_payloads[&key]["asset"],
                serde_json::to_value(asset).unwrap()
            );
        }
        for (root, name, granularity, raw, cutoff) in [
            ("a.monthly", "month", "month", "month=s:MjAyNS0wMQ", None),
            ("a.daily", "date", "day", "date=s:MjAyNS0wMS0wMQ", None),
            (
                "a.daily",
                "date",
                "day",
                "date=s:MjAyNS0wMS0wMQ",
                Some(Utc::now()),
            ),
            ("a.daily", "date", "day", "date=d:2025-01-01", None),
        ] {
            let key = PartitionKey::parse(raw).unwrap();
            let values = key.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            let spec = partitioning_spec(vec![time_dimension(name, Some(granularity))]);
            let manual = normalize_partition_key(&values, &spec, cutoff, Utc::now())
                .map(|(key, _)| key.canonical_string());
            let automated =
                snapshot.validate_partition_key(&[root.into()], raw, cutoff, Utc::now());
            assert_eq!(manual.ok(), automated.ok(), "{raw}");
        }
    }

    #[test]
    fn test_trigger_request_deserialization() {
        let json = r#"{
            "selection": ["analytics/users"],
            "partitions": [{"key": "date", "value": "2024-01-15"}],
            "runKey": "daily-etl:2024-01-15"
        }"#;

        let request: TriggerRunRequest = serde_json::from_str(json).expect("deserialize");
        assert_eq!(request.selection, vec!["analytics/users"]);
        assert_eq!(request.run_key, Some("daily-etl:2024-01-15".to_string()));
        assert_eq!(request.partitions.len(), 1);
    }

    #[test]
    fn test_trigger_request_deserialization_partition_key() {
        let json = r#"{
            "selection": ["analytics/users"],
            "partitionKey": "date=s:MjAyNC0wMS0xNQ",
            "runKey": "daily-etl:2024-01-15"
        }"#;

        let request: TriggerRunRequest = serde_json::from_str(json).expect("deserialize");
        assert_eq!(request.selection, vec!["analytics/users"]);
        assert_eq!(
            request.partition_key.as_deref(),
            Some("date=s:MjAyNC0wMS0xNQ")
        );
        assert!(request.partitions.is_empty());
    }

    #[test]
    fn test_trigger_request_limits_rejects_too_long_partition_key() {
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: Some("x".repeat(MAX_PARTITION_KEY_LEN + 1)),
            run_key: None,
            labels: HashMap::new(),
        };

        let err = validate_trigger_run_request_limits(&request).expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert!(err.message().contains("partitionKey"));
    }

    #[test]
    fn test_trigger_request_limits_rejects_too_many_selection_items() {
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string(); MAX_SELECTION_ITEMS + 1],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            run_key: None,
            labels: HashMap::new(),
        };

        let err = validate_trigger_run_request_limits(&request).expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert!(err.message().contains("selection"));
    }

    #[test]
    fn test_build_partition_key_rejects_canonical_string_too_long() {
        let partitions = vec![
            PartitionValue {
                key: "a".to_string(),
                value: "x".repeat(MAX_PARTITION_VALUE_LEN),
            },
            PartitionValue {
                key: "b".to_string(),
                value: "x".repeat(MAX_PARTITION_VALUE_LEN),
            },
            PartitionValue {
                key: "c".to_string(),
                value: "x".repeat(MAX_PARTITION_VALUE_LEN),
            },
        ];

        let err = build_partition_key(&partitions).expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert!(err.message().contains("partitionKey exceeds max length"));
    }

    #[test]
    fn test_resolve_partition_key_rejects_both_partition_key_and_partitions() {
        let partitioning = partitioning_spec(vec![time_dimension("date", Some("day"))]);
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![PartitionValue {
                key: "date".to_string(),
                value: "2024-01-15".to_string(),
            }],
            partition_key: Some("date=s:MjAyNC0wMS0xNQ".to_string()),
            run_key: None,
            labels: HashMap::new(),
        };

        let err = resolve_partition_key(&request, &partitioning, None).expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_resolve_partition_key_rejects_noncanonical_partition_key() {
        let partitioning = partitioning_spec(vec![
            time_dimension("date", Some("day")),
            tenant_dimension("tenant"),
        ]);
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: Some("tenant=s:YWNtZQ,date=s:MjAyNC0wMS0xNQ".to_string()),
            run_key: None,
            labels: HashMap::new(),
        };

        let err = resolve_partition_key(&request, &partitioning, None).expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert!(err.message().contains("canonical"));
    }

    #[test]
    fn test_resolve_partition_key_rejects_missing_dimension() {
        let partitioning = partitioning_spec(vec![
            time_dimension("date", Some("day")),
            static_dimension("region"),
        ]);
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![PartitionValue {
                key: "date".to_string(),
                value: "2024-01-15".to_string(),
            }],
            partition_key: None,
            run_key: None,
            labels: HashMap::new(),
        };

        let err = resolve_partition_key(&request, &partitioning, None).expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert!(err.message().contains("expected"));
        assert!(err.message().contains("got"));
    }

    #[test]
    fn test_resolve_partition_key_rejects_extra_dimension() {
        let partitioning = partitioning_spec(vec![
            time_dimension("date", Some("day")),
            static_dimension("region"),
        ]);
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![
                PartitionValue {
                    key: "date".to_string(),
                    value: "2024-01-15".to_string(),
                },
                PartitionValue {
                    key: "region".to_string(),
                    value: "us".to_string(),
                },
                PartitionValue {
                    key: "tenant".to_string(),
                    value: "acme".to_string(),
                },
            ],
            partition_key: None,
            run_key: None,
            labels: HashMap::new(),
        };

        let err = resolve_partition_key(&request, &partitioning, None).expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_resolve_partition_key_rejects_disallowed_static_value() {
        let partitioning = partitioning_spec(vec![static_dimension_with_values(
            "region",
            vec!["us", "eu"],
        )]);
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![PartitionValue {
                key: "region".to_string(),
                value: "apac".to_string(),
            }],
            partition_key: None,
            run_key: None,
            labels: HashMap::new(),
        };

        let err = resolve_partition_key(&request, &partitioning, None).expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert!(err.message().contains("not allowed"));
    }

    #[test]
    fn test_resolve_partition_key_accepts_canonical_partition_key() -> Result<()> {
        let partitioning = partitioning_spec(vec![
            time_dimension("date", Some("day")),
            tenant_dimension("tenant"),
        ]);
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: Some("date=s:MjAyNC0wMS0xNQ,tenant=s:YWNtZQ".to_string()),
            run_key: None,
            labels: HashMap::new(),
        };

        let resolved = resolve_partition_key(&request, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;
        assert_eq!(
            resolved.canonical.as_deref(),
            Some("date=d:2024-01-15,tenant=s:YWNtZQ")
        );
        Ok(())
    }

    #[test]
    fn test_resolve_partition_key_normalizes_day_time_string() -> Result<()> {
        let partitioning = partitioning_spec(vec![time_dimension("date", Some("day"))]);
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: Some("date=s:MjAyNC0wMS0xNQ".to_string()),
            run_key: None,
            labels: HashMap::new(),
        };

        let resolved = resolve_partition_key(&request, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;
        assert_eq!(resolved.canonical.as_deref(), Some("date=d:2024-01-15"));
        Ok(())
    }

    #[test]
    fn test_request_fingerprint_variants_include_legacy_time_string_partition_key() -> Result<()> {
        let partitioning = partitioning_spec(vec![time_dimension("date", Some("day"))]);
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: Some("date=d:2024-01-15".to_string()),
            run_key: Some("daily:2024-01-15".to_string()),
            labels: HashMap::new(),
        };

        let resolved = resolve_partition_key(&request, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;
        let (_primary, variants) = build_request_fingerprint_variants(&request, &resolved)
            .map_err(|err| anyhow!("{err:?}"))?;

        let encoded = URL_SAFE_NO_PAD.encode(b"2024-01-15");
        let legacy_partition_key = format!("date=s:{encoded}");
        let legacy_fingerprint =
            hash_trigger_fingerprint_payload(&request, Some(legacy_partition_key))?;

        assert!(
            variants.contains(&legacy_fingerprint),
            "expected variants to include legacy time-string fingerprint"
        );

        Ok(())
    }

    #[test]
    fn test_request_fingerprint_variants_include_legacy_hour_time_string_partition_key()
    -> Result<()> {
        let partitioning = partitioning_spec(vec![time_dimension("hour", Some("hour"))]);
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: Some("hour=t:2024-01-15T15:00:00.000000Z".to_string()),
            run_key: Some("hourly:2024-01-15T15:00:00Z".to_string()),
            labels: HashMap::new(),
        };

        let resolved = resolve_partition_key(&request, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;
        let (_primary, variants) = build_request_fingerprint_variants(&request, &resolved)
            .map_err(|err| anyhow!("{err:?}"))?;

        let encoded = URL_SAFE_NO_PAD.encode(b"2024-01-15T15:00:00Z");
        let legacy_partition_key = format!("hour=s:{encoded}");
        let legacy_fingerprint =
            hash_trigger_fingerprint_payload(&request, Some(legacy_partition_key))?;

        assert!(
            variants.contains(&legacy_fingerprint),
            "expected variants to include legacy hour time-string fingerprint"
        );

        Ok(())
    }

    #[test]
    fn test_resolve_partition_key_normalizes_hour_time_string() -> Result<()> {
        let partitioning = partitioning_spec(vec![time_dimension("hour", Some("hour"))]);
        let encoded = URL_SAFE_NO_PAD.encode(b"2024-01-15T10:00:00-05:00");
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: Some(format!("hour=s:{encoded}")),
            run_key: None,
            labels: HashMap::new(),
        };

        let resolved = resolve_partition_key(&request, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;
        assert_eq!(
            resolved.canonical.as_deref(),
            Some("hour=t:2024-01-15T15:00:00.000000Z")
        );
        Ok(())
    }

    #[test]
    fn test_resolve_partition_key_rejects_time_string_after_cutoff() {
        let partitioning = partitioning_spec(vec![time_dimension("date", Some("day"))]);
        let cutoff = Some(Utc::now() - Duration::days(1));
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: Some("date=s:MjAyNC0wMS0xNQ".to_string()),
            run_key: None,
            labels: HashMap::new(),
        };

        let err =
            resolve_partition_key(&request, &partitioning, cutoff).expect_err("expected error");
        assert!(err.message().contains("d:/t:"));
    }

    #[test]
    fn test_resolve_partition_key_rejects_partitions_time_string_after_cutoff() {
        let partitioning = partitioning_spec(vec![time_dimension("date", Some("day"))]);
        let cutoff = Some(Utc::now() - Duration::days(1));
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![PartitionValue {
                key: "date".to_string(),
                value: "2024-01-15".to_string(),
            }],
            partition_key: None,
            run_key: None,
            labels: HashMap::new(),
        };

        let err =
            resolve_partition_key(&request, &partitioning, cutoff).expect_err("expected error");
        assert!(err.message().contains("d:/t:"));
    }

    #[test]
    fn test_resolve_partition_key_rejects_empty_partition_key() {
        let partitioning = partitioning_spec(vec![time_dimension("date", Some("day"))]);
        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: Some(String::new()),
            run_key: None,
            labels: HashMap::new(),
        };

        let err = resolve_partition_key(&request, &partitioning, None).expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_request_fingerprint_equivalent_for_partition_key_and_partitions() -> Result<()> {
        let partitioning = partitioning_spec(vec![
            time_dimension("date", Some("day")),
            static_dimension("region"),
        ]);
        let partitions = vec![
            PartitionValue {
                key: "region".to_string(),
                value: "us-east-1".to_string(),
            },
            PartitionValue {
                key: "date".to_string(),
                value: "2024-01-15".to_string(),
            },
        ];

        let request_with_partitions = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: partitions.clone(),
            partition_key: None,
            run_key: Some("daily-etl:2024-01-15".to_string()),
            labels: HashMap::new(),
        };

        let canonical = build_partition_key(&partitions).map_err(|err| anyhow!("{err:?}"))?;
        let request_with_partition_key = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: canonical,
            run_key: Some("daily-etl:2024-01-15".to_string()),
            labels: HashMap::new(),
        };

        let resolved_partitions =
            resolve_partition_key(&request_with_partitions, &partitioning, None)
                .map_err(|err| anyhow!("{err:?}"))?;
        let resolved_partition_key =
            resolve_partition_key(&request_with_partition_key, &partitioning, None)
                .map_err(|err| anyhow!("{err:?}"))?;
        let fingerprint_partitions =
            build_request_fingerprint(&request_with_partitions, &resolved_partitions)
                .map_err(|err| anyhow!("{err:?}"))?;
        let fingerprint_partition_key =
            build_request_fingerprint(&request_with_partition_key, &resolved_partition_key)
                .map_err(|err| anyhow!("{err:?}"))?;

        assert_eq!(fingerprint_partitions, fingerprint_partition_key);
        Ok(())
    }

    #[test]
    fn test_run_response_serialization() {
        let response = RunResponse {
            run_id: "run_123".to_string(),
            workspace_id: "ws_456".to_string(),
            plan_id: "plan_789".to_string(),
            state: RunStateResponse::Running,
            created_at: Utc::now(),
            started_at: Some(Utc::now()),
            completed_at: None,
            tasks: vec![],
            task_counts: TaskCounts::default(),
            labels: HashMap::new(),
            parent_run_id: None,
            rerun_kind: None,
            rerun_reason: None,
        };

        let json = serde_json::to_string(&response).expect("serialize");
        assert!(json.contains("\"runId\":\"run_123\""));
        assert!(json.contains("\"state\":\"RUNNING\""));
    }

    fn visibility_run_row(state: FoldRunState) -> RunRow {
        RunRow {
            fold_capabilities: BTreeSet::default(),
            run_id: "run_123".to_string(),
            plan_id: "plan_123".to_string(),
            state,
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
            cancel_requested: false,
            tasks_total: 1,
            tasks_completed: 1,
            tasks_succeeded: 1,
            tasks_failed: 0,
            tasks_skipped: 0,
            tasks_cancelled: 0,
            triggered_at: Utc::now(),
            completed_at: Some(Utc::now()),
            row_version: "01HQXYZ123".to_string(),
        }
    }

    fn visibility_task_row(
        requires_visible_output: bool,
        visibility_state: Option<OutputVisibilityState>,
        publish_error: Option<&str>,
    ) -> TaskRow {
        TaskRow {
            fold_capabilities: BTreeSet::default(),
            materialization_code_version: None,
            materialization_event_id: None,
            held_output_visibility: Vec::new(),
            run_id: "run_123".to_string(),
            task_key: "analytics.daily".to_string(),
            state: FoldTaskState::Succeeded,
            attempt: 1,
            attempt_id: Some("att-1".to_string()),
            started_at: None,
            completed_at: Some(Utc::now()),
            error_message: None,
            deps_total: 0,
            deps_satisfied_count: 0,
            max_attempts: 1,
            heartbeat_timeout_sec: 300,
            last_heartbeat_at: None,
            ready_at: None,
            asset_key: Some("analytics.daily".to_string()),
            partition_key: Some("2026-03-24".to_string()),
            requires_visible_output,
            materialization_id: Some("mat_01".to_string()),
            output_visibility_state: visibility_state,
            published_at: Some(Utc::now()),
            publish_error: publish_error.map(ToString::to_string),
            publication: None,
            retry_not_before: None,
            delta_table: Some("analytics.daily".to_string()),
            delta_version: Some(7),
            delta_partition: Some("date=2026-03-24".to_string()),
            execution_lineage_ref: Some("{\"runId\":\"run_123\"}".to_string()),
            row_version: "01HQXYZ124".to_string(),
        }
    }

    #[test]
    fn test_map_run_row_state_keeps_succeeded_run_running_while_required_output_pending() {
        let run = visibility_run_row(FoldRunState::Succeeded);
        let task = visibility_task_row(true, Some(OutputVisibilityState::Pending), None);

        assert_eq!(map_run_row_state(&run, &[&task]), RunStateResponse::Running);
    }

    #[test]
    fn test_map_run_row_state_fails_when_required_output_failed() {
        let run = visibility_run_row(FoldRunState::Succeeded);
        let task = visibility_task_row(
            true,
            Some(OutputVisibilityState::Failed),
            Some("publisher exhausted retries"),
        );

        assert_eq!(map_run_row_state(&run, &[&task]), RunStateResponse::Failed);
    }

    #[test]
    fn test_map_run_row_state_succeeds_only_when_required_output_visible() {
        let run = visibility_run_row(FoldRunState::Succeeded);
        let task = visibility_task_row(true, Some(OutputVisibilityState::Visible), None);

        assert_eq!(
            map_run_row_state(&run, &[&task]),
            RunStateResponse::Succeeded
        );
    }

    #[test]
    fn test_map_run_row_state_keeps_required_output_pending_without_visibility() {
        let run = visibility_run_row(FoldRunState::Succeeded);
        let task = visibility_task_row(true, None, None);

        assert_eq!(map_run_row_state(&run, &[&task]), RunStateResponse::Running);
    }

    #[test]
    fn test_public_run_completed_at_clears_timestamp_for_non_terminal_public_state() {
        let completed_at = Some(Utc::now());

        assert!(public_run_completed_at(RunStateResponse::Running, completed_at).is_none());
    }

    #[test]
    fn test_task_summary_serialization_includes_output_visibility() {
        let summary = TaskSummary {
            requires_visible_output: true,
            task_key: "analytics.daily".to_string(),
            asset_key: Some("analytics.daily".to_string()),
            state: TaskStateResponse::Succeeded,
            attempt: 1,
            started_at: None,
            completed_at: Some(Utc::now()),
            error_message: None,
            execution_lineage_ref: None,
            delta_table: None,
            delta_version: None,
            delta_partition: None,
            retry_attribution: None,
            skip_attribution: None,
            output_visibility_state: Some(TaskOutputVisibilityStateResponse::Failed),
            published_at: None,
            publish_error: Some("publisher exhausted retries".to_string()),
        };

        let json = serde_json::to_string(&summary).expect("serialize");
        assert!(json.contains("\"requiresVisibleOutput\":true"));
        assert!(json.contains("\"outputVisibilityState\":\"FAILED\""));
        assert!(json.contains("\"publishError\":\"publisher exhausted retries\""));
    }

    #[test]
    fn test_flow_run_detail_adapter_preserves_run_response_shape() {
        let created_at = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let started_at = DateTime::from_timestamp(1_700_000_010, 0).unwrap();
        let completed_at = DateTime::from_timestamp(1_700_000_020, 0).unwrap();

        let detail = arco_flow::orchestration::state::RunDetail {
            run_id: "run-flow".to_string(),
            plan_id: "plan-flow".to_string(),
            state: arco_flow::orchestration::state::RunStateView::Failed,
            created_at,
            started_at: Some(started_at),
            completed_at: Some(completed_at),
            tasks: vec![arco_flow::orchestration::state::TaskSummary {
                requires_visible_output: true,
                task_key: "asset.a".to_string(),
                asset_key: Some("asset.a".to_string()),
                state: arco_flow::orchestration::state::TaskStateView::Succeeded,
                attempt: 2,
                started_at: Some(started_at),
                completed_at: Some(completed_at),
                error_message: None,
                execution_lineage_ref: Some("{\"runId\":\"run-flow\"}".to_string()),
                delta_table: Some("asset.a".to_string()),
                delta_version: Some(8),
                delta_partition: Some("date=2026-05-26".to_string()),
                retry_attribution: Some(arco_flow::orchestration::state::TaskRetryAttribution {
                    retries: 1,
                    reason: "prior_attempt_failed".to_string(),
                }),
                skip_attribution: None,
                output_visibility_state: Some(
                    arco_flow::orchestration::state::OutputVisibilityStateView::Visible,
                ),
                published_at: Some(completed_at),
                publish_error: None,
            }],
            task_counts: arco_flow::orchestration::state::TaskCounts {
                total: 1,
                pending: 0,
                queued: 0,
                running: 0,
                succeeded: 1,
                failed: 0,
                skipped: 0,
                cancelled: 0,
            },
            labels: HashMap::from([("env".to_string(), "prod".to_string())]),
            parent_run_id: Some("parent-run".to_string()),
            rerun_kind: Some("SUBSET".to_string()),
            rerun_reason: Some("subset_selection".to_string()),
        };

        let response = run_response_from_flow("workspace".to_string(), detail);

        assert_eq!(response.run_id, "run-flow");
        assert_eq!(response.workspace_id, "workspace");
        assert_eq!(response.plan_id, "plan-flow");
        assert_eq!(response.state, RunStateResponse::Failed);
        assert_eq!(response.completed_at, Some(completed_at));
        assert_eq!(response.task_counts.succeeded, 1);
        assert_eq!(response.parent_run_id.as_deref(), Some("parent-run"));
        assert_eq!(response.rerun_kind, Some(RerunKindResponse::Subset));
        assert_eq!(response.rerun_reason.as_deref(), Some("subset_selection"));

        let task = response.tasks.first().expect("task summary");
        assert!(matches!(task.state, TaskStateResponse::Succeeded));
        assert_eq!(
            task.retry_attribution.as_ref().map(|value| value.retries),
            Some(1)
        );
        assert_eq!(
            task.output_visibility_state,
            Some(TaskOutputVisibilityStateResponse::Visible)
        );

        let json = serde_json::to_value(&response).expect("serialize");
        assert_eq!(json["runId"], "run-flow");
        assert_eq!(json["workspaceId"], "workspace");
        assert_eq!(json["tasks"][0]["outputVisibilityState"], "VISIBLE");
    }

    #[test]
    fn test_flow_run_list_adapter_preserves_response_shape() {
        let created_at = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let completed_at = DateTime::from_timestamp(1_700_000_020, 0).unwrap();
        let page = arco_flow::orchestration::state::RunListPage {
            runs: vec![arco_flow::orchestration::state::RunListItem {
                run_id: "run-list".to_string(),
                state: arco_flow::orchestration::state::RunStateView::Succeeded,
                created_at,
                completed_at: Some(completed_at),
                task_count: 3,
                tasks_succeeded: 2,
                tasks_failed: 1,
                parent_run_id: Some("parent-run".to_string()),
                rerun_kind: Some("FROM_FAILURE".to_string()),
            }],
            next_cursor: Some("1".to_string()),
        };

        let response = list_runs_response_from_flow(page);

        assert_eq!(response.next_cursor.as_deref(), Some("1"));
        let item = response.runs.first().expect("run list item");
        assert_eq!(item.run_id, "run-list");
        assert_eq!(item.state, RunStateResponse::Succeeded);
        assert_eq!(item.completed_at, Some(completed_at));
        assert_eq!(item.task_count, 3);
        assert_eq!(item.tasks_succeeded, 2);
        assert_eq!(item.tasks_failed, 1);
        assert_eq!(item.parent_run_id.as_deref(), Some("parent-run"));
        assert_eq!(item.rerun_kind, Some(RerunKindResponse::FromFailure));
    }

    #[test]
    fn test_flow_cancel_adapter_maps_response_and_errors() {
        let cancelled_at = DateTime::from_timestamp(1_700_000_030, 0).unwrap();
        let outcome = arco_flow::orchestration::state::CancelRunOutcome {
            run_id: "run-cancel".to_string(),
            state: arco_flow::orchestration::state::RunStateView::Cancelling,
            disposition: arco_flow::orchestration::state::CancelRunDisposition::AlreadyRequested,
        };

        let response = cancel_run_response_from_flow(outcome, cancelled_at);

        assert_eq!(response.run_id, "run-cancel");
        assert_eq!(response.state, RunStateResponse::Cancelling);
        assert_eq!(response.cancelled_at, cancelled_at);

        let not_found = api_error_from_state_service_error(
            arco_flow::orchestration::state::StateServiceError::RunNotFound {
                run_id: "missing".to_string(),
            },
        );
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);

        let terminal = api_error_from_state_service_error(
            arco_flow::orchestration::state::StateServiceError::TerminalRun {
                run_id: "done".to_string(),
                state: arco_flow::orchestration::state::RunStateView::Succeeded,
            },
        );
        assert_eq!(terminal.status(), StatusCode::CONFLICT);
        assert_eq!(terminal.code(), "CONFLICT");

        let awaiting = api_error_from_state_service_error(
            arco_flow::orchestration::state::StateServiceError::AwaitingPublication {
                run_id: "held".to_string(),
            },
        );
        assert_eq!(awaiting.status(), StatusCode::CONFLICT);
        assert_eq!(awaiting.code(), "run_awaiting_publication");

        let invalid_cursor = api_error_from_state_service_error(
            arco_flow::orchestration::state::StateServiceError::InvalidRunListCursor {
                cursor: "abc".to_string(),
            },
        );
        assert_eq!(invalid_cursor.status(), StatusCode::BAD_REQUEST);
        assert_eq!(invalid_cursor.message(), "invalid cursor");
    }

    #[test]
    fn test_parse_pagination_rejects_zero_limit() {
        let err = parse_pagination(0, None).expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            err.message(),
            format!("limit must be between 1 and {MAX_LIST_LIMIT}")
        );
    }

    #[test]
    fn test_parse_pagination_rejects_invalid_cursor() {
        let err = parse_pagination(1, Some("abc")).expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert_eq!(err.message(), "invalid cursor");
    }

    #[test]
    fn test_parse_pagination_parses_cursor() {
        let (limit, cursor) = parse_pagination(5, Some("10")).expect("parse");
        assert_eq!(limit, 5);
        assert_eq!(cursor, DecodedListCursor::LegacyOffset(10));
    }

    #[test]
    fn test_paginate_emits_opaque_keyset_cursor() {
        let items = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let (page, next_cursor) = paginate(
            &items,
            2,
            &DecodedListCursor::Start,
            |item| ListCursorKey::single(item.clone()),
            &[CursorSort::Asc],
        )
        .expect("paginate");

        assert_eq!(page, vec!["a".to_string(), "b".to_string()]);
        let next_cursor = next_cursor.expect("next cursor");
        assert_ne!(next_cursor, "2");

        let decoded = decode_list_cursor(&next_cursor).expect("decode");
        assert_eq!(decoded, DecodedListCursor::Key(ListCursorKey::single("b")));

        let (second_page, second_cursor) = paginate(
            &items,
            2,
            &decoded,
            |item| ListCursorKey::single(item.clone()),
            &[CursorSort::Asc],
        )
        .expect("resume");
        assert_eq!(second_page, vec!["c".to_string()]);
        assert_eq!(second_cursor, None);
    }

    #[test]
    fn test_paginate_keyset_cursor_resumes_after_anchor_disappears() {
        let items = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let (_, next_cursor) = paginate(
            &items,
            2,
            &DecodedListCursor::Start,
            |item| ListCursorKey::single(item.clone()),
            &[CursorSort::Asc],
        )
        .expect("paginate");
        let decoded = decode_list_cursor(&next_cursor.expect("next cursor")).expect("decode");

        let items_after_anchor_delete = vec!["a".to_string(), "c".to_string()];
        let (second_page, second_cursor) = paginate(
            &items_after_anchor_delete,
            2,
            &decoded,
            |item| ListCursorKey::single(item.clone()),
            &[CursorSort::Asc],
        )
        .expect("resume after missing anchor");

        assert_eq!(second_page, vec!["c".to_string()]);
        assert_eq!(second_cursor, None);
    }

    #[test]
    fn test_paginate_keyset_cursor_uses_descending_sort_tuple() {
        #[derive(Clone, Debug, PartialEq, Eq)]
        struct Item {
            sort_time: &'static str,
            id: &'static str,
        }

        let items = vec![
            Item {
                sort_time: "2026-06-24T12:00:00.000000000Z",
                id: "newest",
            },
            Item {
                sort_time: "2026-06-24T11:00:00.000000000Z",
                id: "middle",
            },
            Item {
                sort_time: "2026-06-24T10:00:00.000000000Z",
                id: "oldest",
            },
        ];
        let (_, next_cursor) = paginate(
            &items,
            2,
            &DecodedListCursor::Start,
            |item| cursor_key([item.sort_time.to_string(), item.id.to_string()]),
            &[CursorSort::Desc, CursorSort::Asc],
        )
        .expect("paginate");
        let decoded = decode_list_cursor(&next_cursor.expect("next cursor")).expect("decode");

        let items_after_anchor_delete = vec![
            Item {
                sort_time: "2026-06-24T12:00:00.000000000Z",
                id: "newest",
            },
            Item {
                sort_time: "2026-06-24T10:00:00.000000000Z",
                id: "oldest",
            },
        ];
        let (second_page, second_cursor) = paginate(
            &items_after_anchor_delete,
            2,
            &decoded,
            |item| cursor_key([item.sort_time.to_string(), item.id.to_string()]),
            &[CursorSort::Desc, CursorSort::Asc],
        )
        .expect("resume after missing descending anchor");

        assert_eq!(
            second_page,
            vec![Item {
                sort_time: "2026-06-24T10:00:00.000000000Z",
                id: "oldest",
            }]
        );
        assert_eq!(second_cursor, None);
    }

    #[test]
    fn test_partition_selector_filter_maps_to_response() {
        let mut filters = HashMap::new();
        filters.insert("region".to_string(), "us-*".to_string());

        let selector = PartitionSelector::Filter {
            filters: filters.clone(),
        };
        let response = map_partition_selector(&selector);
        let json = serde_json::to_value(&response).expect("serialize");

        assert_eq!(json["type"], "filter");
        assert_eq!(json["filters"]["region"], "us-*");
    }

    #[test]
    fn test_parse_partition_selector_rejects_filter_without_bounds() {
        let mut filters = HashMap::new();
        filters.insert("start".to_string(), "2025-01-01".to_string());

        let err = parse_partition_selector(PartitionSelectorRequest::Filter { filters })
            .expect_err("expected bounds validation error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert_eq!(err.message(), "filter selector requires start/end bounds");
    }

    #[test]
    fn test_parse_partition_selector_rejects_filter_with_unsupported_keys() {
        let mut filters = HashMap::new();
        filters.insert("start".to_string(), "2025-01-01".to_string());
        filters.insert("end".to_string(), "2025-01-03".to_string());
        filters.insert("region".to_string(), "us-*".to_string());

        let err = parse_partition_selector(PartitionSelectorRequest::Filter { filters })
            .expect_err("expected unsupported filter key error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            err.message(),
            "filter selector supports only start/end bounds"
        );
    }

    #[test]
    fn test_parse_partition_selector_rejects_duplicate_partition_keys() {
        let error = validate_explicit_partition_keys(&["region=s:YQ".into(), "region=s:YQ".into()])
            .expect_err("duplicate partition keys must not create duplicate runs");
        assert_eq!(error.status(), StatusCode::BAD_REQUEST);
        assert!(validate_explicit_partition_keys(&["2025-01-01".into()]).is_err());
        assert!(validate_explicit_partition_keys(&["date=d:2025-01-01".into()]).is_ok());
    }

    #[test]
    fn test_parse_partition_selector_preserves_static_range_bounds() {
        let (selector, count) = parse_partition_selector(PartitionSelectorRequest::Range {
            start: "east".to_string(),
            end: "west".to_string(),
        })
        .expect("static bounds are resolved against the manifest");
        assert_eq!(
            selector,
            PartitionSelector::Range {
                start: "east".into(),
                end: "west".into()
            }
        );
        assert_eq!(count, 0);
    }

    #[test]
    fn test_parse_partition_selector_rejects_range_with_start_after_end() {
        let err = parse_partition_selector(PartitionSelectorRequest::Range {
            start: "2025-01-10".to_string(),
            end: "2025-01-03".to_string(),
        })
        .expect_err("expected start/end ordering error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            err.message(),
            "partition selector start must be less than or equal to end"
        );
    }

    #[test]
    fn test_parse_partition_selector_counts_inclusive_range_partitions() -> Result<()> {
        let (selector, total_partitions) =
            parse_partition_selector(PartitionSelectorRequest::Range {
                start: "2025-01-01".to_string(),
                end: "2025-01-03".to_string(),
            })
            .map_err(|err| anyhow!("{err:?}"))?;

        assert_eq!(
            selector,
            PartitionSelector::Range {
                start: "2025-01-01".to_string(),
                end: "2025-01-03".to_string()
            }
        );
        assert_eq!(total_partitions, 3);
        Ok(())
    }

    #[test]
    fn test_parse_partition_selector_canonicalizes_filter_alias_bounds() -> Result<()> {
        let mut filters = HashMap::new();
        filters.insert("partition_start".to_string(), "2025-01-01".to_string());
        filters.insert("partition_end".to_string(), "2025-01-03".to_string());

        let (selector, total_partitions) =
            parse_partition_selector(PartitionSelectorRequest::Filter { filters })
                .map_err(|err| anyhow!("{err:?}"))?;

        let PartitionSelector::Filter { filters } = selector else {
            panic!("expected filter selector");
        };
        assert_eq!(filters.len(), 2);
        assert_eq!(filters.get("start"), Some(&"2025-01-01".to_string()));
        assert_eq!(filters.get("end"), Some(&"2025-01-03".to_string()));
        assert_eq!(total_partitions, 3);
        Ok(())
    }

    #[test]
    fn test_compute_backfill_fingerprint_is_deterministic_for_filter_selector() -> Result<()> {
        let mut first = HashMap::new();
        first.insert("partition_end".to_string(), "2025-01-10".to_string());
        first.insert("region".to_string(), "us-*".to_string());
        first.insert("partition_start".to_string(), "2025-01-01".to_string());

        let mut second = HashMap::new();
        second.insert("partition_start".to_string(), "2025-01-01".to_string());
        second.insert("region".to_string(), "us-*".to_string());
        second.insert("partition_end".to_string(), "2025-01-10".to_string());

        let selector_a = PartitionSelector::Filter { filters: first };
        let selector_b = PartitionSelector::Filter { filters: second };
        let asset_selection = vec!["analytics.daily".to_string()];

        let fingerprint_a = compute_backfill_fingerprint(&asset_selection, &selector_a, 10, 2)
            .map_err(|err| anyhow!("{err:?}"))?;
        let fingerprint_b = compute_backfill_fingerprint(&asset_selection, &selector_b, 10, 2)
            .map_err(|err| anyhow!("{err:?}"))?;

        assert_eq!(
            fingerprint_a, fingerprint_b,
            "fingerprint must be stable across equivalent filter map orderings"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_create_backfill_accepts_legacy_explicit_idempotency_fingerprint() -> Result<()> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct LegacyBackfillFingerprintPayload {
            asset_selection: Vec<String>,
            partitions: Vec<String>,
            chunk_size: u32,
            max_concurrent_runs: u32,
        }

        fn legacy_backfill_fingerprint(
            asset_selection: &[String],
            partitions: &[String],
            chunk_size: u32,
            max_concurrent_runs: u32,
        ) -> Result<String> {
            let payload = LegacyBackfillFingerprintPayload {
                asset_selection: asset_selection.to_vec(),
                partitions: partitions.to_vec(),
                chunk_size,
                max_concurrent_runs,
            };
            let json = serde_json::to_vec(&payload)?;
            Ok(hex::encode(Sha256::digest(&json)))
        }

        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_legacy_01".to_string(),
            idempotency_key: None,
        };

        let asset_selection = vec!["analytics.daily".to_string()];
        let partitions = vec!["2025-01-01".to_string(), "2025-01-02".to_string()];
        let legacy_fingerprint = legacy_backfill_fingerprint(&asset_selection, &partitions, 10, 2)?;
        let accepted_at = Utc::now();

        let record = BackfillIdempotencyRecord {
            idempotency_key: "legacy_idem_01".to_string(),
            backfill_id: "bf_legacy_existing".to_string(),
            accepted_event_id: "evt_legacy_existing".to_string(),
            accepted_at,
            fingerprint: legacy_fingerprint,
            input: None,
            status: BackfillIdempotencyStatus::Accepted,
        };

        let backend = state.storage_backend().map_err(|err| anyhow!("{err:?}"))?;
        let storage = ctx
            .scoped_storage(backend)
            .map_err(|err| anyhow!("{err:?}"))?;
        store_backfill_idempotency_record(&storage, &record)
            .await
            .map_err(|err| anyhow!("{err:?}"))?;

        let request = CreateBackfillRequest {
            asset_selection,
            partition_selector: PartitionSelectorRequest::Explicit { partitions },
            client_request_id: Some("legacy_idem_01".to_string()),
            chunk_size: None,
            max_concurrent_runs: None,
        };

        let response = create_backfill(
            State(state),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request),
        )
        .await
        .map_err(|err| anyhow!("{err:?}"))?;

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024).await?;
        let payload: CreateBackfillResponse = serde_json::from_slice(&body)?;
        assert_eq!(payload.backfill_id, "bf_legacy_existing");
        assert_eq!(payload.accepted_event_id, "evt_legacy_existing");
        assert_eq!(payload.accepted_at, accepted_at);
        Ok(())
    }

    async fn provision_flow_fixture(state: &AppState) {
        let storage =
            ScopedStorage::new(state.storage_backend().unwrap(), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
    }

    async fn seed_daily_backfill_manifest(state: &AppState, ctx: &RequestContext) -> Result<()> {
        let storage = ctx
            .scoped_storage(
                state
                    .storage_backend()
                    .map_err(|error| anyhow!("{error:?}"))?,
            )
            .map_err(|error| anyhow!("{error:?}"))?;
        let now = Utc::now();
        let manifest = json!({
            "manifestId": "m1", "tenantId": ctx.tenant, "workspaceId": ctx.workspace,
            "manifestVersion": "1.0", "codeVersionId": "v1", "fingerprint": "fp", "git": {},
            "assets": [{"key": {"namespace": "analytics", "name": "daily"}, "id": "daily",
                "partitioning": {"is_partitioned": true, "dimensions": [{"name": "date", "kind": "time", "granularity": "day"}]}}],
            "schedules": [], "deployedAt": now, "deployedBy": "test", "metadata": null,
        });
        storage
            .put_raw(
                &crate::paths::manifest_path("m1"),
                Bytes::from(serde_json::to_vec(&manifest)?),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                MANIFEST_LATEST_INDEX_PATH,
                Bytes::from(serde_json::to_vec(
                    &json!({"latestManifestId": "m1", "deployedAt": now}),
                )?),
                WritePrecondition::None,
            )
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_create_backfill_accepts_range_selector() -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_01".to_string(),
            idempotency_key: None,
        };
        seed_daily_backfill_manifest(&state, &ctx).await?;

        let request = CreateBackfillRequest {
            asset_selection: vec!["analytics.daily".to_string()],
            partition_selector: PartitionSelectorRequest::Range {
                start: "2025-01-01".to_string(),
                end: "2025-01-03".to_string(),
            },
            client_request_id: Some("bf_range_001".to_string()),
            chunk_size: Some(2),
            max_concurrent_runs: Some(1),
        };

        let response = create_backfill(
            State(state),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request),
        )
        .await
        .map_err(|err| anyhow!("{err:?}"))?;

        assert_eq!(response.status(), StatusCode::ACCEPTED);
        Ok(())
    }

    #[tokio::test]
    async fn test_create_backfill_accepts_filter_selector() -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_01".to_string(),
            idempotency_key: None,
        };
        seed_daily_backfill_manifest(&state, &ctx).await?;

        let mut filters = HashMap::new();
        filters.insert("start".to_string(), "2025-01-01".to_string());
        filters.insert("end".to_string(), "2025-01-03".to_string());

        let request = CreateBackfillRequest {
            asset_selection: vec!["analytics.daily".to_string()],
            partition_selector: PartitionSelectorRequest::Filter { filters },
            client_request_id: Some("bf_filter_001".to_string()),
            chunk_size: Some(2),
            max_concurrent_runs: Some(1),
        };

        let response = create_backfill(
            State(state),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request),
        )
        .await
        .map_err(|err| anyhow!("{err:?}"))?;

        assert_eq!(response.status(), StatusCode::ACCEPTED);
        Ok(())
    }

    #[tokio::test]
    async fn test_append_backfill_created_event_replays_existing_after_claim_race() -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_race_01".to_string(),
            idempotency_key: None,
        };

        let backend = state.storage_backend().map_err(|err| anyhow!("{err:?}"))?;
        let storage = ctx
            .scoped_storage(backend)
            .map_err(|err| anyhow!("{err:?}"))?;

        let partition_selector = PartitionSelector::Range {
            start: "2025-01-01".to_string(),
            end: "2025-01-03".to_string(),
        };
        let input = BackfillCreateInput {
            asset_selection: vec!["analytics.daily".to_string()],
            partition_selector: partition_selector.clone(),
            total_partitions: 3,
            chunk_size: 2,
            max_concurrent_runs: 1,
            code_version: None,
            partition_manifest: None,
        };
        let fingerprint =
            compute_backfill_fingerprint(&input.asset_selection, &partition_selector, 2, 1)
                .map_err(|err| anyhow!("{err:?}"))?;
        let accepted_at = Utc::now();

        let existing_record = BackfillIdempotencyRecord {
            idempotency_key: "bf_race_idem_01".to_string(),
            backfill_id: "bf_existing".to_string(),
            accepted_event_id: "evt_existing".to_string(),
            accepted_at,
            fingerprint: fingerprint.clone(),
            input: None,
            status: BackfillIdempotencyStatus::Accepted,
        };
        store_backfill_idempotency_record(&storage, &existing_record)
            .await
            .map_err(|err| anyhow!("{err:?}"))?;

        let replay = append_backfill_created_event(
            state.as_ref(),
            &ctx,
            &ctx.workspace,
            input,
            "bf_race_idem_01",
            &storage,
            fingerprint,
        )
        .await
        .map_err(|err| anyhow!("{err:?}"))?;

        assert_eq!(replay.backfill_id, "bf_existing");
        assert_eq!(replay.accepted_event_id, "evt_existing");
        assert_eq!(replay.accepted_at, accepted_at);

        let compactor = MicroCompactor::new(storage);
        let (_manifest, state) = compactor
            .load_state()
            .await
            .map_err(|err| anyhow!("{err:?}"))?;
        assert!(
            state.backfills.is_empty(),
            "the losing idempotency claimant must not append a distinct BackfillCreated event"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_create_backfill_retries_after_idempotency_claim_without_visible_event()
    -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let backend = Arc::new(FailLedgerPutsBackend::new());
        let storage_backend: Arc<dyn StorageBackend> = backend.clone();
        let state = Arc::new(AppState::new(config, storage_backend));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_claim_failure_01".to_string(),
            idempotency_key: None,
        };

        let request = CreateBackfillRequest {
            asset_selection: vec!["analytics.daily".to_string()],
            partition_selector: PartitionSelectorRequest::Range {
                start: "2025-01-01".to_string(),
                end: "2025-01-03".to_string(),
            },
            client_request_id: Some("bf_claim_failure_001".to_string()),
            chunk_size: Some(2),
            max_concurrent_runs: Some(1),
        };

        let storage = ctx
            .scoped_storage(state.storage_backend().map_err(|err| anyhow!("{err:?}"))?)
            .map_err(|err| anyhow!("{err:?}"))?;
        seed_daily_backfill_manifest(&state, &ctx).await?;

        backend.set_fail_ledger_puts(true);
        let first = create_backfill(
            State(Arc::clone(&state)),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request.clone()),
        )
        .await;
        assert!(
            first.is_err(),
            "initial request must fail when the ledger append is rejected"
        );

        seed_latest_manifest_code_version(&storage, &ctx, "code-v2").await?;
        backend.set_fail_ledger_puts(false);
        let replay = create_backfill(
            State(Arc::clone(&state)),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request),
        )
        .await
        .map_err(|err| anyhow!("{err:?}"))?;

        assert_eq!(replay.status(), StatusCode::ACCEPTED);
        let body = axum::body::to_bytes(replay.into_body(), 64 * 1024).await?;
        let payload: CreateBackfillResponse = serde_json::from_slice(&body)?;

        let compactor = MicroCompactor::new(storage);
        let (_manifest, state) = compactor
            .load_state()
            .await
            .map_err(|err| anyhow!("{err:?}"))?;
        assert!(
            state.backfills.contains_key(&payload.backfill_id),
            "successful replay must make the claimed BackfillCreated event visible"
        );
        let row = state
            .backfills
            .get(&payload.backfill_id)
            .expect("visible backfill");
        assert_eq!(row.code_version.as_deref(), Some("v1"));
        Ok(())
    }

    #[test]
    fn test_build_chunk_counts_index_groups_by_backfill() {
        let rows = [
            BackfillChunkRow {
                tenant_id: "tenant".to_string(),
                workspace_id: "workspace".to_string(),
                chunk_id: "bf_a:0".to_string(),
                backfill_id: "bf_a".to_string(),
                chunk_index: 0,
                partition_keys: vec!["2025-01-01".to_string()],
                run_key: "rk_a0".to_string(),
                run_id: None,
                state: ChunkState::Pending,
                row_version: "01HQ1".to_string(),
            },
            BackfillChunkRow {
                tenant_id: "tenant".to_string(),
                workspace_id: "workspace".to_string(),
                chunk_id: "bf_a:1".to_string(),
                backfill_id: "bf_a".to_string(),
                chunk_index: 1,
                partition_keys: vec!["2025-01-02".to_string()],
                run_key: "rk_a1".to_string(),
                run_id: None,
                state: ChunkState::Planned,
                row_version: "01HQ2".to_string(),
            },
            BackfillChunkRow {
                tenant_id: "tenant".to_string(),
                workspace_id: "workspace".to_string(),
                chunk_id: "bf_a:2".to_string(),
                backfill_id: "bf_a".to_string(),
                chunk_index: 2,
                partition_keys: vec!["2025-01-03".to_string()],
                run_key: "rk_a2".to_string(),
                run_id: None,
                state: ChunkState::Running,
                row_version: "01HQ3".to_string(),
            },
            BackfillChunkRow {
                tenant_id: "tenant".to_string(),
                workspace_id: "workspace".to_string(),
                chunk_id: "bf_b:0".to_string(),
                backfill_id: "bf_b".to_string(),
                chunk_index: 0,
                partition_keys: vec!["2025-01-01".to_string()],
                run_key: "rk_b0".to_string(),
                run_id: None,
                state: ChunkState::Succeeded,
                row_version: "01HQ4".to_string(),
            },
            BackfillChunkRow {
                tenant_id: "tenant".to_string(),
                workspace_id: "workspace".to_string(),
                chunk_id: "bf_b:1".to_string(),
                backfill_id: "bf_b".to_string(),
                chunk_index: 1,
                partition_keys: vec!["2025-01-02".to_string()],
                run_key: "rk_b1".to_string(),
                run_id: None,
                state: ChunkState::Failed,
                row_version: "01HQ5".to_string(),
            },
        ];

        let counts = build_chunk_counts_index(rows.iter());

        let a = counts.get("bf_a").expect("bf_a");
        assert_eq!(a.total, 3);
        assert_eq!(a.pending, 2);
        assert_eq!(a.running, 1);
        assert_eq!(a.succeeded, 0);
        assert_eq!(a.failed, 0);

        let b = counts.get("bf_b").expect("bf_b");
        assert_eq!(b.total, 2);
        assert_eq!(b.pending, 0);
        assert_eq!(b.running, 0);
        assert_eq!(b.succeeded, 1);
        assert_eq!(b.failed, 1);
    }

    #[test]
    fn test_filter_ticks_by_status() {
        let mut ticks = vec![
            ScheduleTickResponse {
                tick_id: "tick_1".to_string(),
                schedule_id: "sched".to_string(),
                scheduled_for: Utc::now(),
                asset_selection: vec![],
                status: TickStatusResponse::Triggered,
                skip_reason: None,
                error_message: None,
                run_key: None,
                run_id: None,
            },
            ScheduleTickResponse {
                tick_id: "tick_2".to_string(),
                schedule_id: "sched".to_string(),
                scheduled_for: Utc::now(),
                asset_selection: vec![],
                status: TickStatusResponse::Failed,
                skip_reason: None,
                error_message: Some("boom".to_string()),
                run_key: None,
                run_id: None,
            },
        ];

        filter_ticks_by_status(&mut ticks, Some(TickStatusResponse::Failed));

        assert_eq!(ticks.len(), 1);
        assert_eq!(ticks[0].status, TickStatusResponse::Failed);
    }

    #[test]
    fn test_request_fingerprint_is_order_independent() -> Result<()> {
        let partitioning = partitioning_spec(vec![
            time_dimension("date", Some("day")),
            static_dimension("region"),
        ]);
        let mut labels = HashMap::new();
        labels.insert("env".to_string(), "prod".to_string());
        labels.insert("team".to_string(), "infra".to_string());

        let request_a = TriggerRunRequest {
            selection: vec!["analytics.b".to_string(), "analytics.a".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![
                PartitionValue {
                    key: "date".to_string(),
                    value: "2024-01-01".to_string(),
                },
                PartitionValue {
                    key: "region".to_string(),
                    value: "us-east-1".to_string(),
                },
            ],
            partition_key: None,
            run_key: Some("daily:2024-01-01".to_string()),
            labels: labels.clone(),
        };

        let mut labels_reordered = HashMap::new();
        labels_reordered.insert("team".to_string(), "infra".to_string());
        labels_reordered.insert("env".to_string(), "prod".to_string());

        let request_b = TriggerRunRequest {
            selection: vec!["analytics.a".to_string(), "analytics.b".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![
                PartitionValue {
                    key: "region".to_string(),
                    value: "us-east-1".to_string(),
                },
                PartitionValue {
                    key: "date".to_string(),
                    value: "2024-01-01".to_string(),
                },
            ],
            partition_key: None,
            run_key: Some("daily:2024-01-01".to_string()),
            labels: labels_reordered,
        };

        let resolved_a = resolve_partition_key(&request_a, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;
        let resolved_b = resolve_partition_key(&request_b, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;
        let fingerprint_a =
            build_request_fingerprint(&request_a, &resolved_a).map_err(|err| anyhow!("{err:?}"))?;
        let fingerprint_b =
            build_request_fingerprint(&request_b, &resolved_b).map_err(|err| anyhow!("{err:?}"))?;

        assert_eq!(fingerprint_a, fingerprint_b);
        Ok(())
    }

    #[test]
    fn test_build_partition_key_canonical_string() -> Result<()> {
        let partitions = vec![
            PartitionValue {
                key: "region".to_string(),
                value: "us-east-1".to_string(),
            },
            PartitionValue {
                key: "date".to_string(),
                value: "2024-01-15".to_string(),
            },
        ];

        let partition_key = build_partition_key(&partitions).map_err(|err| anyhow!("{err:?}"))?;

        let mut pk = PartitionKey::new();
        pk.insert("region", ScalarValue::String("us-east-1".to_string()));
        pk.insert("date", ScalarValue::String("2024-01-15".to_string()));
        let expected = pk.canonical_string();

        assert_eq!(partition_key.as_deref(), Some(expected.as_str()));
        Ok(())
    }

    #[test]
    fn test_build_partition_key_rejects_invalid_partition_key() {
        let partitions = vec![PartitionValue {
            key: "Date".to_string(),
            value: "2024-01-15".to_string(),
        }];

        assert!(build_partition_key(&partitions).is_err());
    }

    #[test]
    fn test_derive_run_partitioning_spec_rejects_mismatched_root_partitioning() -> Result<()> {
        let stored_manifest = StoredManifest {
            manifest_id: Ulid::new().to_string(),
            tenant_id: "tenant".to_string(),
            workspace_id: "workspace".to_string(),
            manifest_version: "1.0".to_string(),
            code_version_id: "abc123".to_string(),
            fingerprint: "fp".to_string(),
            git: GitContext::default(),
            assets: vec![
                AssetEntry {
                    key: AssetKey {
                        namespace: "analytics".to_string(),
                        name: "users".to_string(),
                    },
                    id: "01HQXYZ123".to_string(),
                    description: String::new(),
                    owners: vec![],
                    tags: serde_json::Value::Null,
                    partitioning: json!({
                        "is_partitioned": true,
                        "dimensions": [{
                            "name": "date",
                            "kind": "time",
                            "granularity": "day"
                        }]
                    }),
                    dependencies: vec![],
                    code: serde_json::Value::Null,
                    checks: vec![],
                    execution: serde_json::Value::Null,
                    resources: serde_json::Value::Null,
                    io: serde_json::Value::Null,
                    publishes_output: true,
                    transform_fingerprint: String::new(),
                },
                AssetEntry {
                    key: AssetKey {
                        namespace: "analytics".to_string(),
                        name: "orders".to_string(),
                    },
                    id: "01HQXYZ124".to_string(),
                    description: String::new(),
                    owners: vec![],
                    tags: serde_json::Value::Null,
                    partitioning: json!({
                        "is_partitioned": true,
                        "dimensions": [{
                            "name": "date",
                            "kind": "time",
                            "granularity": "hour"
                        }]
                    }),
                    dependencies: vec![],
                    code: serde_json::Value::Null,
                    checks: vec![],
                    execution: serde_json::Value::Null,
                    resources: serde_json::Value::Null,
                    io: serde_json::Value::Null,
                    publishes_output: true,
                    transform_fingerprint: String::new(),
                },
            ],
            schedules: vec![],
            deployed_at: Utc::now(),
            deployed_by: "test".to_string(),
            metadata: serde_json::Value::Null,
        };

        let manifest_context =
            build_manifest_context(&stored_manifest).map_err(|err| anyhow!("{err:?}"))?;
        let root_assets = vec![
            arco_flow::orchestration::canonicalize_asset_key("analytics/users")
                .map_err(anyhow::Error::msg)?,
            arco_flow::orchestration::canonicalize_asset_key("analytics/orders")
                .map_err(anyhow::Error::msg)?,
        ];

        let err =
            derive_run_partitioning_spec(&root_assets, &manifest_context.partitioning_specs, true)
                .expect_err("expected error");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert!(err.message().contains("identical partitioning"));
        Ok(())
    }

    async fn frozen_trigger_fixture() -> Result<(
        Arc<FailLedgerPutsBackend>,
        Arc<AppState>,
        RequestContext,
        ScopedStorage,
        TriggerRunRequest,
    )> {
        let backend = Arc::new(FailLedgerPutsBackend::new());
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::new(config, backend.clone()));
        provision_flow_fixture(&state).await;
        let ctx = RequestContext {
            tenant: "tenant".into(),
            workspace: "workspace".into(),
            user_id: Some("user@example.com".into()),
            groups: vec![],
            request_id: "frozen-plan".into(),
            idempotency_key: None,
        };
        let storage = ctx.scoped_storage(state.storage_backend()?)?;
        seed_latest_manifest_code_version(&storage, &ctx, "manifest-a").await?;
        let index: LatestManifestIndex =
            serde_json::from_slice(&storage.get_raw(MANIFEST_LATEST_INDEX_PATH).await?)?;
        let path = crate::paths::manifest_path(&index.latest_manifest_id);
        let mut manifest: StoredManifest = serde_json::from_slice(&storage.get_raw(&path).await?)?;
        manifest.assets[0].code = json!({"artifact": "sha256:code-a", "entrypoint": "compute"});
        manifest.assets[0].execution = json!({"payload": {"sql": "select :value", "parameters": {"value": {"type": "int64", "value": 7}}}});
        manifest.assets[0].resources = json!({"memoryBytes": 4096, "timeoutSeconds": 30});
        manifest.assets[0].io =
            json!({"inputs": [{"snapshotId": "input-a", "checksumSha256": "input-hash"}]});
        storage
            .put_raw(
                &path,
                Bytes::from(serde_json::to_vec(&manifest)?),
                WritePrecondition::None,
            )
            .await?;
        let request = TriggerRunRequest {
            selection: vec!["analytics.daily".into()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            run_key: Some("frozen-intent".into()),
            labels: HashMap::new(),
        };
        Ok((backend, state, ctx, storage, request))
    }

    #[tokio::test]
    async fn computation_only_manifest_freezes_task_requirement() -> Result<()> {
        let (backend, state, ctx, storage, request) = frozen_trigger_fixture().await?;
        let index: LatestManifestIndex =
            serde_json::from_slice(&storage.get_raw(MANIFEST_LATEST_INDEX_PATH).await?)?;
        let path = crate::paths::manifest_path(&index.latest_manifest_id);
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&storage.get_raw(&path).await?)?;
        manifest["assets"][0]["publishesOutput"] = json!(false);
        storage
            .put_raw(
                &path,
                Bytes::from(serde_json::to_vec(&manifest)?),
                WritePrecondition::None,
            )
            .await?;
        backend.set_fail_ledger_puts(true);
        assert!(
            trigger_run(
                State(state.clone()),
                ctx.clone(),
                Path(ctx.workspace.clone()),
                Json(request.clone())
            )
            .await
            .is_err()
        );
        backend.set_fail_ledger_puts(false);
        let reservation = get_reservation(&storage, "frozen-intent")
            .await?
            .expect("reservation");
        let plan = load_reserved_plan(&storage, &reservation)
            .await
            .map_err(|e| anyhow!("{e:?}"))?;
        let OrchestrationEventData::PlanCreated { tasks, .. } = &plan.events[1].data else {
            panic!("missing plan")
        };
        assert!(!tasks[0].requires_visible_output);
        seed_latest_manifest_code_version(&storage, &ctx, "manifest-b").await?;
        trigger_run(
            State(state),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request),
        )
        .await
        .map_err(|e| anyhow!("{e:?}"))?;
        let (_, folded) = MicroCompactor::new(storage).load_state().await?;
        let task = folded
            .tasks
            .get(&(reservation.run_id, "analytics.daily".into()))
            .expect("recovered task");
        assert!(!task.requires_visible_output);
        let by_key = HashMap::from([("analytics.daily".to_string(), task.clone())]);
        let selected = BTreeSet::from(["analytics.daily".to_string()]);
        let rerun = task_defs_for_rerun(&by_key, &selected, &HashMap::new());
        assert!(!rerun[0].requires_visible_output);
        Ok(())
    }

    #[tokio::test]
    async fn accepted_trigger_recovers_manifest_a_after_deployment_b() -> Result<()> {
        for partial_publication in [false, true] {
            let (backend, state, ctx, storage, request) = frozen_trigger_fixture().await?;
            backend.set_fail_ledger_puts(true);
            assert!(
                trigger_run(
                    State(state.clone()),
                    ctx.clone(),
                    Path(ctx.workspace.clone()),
                    Json(request.clone())
                )
                .await
                .is_err()
            );
            let reserved = get_reservation(&storage, "frozen-intent")
                .await?
                .expect("accepted reservation");
            backend.set_fail_ledger_puts(false);
            if partial_publication {
                let accepted = load_reserved_plan(&storage, &reserved)
                    .await
                    .map_err(|e| anyhow!("{e:?}"))?;
                let mut events = accepted
                    .publication_events(reserved.accepted_plan_sha256.as_deref().expect("binding"));
                events.truncate(1);
                append_events_and_compact(&state.config, storage.clone(), events, None)
                    .await
                    .map_err(|e| anyhow!("{e:?}"))?;
            }
            seed_latest_manifest_code_version(&storage, &ctx, "manifest-b").await?;
            let restarted = Arc::new(AppState::new(state.config.clone(), backend));
            let response = trigger_run(
                State(restarted),
                ctx.clone(),
                Path(ctx.workspace.clone()),
                Json(request),
            )
            .await
            .map_err(|e| anyhow!("{e:?}"))?
            .into_response();
            assert_eq!(response.status(), StatusCode::OK);
            let (_, folded) = MicroCompactor::new(storage.clone()).load_state().await?;
            let run = folded.runs.get(&reserved.run_id).expect("recovered run");
            assert_eq!(run.code_version.as_deref(), Some("manifest-a"));
            let row = folded
                .tasks
                .get(&(reserved.run_id.clone(), "analytics.daily".into()))
                .expect("recovered task");
            let mut envelope =
                arco_flow::orchestration::worker_contract::dispatch_envelope_for_attempt(
                    arco_flow::orchestration::worker_contract::DispatchEnvelopeSpec {
                        tenant_id: ctx.tenant.clone(),
                        workspace_id: ctx.workspace.clone(),
                        run_id: run.run_id.clone(),
                        task_key: row.task_key.clone(),
                        attempt: 1,
                        attempt_id: "attempt-a".into(),
                        dispatch_id: "dispatch-a".into(),
                        worker_queue: "default-queue".into(),
                        callback_base_url: "http://localhost".into(),
                        task_token: "test".into(),
                        token_expires_at: Utc::now(),
                    },
                    Some(row),
                );
            arco_flow::orchestration::accepted_plan::populate_accepted_payload(
                &storage,
                run,
                &mut envelope,
            )
            .await?;
            assert_eq!(
                envelope.payload["asset"]["code"]["artifact"],
                "sha256:code-a"
            );
            assert_eq!(
                envelope.payload["asset"]["execution"]["payload"]["parameters"]["value"]["value"],
                7
            );
            assert_eq!(
                envelope.payload["asset"]["io"]["inputs"][0]["snapshotId"],
                "input-a"
            );
            assert_eq!(envelope.payload["asset"]["resources"]["memoryBytes"], 4096);
        }
        Ok(())
    }

    #[tokio::test]
    async fn accepted_trigger_blocks_missing_corrupt_and_legacy_proof() -> Result<()> {
        for failure in [
            "missing-plan",
            "corrupt-plan",
            "corrupt-manifest",
            "legacy-reservation",
        ] {
            let (backend, state, ctx, storage, request) = frozen_trigger_fixture().await?;
            backend.set_fail_ledger_puts(true);
            assert!(
                trigger_run(
                    State(state.clone()),
                    ctx.clone(),
                    Path(ctx.workspace.clone()),
                    Json(request.clone())
                )
                .await
                .is_err()
            );
            backend.set_fail_ledger_puts(false);
            let mut reserved = get_reservation(&storage, "frozen-intent")
                .await?
                .expect("reservation");
            let accepted = load_reserved_plan(&storage, &reserved)
                .await
                .map_err(|e| anyhow!("{e:?}"))?;
            let path = format!("accepted_plans/{}.json", reserved.plan_id);
            match failure {
                "missing-plan" => {
                    storage.delete(&path).await?;
                }
                "corrupt-plan" => {
                    storage
                        .put_raw(&path, Bytes::from_static(b"{}"), WritePrecondition::None)
                        .await?;
                }
                "corrupt-manifest" => {
                    let path = crate::paths::manifest_path(
                        &accepted.manifest.expect("manifest").manifest_id,
                    );
                    storage
                        .put_raw(&path, Bytes::from_static(b"{}"), WritePrecondition::None)
                        .await?;
                }
                _ => {
                    reserved.accepted_plan_sha256 = None;
                    storage
                        .put_raw(
                            &reservation_path(&reserved.run_key),
                            Bytes::from(serde_json::to_vec(&reserved)?),
                            WritePrecondition::None,
                        )
                        .await?;
                }
            }
            seed_latest_manifest_code_version(&storage, &ctx, "manifest-b").await?;
            let response = trigger_run(
                State(state),
                ctx.clone(),
                Path(ctx.workspace.clone()),
                Json(request),
            )
            .await;
            assert!(response.is_err(), "{failure} must block recovery");
            let (_, folded) = MicroCompactor::new(storage).load_state().await?;
            assert!(
                folded.runs.is_empty(),
                "{failure} must not rebuild from latest manifest"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn accepted_trigger_concurrent_replay_reconciles_one_identity_and_conflicts_on_changes()
    -> Result<()> {
        let (_, state, ctx, storage, request) = frozen_trigger_fixture().await?;
        let (left, right) = tokio::join!(
            trigger_run(
                State(state.clone()),
                ctx.clone(),
                Path(ctx.workspace.clone()),
                Json(request.clone())
            ),
            trigger_run(
                State(state.clone()),
                ctx.clone(),
                Path(ctx.workspace.clone()),
                Json(request.clone())
            )
        );
        let left = left.map_err(|e| anyhow!("{e:?}"))?.into_response();
        let right = right.map_err(|e| anyhow!("{e:?}"))?.into_response();
        let left: TriggerRunResponse =
            serde_json::from_slice(&axum::body::to_bytes(left.into_body(), 4096).await?)?;
        let right: TriggerRunResponse =
            serde_json::from_slice(&axum::body::to_bytes(right.into_body(), 4096).await?)?;
        assert_eq!(left.run_id, right.run_id);
        assert_eq!(left.plan_id, right.plan_id);
        let (_, folded) = MicroCompactor::new(storage).load_state().await?;
        assert_eq!(folded.runs.len(), 1);
        let mut changed = request;
        changed
            .labels
            .insert("changed-intent".into(), "true".into());
        assert!(
            trigger_run(
                State(state),
                ctx.clone(),
                Path(ctx.workspace.clone()),
                Json(changed)
            )
            .await
            .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_trigger_run_reemits_when_reservation_exists() -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_01".to_string(),
            idempotency_key: None,
        };

        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            run_key: Some("daily:2024-01-01".to_string()),
            labels: HashMap::new(),
        };

        let backend = state.storage_backend()?;
        let storage = ctx.scoped_storage(backend)?;

        let manifest_id = Ulid::new().to_string();
        let stored_manifest = StoredManifest {
            manifest_id: manifest_id.clone(),
            tenant_id: ctx.tenant.clone(),
            workspace_id: ctx.workspace.clone(),
            manifest_version: "1.0".to_string(),
            code_version_id: "abc123".to_string(),
            fingerprint: "fp".to_string(),
            git: GitContext::default(),
            assets: vec![AssetEntry {
                key: AssetKey {
                    namespace: "analytics".to_string(),
                    name: "users".to_string(),
                },
                id: "01HQXYZ123".to_string(),
                description: String::new(),
                owners: vec![],
                tags: serde_json::Value::Null,
                partitioning: serde_json::Value::Null,
                dependencies: vec![],
                code: serde_json::Value::Null,
                checks: vec![],
                execution: serde_json::Value::Null,
                resources: serde_json::Value::Null,
                io: serde_json::Value::Null,
                publishes_output: true,
                transform_fingerprint: String::new(),
            }],
            schedules: vec![],
            deployed_at: Utc::now(),
            deployed_by: "test".to_string(),
            metadata: serde_json::Value::Null,
        };

        let manifest_path = crate::paths::manifest_path(&manifest_id);
        storage
            .put_raw(
                &manifest_path,
                Bytes::from(serde_json::to_vec(&stored_manifest)?),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                MANIFEST_LATEST_INDEX_PATH,
                Bytes::from(serde_json::to_vec(&LatestManifestIndex {
                    latest_manifest_id: manifest_id,
                    deployed_at: stored_manifest.deployed_at,
                })?),
                WritePrecondition::None,
            )
            .await?;

        let partitioning = PartitioningSpec::default();
        let resolved_partition_key = resolve_partition_key(&request, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;
        let mut reservation = RunKeyReservation {
            run_key: "daily:2024-01-01".to_string(),
            run_id: Ulid::new().to_string(),
            plan_id: Ulid::new().to_string(),
            event_id: Ulid::new().to_string(),
            plan_event_id: Some(Ulid::new().to_string()),
            request_fingerprint: Some({
                let (primary, variants) =
                    build_request_fingerprint_variants(&request, &resolved_partition_key)
                        .map_err(|err| anyhow!("{err:?}"))?;
                variants
                    .into_iter()
                    .find(|fp| fp != &primary)
                    .unwrap_or(primary)
            }),
            accepted_plan_sha256: None,
            created_at: Utc::now(),
        };

        let context = load_run_plan_context(&storage, &request)
            .await
            .map_err(|e| anyhow!("{e:?}"))?;
        let tasks = build_task_defs_for_request(
            &context,
            &request,
            resolved_partition_key.canonical(),
            None,
        )
        .map_err(|e| anyhow!("{e:?}"))?;
        let accepted = arco_flow::orchestration::accepted_plan::AcceptedRunPlan {
            version: 1,
            manifest: Some(context.accepted_manifest),
            native_delta: None,
            task_payloads: context.task_payloads,
            events: build_run_events(
                &ctx.tenant,
                &ctx.workspace,
                user_id_for_events(&ctx),
                &reservation.run_id,
                &reservation.plan_id,
                Some(reservation.run_key.clone()),
                request.labels.clone(),
                Some("abc123".into()),
                context.root_assets,
                tasks,
                Some(&RunEventOverrides {
                    run_event_id: reservation.event_id.clone(),
                    plan_event_id: reservation.plan_event_id.clone().expect("plan event"),
                    created_at: reservation.created_at,
                }),
            ),
        };
        reservation.accepted_plan_sha256 = Some(
            accepted
                .persist(&storage, &reservation.run_id, &reservation.plan_id)
                .await?,
        );

        let reserved =
            reserve_run_key(&storage, &reservation, FingerprintPolicy::lenient()).await?;
        assert!(matches!(reserved, ReservationResult::Reserved));

        let response = trigger_run(
            State(state.clone()),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request.clone()),
        )
        .await
        .map_err(|err| anyhow!("{err:?}"))?
        .into_response();

        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), 1024).await?;
        let payload: TriggerRunResponse = serde_json::from_slice(&body)?;

        assert_eq!(payload.run_id, reservation.run_id);
        assert_eq!(payload.plan_id, reservation.plan_id);
        assert!(!payload.created);

        let mut run_event = OrchestrationEvent::new(
            &ctx.tenant,
            &ctx.workspace,
            OrchestrationEventData::RunTriggered {
                run_id: reservation.run_id.clone(),
                plan_id: reservation.plan_id.clone(),
                trigger: TriggerInfo::Manual {
                    user_id: user_id_for_events(&ctx),
                },
                root_assets: vec!["analytics.users".to_string()],
                run_key: Some(reservation.run_key.clone()),
                labels: request.labels.clone(),
                code_version: Some("abc123".to_string()),
            },
        );
        apply_event_metadata(
            &mut run_event,
            &reservation.event_id,
            reservation.created_at,
        );
        let run_path = LedgerWriter::event_path(&run_event);
        let run_bytes = storage.get_raw(&run_path).await?;
        let stored_run: OrchestrationEvent = serde_json::from_slice(&run_bytes)?;
        assert_eq!(stored_run.event_id, reservation.event_id);
        assert_eq!(stored_run.event_type, "RunTriggered");
        let OrchestrationEventData::RunTriggered { code_version, .. } = stored_run.data else {
            panic!("expected RunTriggered event");
        };
        assert_eq!(code_version.as_deref(), Some("abc123"));

        let plan_event_id = reservation.plan_event_id.clone().expect("plan_event_id");
        let mut plan_event = OrchestrationEvent::new(
            &ctx.tenant,
            &ctx.workspace,
            OrchestrationEventData::PlanCreated {
                run_id: reservation.run_id.clone(),
                plan_id: reservation.plan_id.clone(),
                tasks: {
                    let graph = arco_flow::orchestration::AssetGraph::new();
                    let options = arco_flow::orchestration::SelectionOptions {
                        include_upstream: request.include_upstream,
                        include_downstream: request.include_downstream,
                    };
                    arco_flow::orchestration::build_task_defs_for_selection(
                        &graph,
                        &request.selection,
                        options,
                        resolved_partition_key.canonical.as_deref(),
                    )
                    .map_err(|err| anyhow!("{err}"))?
                },
            },
        );
        apply_event_metadata(&mut plan_event, &plan_event_id, reservation.created_at);
        let plan_path = LedgerWriter::event_path(&plan_event);
        let plan_bytes = storage.get_raw(&plan_path).await?;
        let stored_plan: OrchestrationEvent = serde_json::from_slice(&plan_bytes)?;
        assert_eq!(stored_plan.event_id, plan_event_id);
        assert_eq!(stored_plan.event_type, "PlanCreated");

        Ok(())
    }

    #[tokio::test]
    async fn test_trigger_run_uses_idempotency_header_when_run_key_is_absent() -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_01".to_string(),
            idempotency_key: Some("trigger-header-key-01".to_string()),
        };

        let backend = state.storage_backend()?;
        let storage = ctx.scoped_storage(backend)?;
        seed_latest_manifest_code_version(&storage, &ctx, "abc123").await?;

        let request = TriggerRunRequest {
            selection: vec!["analytics/daily".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            run_key: None,
            labels: HashMap::new(),
        };

        let first = trigger_run(
            State(state.clone()),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request.clone()),
        )
        .await
        .map_err(|err| anyhow!("{err:?}"))?
        .into_response();
        assert_eq!(first.status(), StatusCode::CREATED);

        let first_body = axum::body::to_bytes(first.into_body(), 1024).await?;
        let first_payload: TriggerRunResponse = serde_json::from_slice(&first_body)?;

        let second = trigger_run(
            State(state),
            RequestContext {
                request_id: "req_02".to_string(),
                ..ctx
            },
            Path("workspace".to_string()),
            Json(request),
        )
        .await
        .map_err(|err| anyhow!("{err:?}"))?
        .into_response();
        assert_eq!(second.status(), StatusCode::OK);

        let second_body = axum::body::to_bytes(second.into_body(), 1024).await?;
        let wire: serde_json::Value = serde_json::from_slice(&second_body)?;
        assert!(wire.get("stateUnavailable").is_none());
        let second_payload: TriggerRunResponse = serde_json::from_slice(&second_body)?;

        assert_eq!(second_payload.run_id, first_payload.run_id);
        assert_eq!(second_payload.plan_id, first_payload.plan_id);
        assert!(!second_payload.created);

        let reservation = get_reservation(&storage, "trigger-header-key-01")
            .await?
            .expect("reservation stored under Idempotency-Key");
        assert_eq!(reservation.run_id, first_payload.run_id);

        Ok(())
    }

    #[tokio::test]
    async fn test_trigger_run_rejects_overlong_idempotency_header_when_run_key_is_absent()
    -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;
        let overlong_key = "x".repeat(MAX_RUN_KEY_LEN + 1);

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_01".to_string(),
            idempotency_key: Some(overlong_key.clone()),
        };

        let storage = ctx.scoped_storage(state.storage_backend()?)?;
        seed_latest_manifest_code_version(&storage, &ctx, "abc123").await?;

        let request = TriggerRunRequest {
            selection: vec!["analytics/daily".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            run_key: None,
            labels: HashMap::new(),
        };

        let result = trigger_run(
            State(state.clone()),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request),
        )
        .await;

        let Err(err) = result else {
            panic!("expected overlong Idempotency-Key to be rejected");
        };
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert!(err.message().contains("runKey exceeds max length"));

        let reservation = get_reservation(&storage, &overlong_key).await?;
        assert!(reservation.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_trigger_run_normalizes_reserve_run_key_fingerprint_mismatch_for_equivalent_variants()
    -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_01".to_string(),
            idempotency_key: None,
        };

        let partitions = vec![
            PartitionValue {
                key: "region".to_string(),
                value: "us-east-1".to_string(),
            },
            PartitionValue {
                key: "date".to_string(),
                value: "2024-01-15".to_string(),
            },
        ];

        let request = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions,
            partition_key: None,
            run_key: Some("daily:2024-01-15".to_string()),
            labels: HashMap::new(),
        };

        let partitioning = partitioning_spec(vec![
            time_dimension("date", Some("day")),
            static_dimension("region"),
        ]);
        let resolved_partition_key = resolve_partition_key(&request, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;
        let (primary, variants) =
            build_request_fingerprint_variants(&request, &resolved_partition_key)
                .map_err(|err| anyhow!("{err:?}"))?;
        let legacy = variants
            .iter()
            .find(|fp| *fp != &primary)
            .cloned()
            .expect("expected legacy fingerprint variant");

        let backend = state.storage_backend()?;
        let storage = ctx.scoped_storage(backend)?;

        let run_key = request.run_key.clone().expect("run_key");

        let legacy_reservation = RunKeyReservation {
            run_key: run_key.clone(),
            run_id: Ulid::new().to_string(),
            plan_id: Ulid::new().to_string(),
            event_id: Ulid::new().to_string(),
            plan_event_id: Some(Ulid::new().to_string()),
            request_fingerprint: Some(legacy),
            accepted_plan_sha256: None,
            created_at: Utc::now(),
        };

        let reserved =
            reserve_run_key(&storage, &legacy_reservation, FingerprintPolicy::lenient()).await?;
        assert!(matches!(reserved, ReservationResult::Reserved));

        let new_reservation = RunKeyReservation {
            run_key: run_key.clone(),
            run_id: Ulid::new().to_string(),
            plan_id: Ulid::new().to_string(),
            event_id: Ulid::new().to_string(),
            plan_event_id: Some(Ulid::new().to_string()),
            request_fingerprint: Some(primary),
            accepted_plan_sha256: None,
            created_at: Utc::now(),
        };

        let result =
            reserve_run_key(&storage, &new_reservation, FingerprintPolicy::lenient()).await?;
        assert!(matches!(
            result,
            ReservationResult::FingerprintMismatch { .. }
        ));

        let normalized = normalize_trigger_run_reservation_result(result, &variants);
        assert!(matches!(normalized, ReservationResult::AlreadyExists(_)));

        Ok(())
    }

    #[tokio::test]
    async fn test_trigger_run_conflicts_on_fingerprint_mismatch() -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_01".to_string(),
            idempotency_key: None,
        };

        let request_a = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            run_key: Some("daily:2024-01-01".to_string()),
            labels: HashMap::new(),
        };

        let request_b = TriggerRunRequest {
            selection: vec!["analytics/orders".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            run_key: Some("daily:2024-01-01".to_string()),
            labels: HashMap::new(),
        };

        let backend = state.storage_backend()?;
        let storage = ctx.scoped_storage(backend)?;
        let partitioning = PartitioningSpec::default();
        let resolved_a = resolve_partition_key(&request_a, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;

        let reservation = RunKeyReservation {
            run_key: "daily:2024-01-01".to_string(),
            run_id: Ulid::new().to_string(),
            plan_id: Ulid::new().to_string(),
            event_id: Ulid::new().to_string(),
            plan_event_id: Some(Ulid::new().to_string()),
            request_fingerprint: Some(
                build_request_fingerprint(&request_a, &resolved_a)
                    .map_err(|err| anyhow!("{err:?}"))?,
            ),
            accepted_plan_sha256: None,
            created_at: Utc::now(),
        };

        let reserved =
            reserve_run_key(&storage, &reservation, FingerprintPolicy::lenient()).await?;
        assert!(matches!(reserved, ReservationResult::Reserved));

        let response = match trigger_run(
            State(state.clone()),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request_b),
        )
        .await
        {
            Ok(_) => panic!("expected conflict for mismatched run_key payload"),
            Err(err) => err.into_response(),
        };

        assert_eq!(response.status(), StatusCode::CONFLICT);
        Ok(())
    }

    #[tokio::test]
    async fn test_trigger_run_falls_back_to_scan_when_index_points_to_missing_manifest()
    -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_01".to_string(),
            idempotency_key: None,
        };

        let backend = state.storage_backend()?;
        let storage = ctx.scoped_storage(backend)?;

        let manifest_id = Ulid::new().to_string();
        let stored_manifest = StoredManifest {
            manifest_id: manifest_id.clone(),
            tenant_id: ctx.tenant.clone(),
            workspace_id: ctx.workspace.clone(),
            manifest_version: "1.0".to_string(),
            code_version_id: "abc123".to_string(),
            fingerprint: "fp".to_string(),
            git: GitContext::default(),
            assets: vec![AssetEntry {
                key: AssetKey {
                    namespace: "analytics".to_string(),
                    name: "orders".to_string(),
                },
                id: "01HQXYZ123".to_string(),
                description: String::new(),
                owners: vec![],
                tags: serde_json::Value::Null,
                partitioning: serde_json::Value::Null,
                dependencies: vec![],
                code: serde_json::Value::Null,
                checks: vec![],
                execution: serde_json::Value::Null,
                resources: serde_json::Value::Null,
                io: serde_json::Value::Null,
                publishes_output: true,
                transform_fingerprint: String::new(),
            }],
            schedules: vec![],
            deployed_at: Utc::now(),
            deployed_by: "test".to_string(),
            metadata: serde_json::Value::Null,
        };

        let manifest_path = crate::paths::manifest_path(&manifest_id);
        storage
            .put_raw(
                &manifest_path,
                Bytes::from(serde_json::to_vec(&stored_manifest)?),
                WritePrecondition::None,
            )
            .await?;

        storage
            .put_raw(
                MANIFEST_LATEST_INDEX_PATH,
                Bytes::from(serde_json::to_vec(&LatestManifestIndex {
                    latest_manifest_id: "missing".to_string(),
                    deployed_at: stored_manifest.deployed_at,
                })?),
                WritePrecondition::None,
            )
            .await?;

        let request = TriggerRunRequest {
            selection: vec!["analytics/orders".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            run_key: None,
            labels: HashMap::new(),
        };

        let response = trigger_run(
            State(state),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request),
        )
        .await
        .map_err(|err| anyhow!("{err:?}"))?
        .into_response();

        assert_eq!(response.status(), StatusCode::CREATED);
        Ok(())
    }

    #[tokio::test]
    async fn test_backfill_run_key_updates_missing_fingerprint() -> Result<()> {
        let cutoff = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let config = crate::config::Config {
            debug: true,
            run_key_fingerprint_cutoff: Some(cutoff),
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_01".to_string(),
            idempotency_key: None,
        };

        let request = RunKeyBackfillRequest {
            run_key: "daily:2024-01-01".to_string(),
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            labels: HashMap::new(),
        };

        let fingerprint_request = TriggerRunRequest {
            selection: request.selection.clone(),
            include_upstream: request.include_upstream,
            include_downstream: request.include_downstream,
            partitions: request.partitions.clone(),
            partition_key: None,
            run_key: Some(request.run_key.clone()),
            labels: request.labels.clone(),
        };
        let partitioning = PartitioningSpec::default();
        let resolved = resolve_partition_key(&fingerprint_request, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;
        let expected_fingerprint = build_request_fingerprint(&fingerprint_request, &resolved)
            .map_err(|err| anyhow!("{err:?}"))?;

        let backend = state.storage_backend()?;
        let storage = ctx.scoped_storage(backend)?;

        let reservation = RunKeyReservation {
            run_key: request.run_key.clone(),
            run_id: Ulid::new().to_string(),
            plan_id: Ulid::new().to_string(),
            event_id: Ulid::new().to_string(),
            plan_event_id: Some(Ulid::new().to_string()),
            request_fingerprint: None,
            accepted_plan_sha256: None,
            created_at: cutoff - Duration::hours(1),
        };

        let reserved =
            reserve_run_key(&storage, &reservation, FingerprintPolicy::lenient()).await?;
        assert!(matches!(reserved, ReservationResult::Reserved));

        let response = backfill_run_key(
            State(state.clone()),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request),
        )
        .await
        .map_err(|err| anyhow!("{err:?}"))?
        .into_response();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024).await?;
        let payload: RunKeyBackfillResponse = serde_json::from_slice(&body)?;
        assert!(payload.updated);
        assert_eq!(payload.request_fingerprint, expected_fingerprint);

        let updated = get_reservation(&storage, &payload.run_key).await?.unwrap();
        assert_eq!(updated.request_fingerprint, Some(expected_fingerprint));

        Ok(())
    }

    #[tokio::test]
    async fn test_backfill_run_key_conflicts_on_mismatch() -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;

        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_01".to_string(),
            idempotency_key: None,
        };

        let request_a = TriggerRunRequest {
            selection: vec!["analytics/users".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            run_key: Some("daily:2024-01-01".to_string()),
            labels: HashMap::new(),
        };

        let request_b = RunKeyBackfillRequest {
            run_key: "daily:2024-01-01".to_string(),
            selection: vec!["analytics/orders".to_string()],
            include_upstream: false,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            labels: HashMap::new(),
        };

        let backend = state.storage_backend()?;
        let storage = ctx.scoped_storage(backend)?;
        let partitioning = PartitioningSpec::default();
        let resolved_a = resolve_partition_key(&request_a, &partitioning, None)
            .map_err(|err| anyhow!("{err:?}"))?;

        let reservation = RunKeyReservation {
            run_key: "daily:2024-01-01".to_string(),
            run_id: Ulid::new().to_string(),
            plan_id: Ulid::new().to_string(),
            event_id: Ulid::new().to_string(),
            plan_event_id: Some(Ulid::new().to_string()),
            request_fingerprint: Some(
                build_request_fingerprint(&request_a, &resolved_a)
                    .map_err(|err| anyhow!("{err:?}"))?,
            ),
            accepted_plan_sha256: None,
            created_at: Utc::now(),
        };

        let reserved =
            reserve_run_key(&storage, &reservation, FingerprintPolicy::lenient()).await?;
        assert!(matches!(reserved, ReservationResult::Reserved));

        let response = match backfill_run_key(
            State(state.clone()),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request_b),
        )
        .await
        {
            Ok(_) => panic!("expected conflict for mismatched fingerprint"),
            Err(err) => err.into_response(),
        };

        assert_eq!(response.status(), StatusCode::CONFLICT);
        Ok(())
    }

    use arco_flow::orchestration::events::TaskOutcome;

    fn partition_scope_asset(
        name: &str,
        partitioning: serde_json::Value,
        upstream: Option<&str>,
    ) -> AssetEntry {
        AssetEntry {
            key: AssetKey {
                namespace: "scope".to_string(),
                name: name.to_string(),
            },
            id: format!("01HQSCOPE{name}"),
            description: String::new(),
            owners: vec![],
            tags: serde_json::Value::Null,
            partitioning,
            dependencies: upstream
                .map(|upstream| crate::routes::manifests::AssetDependency {
                    upstream_key: AssetKey {
                        namespace: "scope".to_string(),
                        name: upstream.to_string(),
                    },
                    parameter_name: String::new(),
                    mapping: String::new(),
                })
                .into_iter()
                .collect(),
            code: serde_json::Value::Null,
            checks: vec![],
            execution: serde_json::Value::Null,
            resources: serde_json::Value::Null,
            io: serde_json::Value::Null,
            publishes_output: true,
            transform_fingerprint: String::new(),
        }
    }

    /// Folds one terminal attempt for `task_key` as the callback handler
    /// would: the finished event carries the task row's partition key.
    async fn fold_terminal_attempt(
        state: &AppState,
        storage: &ScopedStorage,
        ctx: &RequestContext,
        run_id: &str,
        task_key: &str,
        outcome: TaskOutcome,
    ) -> Result<()> {
        let (_, folded) = MicroCompactor::new(storage.clone()).load_state().await?;
        let row = folded
            .tasks
            .get(&(run_id.to_string(), task_key.to_string()))
            .ok_or_else(|| anyhow!("missing task {task_key}"))?
            .clone();
        let attempt = row.max_attempts;
        let attempt_id = Ulid::new().to_string();
        let mut events = vec![
            OrchestrationEvent::new(
                &ctx.tenant,
                &ctx.workspace,
                OrchestrationEventData::TaskStarted {
                    run_id: run_id.to_string(),
                    task_key: task_key.to_string(),
                    attempt,
                    attempt_id: attempt_id.clone(),
                    worker_id: "worker".to_string(),
                },
            ),
            OrchestrationEvent::new(
                &ctx.tenant,
                &ctx.workspace,
                OrchestrationEventData::TaskFinished {
                    run_id: run_id.to_string(),
                    task_key: task_key.to_string(),
                    attempt,
                    attempt_id,
                    worker_id: "worker".to_string(),
                    outcome,
                    materialization_id: None,
                    error_message: (outcome == TaskOutcome::Failed).then(|| "boom".to_string()),
                    output: None,
                    error: None,
                    metrics: None,
                    cancelled_during_phase: None,
                    partial_progress_json: None,
                    asset_key: row.asset_key.clone(),
                    partition_key: row.partition_key.clone(),
                    code_version: None,
                },
            ),
        ];
        let mut ids = ulid::Generator::new();
        let base = std::time::SystemTime::now() + std::time::Duration::from_secs(5);
        for (index, event) in events.iter_mut().enumerate() {
            event.event_id = ids
                .generate_from_datetime(
                    base + std::time::Duration::from_millis(u64::try_from(index)?),
                )
                .map_err(|e| anyhow!("{e}"))?
                .to_string();
        }
        append_events_and_compact(&state.config, storage.clone(), events, None)
            .await
            .map_err(|e| anyhow!("{e:?}"))?;
        Ok(())
    }

    /// Workspace whose deployed manifest has an unpartitioned `src`, a
    /// region-partitioned `totals` over it, a daily-partitioned `daily`, and a
    /// region-partitioned `mixed` over `daily`.
    async fn partition_scope_fixture(
        partition_time_string_cutoff: Option<DateTime<Utc>>,
    ) -> Result<(Arc<AppState>, RequestContext, ScopedStorage)> {
        let config = crate::config::Config {
            debug: true,
            partition_time_string_cutoff,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        provision_flow_fixture(&state).await;
        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_scope".to_string(),
            idempotency_key: None,
        };
        let backend = state.storage_backend()?;
        let storage = ctx.scoped_storage(backend)?;
        let region = serde_json::json!({
            "dimensions": [{"name": "region", "kind": "static", "values": ["east", "west"]}]
        });
        let daily = serde_json::json!({
            "dimensions": [{"name": "date", "kind": "time", "granularity": "day"}]
        });
        let manifest_id = Ulid::new().to_string();
        let stored_manifest = StoredManifest {
            manifest_id: manifest_id.clone(),
            tenant_id: ctx.tenant.clone(),
            workspace_id: ctx.workspace.clone(),
            manifest_version: "1.0".to_string(),
            code_version_id: "abc123".to_string(),
            fingerprint: "fp".to_string(),
            git: GitContext::default(),
            assets: vec![
                partition_scope_asset("src", serde_json::Value::Null, None),
                partition_scope_asset("totals", region.clone(), Some("src")),
                partition_scope_asset("daily", daily, None),
                partition_scope_asset("mixed", region, Some("daily")),
            ],
            schedules: vec![],
            deployed_at: Utc::now(),
            deployed_by: "test".to_string(),
            metadata: serde_json::Value::Null,
        };
        storage
            .put_raw(
                &crate::paths::manifest_path(&manifest_id),
                Bytes::from(serde_json::to_vec(&stored_manifest)?),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                MANIFEST_LATEST_INDEX_PATH,
                Bytes::from(serde_json::to_vec(&LatestManifestIndex {
                    latest_manifest_id: manifest_id,
                    deployed_at: stored_manifest.deployed_at,
                })?),
                WritePrecondition::None,
            )
            .await?;
        Ok((state, ctx, storage))
    }

    fn scope_key(dimension: &str, value: ScalarValue) -> String {
        let mut key = PartitionKey::new();
        key.insert(dimension, value);
        key.canonical_string()
    }

    fn scope_keys_of(folded: &FoldState, run_id: &str) -> BTreeMap<String, Option<String>> {
        folded
            .tasks
            .values()
            .filter(|row| row.run_id == run_id)
            .map(|row| (row.task_key.clone(), row.partition_key.clone()))
            .collect()
    }

    /// How an old-shape parent run froze its plan.
    #[derive(Clone, Copy)]
    enum OldShapePlan {
        /// Accepted plan with the manifest's task declarations.
        Frozen,
        /// Accepted plan bound to the manifest, with no task declarations.
        WithoutDeclarations,
        /// No accepted plan at all.
        Legacy,
    }

    /// Publishes a run as the planner accepted it before upstream scoping:
    /// `key` stamped on `root` and every upstream, whatever its partitioning.
    async fn publish_old_shape_run(
        state: &AppState,
        ctx: &RequestContext,
        storage: &ScopedStorage,
        root: &str,
        key: &str,
        shape: OldShapePlan,
    ) -> Result<String> {
        let request = TriggerRunRequest {
            selection: vec![root.to_string()],
            include_upstream: true,
            include_downstream: false,
            partitions: vec![],
            partition_key: None,
            run_key: None,
            labels: HashMap::new(),
        };
        let context = load_run_plan_context(storage, &request)
            .await
            .map_err(|e| anyhow!("{e:?}"))?;
        let tasks = arco_flow::orchestration::build_task_defs_for_selection(
            &context.graph,
            &context.root_assets,
            arco_flow::orchestration::SelectionOptions {
                include_upstream: true,
                include_downstream: false,
            },
            Some(key),
        )
        .map_err(|e| anyhow!("{e}"))?;
        let run_id = Ulid::new().to_string();
        let plan_id = Ulid::new().to_string();
        let task_payloads = tasks
            .iter()
            .map(|task| {
                let payload = match shape {
                    OldShapePlan::WithoutDeclarations => serde_json::json!({}),
                    _ => context.task_payloads[&task.key].clone(),
                };
                (task.key.clone(), payload)
            })
            .collect();
        let accepted = arco_flow::orchestration::accepted_plan::AcceptedRunPlan {
            version: 1,
            manifest: Some(context.accepted_manifest.clone()),
            native_delta: None,
            task_payloads,
            events: build_run_events(
                &ctx.tenant,
                &ctx.workspace,
                user_id_for_events(ctx),
                &run_id,
                &plan_id,
                Some(format!("old-shape-{run_id}")),
                HashMap::new(),
                Some("abc123".into()),
                context.root_assets.clone(),
                tasks,
                None,
            ),
        };
        let events = if matches!(shape, OldShapePlan::Legacy) {
            accepted.events
        } else {
            // Frozen as plans were before the verified-output binding, which
            // postdates upstream scoping: no dependency-release capability.
            let sha256 = accepted.persist(storage, &run_id, &plan_id).await?;
            accepted.publication_events(&sha256)
        };
        append_events_and_compact(&state.config, storage.clone(), events, None)
            .await
            .map_err(|e| anyhow!("{e:?}"))?;
        Ok(run_id)
    }

    async fn rerun_from_failure(
        state: &Arc<AppState>,
        ctx: &RequestContext,
        parent_run_id: &str,
        run_key: Option<&str>,
    ) -> Result<(StatusCode, serde_json::Value)> {
        let response = match rerun_run(
            State(state.clone()),
            ctx.clone(),
            Path((ctx.workspace.clone(), parent_run_id.to_string())),
            Json(RerunRunRequest {
                mode: RerunMode::FromFailure,
                selection: vec![],
                include_upstream: false,
                include_downstream: false,
                run_key: run_key.map(str::to_string),
                labels: HashMap::new(),
            }),
        )
        .await
        {
            Ok(response) => response.into_response(),
            Err(error) => error.into_response(),
        };
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 16 * 1024).await?;
        Ok((status, serde_json::from_slice(&body)?))
    }

    #[tokio::test]
    async fn rerun_reports_a_missing_manifest_pointer_as_conflict() -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        let ctx = RequestContext {
            tenant: "tenant".to_string(),
            workspace: "workspace".to_string(),
            user_id: Some("user@example.com".to_string()),
            groups: vec![],
            request_id: "req_missing_pointer".to_string(),
            idempotency_key: None,
        };

        let (status, body) = rerun_from_failure(&state, &ctx, "run-missing", None).await?;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "CONFLICT");
        assert_eq!(
            body["message"],
            "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [])"
        );
        Ok(())
    }

    // G0-PROPOSED-UPSTREAM-PARTITION: a rerun never freezes a key its asset's
    // frozen declaration does not accept, but a rerun accepted before this
    // release still recovers its frozen plan.
    #[tokio::test]
    async fn rerun_rejects_an_inherited_key_the_frozen_declaration_does_not_accept() -> Result<()> {
        let (state, ctx, storage) = partition_scope_fixture(None).await?;
        let east = scope_key("region", ScalarValue::String("east".into()));
        // The old planner stamped the region key on the daily upstream.
        let parent = publish_old_shape_run(
            &state,
            &ctx,
            &storage,
            "scope.mixed",
            &east,
            OldShapePlan::Frozen,
        )
        .await?;
        let stamped = BTreeMap::from([
            ("scope.daily".to_string(), Some(east.clone())),
            ("scope.mixed".to_string(), Some(east.clone())),
        ]);
        let (_, folded) = MicroCompactor::new(storage.clone()).load_state().await?;
        assert_eq!(scope_keys_of(&folded, &parent), stamped);
        fold_terminal_attempt(
            &state,
            &storage,
            &ctx,
            &parent,
            "scope.daily",
            TaskOutcome::Failed,
        )
        .await?;
        let (_, folded) = MicroCompactor::new(storage.clone()).load_state().await?;
        assert_eq!(folded.runs[&parent].state, FoldRunState::Failed);
        // History folds as accepted: the stamped key records the attempt.
        assert!(
            folded
                .partition_status
                .contains_key(&("scope.daily".to_string(), east.clone()))
        );

        // A rerun accepted before this release froze the parent's keys
        // unchecked, and its publication had not landed yet.
        let parent_row = folded.runs[&parent].clone();
        let (tasks_by_key, upstream_by_task, _) = build_plan_graph_for_run(&folded, &parent);
        let selected: BTreeSet<String> = tasks_by_key.keys().cloned().collect();
        let partition_keys = BTreeSet::from([east.clone()]);
        let roots: Vec<String> = selected.iter().cloned().collect();
        let labels = HashMap::from([
            (LABEL_PARENT_RUN_ID.to_string(), parent.clone()),
            (LABEL_RERUN_KIND.to_string(), "FROM_FAILURE".to_string()),
        ]);
        let run_key = compute_rerun_run_key(
            &parent,
            RerunKindResponse::FromFailure,
            &selected,
            &partition_keys,
        )
        .map_err(|e| anyhow!("{e:?}"))?;
        let parent_plan = arco_flow::orchestration::accepted_plan::load_accepted_run_plan(
            &storage,
            &parent,
            &parent_row.plan_id,
            &parent_row.labels[arco_flow::orchestration::accepted_plan::ACCEPTED_PLAN_SHA256_LABEL],
        )
        .await?;
        let mut reservation = RunKeyReservation {
            run_key: run_key.clone(),
            run_id: Ulid::new().to_string(),
            plan_id: Ulid::new().to_string(),
            event_id: Ulid::new().to_string(),
            plan_event_id: Some(Ulid::new().to_string()),
            request_fingerprint: Some(
                compute_rerun_request_fingerprint(
                    &parent,
                    RerunKindResponse::FromFailure,
                    &roots,
                    false,
                    false,
                    &selected,
                    &partition_keys,
                    &labels,
                )
                .map_err(|e| anyhow!("{e:?}"))?,
            ),
            accepted_plan_sha256: None,
            created_at: Utc::now(),
        };
        let pre_upgrade = arco_flow::orchestration::accepted_plan::AcceptedRunPlan {
            version: 1,
            manifest: parent_plan.manifest.clone(),
            native_delta: None,
            task_payloads: parent_plan.task_payloads.clone(),
            events: build_run_events(
                &ctx.tenant,
                &ctx.workspace,
                user_id_for_events(&ctx),
                &reservation.run_id,
                &reservation.plan_id,
                Some(run_key.clone()),
                labels,
                parent_row.code_version.clone(),
                roots,
                task_defs_for_rerun(&tasks_by_key, &selected, &upstream_by_task),
                Some(&RunEventOverrides {
                    run_event_id: reservation.event_id.clone(),
                    plan_event_id: reservation.plan_event_id.clone().expect("plan event"),
                    created_at: reservation.created_at,
                }),
            ),
        };
        // A pre-upgrade plan also predates the verified-output binding.
        reservation.accepted_plan_sha256 = Some(
            pre_upgrade
                .persist(&storage, &reservation.run_id, &reservation.plan_id)
                .await?,
        );
        assert!(matches!(
            reserve_run_key(&storage, &reservation, FingerprintPolicy::lenient()).await?,
            ReservationResult::Reserved
        ));

        // Its retry returns that rerun and recovers its frozen plan.
        let (status, body) = rerun_from_failure(&state, &ctx, &parent, None).await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["runId"], reservation.run_id.as_str());
        assert_eq!(body["created"], false);
        let (_, folded) = MicroCompactor::new(storage.clone()).load_state().await?;
        assert_eq!(scope_keys_of(&folded, &reservation.run_id), stamped);

        // A new rerun of the same parent cannot freeze that key.
        let (status, body) = rerun_from_failure(&state, &ctx, &parent, Some("new-rerun")).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        let message = body["message"].as_str().unwrap_or_default();
        assert!(message.contains("scope.daily"), "{body}");
        assert!(get_reservation(&storage, "new-rerun").await?.is_none());

        // A new run of the same selection is rejected the same way.
        let response = match trigger_run(
            State(state.clone()),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(TriggerRunRequest {
                selection: vec!["scope.mixed".to_string()],
                include_upstream: true,
                include_downstream: false,
                partitions: vec![],
                partition_key: Some(east),
                run_key: Some("new-run".to_string()),
                labels: HashMap::new(),
            }),
        )
        .await
        {
            Ok(response) => response.into_response(),
            Err(error) => error.into_response(),
        };
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        Ok(())
    }

    // The only relaxation for inherited keys is the time-string cutoff.
    #[tokio::test]
    async fn rerun_keeps_a_pre_cutoff_time_string_but_not_an_invalid_value() -> Result<()> {
        let cutoff = Utc::now() - Duration::days(1);
        let (state, ctx, storage) = partition_scope_fixture(Some(cutoff)).await?;
        let legacy = scope_key("date", ScalarValue::String("2025-01-01".into()));
        let invalid = scope_key("date", ScalarValue::String("2025-02-30".into()));

        // A new run after the cutoff rejects the time-string encoding.
        let response = match trigger_run(
            State(state.clone()),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(TriggerRunRequest {
                selection: vec!["scope.daily".to_string()],
                include_upstream: false,
                include_downstream: false,
                partitions: vec![],
                partition_key: Some(legacy.clone()),
                run_key: Some("after-cutoff".to_string()),
                labels: HashMap::new(),
            }),
        )
        .await
        {
            Ok(response) => response.into_response(),
            Err(error) => error.into_response(),
        };
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        // A run accepted with it before the cutoff reruns with its spelling.
        let parent = publish_old_shape_run(
            &state,
            &ctx,
            &storage,
            "scope.daily",
            &legacy,
            OldShapePlan::Frozen,
        )
        .await?;
        fold_terminal_attempt(
            &state,
            &storage,
            &ctx,
            &parent,
            "scope.daily",
            TaskOutcome::Failed,
        )
        .await?;
        let (status, body) = rerun_from_failure(&state, &ctx, &parent, None).await?;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let rerun = body["runId"].as_str().expect("rerun id").to_string();
        let (_, folded) = MicroCompactor::new(storage.clone()).load_state().await?;
        assert_eq!(
            scope_keys_of(&folded, &rerun),
            BTreeMap::from([("scope.daily".to_string(), Some(legacy))])
        );

        // Value checks are not relaxed.
        let parent = publish_old_shape_run(
            &state,
            &ctx,
            &storage,
            "scope.daily",
            &invalid,
            OldShapePlan::Frozen,
        )
        .await?;
        fold_terminal_attempt(
            &state,
            &storage,
            &ctx,
            &parent,
            "scope.daily",
            TaskOutcome::Failed,
        )
        .await?;
        let (status, body) = rerun_from_failure(&state, &ctx, &parent, None).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("scope.daily"),
            "{body}"
        );
        Ok(())
    }

    // A keyed rerun task needs its frozen declaration: recovered from the
    // parent's frozen manifest when its payload froze none, else rejected.
    #[tokio::test]
    async fn rerun_recovers_a_missing_declaration_or_fails_closed() -> Result<()> {
        let (state, ctx, storage) = partition_scope_fixture(None).await?;
        let east = scope_key("region", ScalarValue::String("east".into()));

        let parent = publish_old_shape_run(
            &state,
            &ctx,
            &storage,
            "scope.totals",
            &east,
            OldShapePlan::WithoutDeclarations,
        )
        .await?;
        fold_terminal_attempt(
            &state,
            &storage,
            &ctx,
            &parent,
            "scope.src",
            TaskOutcome::Failed,
        )
        .await?;
        let (status, body) = rerun_from_failure(&state, &ctx, &parent, None).await?;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let rerun = body["runId"].as_str().expect("rerun id").to_string();
        let (_, folded) = MicroCompactor::new(storage.clone()).load_state().await?;
        assert_eq!(
            scope_keys_of(&folded, &rerun),
            BTreeMap::from([
                ("scope.src".to_string(), None),
                ("scope.totals".to_string(), Some(east.clone())),
            ])
        );

        // A run with no accepted plan has no declaration to recover.
        let legacy = publish_old_shape_run(
            &state,
            &ctx,
            &storage,
            "scope.totals",
            &east,
            OldShapePlan::Legacy,
        )
        .await?;
        fold_terminal_attempt(
            &state,
            &storage,
            &ctx,
            &legacy,
            "scope.src",
            TaskOutcome::Failed,
        )
        .await?;
        let (status, body) = rerun_from_failure(&state, &ctx, &legacy, None).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("frozen partition declaration"),
            "{body}"
        );
        Ok(())
    }

    // G0-PROPOSED-UPSTREAM-PARTITION: frozen plans accepted before upstream
    // scoping recover and fold exactly as accepted; new plans, including a
    // rerun of such a run, carry no key on unpartitioned assets.
    #[tokio::test]
    async fn old_shape_stamped_plan_recovers_as_frozen_and_reruns_scoped() -> Result<()> {
        let (state, ctx, storage) = partition_scope_fixture(None).await?;

        let mut east = PartitionKey::new();
        east.insert("region", ScalarValue::String("east".into()));
        let east = east.canonical_string();
        let request = |run_key: &str| TriggerRunRequest {
            selection: vec!["scope.totals".to_string()],
            include_upstream: true,
            include_downstream: false,
            partitions: vec![],
            partition_key: Some(east.clone()),
            run_key: Some(run_key.to_string()),
            labels: HashMap::new(),
        };
        let keys_of = |folded: &FoldState, run_id: &str| -> BTreeMap<String, Option<String>> {
            folded
                .tasks
                .values()
                .filter(|row| row.run_id == run_id)
                .map(|row| (row.task_key.clone(), row.partition_key.clone()))
                .collect()
        };
        let stamped = BTreeMap::from([
            ("scope.src".to_string(), Some(east.clone())),
            ("scope.totals".to_string(), Some(east.clone())),
        ]);
        let scoped = BTreeMap::from([
            ("scope.src".to_string(), None),
            ("scope.totals".to_string(), Some(east.clone())),
        ]);

        // Freeze a plan as the planner did before upstream scoping: the run key
        // stamped on every task, including the unpartitioned upstream.
        let old_request = request("old-shape");
        let context = load_run_plan_context(&storage, &old_request)
            .await
            .map_err(|e| anyhow!("{e:?}"))?;
        let resolved = resolve_partition_key(&old_request, &context.partitioning_spec, None)
            .map_err(|e| anyhow!("{e:?}"))?;
        let old_tasks = arco_flow::orchestration::build_task_defs_for_selection(
            &context.graph,
            &context.root_assets,
            arco_flow::orchestration::SelectionOptions {
                include_upstream: true,
                include_downstream: false,
            },
            resolved.canonical(),
        )
        .map_err(|e| anyhow!("{e}"))?;
        let mut reservation = RunKeyReservation {
            run_key: "old-shape".to_string(),
            run_id: Ulid::new().to_string(),
            plan_id: Ulid::new().to_string(),
            event_id: Ulid::new().to_string(),
            plan_event_id: Some(Ulid::new().to_string()),
            request_fingerprint: Some(
                build_request_fingerprint_variants(&old_request, &resolved)
                    .map_err(|e| anyhow!("{e:?}"))?
                    .0,
            ),
            accepted_plan_sha256: None,
            created_at: Utc::now(),
        };
        let accepted = arco_flow::orchestration::accepted_plan::AcceptedRunPlan {
            version: 1,
            manifest: Some(context.accepted_manifest.clone()),
            native_delta: None,
            task_payloads: old_tasks
                .iter()
                .map(|task| (task.key.clone(), context.task_payloads[&task.key].clone()))
                .collect(),
            events: build_run_events(
                &ctx.tenant,
                &ctx.workspace,
                user_id_for_events(&ctx),
                &reservation.run_id,
                &reservation.plan_id,
                Some(reservation.run_key.clone()),
                HashMap::new(),
                Some("abc123".into()),
                context.root_assets.clone(),
                old_tasks,
                Some(&RunEventOverrides {
                    run_event_id: reservation.event_id.clone(),
                    plan_event_id: reservation.plan_event_id.clone().expect("plan event"),
                    created_at: reservation.created_at,
                }),
            ),
        };
        // A pre-upgrade plan also predates the verified-output binding.
        reservation.accepted_plan_sha256 = Some(
            accepted
                .persist(&storage, &reservation.run_id, &reservation.plan_id)
                .await?,
        );
        let reserved =
            reserve_run_key(&storage, &reservation, FingerprintPolicy::lenient()).await?;
        assert!(matches!(reserved, ReservationResult::Reserved));

        // Recovery publishes the frozen task definitions unchanged.
        let response = trigger_run(
            State(state.clone()),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(old_request),
        )
        .await
        .map_err(|e| anyhow!("{e:?}"))?
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);
        let (_, folded) = MicroCompactor::new(storage.clone()).load_state().await?;
        assert_eq!(keys_of(&folded, &reservation.run_id), stamped);

        // Its history folds as before: the stamped upstream still records a
        // partition attempt under the run key.
        fold_terminal_attempt(
            &state,
            &storage,
            &ctx,
            &reservation.run_id,
            "scope.src",
            TaskOutcome::Failed,
        )
        .await?;
        let (_, folded) = MicroCompactor::new(storage.clone()).load_state().await?;
        assert_eq!(folded.runs[&reservation.run_id].state, FoldRunState::Failed);
        assert!(
            folded
                .partition_status
                .contains_key(&("scope.src".to_string(), east.clone()))
        );

        // A rerun of the old run is a new plan: the unpartitioned upstream runs
        // unpartitioned and the partitioned task keeps its key.
        let response = rerun_run(
            State(state.clone()),
            ctx.clone(),
            Path((ctx.workspace.clone(), reservation.run_id.clone())),
            Json(RerunRunRequest {
                mode: RerunMode::FromFailure,
                selection: vec![],
                include_upstream: false,
                include_downstream: false,
                run_key: None,
                labels: HashMap::new(),
            }),
        )
        .await
        .map_err(|e| anyhow!("{e:?}"))?
        .into_response();
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = axum::body::to_bytes(response.into_body(), 4096).await?;
        let rerun: RerunRunResponse = serde_json::from_slice(&body)?;
        let (_, folded) = MicroCompactor::new(storage.clone()).load_state().await?;
        assert_eq!(keys_of(&folded, &rerun.run_id), scoped);
        assert_eq!(keys_of(&folded, &reservation.run_id), stamped);

        // A new manual run plans the same selection scoped.
        let response = trigger_run(
            State(state.clone()),
            ctx.clone(),
            Path(ctx.workspace.clone()),
            Json(request("new-shape")),
        )
        .await
        .map_err(|e| anyhow!("{e:?}"))?
        .into_response();
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = axum::body::to_bytes(response.into_body(), 4096).await?;
        let created: TriggerRunResponse = serde_json::from_slice(&body)?;
        let (_, folded) = MicroCompactor::new(storage.clone()).load_state().await?;
        assert_eq!(keys_of(&folded, &created.run_id), scoped);
        fold_terminal_attempt(
            &state,
            &storage,
            &ctx,
            &created.run_id,
            "scope.src",
            TaskOutcome::Succeeded,
        )
        .await?;
        let (_, folded) = MicroCompactor::new(storage).load_state().await?;
        let src_rows: Vec<_> = folded
            .partition_status
            .values()
            .filter(|row| row.asset_key == "scope.src")
            .filter(|row| row.last_attempt_run_id.as_deref() == Some(created.run_id.as_str()))
            .collect();
        assert!(src_rows.is_empty(), "{src_rows:?}");
        Ok(())
    }
}
