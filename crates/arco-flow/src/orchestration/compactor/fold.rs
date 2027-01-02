//! Event fold logic for compacting orchestration events into Parquet state.
//!
//! The fold processes accepted batches in manifest order, with events sorted
//! by ULID within each batch, and builds up the state tables:
//! - `runs`: Run state and counters
//! - `tasks`: Task state machine with dependencies
//! - `dep_satisfaction`: Per-edge dependency facts
//! - `timers`: Active durable timers
//! - `dispatch_outbox`: Pending dispatch intents
//!
//! Key invariants:
//! - Events are processed exactly once (idempotency key index + `row_version`)
//! - State transitions are monotonic (can't go backward)
//! - Duplicate events are no-ops

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

use arco_core::Redacted;
use chrono::{DateTime, Utc};
use metrics::counter;
use sha2::Digest as _;
use ulid::Ulid;

use crate::metrics::{labels as metrics_labels, names as metrics_names};
use crate::orchestration::callbacks::{
    TaskError as CallbackTaskError, TaskOutput as CallbackTaskOutput,
};
use crate::orchestration::dependency_release;
use crate::orchestration::events::{
    BackfillState, ChunkState, OrchestrationEvent, OrchestrationEventData, OutputVisibilityState,
    PartitionSelector, RunRequest, SensorEvalStatus, SensorStatus, SourceRef, TaskDef, TaskOutcome,
    TickStatus, TimerType as EventTimerType, TriggerSource,
};

/// Event type, up to the size, in the idempotency row of a plan that folded before its run.
///
/// The row has it only until the run folds, and is not expired before that. A stored
/// event type can start like this by itself, so it means a size only while runs are
/// recounted.
const PLAN_SIZE_PREFIX: &str = "PlanCreated:";

/// The idempotency key that every plan event of `run_id` derives. The size of the plan
/// is written, read and removed under this key only, so a plan with any other key is
/// refused while runs are recounted.
fn plan_key(run_id: &str) -> String {
    format!("plan:{run_id}")
}

/// Task state machine states.
///
/// States have a rank for monotonic ordering - higher rank = more terminal.
/// This prevents state regression when events arrive out of order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskState {
    /// Task is planned but dependencies not yet satisfied.
    Planned,
    /// Task is blocked waiting for dependencies.
    Blocked,
    /// Task is ready to be dispatched.
    Ready,
    /// Task has been dispatched but not yet started.
    Dispatched,
    /// Task is currently running.
    Running,
    /// Task is waiting for retry.
    RetryWait,
    /// Task was skipped (upstream failed).
    Skipped,
    /// Task was cancelled.
    Cancelled,
    /// Task failed after all retries.
    Failed,
    /// Task completed successfully.
    Succeeded,
}

impl TaskState {
    /// Returns the state rank for monotonic ordering.
    ///
    /// Higher rank = more terminal. Used as tiebreaker when `row_versions` are equal.
    #[must_use]
    pub const fn rank(self) -> u8 {
        match self {
            Self::Planned => 0,
            Self::Blocked => 1,
            Self::Ready => 2,
            Self::Dispatched => 3,
            Self::Running => 4,
            Self::RetryWait => 5,
            Self::Skipped => 10,
            Self::Cancelled => 11,
            Self::Failed => 12,
            Self::Succeeded => 13,
        }
    }

    /// Returns true if this is a terminal state.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Skipped | Self::Cancelled
        )
    }
}

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default)]
struct ExecutionMetadata {
    materialization_id: Option<String>,
    delta_table: Option<String>,
    delta_version: Option<i64>,
    delta_partition: Option<String>,
}

/// Extracts an orchestration event ID from a ledger path.
///
/// Expected form: `ledger/orchestration/<date>/<event_id>.json`.
#[must_use]
pub fn event_id_from_ledger_path(path: &str) -> Option<&str> {
    let mut parts = path.split('/');
    if parts.next()? != "ledger" || parts.next()? != "orchestration" {
        return None;
    }

    let date_segment = parts.next()?;
    if !is_iso8601_date_segment(date_segment) {
        return None;
    }

    let filename = parts.next()?;
    if parts.next().is_some() {
        return None;
    }

    let event_id = filename.strip_suffix(".json")?;
    if event_id.is_empty() {
        return None;
    }
    Some(event_id)
}

fn is_iso8601_date_segment(segment: &str) -> bool {
    if segment.len() != 10 {
        return false;
    }

    segment.bytes().enumerate().all(|(idx, byte)| match idx {
        4 | 7 => byte == b'-',
        _ => byte.is_ascii_digit(),
    })
}

/// Dependency edge resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DepResolution {
    /// Upstream succeeded, dependency satisfied.
    Success,
    /// Upstream failed, downstream should be skipped.
    Failed,
    /// Upstream was skipped, downstream should be skipped.
    Skipped,
    /// Upstream was cancelled, downstream should be cancelled.
    Cancelled,
}

/// Dispatch outbox status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DispatchStatus {
    /// Ready to be dispatched to Cloud Tasks.
    Pending,
    /// Cloud Task has been created.
    Created,
}

/// Dispatch outbox row (dual-identifier pattern per ADR-021).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DispatchOutboxRow {
    /// Run identifier.
    pub run_id: String,
    /// Task name.
    pub task_key: String,
    /// Attempt number.
    pub attempt: u32,
    /// Internal ID (human-readable): `dispatch:{run_id}:{task_key}:{attempt}`.
    pub dispatch_id: String,
    /// Cloud Tasks-safe ID (hash-based): `d_{hex(sha256(dispatch_id))[..40]}`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cloud_task_id: Option<String>,
    /// Current status.
    pub status: DispatchStatus,
    /// Attempt ID (included in worker payload for concurrency guard).
    pub attempt_id: String,
    /// Target worker queue name.
    pub worker_queue: String,
    /// When outbox entry was created.
    pub created_at: DateTime<Utc>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

impl DispatchOutboxRow {
    /// Generates the internal dispatch ID.
    #[must_use]
    pub fn dispatch_id(run_id: &str, task_key: &str, attempt: u32) -> String {
        format!("dispatch:{run_id}:{task_key}:{attempt}")
    }
}

/// Timer type for durable timers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TimerType {
    /// Retry timer - fires when retry backoff expires.
    Retry,
    /// Heartbeat check - fires to check for zombie tasks.
    HeartbeatCheck,
    /// Cron timer - fires on schedule.
    Cron,
    /// SLA check - fires to check for deadline violations.
    SlaCheck,
}

/// Timer state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TimerState {
    /// Timer is scheduled to fire.
    Scheduled,
    /// Timer has fired.
    Fired,
    /// Timer was cancelled.
    Cancelled,
}

fn map_timer_type(timer_type: EventTimerType) -> TimerType {
    match timer_type {
        EventTimerType::Retry => TimerType::Retry,
        EventTimerType::HeartbeatCheck => TimerType::HeartbeatCheck,
        EventTimerType::Cron => TimerType::Cron,
        EventTimerType::SlaCheck => TimerType::SlaCheck,
    }
}

/// Timer row (dual-identifier pattern per ADR-021).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimerRow {
    /// Internal ID (human-readable): `timer:{type}:{run_id}:{task_key}:{attempt}:{epoch}`.
    pub timer_id: String,
    /// Cloud Tasks-safe ID (hash-based): `t_{hex(sha256(timer_id))[..40]}`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cloud_task_id: Option<String>,
    /// Timer type.
    pub timer_type: TimerType,
    /// Associated run (optional for cron timers).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Associated task (optional for cron timers).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_key: Option<String>,
    /// Associated attempt (for retry/heartbeat timers).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    /// Scheduled fire time.
    pub fire_at: DateTime<Utc>,
    /// Current state.
    pub state: TimerState,
    /// JSON payload for timer handler.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<String>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

/// Parsed timer ID components.
#[derive(Debug, Clone)]
pub struct ParsedTimerId {
    /// The type of timer (retry, heartbeat, cron, or SLA).
    pub timer_type: TimerType,
    /// The scheduled fire time as Unix epoch seconds.
    pub fire_epoch: i64,
    /// Associated run (if present in the ID).
    pub run_id: Option<String>,
    /// Associated task (if present in the ID).
    pub task_key: Option<String>,
    /// Associated attempt (if present in the ID).
    pub attempt: Option<u32>,
}

impl TimerRow {
    /// Generates the internal timer ID for retry timers.
    #[must_use]
    pub fn retry_timer_id(run_id: &str, task_key: &str, attempt: u32, fire_epoch: i64) -> String {
        format!("timer:retry:{run_id}:{task_key}:{attempt}:{fire_epoch}")
    }

    /// Generates the internal timer ID for heartbeat check timers.
    #[must_use]
    pub fn heartbeat_timer_id(
        run_id: &str,
        task_key: &str,
        attempt: u32,
        fire_epoch: i64,
    ) -> String {
        format!("timer:heartbeat:{run_id}:{task_key}:{attempt}:{fire_epoch}")
    }

    /// Generates the internal timer ID for cron timers.
    #[must_use]
    pub fn cron_timer_id(schedule_id: &str, fire_epoch: i64) -> String {
        format!("timer:cron:{schedule_id}:{fire_epoch}")
    }

    /// Parses a timer ID to extract timer type, fire epoch, and optional run metadata.
    ///
    /// Timer ID formats:
    /// - `timer:retry:{run_id}:{task_key}:{attempt}:{fire_epoch}`
    /// - `timer:heartbeat:{run_id}:{task_key}:{attempt}:{fire_epoch}`
    /// - `timer:cron:{schedule_id}:{fire_epoch}`
    /// - `timer:sla:{run_id}:{task_key}:{attempt}:{fire_epoch}`
    #[must_use]
    pub fn parse_timer_id(timer_id: &str) -> Option<ParsedTimerId> {
        let parts: Vec<&str> = timer_id.split(':').collect();
        let prefix = parts.first()?;
        if *prefix != "timer" {
            return None;
        }

        let timer_type = match *parts.get(1)? {
            "retry" => TimerType::Retry,
            "heartbeat" => TimerType::HeartbeatCheck,
            "cron" => TimerType::Cron,
            "sla" => TimerType::SlaCheck,
            _ => return None,
        };

        // fire_epoch is always the last component
        let fire_epoch = parts.last()?.parse::<i64>().ok()?;

        let (run_id, task_key, attempt) = match timer_type {
            TimerType::Cron => (None, None, None),
            TimerType::Retry | TimerType::HeartbeatCheck | TimerType::SlaCheck => {
                let run_id = parts.get(2)?;
                let task_key = parts.get(3)?;
                let attempt = parts.get(4)?.parse::<u32>().ok()?;
                (
                    Some((*run_id).to_string()),
                    Some((*task_key).to_string()),
                    Some(attempt),
                )
            }
        };

        Some(ParsedTimerId {
            timer_type,
            fire_epoch,
            run_id,
            task_key,
            attempt,
        })
    }
}

// ============================================================================
// Cloud Tasks ID Generation (ADR-021)
// ============================================================================

use crate::orchestration::ids::{cloud_task_id, run_id_from_run_key};

/// Generates a Cloud Tasks-safe dispatch ID.
#[must_use]
pub fn dispatch_cloud_task_id(run_id: &str, task_key: &str, attempt: u32) -> String {
    let internal_id = DispatchOutboxRow::dispatch_id(run_id, task_key, attempt);
    cloud_task_id("d", &internal_id)
}

/// Generates a Cloud Tasks-safe timer ID.
#[must_use]
pub fn timer_cloud_task_id(timer_id: &str) -> String {
    cloud_task_id("t", timer_id)
}

/// Task row in the fold state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRow {
    /// Run identifier.
    pub run_id: String,
    /// Task name within run.
    pub task_key: String,
    /// Current state.
    pub state: TaskState,
    /// Current attempt number (1-indexed).
    pub attempt: u32,
    /// Current attempt ID - concurrency guard.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    /// When the task started (first attempt of current run).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    /// When the task completed (terminal outcome).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    /// Error message for the terminal attempt (if failed).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    /// Total number of dependencies.
    pub deps_total: u32,
    /// Derived count of satisfied dependencies.
    pub deps_satisfied_count: u32,
    /// Maximum retry attempts.
    pub max_attempts: u32,
    /// Heartbeat timeout in seconds.
    pub heartbeat_timeout_sec: u32,
    /// Last heartbeat timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_heartbeat_at: Option<DateTime<Utc>>,
    /// When task became READY (for anti-entropy).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ready_at: Option<DateTime<Utc>>,
    /// Asset key (optional).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_key: Option<String>,
    /// Partition key (optional).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_key: Option<String>,
    /// Whether this task requires visible output before the run is publicly successful.
    #[serde(default)]
    pub requires_visible_output: bool,
    /// Server-authored fold capabilities its run's frozen `PlanCreated` event
    /// carried.
    ///
    /// The plan binds the run's dependency-release rule as its run event does,
    /// so a task event that folds before its run's `RunTriggered` still
    /// follows that rule. Plans without the binding carry none.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub fold_capabilities: BTreeSet<String>,
    /// Code version the materialization of this task's output records once
    /// the output is verified: the one its successful completion reported.
    ///
    /// Set only while a required output awaits verification under the
    /// verified-output rule, so the deferred materialization records the same
    /// fact whether or not its run's `RunTriggered` has folded yet. A
    /// materialization recorded at completion reads the completion directly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub materialization_code_version: Option<String>,
    /// Event ID of the completion whose materialization awaits verification.
    ///
    /// Set with [`Self::materialization_code_version`]. The deferred
    /// materialization is versioned by this completion, not by the verdict, so
    /// a verdict whose event ID sorts below its completion still records it,
    /// and only a later completion's materialization supersedes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub materialization_event_id: Option<String>,
    /// Visibility facts for an attempt of this task whose completion has not
    /// folded yet, in event-ID order.
    ///
    /// A replay sorted by event ID can fold a verdict or a late claim before
    /// the completion it follows. For a task under the verified-output rule
    /// the fold holds such a fact here and applies it when that attempt's
    /// successful completion folds, so the result matches acceptance order.
    /// Facts for an attempt that does not succeed are discarded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held_output_visibility: Vec<HeldOutputVisibility>,
    /// Materialization identifier from worker output.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materialization_id: Option<String>,
    /// Current output visibility state for successful output-producing tasks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_visibility_state: Option<OutputVisibilityState>,
    /// When output became visible.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub published_at: Option<DateTime<Utc>>,
    /// Publish failure, if output failed to become visible.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub publish_error: Option<String>,
    /// Immutable publication descriptor and owner evidence for this attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<arco_worker_contract::PublicationDescriptor>,
    /// Earliest time anti-entropy may bootstrap the next retry attempt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_not_before: Option<DateTime<Utc>>,
    /// Delta table identifier from execution output.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_table: Option<String>,
    /// Delta version for the successful materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_version: Option<i64>,
    /// Delta partition (canonical string) for the successful materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_partition: Option<String>,
    /// Deterministic execution lineage reference for operator/API correlation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_lineage_ref: Option<String>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

/// Dependency satisfaction row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DepSatisfactionRow {
    /// Run identifier.
    pub run_id: String,
    /// Upstream task key.
    pub upstream_task_key: String,
    /// Downstream task key.
    pub downstream_task_key: String,
    /// Whether edge is satisfied.
    pub satisfied: bool,
    /// Edge resolution (SUCCESS, FAILED, SKIPPED, CANCELLED).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolution: Option<DepResolution>,
    /// When edge was satisfied.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub satisfied_at: Option<DateTime<Utc>>,
    /// Which attempt satisfied the edge.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub satisfying_attempt: Option<u32>,
    /// ULID of satisfying event.
    pub row_version: String,
}

/// Whether a partition-row update orders attempts and materializations
/// independently.
///
/// Verified-output v1 orders bound facts and already-versioned rows independently.
/// The partition ordering marker extends that rule to every fact in a publication.
fn orders_independently(row: &PartitionStatusRow, independent: bool) -> bool {
    independent || row.last_materialization_version.is_some()
}

/// Most visibility facts a task row holds: a late claim and a verdict for the
/// attempt in flight and for the next one.
const MAX_HELD_OUTPUT_VISIBILITY: usize = 4;

/// Holds `held` on `task` until its attempt's completion folds, in event-ID
/// order. Returns whether the fact was new.
fn hold_output_visibility(task: &mut TaskRow, held: HeldOutputVisibility) -> bool {
    if task.held_output_visibility.len() >= MAX_HELD_OUTPUT_VISIBILITY
        || task
            .held_output_visibility
            .iter()
            .any(|existing| existing.event_id == held.event_id)
    {
        return false;
    }
    task.held_output_visibility.push(held);
    task.held_output_visibility
        .sort_by(|left, right| left.event_id.cmp(&right.event_id));
    true
}

/// A visibility fact held until its attempt's completion folds (see
/// [`TaskRow::held_output_visibility`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldOutputVisibility {
    /// Attempt the fact is about.
    pub attempt: u32,
    /// Attempt identifier the fact is about.
    pub attempt_id: String,
    /// Reported visibility state.
    pub visibility_state: OutputVisibilityState,
    /// Publication time, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<DateTime<Utc>>,
    /// Publication error, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publish_error: Option<String>,
    /// Publication claim, when the fact carries one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<arco_worker_contract::PublicationDescriptor>,
    /// Event ID of the fact.
    pub event_id: String,
    /// Event timestamp of the fact.
    pub timestamp: DateTime<Utc>,
}

/// Run row in the fold state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRow {
    /// Run identifier.
    pub run_id: String,
    /// Plan identifier.
    pub plan_id: String,
    /// Current run state.
    pub state: RunState,
    /// Idempotency key for run deduplication (e.g., "daily-etl:2025-01-15").
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_key: Option<String>,
    /// Run labels (optional metadata).
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub labels: HashMap<String, String>,
    /// Code version for this run (e.g., deployment version or git SHA).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code_version: Option<String>,
    /// Server-authored fold capabilities bound when the run was accepted.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub fold_capabilities: BTreeSet<String>,
    /// Whether cancellation has been requested.
    #[serde(default)]
    pub cancel_requested: bool,
    /// Total tasks in run.
    pub tasks_total: u32,
    /// Tasks completed (succeeded + failed + skipped).
    pub tasks_completed: u32,
    /// Tasks succeeded.
    pub tasks_succeeded: u32,
    /// Tasks failed.
    pub tasks_failed: u32,
    /// Tasks skipped.
    pub tasks_skipped: u32,
    /// Tasks cancelled.
    pub tasks_cancelled: u32,
    /// When run was triggered.
    pub triggered_at: DateTime<Utc>,
    /// When run completed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

/// Run state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RunState {
    /// Run has been triggered.
    Triggered,
    /// Run is in progress.
    Running,
    /// Run completed successfully.
    Succeeded,
    /// Run failed.
    Failed,
    /// Run was cancelled.
    Cancelled,
}

impl RunState {
    /// Returns true if this is a terminal state.
    #[must_use]
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

// ============================================================================
// Layer 2: Schedule Schemas
// ============================================================================

/// Schedule definition (configuration, not state).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleDefinitionRow {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Schedule identifier (ULID).
    pub schedule_id: String,
    /// Cron expression (5- or 6-field, e.g., "0 10 * * *" or "0 0 10 * * *").
    pub cron_expression: String,
    /// IANA timezone (e.g., `UTC`, `America/New_York`).
    pub timezone: String,
    /// Maximum minutes to look back for missed ticks.
    pub catchup_window_minutes: u32,
    /// Assets to materialize when schedule fires.
    pub asset_selection: Vec<String>,
    /// Code version captured when the schedule definition was upserted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code_version: Option<String>,
    /// Maximum catch-up ticks to emit.
    pub max_catchup_ticks: u32,
    /// Whether the schedule is enabled.
    pub enabled: bool,
    /// When the schedule was created.
    pub created_at: DateTime<Utc>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

impl ScheduleDefinitionRow {
    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> (&str, &str, &str) {
        (&self.tenant_id, &self.workspace_id, &self.schedule_id)
    }
}

/// Schedule runtime state (separate from definition).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleStateRow {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Schedule identifier.
    pub schedule_id: String,
    /// Last `scheduled_for` timestamp that was processed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_scheduled_for: Option<DateTime<Utc>>,
    /// Last tick ID that was processed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_tick_id: Option<String>,
    /// Last run key generated.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_run_key: Option<String>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

impl ScheduleStateRow {
    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> (&str, &str, &str) {
        (&self.tenant_id, &self.workspace_id, &self.schedule_id)
    }
}

/// Schedule tick history (one row per tick).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleTickRow {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Unique tick ID: `{schedule_id}:{scheduled_for_epoch}`.
    pub tick_id: String,
    /// Schedule identifier.
    pub schedule_id: String,
    /// When this tick was scheduled for.
    pub scheduled_for: DateTime<Utc>,
    /// Definition version used for this tick.
    pub definition_version: String,
    /// Snapshot of asset selection at tick time.
    pub asset_selection: Vec<String>,
    /// Optional partition selection snapshot.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_selection: Option<Vec<String>>,
    /// Tick evaluation status.
    pub status: TickStatus,
    /// Run key if a run was requested.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_key: Option<String>,
    /// Run ID (correlated from `RunRequested` during fold).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Request fingerprint for conflict detection.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_fingerprint: Option<String>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

impl ScheduleTickRow {
    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> (&str, &str, &str) {
        (&self.tenant_id, &self.workspace_id, &self.tick_id)
    }
}

// ============================================================================
// Layer 2: Sensor Schemas
// ============================================================================

/// Sensor runtime state (universal for push + poll).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SensorStateRow {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Sensor identifier (ULID).
    pub sensor_id: String,
    /// Current cursor value (poll sensors).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Last evaluation timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_evaluation_at: Option<DateTime<Utc>>,
    /// Last evaluation ID.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_eval_id: Option<String>,
    /// Sensor status (ACTIVE/PAUSED/ERROR).
    pub status: SensorStatus,
    /// State version for CAS (poll sensors).
    pub state_version: u32,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

impl SensorStateRow {
    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> (&str, &str, &str) {
        (&self.tenant_id, &self.workspace_id, &self.sensor_id)
    }
}

/// Sensor evaluation history row.
///
/// This projection tracks all sensor evaluations including stale ones (CAS failures).
/// Used for:
/// - Debugging overlapping poll sensor issues
/// - Correlating `RunRequested` events back to their source evaluation
/// - Observability into sensor evaluation patterns
///
/// ## Persistence Strategy
///
/// When persisted to Parquet, entries should be retained for 7-30 days (configurable).
/// The `evaluated_at` field enables time-based cleanup during compaction.
/// Stale evaluations (`status = SkippedStaleCursor`) are particularly useful for
/// diagnosing concurrent poll overlap issues.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SensorEvalRow {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Evaluation identifier.
    pub eval_id: String,
    /// Sensor identifier.
    pub sensor_id: String,
    /// Cursor before evaluation (poll sensors).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor_before: Option<String>,
    /// Cursor after evaluation (poll sensors).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor_after: Option<String>,
    /// Expected state version for CAS (poll sensors).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_state_version: Option<u32>,
    /// Trigger source for this evaluation.
    pub trigger_source: TriggerSource,
    /// Run requests generated by this evaluation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub run_requests: Vec<RunRequest>,
    /// Evaluation status.
    pub status: SensorEvalStatus,
    /// When the evaluation occurred.
    pub evaluated_at: DateTime<Utc>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

impl SensorEvalRow {
    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> (&str, &str, &str) {
        (&self.tenant_id, &self.workspace_id, &self.eval_id)
    }
}

// ============================================================================
// Layer 2: Backfill Schemas
// ============================================================================

/// Backfill entity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackfillRow {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Backfill identifier (ULID).
    pub backfill_id: String,
    /// Assets to backfill.
    pub asset_selection: Vec<String>,
    /// Code version captured when the backfill was created.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code_version: Option<String>,
    /// Partition selector (compact, per P0-6).
    pub partition_selector: PartitionSelector,
    /// Number of partitions per chunk.
    pub chunk_size: u32,
    /// Maximum concurrent partition runs for new chunks.
    pub max_concurrent_runs: u32,
    /// Current state.
    pub state: BackfillState,
    /// State version (monotonic).
    pub state_version: u32,
    /// Total partition count.
    pub total_partitions: u32,
    /// Chunks that have been planned.
    pub planned_chunks: u32,
    /// Chunks that completed successfully.
    pub completed_chunks: u32,
    /// Chunks that failed.
    pub failed_chunks: u32,
    /// Parent backfill ID (for retry-failed).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_backfill_id: Option<String>,
    /// When the backfill was created.
    pub created_at: DateTime<Utc>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

impl BackfillRow {
    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> (&str, &str, &str) {
        (&self.tenant_id, &self.workspace_id, &self.backfill_id)
    }
}

/// Backfill chunk tracking.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackfillChunkRow {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Chunk ID: `{backfill_id}:{chunk_index}`.
    pub chunk_id: String,
    /// Backfill identifier.
    pub backfill_id: String,
    /// Zero-indexed chunk number.
    pub chunk_index: u32,
    /// Partition keys in this chunk.
    pub partition_keys: Vec<String>,
    /// Legacy run key or versioned prefix for partition run keys.
    pub run_key: String,
    /// Legacy run ID (filled when its single run resolves).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Chunk state.
    pub state: ChunkState,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

impl BackfillChunkRow {
    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> (&str, &str, &str) {
        (&self.tenant_id, &self.workspace_id, &self.chunk_id)
    }

    /// Whether this chunk uses the run-per-partition event format.
    #[must_use]
    pub fn is_partitioned_run_format(&self) -> bool {
        self.run_key
            == format!(
                "backfill:{}:chunk:{}:v2",
                self.backfill_id, self.chunk_index
            )
    }

    /// Run keys for a chunk, retaining the original key for legacy chunks.
    #[must_use]
    pub fn run_keys(&self) -> Vec<String> {
        if self.is_partitioned_run_format() {
            (0..self.partition_keys.len())
                .map(|index| format!("{}:part:{index}", self.run_key))
                .collect()
        } else {
            vec![self.run_key.clone()]
        }
    }
}

// ============================================================================
// Layer 2: Partition Status Schemas (per ADR-026)
// ============================================================================

/// Partition materialization status.
///
/// Computed display status that separates execution from data freshness.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PartitionMaterializationStatus {
    /// Partition has never been materialized.
    NeverMaterialized,
    /// Partition is materialized and fresh.
    Materialized,
    /// Partition is materialized but stale.
    Stale,
    /// Partition is materialized but the last attempt failed.
    MaterializedButLastAttemptFailed,
}

impl PartitionMaterializationStatus {
    /// Returns true if the partition has ever been successfully materialized.
    #[must_use]
    pub const fn is_materialized(self) -> bool {
        !matches!(self, Self::NeverMaterialized)
    }
}

/// Partition status tracking (per ADR-026).
///
/// Separates data freshness (materialization) from execution status (attempts).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionStatusRow {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Asset key.
    pub asset_key: String,
    /// Partition key.
    pub partition_key: String,
    /// Run that last materialized (success only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_materialization_run_id: Option<String>,
    /// When last materialized (success only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_materialization_at: Option<DateTime<Utc>>,
    /// Code version used (success only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_materialization_code_version: Option<String>,
    /// Completion event ID used to order materializations independently.
    /// Older publications, including verified-output v1 alone, can leave this
    /// absent after a newer attempt. In that case the row version bounds the
    /// unknown completion ID. An attempt advancing the row preserves that bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_materialization_version: Option<String>,
    /// Most recent attempt run (any outcome).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_attempt_run_id: Option<String>,
    /// When last attempted (any outcome).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_attempt_at: Option<DateTime<Utc>>,
    /// Last attempt outcome (`TaskOutcome`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_attempt_outcome: Option<TaskOutcome>,
    /// When partition became stale (nullable; derived or precomputed).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stale_since: Option<DateTime<Utc>>,
    /// Stale reason code (`FRESHNESS_POLICY/UPSTREAM_CHANGED/CODE_CHANGED`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stale_reason_code: Option<String>,
    /// Dimension key-values for the partition.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub partition_values: HashMap<String, String>,
    /// Delta table identifier for the latest successful materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_table: Option<String>,
    /// Delta version for the latest successful materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_version: Option<i64>,
    /// Delta partition for the latest successful materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_partition: Option<String>,
    /// Deterministic execution lineage reference for the latest successful materialization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_lineage_ref: Option<String>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

impl PartitionStatusRow {
    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> (&str, &str, &str, &str) {
        (
            &self.tenant_id,
            &self.workspace_id,
            &self.asset_key,
            &self.partition_key,
        )
    }
}

// ============================================================================
// Layer 2: Run Key Index Schemas
// ============================================================================

/// Run key index for deduplication and conflict detection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunKeyIndexRow {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Stable run key (e.g., "sched:daily-etl:1736935200").
    pub run_key: String,
    /// Computed run ID.
    pub run_id: String,
    /// Request fingerprint for conflict detection.
    pub request_fingerprint: String,
    /// Code version to apply when materializing this run request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code_version: Option<String>,
    /// When the run was created.
    pub created_at: DateTime<Utc>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

impl RunKeyIndexRow {
    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> (&str, &str, &str) {
        (&self.tenant_id, &self.workspace_id, &self.run_key)
    }
}

/// Run key conflict (when same `run_key` has different fingerprint).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunKeyConflictRow {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Run key that had a conflict.
    pub run_key: String,
    /// Fingerprint of the existing run.
    pub existing_fingerprint: String,
    /// Fingerprint that conflicted.
    pub conflicting_fingerprint: String,
    /// Event ID that caused the conflict.
    pub conflicting_event_id: String,
    /// When the conflict was detected.
    pub detected_at: DateTime<Utc>,
}

impl RunKeyConflictRow {
    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> (&str, &str, &str, &str) {
        (
            &self.tenant_id,
            &self.workspace_id,
            &self.run_key,
            &self.conflicting_event_id,
        )
    }
}

/// Primary key for catalog run index rows: (`org_id`, `workspace_id`, `run_id`, `task_key`).
pub type CatalogRunIndexKey = (String, String, String, String);

/// Catalog-facing run projection row.
///
/// This is a derived read model. The canonical source of truth remains the
/// orchestration run/task state produced from ledger events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogRunIndexRow {
    /// Projection schema version.
    pub schema_version: u32,
    /// Organization scope. In Arco-native state this maps to `tenant_id`.
    pub org_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Run identifier.
    pub run_id: String,
    /// Task key within the run.
    pub task_key: String,
    /// Plan identifier.
    pub plan_id: String,
    /// Optional run key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_key: Option<String>,
    /// Catalog-oriented run kind from run labels.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// External/catalog reference id from run labels.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference_id: Option<String>,
    /// Source type from run labels.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_type: Option<String>,
    /// Current run status.
    pub run_status: RunState,
    /// Whether cancellation has been requested while the run is still active.
    #[serde(default)]
    pub cancel_requested: bool,
    /// Current task status.
    pub task_status: TaskState,
    /// Asset key, when the task materializes a catalog asset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_key: Option<String>,
    /// Target namespace parsed from `asset_key`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_namespace: Option<String>,
    /// Target table parsed from `asset_key`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_table: Option<String>,
    /// Partition key, when the task targets a partition.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_key: Option<String>,
    /// Current attempt number.
    pub attempt: u32,
    /// Current attempt id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    /// Whether this task requires visible output.
    pub requires_visible_output: bool,
    /// Materialization id from worker output.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materialization_id: Option<String>,
    /// Output visibility state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_visibility_state: Option<OutputVisibilityState>,
    /// Output publish timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub published_at: Option<DateTime<Utc>>,
    /// Output publish error.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub publish_error: Option<String>,
    /// Delta table identifier from execution output.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_table: Option<String>,
    /// Delta version from execution output.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_version: Option<i64>,
    /// Delta partition from execution output.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_partition: Option<String>,
    /// Execution lineage reference.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_lineage_ref: Option<String>,
    /// Task start timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    /// Latest heartbeat timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_heartbeat_at: Option<DateTime<Utc>>,
    /// Run trigger timestamp.
    pub triggered_at: DateTime<Utc>,
    /// Run completion timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    /// Latest derived update timestamp.
    pub updated_at: DateTime<Utc>,
    /// Run code version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code_version: Option<String>,
    /// Error message for terminal failed/cancelled/skipped tasks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    /// ULID of the source run/task row that last modified this projection row.
    pub row_version: String,
}

impl CatalogRunIndexRow {
    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> CatalogRunIndexKey {
        (
            self.org_id.clone(),
            self.workspace_id.clone(),
            self.run_id.clone(),
            self.task_key.clone(),
        )
    }
}

/// Idempotency key index row.
///
/// Tracks processed idempotency keys to drop duplicate events across compaction runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdempotencyKeyRow {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Idempotency key (unique).
    pub idempotency_key: String,
    /// Event identifier that claimed this idempotency key.
    pub event_id: String,
    /// Event type that produced this idempotency key.
    pub event_type: String,
    /// When the event was recorded.
    pub recorded_at: DateTime<Utc>,
    /// ULID of last event that modified this row.
    pub row_version: String,
}

impl IdempotencyKeyRow {
    /// Returns whether this row keeps the size of a plan whose run has not folded.
    ///
    /// Only meaningful while runs are recounted, see [`PLAN_SIZE_PREFIX`].
    pub(super) fn keeps_waiting_plan_size(&self, runs: &HashMap<String, RunRow>) -> bool {
        self.event_type.starts_with(PLAN_SIZE_PREFIX)
            && self
                .idempotency_key
                .strip_prefix("plan:")
                .is_some_and(|run_id| !runs.contains_key(run_id))
    }

    /// Returns the primary key tuple.
    #[must_use]
    pub fn primary_key(&self) -> (&str, &str, &str) {
        (&self.tenant_id, &self.workspace_id, &self.idempotency_key)
    }
}

/// The task rows of one run, counted by state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct RunTaskCounts {
    rows: u32,
    completed: u32,
    succeeded: u32,
    failed: u32,
    skipped: u32,
    cancelled: u32,
}

impl RunTaskCounts {
    /// The counter of a terminal state.
    fn of_state(&mut self, state: TaskState) -> Option<&mut u32> {
        match state {
            TaskState::Succeeded => Some(&mut self.succeeded),
            TaskState::Failed => Some(&mut self.failed),
            TaskState::Skipped => Some(&mut self.skipped),
            TaskState::Cancelled => Some(&mut self.cancelled),
            TaskState::Planned
            | TaskState::Blocked
            | TaskState::Ready
            | TaskState::Dispatched
            | TaskState::Running
            | TaskState::RetryWait => None,
        }
    }

    fn add_row(&mut self, state: TaskState) {
        self.rows = self.rows.saturating_add(1);
        if let Some(counter) = self.of_state(state) {
            *counter = counter.saturating_add(1);
            self.completed = self.completed.saturating_add(1);
        }
    }

    fn change_state(&mut self, from: TaskState, to: TaskState) {
        if let Some(counter) = self.of_state(from) {
            *counter = counter.saturating_sub(1);
            self.completed = self.completed.saturating_sub(1);
        }
        if let Some(counter) = self.of_state(to) {
            *counter = counter.saturating_add(1);
            self.completed = self.completed.saturating_add(1);
        }
    }

    const fn agree_with(self, run: &RunRow) -> bool {
        self.rows == run.tasks_total
            && self.completed == run.tasks_completed
            && self.succeeded == run.tasks_succeeded
            && self.failed == run.tasks_failed
            && self.skipped == run.tasks_skipped
            && self.cancelled == run.tasks_cancelled
    }

    /// `run` with these counters. Its total never shrinks: a task without a row
    /// is a task that has not finished.
    fn applied_to(self, run: &RunRow) -> RunRow {
        RunRow {
            tasks_total: run.tasks_total.max(self.rows),
            tasks_completed: self.completed,
            tasks_succeeded: self.succeeded,
            tasks_failed: self.failed,
            tasks_skipped: self.skipped,
            tasks_cancelled: self.cancelled,
            ..run.clone()
        }
    }
}

/// The task rows of every run, counted once when a publication is folded and
/// kept current with each change to a row.
///
/// An event then costs as much as the rows it changes, not as all rows of the
/// workspace.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct WorkspaceTaskCounts(HashMap<String, RunTaskCounts>);

impl WorkspaceTaskCounts {
    fn of_rows<'a>(tasks: impl IntoIterator<Item = &'a TaskRow>) -> Self {
        let mut counts = Self::default();
        for task in tasks {
            counts.add_row(&task.run_id, task.state);
        }
        counts
    }

    fn of_run(&self, run_id: &str) -> RunTaskCounts {
        self.0.get(run_id).copied().unwrap_or_default()
    }

    fn add_row(&mut self, run_id: &str, state: TaskState) {
        if let Some(counts) = self.0.get_mut(run_id) {
            counts.add_row(state);
        } else {
            let mut counts = RunTaskCounts::default();
            counts.add_row(state);
            self.0.insert(run_id.to_string(), counts);
        }
    }

    fn change_state(&mut self, run_id: &str, from: TaskState, to: TaskState) {
        if let Some(counts) = self.0.get_mut(run_id) {
            counts.change_state(from, to);
        }
    }
}

/// The held verification fact that decided how a task ended.
///
/// The fact was accepted before the completion it waited for, under its own ID.
/// A run that changes because of it takes that ID as its row version.
struct HeldVerdict {
    event_id: String,
    timestamp: DateTime<Utc>,
    rejected: bool,
}

/// Fold state accumulator.
///
/// Holds the current state being built from events.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FoldState {
    /// Run rows keyed by `run_id`.
    pub runs: HashMap<String, RunRow>,

    /// Task rows keyed by (`run_id`, `task_key`).
    pub tasks: HashMap<(String, String), TaskRow>,

    /// Catalog-facing run index keyed by (`org_id`, `workspace_id`, `run_id`, `task_key`).
    pub catalog_run_index: HashMap<CatalogRunIndexKey, CatalogRunIndexRow>,

    /// Dependency edges keyed by (`run_id`, `upstream_task_key`, `downstream_task_key`).
    pub dep_satisfaction: HashMap<(String, String, String), DepSatisfactionRow>,

    /// Timer rows keyed by `timer_id`.
    pub timers: HashMap<String, TimerRow>,

    /// Dispatch outbox rows keyed by `dispatch_id`.
    pub dispatch_outbox: HashMap<String, DispatchOutboxRow>,

    /// Task dependencies (downstream -> list of upstreams).
    task_dependencies: HashMap<(String, String), Vec<String>>,

    /// Task dependents (upstream -> list of downstreams).
    task_dependents: HashMap<(String, String), Vec<String>>,

    // ========================================================================
    // Layer 2: Schedule/Sensor Automation
    // ========================================================================
    /// Schedule definition rows keyed by `schedule_id`.
    pub schedule_definitions: HashMap<String, ScheduleDefinitionRow>,

    /// Schedule state rows keyed by `schedule_id`.
    pub schedule_state: HashMap<String, ScheduleStateRow>,

    /// Schedule tick rows keyed by `tick_id`.
    pub schedule_ticks: HashMap<String, ScheduleTickRow>,

    /// Sensor state rows keyed by `sensor_id`.
    pub sensor_state: HashMap<String, SensorStateRow>,

    /// Sensor evaluation history rows keyed by `eval_id`.
    pub sensor_evals: HashMap<String, SensorEvalRow>,

    // ========================================================================
    // Layer 2: Backfill
    // ========================================================================
    /// Backfill rows keyed by `backfill_id`.
    pub backfills: HashMap<String, BackfillRow>,

    /// Backfill chunk rows keyed by `chunk_id`.
    pub backfill_chunks: HashMap<String, BackfillChunkRow>,

    // ========================================================================
    // Layer 2: Partition Status
    // ========================================================================
    /// Partition status rows keyed by (`asset_key`, `partition_key`).
    pub partition_status: HashMap<(String, String), PartitionStatusRow>,

    // ========================================================================
    // Layer 2: Run Key Index
    // ========================================================================
    /// Run key index keyed by `run_key`.
    pub run_key_index: HashMap<String, RunKeyIndexRow>,

    /// Run key conflicts keyed by `conflict_id`.
    pub run_key_conflicts: HashMap<String, RunKeyConflictRow>,

    // ========================================================================
    // Global Idempotency Index
    // ========================================================================
    /// Idempotency key index keyed by `idempotency_key`.
    pub idempotency_keys: HashMap<String, IdempotencyKeyRow>,

    // Derived from persisted idempotency rows when a projection is loaded.
    expired_attempt_versions: HashSet<String>,

    /// Timers whose `fire_at` this process took from the wall clock. Not persisted.
    clock_timers: HashSet<String>,

    // ========================================================================
    // Configuration
    // ========================================================================
    /// Transient fold mode selected by the publication's partition ordering marker.
    pub(crate) partition_materialization_order: bool,

    /// Transient fold mode selected by `completion_record.v1` as the folded publication records it.
    /// If set, a run's counters are taken from these counts of its task rows once an event is
    /// folded completely, instead of being raised with each task change. Boxed, because every
    /// future that holds a fold state grows with it.
    task_counts: Option<Box<WorkspaceTaskCounts>>,

    /// Whether the run of the event being folded had already finished before that event, with
    /// counters that disagreed with its task rows. Set only while an event is folded.
    finished_run_was_damaged: bool,

    /// Tenant secret for HMAC-based `run_id` generation.
    /// Default is empty (for testing); should be set in production.
    pub tenant_secret: Redacted<Vec<u8>>,
}

impl FoldState {
    /// Creates a new empty fold state.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Rebuilds dependency graphs from `dep_satisfaction` rows.
    ///
    /// Used after loading state from Parquet where graphs are not persisted.
    pub fn rebuild_dependency_graph(&mut self) {
        self.expired_attempt_versions = self
            .idempotency_keys
            .values()
            .filter(|row| {
                row.event_type == "TaskLeaseExpired"
                    && row.idempotency_key.starts_with("lease_expired:")
            })
            .map(|row| row.event_id.clone())
            .collect();
        self.task_dependencies.clear();
        self.task_dependents.clear();

        for key in self.tasks.keys() {
            self.task_dependencies.entry(key.clone()).or_default();
        }

        for edge in self.dep_satisfaction.values() {
            let upstream_key = (edge.run_id.clone(), edge.upstream_task_key.clone());
            let downstream_key = (edge.run_id.clone(), edge.downstream_task_key.clone());

            let deps = self
                .task_dependencies
                .entry(downstream_key.clone())
                .or_default();
            if !deps.contains(&edge.upstream_task_key) {
                deps.push(edge.upstream_task_key.clone());
            }

            let dependents = self.task_dependents.entry(upstream_key).or_default();
            if !dependents.contains(&edge.downstream_task_key) {
                dependents.push(edge.downstream_task_key.clone());
            }
        }
    }

    /// Counts runs from their task rows until [`Self::end_recount`].
    ///
    /// Until then, task rows change only through the fold and
    /// [`Self::forget_task_counts`].
    pub(crate) fn begin_recount(&mut self) {
        self.task_counts = Some(Box::new(WorkspaceTaskCounts::of_rows(self.tasks.values())));
    }

    pub(crate) fn end_recount(&mut self) {
        self.task_counts = None;
    }

    /// Whether the folded publication records `completion_record.v1`.
    pub(super) const fn recounts_runs(&self) -> bool {
        self.task_counts.is_some()
    }

    /// Drops the counts of runs whose task rows the retention window removed.
    pub(crate) fn forget_task_counts(&mut self, runs: &BTreeSet<String>) {
        if let Some(counts) = self.task_counts.as_mut() {
            counts.0.retain(|run_id, _| !runs.contains(run_id));
        }
    }

    /// Processes an orchestration event and updates state.
    pub fn fold_event(&mut self, event: &OrchestrationEvent) {
        self.fold_event_with_rivers_retry(event, false);
    }

    pub(crate) fn fold_event_with_rivers_retry(
        &mut self,
        event: &OrchestrationEvent,
        rivers_retry: bool,
    ) {
        #[cfg(test)]
        let twin = run_counter_tests::recounted_twin(self, event, rivers_retry);
        self.fold_one_event(event, rivers_retry);
        self.finished_run_was_damaged = false;
        #[cfg(test)]
        run_counter_tests::assert_twin(twin.as_ref(), self, event);
    }

    #[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
    fn fold_one_event(&mut self, event: &OrchestrationEvent, rivers_retry: bool) {
        if matches!(event.data, OrchestrationEventData::Unknown) {
            let event_type = match event.event_type.as_str() {
                "TaskLeaseExpired" => "TaskLeaseExpired",
                _ => "other",
            };
            counter!(metrics_names::UNKNOWN_EVENT_FOLDS_TOTAL, "event_type" => event_type)
                .increment(1);
        }
        if matches!(
            event.data,
            OrchestrationEventData::BackfillStateChanged { .. }
        ) {
            if self
                .idempotency_keys
                .get(event.idempotency_key.as_str())
                .is_some_and(|row| row.event_id == event.event_id)
                || self
                    .idempotency_keys
                    .contains_key(&format!("backfill_state_applied:{}", event.event_id))
                || self
                    .idempotency_keys
                    .contains_key(&format!("backfill_state_rejected:{}", event.event_id))
            {
                return;
            }
        } else if self
            .idempotency_keys
            .contains_key(event.idempotency_key.as_str())
        {
            if matches!(event.data, OrchestrationEventData::TaskLeaseExpired { .. }) {
                counter!(metrics_names::LEASE_EXPIRY_PRECONDITION_FAILED_TOTAL).increment(1);
            }
            return;
        }
        self.check_run_counters(event);
        let applied: bool;
        match &event.data {
            OrchestrationEventData::RunTriggered {
                run_id,
                plan_id,
                run_key,
                labels,
                code_version,
                ..
            } => {
                let changed = self.fold_run_triggered(
                    run_id,
                    plan_id,
                    run_key.clone(),
                    labels.clone(),
                    code_version.clone(),
                    &event.fold_capabilities,
                    &event.event_id,
                    event.timestamp,
                );
                applied = changed;
                if changed {
                    self.finish_run_event(event, run_id, None);
                }
            }
            OrchestrationEventData::PlanCreated { run_id, tasks, .. } => {
                let changed = !self.refuses_plan_key(event, run_id)
                    && self.fold_plan_created(
                        run_id,
                        tasks,
                        &event.fold_capabilities,
                        &event.event_id,
                        event.timestamp,
                    );
                applied = changed;
                if changed {
                    self.finish_run_event(event, run_id, None);
                }
            }
            OrchestrationEventData::TaskStarted {
                run_id,
                task_key,
                attempt,
                attempt_id,
                ..
            } => {
                let changed = self.fold_task_started(
                    run_id,
                    task_key,
                    *attempt,
                    attempt_id,
                    event.timestamp,
                    &event.event_id,
                );
                applied = changed;
                if changed {
                    self.finish_run_event(event, run_id, None);
                }
            }
            OrchestrationEventData::TaskHeartbeat {
                run_id,
                task_key,
                attempt,
                attempt_id,
                heartbeat_at,
                ..
            } => {
                // heartbeat_at is optional; use event timestamp as fallback
                let ts = heartbeat_at.unwrap_or(event.timestamp);
                let changed =
                    self.fold_task_heartbeat(run_id, task_key, *attempt, attempt_id, ts, event);
                applied = changed;
                if changed {
                    self.finish_run_event(event, run_id, None);
                }
            }
            OrchestrationEventData::TaskLeaseExpired { .. } => {
                applied = self.fold_task_lease_expired(event, rivers_retry);
            }
            OrchestrationEventData::TaskFinished {
                run_id,
                task_key,
                attempt,
                attempt_id,
                outcome,
                materialization_id,
                error_message,
                output,
                error,
                asset_key,
                partition_key,
                code_version,
                ..
            } => {
                let changed = self.fold_task_finished(
                    run_id,
                    task_key,
                    *attempt,
                    attempt_id,
                    *outcome,
                    error.as_ref().map(CallbackTaskError::effective_retryable),
                    materialization_id.as_deref(),
                    error_message.clone(),
                    output.as_ref(),
                    asset_key.as_deref(),
                    partition_key.as_deref(),
                    code_version.as_deref(),
                    &event.event_id,
                    event.timestamp,
                    &event.tenant_id,
                    &event.workspace_id,
                    false,
                );
                applied = changed;
                if changed {
                    let verdict = self.apply_held_output_visibility(
                        run_id,
                        task_key,
                        *attempt,
                        attempt_id,
                        *outcome == TaskOutcome::Succeeded,
                        event,
                    );
                    self.finish_run_event(event, run_id, verdict.as_ref());
                }
            }
            OrchestrationEventData::TaskCompletionRecorded {
                run_id,
                task_key,
                attempt,
                attempt_id,
                outcome,
                materialization_id,
                error_message,
                output,
                error,
                asset_key,
                partition_key,
                code_version,
                output_visibility,
                ..
            } => {
                let completion_applied = self.fold_task_finished(
                    run_id,
                    task_key,
                    *attempt,
                    attempt_id,
                    *outcome,
                    error.as_ref().map(CallbackTaskError::effective_retryable),
                    materialization_id.as_deref(),
                    error_message.clone(),
                    output.as_ref(),
                    asset_key.as_deref(),
                    partition_key.as_deref(),
                    code_version.as_deref(),
                    &event.event_id,
                    event.timestamp,
                    &event.tenant_id,
                    &event.workspace_id,
                    rivers_retry,
                );
                let visibility_applied = if completion_applied && *outcome == TaskOutcome::Succeeded
                {
                    output_visibility.as_ref().is_some_and(|update| {
                        self.fold_task_output_visibility_changed(
                            run_id,
                            task_key,
                            *attempt,
                            attempt_id,
                            update.visibility_state,
                            update.published_at,
                            update.publish_error.as_deref(),
                            update.publication.as_ref(),
                            &event.event_id,
                            event.timestamp,
                            &event.tenant_id,
                            &event.workspace_id,
                        )
                    })
                } else {
                    false
                };
                let verdict = if completion_applied {
                    self.apply_held_output_visibility(
                        run_id,
                        task_key,
                        *attempt,
                        attempt_id,
                        *outcome == TaskOutcome::Succeeded,
                        event,
                    )
                } else {
                    None
                };
                applied = completion_applied || visibility_applied;
                if completion_applied || visibility_applied {
                    self.finish_run_event(event, run_id, verdict.as_ref());
                }
            }
            OrchestrationEventData::TaskOutputVisibilityChanged {
                run_id,
                task_key,
                attempt,
                attempt_id,
                visibility_state,
                published_at,
                publish_error,
                publication,
            } => {
                let changed = self.fold_task_output_visibility_changed(
                    run_id,
                    task_key,
                    *attempt,
                    attempt_id,
                    *visibility_state,
                    *published_at,
                    publish_error.as_deref(),
                    publication.as_ref(),
                    &event.event_id,
                    event.timestamp,
                    &event.tenant_id,
                    &event.workspace_id,
                );
                applied = changed;
                if changed {
                    self.finish_run_event(event, run_id, None);
                }
            }
            OrchestrationEventData::DispatchRequested {
                run_id,
                task_key,
                attempt,
                attempt_id,
                worker_queue,
                dispatch_id,
            } => {
                let changed = self.fold_dispatch_requested(
                    run_id,
                    task_key,
                    *attempt,
                    attempt_id,
                    worker_queue,
                    dispatch_id,
                    &event.event_id,
                    event.timestamp,
                );
                applied = changed;
                if changed {
                    self.finish_run_event(event, run_id, None);
                }
            }
            OrchestrationEventData::DispatchEnqueued {
                dispatch_id,
                run_id,
                task_key,
                attempt,
                cloud_task_id,
            } => {
                applied = self.fold_dispatch_enqueued(
                    dispatch_id,
                    run_id.as_deref(),
                    task_key.as_deref(),
                    *attempt,
                    cloud_task_id,
                    &event.event_id,
                    event.timestamp,
                );
            }
            OrchestrationEventData::TimerRequested {
                timer_id,
                timer_type,
                run_id,
                task_key,
                attempt,
                fire_at,
            } => {
                applied = self.fold_timer_requested(
                    timer_id,
                    *timer_type,
                    run_id.as_deref(),
                    task_key.as_deref(),
                    *attempt,
                    *fire_at,
                    &event.event_id,
                );
            }
            OrchestrationEventData::TimerEnqueued {
                timer_id,
                run_id,
                task_key,
                attempt,
                cloud_task_id,
            } => {
                applied = self.fold_timer_enqueued(
                    timer_id,
                    run_id.as_deref(),
                    task_key.as_deref(),
                    *attempt,
                    cloud_task_id,
                    &event.event_id,
                );
            }
            OrchestrationEventData::TimerFired {
                timer_id,
                timer_type,
                run_id,
                task_key,
                attempt,
            } => {
                applied = self.fold_timer_fired(
                    timer_id,
                    *timer_type,
                    run_id.as_deref(),
                    task_key.as_deref(),
                    *attempt,
                    &event.event_id,
                );
            }
            OrchestrationEventData::RunCancelRequested { run_id, .. } => {
                let changed =
                    self.fold_run_cancel_requested(run_id, &event.event_id, event.timestamp);
                applied = changed;
                if changed {
                    self.finish_run_event(event, run_id, None);
                }
            }

            // Layer 2 automation events
            OrchestrationEventData::ScheduleDefinitionUpserted {
                schedule_id,
                cron_expression,
                timezone,
                catchup_window_minutes,
                asset_selection,
                code_version,
                max_catchup_ticks,
                enabled,
            } => {
                applied = self.fold_schedule_definition_upserted(
                    &event.tenant_id,
                    &event.workspace_id,
                    schedule_id,
                    cron_expression,
                    timezone,
                    *catchup_window_minutes,
                    asset_selection,
                    code_version.clone(),
                    *max_catchup_ticks,
                    *enabled,
                    event.timestamp,
                    &event.event_id,
                );
            }

            OrchestrationEventData::ScheduleTicked {
                schedule_id,
                scheduled_for,
                tick_id,
                definition_version,
                asset_selection,
                partition_selection,
                status,
                run_key,
                request_fingerprint,
            } => {
                applied = self.fold_schedule_ticked(
                    &event.tenant_id,
                    &event.workspace_id,
                    schedule_id,
                    *scheduled_for,
                    tick_id,
                    definition_version,
                    asset_selection,
                    partition_selection.clone(),
                    status.clone(),
                    run_key.clone(),
                    request_fingerprint.clone(),
                    &event.event_id,
                );
            }

            // Layer 2 sensor events
            OrchestrationEventData::SensorEvaluated {
                sensor_id,
                eval_id,
                cursor_before,
                cursor_after,
                expected_state_version,
                trigger_source,
                run_requests,
                status,
            } => {
                applied = self.fold_sensor_evaluated(
                    &event.tenant_id,
                    &event.workspace_id,
                    sensor_id,
                    eval_id,
                    cursor_before.clone(),
                    cursor_after.clone(),
                    *expected_state_version,
                    trigger_source,
                    run_requests,
                    status,
                    event.timestamp,
                    &event.event_id,
                );
            }

            // Layer 2 automation events
            OrchestrationEventData::RunRequested {
                run_key,
                request_fingerprint,
                asset_selection,
                partition_selection,
                trigger_source_ref,
                labels,
                code_version,
            } => {
                if self.should_drop_run_requested_for_stale_sensor_eval(trigger_source_ref) {
                    applied = false;
                } else {
                    applied = self.fold_run_requested(
                        &event.tenant_id,
                        &event.workspace_id,
                        run_key,
                        request_fingerprint,
                        asset_selection,
                        partition_selection.as_ref(),
                        trigger_source_ref,
                        labels,
                        code_version.clone(),
                        event.timestamp,
                        &event.event_id,
                    );
                }
            }
            OrchestrationEventData::RunRequestRejected { .. } => {
                applied = true;
            }
            OrchestrationEventData::BackfillCreated {
                backfill_id,
                client_request_id: _,
                asset_selection,
                code_version,
                partition_selector,
                total_partitions,
                chunk_size,
                max_concurrent_runs,
                parent_backfill_id,
            } => {
                applied = self.fold_backfill_created(
                    &event.tenant_id,
                    &event.workspace_id,
                    backfill_id,
                    asset_selection,
                    code_version.clone(),
                    partition_selector,
                    *total_partitions,
                    *chunk_size,
                    *max_concurrent_runs,
                    parent_backfill_id.as_ref(),
                    event.timestamp,
                    &event.event_id,
                );
            }
            OrchestrationEventData::BackfillLegacyRejected {
                backfill_id,
                reason,
            } => {
                applied = if let Some(backfill) = self.backfills.get_mut(backfill_id) {
                    if backfill.state == BackfillState::Running {
                        backfill.state = BackfillState::Failed;
                        backfill.state_version = backfill.state_version.saturating_add(1);
                        if event.event_id > backfill.row_version {
                            backfill.row_version.clone_from(&event.event_id);
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                if applied {
                    let shape = match reason.as_str() {
                        "legacy_shape_unsupported/unpinned_range" => "unpinned_range",
                        "legacy_shape_unsupported/unpinned_filter" => "unpinned_filter",
                        "legacy_shape_unsupported/legacy_chunk_unstarted_single" => {
                            "legacy_chunk_unstarted_single"
                        }
                        "legacy_shape_unsupported/legacy_chunk_started" => "legacy_chunk_started",
                        "legacy_shape_unsupported/legacy_chunk_unstarted_multi" => {
                            "legacy_chunk_unstarted_multi"
                        }
                        "legacy_shape_unsupported/noncanonical_explicit_keys" => {
                            "noncanonical_explicit_keys"
                        }
                        _ => "other",
                    };
                    metrics::counter!(metrics_names::BACKFILL_LEGACY_REJECTIONS_TOTAL, "reason" => shape).increment(1);
                    tracing::warn!(%backfill_id, %reason, "legacy backfill requires recreation");
                    self.idempotency_keys.insert(
                        event.idempotency_key.clone(),
                        IdempotencyKeyRow {
                            tenant_id: event.tenant_id.clone(),
                            workspace_id: event.workspace_id.clone(),
                            idempotency_key: event.idempotency_key.clone(),
                            event_id: event.event_id.clone(),
                            event_type: format!("BackfillLegacyRejected:{reason}"),
                            recorded_at: event.timestamp,
                            row_version: event.event_id.clone(),
                        },
                    );
                }
            }
            OrchestrationEventData::BackfillPlanningFailed {
                backfill_id,
                reason,
            } => {
                applied = if let Some(backfill) = self.backfills.get_mut(backfill_id) {
                    if backfill.state == BackfillState::Running {
                        backfill.state = BackfillState::Failed;
                        backfill.state_version = backfill.state_version.saturating_add(1);
                        if event.event_id > backfill.row_version {
                            backfill.row_version.clone_from(&event.event_id);
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                if applied {
                    let class = if reason.starts_with("integrity/") {
                        "integrity"
                    } else if reason.starts_with("manifest_rejected/") {
                        "manifest_rejected"
                    } else {
                        "invalid_selector"
                    };
                    metrics::counter!(metrics_names::BACKFILL_PLANNING_FAILURES_TOTAL, "class" => class).increment(1);
                    self.idempotency_keys.insert(
                        event.idempotency_key.clone(),
                        IdempotencyKeyRow {
                            tenant_id: event.tenant_id.clone(),
                            workspace_id: event.workspace_id.clone(),
                            idempotency_key: event.idempotency_key.clone(),
                            event_id: event.event_id.clone(),
                            event_type: format!("BackfillPlanningFailed:{reason}"),
                            recorded_at: event.timestamp,
                            row_version: event.event_id.clone(),
                        },
                    );
                }
            }
            OrchestrationEventData::BackfillChunkPlanned {
                backfill_id,
                chunk_id,
                chunk_index,
                partition_keys,
                run_key,
                request_fingerprint: _,
            } => {
                applied = self.fold_backfill_chunk_planned(
                    &event.tenant_id,
                    &event.workspace_id,
                    backfill_id,
                    chunk_id,
                    *chunk_index,
                    partition_keys,
                    run_key,
                    &event.event_id,
                );
            }
            OrchestrationEventData::BackfillStateChanged {
                backfill_id,
                from_state,
                to_state,
                state_version,
                changed_by,
            } => {
                applied = self.fold_backfill_state_changed(
                    backfill_id,
                    *from_state,
                    *to_state,
                    *state_version,
                    changed_by.is_some()
                        || matches!(to_state, BackfillState::Paused | BackfillState::Cancelled)
                        || (*from_state == BackfillState::Paused
                            && *to_state == BackfillState::Running),
                    &event.event_id,
                );
                if applied {
                    let applied_key = format!("backfill_state_applied:{}", event.event_id);
                    self.idempotency_keys.insert(
                        applied_key.clone(),
                        IdempotencyKeyRow {
                            tenant_id: event.tenant_id.clone(),
                            workspace_id: event.workspace_id.clone(),
                            idempotency_key: applied_key,
                            event_id: event.event_id.clone(),
                            event_type: "BackfillStateChangeApplied".into(),
                            recorded_at: event.timestamp,
                            row_version: event.event_id.clone(),
                        },
                    );
                } else {
                    let rejected_key = format!("backfill_state_rejected:{}", event.event_id);
                    self.idempotency_keys.insert(
                        rejected_key.clone(),
                        IdempotencyKeyRow {
                            tenant_id: event.tenant_id.clone(),
                            workspace_id: event.workspace_id.clone(),
                            idempotency_key: rejected_key,
                            event_id: event.event_id.clone(),
                            event_type: "BackfillStateChangeRejected:InvalidTransition".into(),
                            recorded_at: event.timestamp,
                            row_version: event.event_id.clone(),
                        },
                    );
                }
            }
            OrchestrationEventData::Unknown => {
                applied = false;
                tracing::warn!(
                    event_id = %event.event_id,
                    event_type = %event.event_type,
                    event_version = event.event_version,
                    "skipping unknown orchestration event data tag"
                );
            }
        }

        if applied {
            self.settle_run_of_dispatch_or_timer(event);
            self.record_idempotency_key(event);
            if let OrchestrationEventData::RunRequestRejected { reason, .. } = &event.data
                && let Some(row) = self.idempotency_keys.get_mut(&event.idempotency_key)
            {
                row.event_type = format!("RunRequestRejected:{reason}");
            }
            self.track_plan_size(event);
            let chunk_id = match &event.data {
                OrchestrationEventData::RunRequestRejected { run_key, .. } => {
                    Self::partitioned_chunk_id(run_key)
                }
                OrchestrationEventData::RunRequested {
                    trigger_source_ref: SourceRef::Backfill { chunk_id, .. },
                    ..
                }
                | OrchestrationEventData::BackfillChunkPlanned { chunk_id, .. } => {
                    Some(chunk_id.clone())
                }
                _ => event
                    .data
                    .run_id()
                    .and_then(|run_id| self.runs.get(run_id))
                    .and_then(|run| run.run_key.as_deref())
                    .and_then(Self::partitioned_chunk_id),
            };
            if let Some(chunk_id) = chunk_id {
                self.refresh_partitioned_backfill_chunk(&chunk_id, &event.event_id);
            }
        }
    }

    fn partitioned_chunk_id(run_key: &str) -> Option<String> {
        let (prefix, partition_index) = run_key.rsplit_once(":v2:part:")?;
        partition_index.parse::<usize>().ok()?;
        let (backfill_id, chunk_index) =
            prefix.strip_prefix("backfill:")?.rsplit_once(":chunk:")?;
        chunk_index.parse::<u32>().ok()?;
        Some(format!("{backfill_id}:{chunk_index}"))
    }

    /// Returns a run's state after accounting for required output visibility.
    #[must_use]
    pub fn effective_run_state(&self, run_id: &str) -> Option<RunState> {
        let run = self.runs.get(run_id)?;
        if run.state == RunState::Cancelled {
            return Some(RunState::Cancelled);
        }
        let mut pending = false;
        for task in self.tasks.values().filter(|task| task.run_id == run_id) {
            if task.requires_visible_output && task.state == TaskState::Succeeded {
                match task.output_visibility_state {
                    Some(OutputVisibilityState::Failed) => return Some(RunState::Failed),
                    None | Some(OutputVisibilityState::Pending) => pending = true,
                    Some(OutputVisibilityState::Visible) => {}
                }
            }
        }
        if run.state == RunState::Succeeded && pending {
            Some(RunState::Running)
        } else {
            Some(run.state)
        }
    }

    /// Applies the visibility facts held for `attempt` once its completion has
    /// folded, in event-ID order, and discards facts for that attempt or
    /// earlier ones. A completion that did not succeed discards them all.
    ///
    /// Returns the fact that decided the task, if the run follows from it.
    #[allow(clippy::too_many_arguments)]
    fn apply_held_output_visibility(
        &mut self,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        succeeded: bool,
        event: &OrchestrationEvent,
    ) -> Option<HeldVerdict> {
        let key = (run_id.to_string(), task_key.to_string());
        let task = self.tasks.get_mut(&key)?;
        if task.held_output_visibility.is_empty() {
            return None;
        }
        let (due, later): (Vec<_>, Vec<_>) = std::mem::take(&mut task.held_output_visibility)
            .into_iter()
            .partition(|held| held.attempt <= attempt);
        task.held_output_visibility = later;
        if !succeeded {
            return None;
        }
        let binding = self.releases_on_verified_output(run_id);
        let mut verdict = None;
        for held in due
            .into_iter()
            .filter(|held| held.attempt == attempt && held.attempt_id == attempt_id)
        {
            let was_visible = self.tasks.get(&key).is_some_and(|task| {
                task.output_visibility_state == Some(OutputVisibilityState::Visible)
            });
            let applied = self.fold_task_output_visibility_changed(
                run_id,
                task_key,
                held.attempt,
                &held.attempt_id,
                held.visibility_state,
                held.published_at,
                held.publish_error.as_deref(),
                held.publication.as_ref(),
                &held.event_id,
                held.timestamp,
                &event.tenant_id,
                &event.workspace_id,
            );
            let decides = match held.visibility_state {
                OutputVisibilityState::Visible => !was_visible,
                OutputVisibilityState::Failed => true,
                OutputVisibilityState::Pending => false,
            };
            if binding && applied && decides {
                verdict = Some(HeldVerdict {
                    event_id: held.event_id,
                    timestamp: held.timestamp,
                    rejected: held.visibility_state == OutputVisibilityState::Failed,
                });
            }
        }
        verdict
    }

    /// Returns whether a run is held open only by owner verification of its
    /// outputs: it is bound to the verified-output rule, every task is
    /// terminal, and a successful task's required output is not yet
    /// `Visible`.
    ///
    /// Such a run has stopped executing, so it is not cancellable: the
    /// verification settles it. Runs without the binding never qualify.
    #[must_use]
    pub fn run_awaits_publication(&self, run_id: &str) -> bool {
        self.runs
            .get(run_id)
            .is_some_and(|run| self.awaits_publication(run))
    }

    fn awaits_publication(&self, run: &RunRow) -> bool {
        dependency_release::releases_on_verified_output(run)
            && !run.state.is_terminal()
            && run.tasks_total > 0
            && run.tasks_completed == run.tasks_total
            && self.has_unverified_required_output(&run.run_id)
    }

    /// Returns whether a successful task of the run still awaits owner
    /// verification of a required output.
    fn has_unverified_required_output(&self, run_id: &str) -> bool {
        self.tasks.values().any(|task| {
            task.run_id == run_id
                && task.requires_visible_output
                && task.state == TaskState::Succeeded
                && task.output_visibility_state != Some(OutputVisibilityState::Visible)
        })
    }

    /// Counts the task rows of a run, from the running counts while there are any.
    fn count_run_tasks(&self, run_id: &str) -> RunTaskCounts {
        self.task_counts.as_ref().map_or_else(
            || {
                WorkspaceTaskCounts::of_rows(
                    self.tasks.values().filter(|task| task.run_id == run_id),
                )
                .of_run(run_id)
            },
            |counts| counts.of_run(run_id),
        )
    }

    /// Returns whether the recount refuses a plan because of its idempotency key,
    /// and reports it.
    ///
    /// The size of such a plan could not be found again. If all its rows were lost,
    /// its run would look like one without a plan. The event stays in the ledger and
    /// changes nothing: no row, and no idempotency key. It is folded once like any
    /// other event without effect, and the events after it are not held up.
    fn refuses_plan_key(&self, event: &OrchestrationEvent, run_id: &str) -> bool {
        if !self.recounts_runs() || event.idempotency_key == plan_key(run_id) {
            return false;
        }
        counter!(metrics_names::PLAN_KEY_REFUSED_TOTAL).increment(1);
        tracing::warn!(
            run_id,
            event_id = %event.event_id,
            idempotency_key = %event.idempotency_key,
            "refusing a plan whose idempotency key is not that of its run"
        );
        true
    }

    /// Keeps the size of a plan that folds before its run, for
    /// [`Self::expected_run_tasks`], until the run row has it.
    ///
    /// Without a run row no other row says how many tasks the plan has, so the
    /// loss of a task row would go unseen. The size is appended to the event type
    /// of the plan's idempotency row, as the reason of a rejected run request is.
    /// The run's trigger removes it again, and the row then expires as any other.
    ///
    /// The size is the number of rows the plan creates. Only the worker-pull path
    /// rejects a plan that names a task twice before it is folded. Such a plan has
    /// fewer rows than definitions, so a late run could not finish by the latter.
    fn track_plan_size(&mut self, event: &OrchestrationEvent) {
        if self.task_counts.is_none() {
            return;
        }
        match &event.data {
            OrchestrationEventData::PlanCreated { run_id, .. }
                if !self.runs.contains_key(run_id) =>
            {
                let size = self.count_run_tasks(run_id).rows;
                if let Some(row) = self.idempotency_keys.get_mut(&plan_key(run_id)) {
                    row.event_type = format!("{PLAN_SIZE_PREFIX}{size}");
                }
            }
            OrchestrationEventData::RunTriggered { run_id, .. } => {
                if let Some(row) = self.idempotency_keys.get_mut(&plan_key(run_id))
                    && row.event_type.starts_with(PLAN_SIZE_PREFIX)
                {
                    // The row version stays that of the plan, as in a history without
                    // a stored size. The change is still published and kept: a delta
                    // has every row that differs in any field, and of two rows with
                    // the same version the merge takes the later one.
                    row.event_type = "PlanCreated".to_string();
                }
            }
            _ => {}
        }
    }

    /// The size of a plan that folded before its run. Always `None` unless runs
    /// are recounted.
    fn waiting_plan_size(&self, run_id: &str) -> Option<u32> {
        if !self.recounts_runs() {
            return None;
        }
        self.idempotency_keys
            .get(&plan_key(run_id))?
            .event_type
            .strip_prefix(PLAN_SIZE_PREFIX)?
            .parse()
            .ok()
    }

    /// How many tasks a run without a run row must have, given its task rows.
    ///
    /// If the size of the plan is not known, a lost row cannot be excluded. One
    /// more task than there are rows is then expected, so the run stays open.
    fn expected_run_tasks(&self, run_id: &str, rows: u32) -> u32 {
        match self.waiting_plan_size(run_id) {
            Some(size) => size.max(rows),
            None if rows == 0 && !self.idempotency_keys.contains_key(&plan_key(run_id)) => 0,
            None => rows.saturating_add(1),
        }
    }

    /// Reports a run whose stored counters disagree with its task rows, or that
    /// has fewer rows than its plan had tasks. A run whose trigger folds only now
    /// is compared with its plan.
    ///
    /// This runs before the event is folded. Afterwards the event has changed
    /// the rows, so a healthy run would look damaged, and the recount would hide
    /// real damage.
    fn check_run_counters(&mut self, event: &OrchestrationEvent) {
        if self.task_counts.is_none() {
            return;
        }
        let Some(run_id) = event.data.run_id() else {
            return;
        };
        let counts = self.count_run_tasks(run_id);
        let run = self.runs.get(run_id);
        let (expected, damaged) = match run {
            Some(run) => (run.tasks_total, !counts.agree_with(run)),
            None if matches!(event.data, OrchestrationEventData::RunTriggered { .. }) => {
                let expected = self.expected_run_tasks(run_id, counts.rows);
                (expected, expected != counts.rows)
            }
            None => return,
        };
        if !damaged {
            return;
        }
        counter!(metrics_names::RUN_COUNTER_MISMATCH_TOTAL).increment(1);
        tracing::warn!(
            run_id,
            event_id = %event.event_id,
            event_type = %event.event_type,
            tasks_total = expected,
            task_rows = counts.rows,
            tasks_completed = run.map(|run| run.tasks_completed),
            completed_task_rows = counts.completed,
            "run counters disagree with the task rows of the run"
        );
        self.finished_run_was_damaged = run.is_some_and(|run| run.state.is_terminal());
    }

    /// Settles the run that `event` changed, and only then refreshes the catalog
    /// index, which copies the run's state.
    fn finish_run_event(
        &mut self,
        event: &OrchestrationEvent,
        run_id: &str,
        verdict: Option<&HeldVerdict>,
    ) {
        self.settle_recounted_run(run_id, event, verdict);
        self.refresh_catalog_run_index_for_run(
            &event.tenant_id,
            &event.workspace_id,
            run_id,
            event.timestamp,
        );
    }

    /// Dispatch acknowledgements and timers change no task state, so they never
    /// refreshed the catalog index. They only need it when the recount corrects
    /// a run that was already damaged.
    fn settle_run_of_dispatch_or_timer(&mut self, event: &OrchestrationEvent) {
        if matches!(
            event.data,
            OrchestrationEventData::DispatchEnqueued { .. }
                | OrchestrationEventData::TimerRequested { .. }
                | OrchestrationEventData::TimerEnqueued { .. }
                | OrchestrationEventData::TimerFired { .. }
        ) && let Some(run_id) = event.data.run_id()
            && self.settle_recounted_run(run_id, event, None)
        {
            self.refresh_catalog_run_index_for_run(
                &event.tenant_id,
                &event.workspace_id,
                run_id,
                event.timestamp,
            );
        }
    }

    /// Counts a run from its task rows and settles its state, completion time
    /// and row version. Returns whether the run row changed.
    ///
    /// Only while runs are recounted; otherwise each task change has already
    /// raised the counters. This runs once per event, after all facts that were
    /// held for it. A missing task row counts as not finished, so a damaged run
    /// stays open. A run that had finished before the event keeps its state and
    /// completion time, and is left as it is if it was already damaged then.
    fn settle_recounted_run(
        &mut self,
        run_id: &str,
        event: &OrchestrationEvent,
        verdict: Option<&HeldVerdict>,
    ) -> bool {
        if self.task_counts.is_none() {
            return false;
        }
        let Some(run) = self.runs.get(run_id) else {
            return false;
        };
        let finished = run.state.is_terminal();
        if finished && self.finished_run_was_damaged {
            return false;
        }
        let mut settled = self.count_run_tasks(run_id).applied_to(run);
        // Without tasks there is nothing to derive a state from: the plan and
        // the cancellation of such a run set it themselves.
        if !finished && settled.tasks_total > 0 {
            settled.state = self.settled_run_state(&settled);
        }
        // A rejection changes the counters. A verification changes the run only
        // if it was the last thing the run waited for.
        let (version, timestamp) = verdict
            .filter(|held| held.rejected || (!finished && settled.state == RunState::Succeeded))
            .map_or((&event.event_id, event.timestamp), |held| {
                (&held.event_id, held.timestamp)
            });
        if !finished && settled.state.is_terminal() {
            settled.completed_at = Some(if dependency_release::releases_on_verified_output(run) {
                self.verified_output_run_completed_at(run_id, settled.state)
                    .unwrap_or(timestamp)
            } else {
                timestamp
            });
        }
        if settled == *run {
            return false;
        }
        settled.row_version.clone_from(version);
        self.runs.insert(run_id.to_string(), settled);
        true
    }

    /// The state a run's task counters settle it to: `Triggered` before it has
    /// a plan, `Running` while a task is unfinished, then `Cancelled`, `Failed`
    /// or `Succeeded`. A run bound to the verified-output rule whose tasks have
    /// all finished stays `Running` while a successful task's required output
    /// is not yet `Visible`.
    ///
    /// Rebuilding a run from task rows that folded before its `RunTriggered`
    /// and settling a bound run both derive the state here, so they cannot
    /// disagree.
    fn settled_run_state(&self, run: &RunRow) -> RunState {
        if run.tasks_total == 0 {
            RunState::Triggered
        } else if run.tasks_completed < run.tasks_total {
            RunState::Running
        } else if run.tasks_cancelled > 0 {
            RunState::Cancelled
        } else if run.tasks_failed > 0 {
            RunState::Failed
        } else if dependency_release::releases_on_verified_output(run)
            && self.has_unverified_required_output(&run.run_id)
        {
            RunState::Running
        } else {
            RunState::Succeeded
        }
    }

    /// When a run bound to the verified-output rule finished, given the
    /// terminal state it settles to: the latest of its tasks' completion
    /// times and, only for a `Succeeded` run, its verified required outputs'
    /// publication times. A `Failed` or `Cancelled` run finished when its last
    /// task did; a publication verified after that does not move it.
    ///
    /// Settling the run, cancelling it and rebuilding it from task rows all use
    /// this, so its completion time does not depend on fold order.
    fn verified_output_run_completed_at(
        &self,
        run_id: &str,
        state: RunState,
    ) -> Option<DateTime<Utc>> {
        self.tasks
            .values()
            .filter(|task| task.run_id == run_id)
            .flat_map(|task| {
                let published = (state == RunState::Succeeded
                    && task.requires_visible_output
                    && task.state == TaskState::Succeeded
                    && task.output_visibility_state == Some(OutputVisibilityState::Visible))
                .then_some(task.published_at)
                .flatten();
                [task.completed_at, published]
            })
            .flatten()
            .max()
    }

    fn refresh_partitioned_backfill_chunk(&mut self, chunk_id: &str, event_id: &str) {
        let Some(chunk) = self
            .backfill_chunks
            .get(chunk_id)
            .filter(|chunk| chunk.is_partitioned_run_format())
        else {
            return;
        };
        let mut latest = event_id;
        let mut any_run = false;
        let mut all_terminal = !chunk.partition_keys.is_empty();
        let mut all_succeeded = true;
        for key in chunk.run_keys() {
            if let Some(rejection) = self
                .idempotency_keys
                .get(&format!("run_request_rejected:{key}"))
            {
                latest = latest.max(rejection.row_version.as_str());
                all_succeeded = false;
                continue;
            }
            let Some(index) = self.run_key_index.get(&key) else {
                all_terminal = false;
                continue;
            };
            latest = latest.max(index.row_version.as_str());
            let Some(run) = self.runs.get(&index.run_id) else {
                all_terminal = false;
                continue;
            };
            latest = latest.max(run.row_version.as_str());
            for task in self.tasks.values().filter(|task| task.run_id == run.run_id) {
                latest = latest.max(task.row_version.as_str());
            }
            let effective = self.effective_run_state(&run.run_id).unwrap_or(run.state);
            any_run = true;
            all_terminal &= effective.is_terminal();
            all_succeeded &= effective == RunState::Succeeded;
        }
        let next = if all_terminal {
            if all_succeeded {
                ChunkState::Succeeded
            } else {
                ChunkState::Failed
            }
        } else if any_run {
            ChunkState::Running
        } else {
            ChunkState::Planned
        };
        if next == chunk.state {
            return;
        }
        let previous = chunk.state;
        let backfill_id = chunk.backfill_id.clone();
        let version = latest.max(chunk.row_version.as_str()).to_string();
        if let Some(chunk) = self.backfill_chunks.get_mut(chunk_id) {
            chunk.state = next;
            chunk.row_version.clone_from(&version);
        }
        if let Some(backfill) = self.backfills.get_mut(&backfill_id) {
            if previous == ChunkState::Succeeded {
                backfill.completed_chunks = backfill.completed_chunks.saturating_sub(1);
            }
            if previous == ChunkState::Failed {
                backfill.failed_chunks = backfill.failed_chunks.saturating_sub(1);
            }
            if next == ChunkState::Succeeded {
                backfill.completed_chunks = backfill.completed_chunks.saturating_add(1);
            }
            if next == ChunkState::Failed {
                backfill.failed_chunks = backfill.failed_chunks.saturating_add(1);
            }
            if version.as_str() > backfill.row_version.as_str() {
                backfill.row_version = version;
            }
        }
    }

    fn fold_run_cancel_requested(
        &mut self,
        run_id: &str,
        event_id: &str,
        timestamp: DateTime<Utc>,
    ) -> bool {
        // Check if run exists and is not already terminal
        let run_is_terminal = self.runs.get(run_id).is_some_and(|r| r.state.is_terminal());
        // A bound run that only awaits owner verification has stopped
        // executing: like a terminal run, it is not cancelled.
        let awaits_publication = if self.task_counts.is_some() {
            self.runs.get(run_id).is_some_and(|run| {
                self.awaits_publication(&self.count_run_tasks(run_id).applied_to(run))
            })
        } else {
            self.run_awaits_publication(run_id)
        };
        if run_is_terminal || awaits_publication {
            return false;
        }

        // Set cancel_requested flag on run
        let mut changed = if let Some(run) = self.runs.get_mut(run_id) {
            run.cancel_requested = true;
            run.row_version = event_id.to_string();
            true
        } else {
            false
        };

        // Collect task keys to cancel (non-terminal, non-running)
        // Running tasks will check cancel_requested on heartbeat and be signaled by workers
        let tasks_to_cancel: Vec<(String, String)> = self
            .tasks
            .iter()
            .filter(|((r, _), task)| {
                r == run_id && !task.state.is_terminal() && task.state != TaskState::Running
            })
            .map(|(key, _)| key.clone())
            .collect();

        // Under the verified-output rule a cancelled task records when it was
        // cancelled, so the run's completion time, derived from its tasks, is
        // the same whether the cancel folds before or after other facts.
        let verified_output_release = self.releases_on_verified_output(run_id);

        // Cancel each task and update run counters
        for task_key in tasks_to_cancel {
            if let Some(task) = self.tasks.get_mut(&task_key) {
                if let Some(counts) = self.task_counts.as_mut() {
                    counts.change_state(run_id, task.state, TaskState::Cancelled);
                }
                task.state = TaskState::Cancelled;
                task.held_output_visibility.clear();
                if verified_output_release {
                    task.completed_at = Some(timestamp);
                }
                task.row_version = event_id.to_string();
                changed = true;
            }

            if self.task_counts.is_none()
                && let Some(run) = self.runs.get_mut(run_id)
            {
                run.tasks_cancelled += 1;
                run.tasks_completed += 1;
                run.row_version = event_id.to_string();
            }
        }

        // Check if run is now complete (all tasks terminal)
        let completed_at = if verified_output_release {
            self.verified_output_run_completed_at(run_id, RunState::Cancelled)
                .unwrap_or(timestamp)
        } else {
            timestamp
        };
        // A recounted run is settled from its rows after the event. Only a run
        // without tasks is finished here, because it has no row to settle from.
        let completes = self.runs.get(run_id).is_some_and(|run| {
            if self.task_counts.is_some() {
                run.tasks_total == 0 && self.count_run_tasks(run_id).rows == 0
            } else {
                run.tasks_completed == run.tasks_total
            }
        });
        if completes && let Some(run) = self.runs.get_mut(run_id) {
            run.state = RunState::Cancelled;
            run.completed_at = Some(completed_at);
            run.row_version = event_id.to_string();
            changed = true;
        }

        changed
    }

    #[allow(clippy::too_many_arguments)]
    fn fold_run_triggered(
        &mut self,
        run_id: &str,
        plan_id: &str,
        run_key: Option<String>,
        labels: HashMap<String, String>,
        code_version: Option<String>,
        fold_capabilities: &BTreeSet<String>,
        event_id: &str,
        timestamp: DateTime<Utc>,
    ) -> bool {
        if self.runs.contains_key(run_id) {
            return false;
        }
        let mut tasks_total = 0_u32;
        let mut tasks_completed = 0_u32;
        let mut tasks_succeeded = 0_u32;
        let mut tasks_failed = 0_u32;
        let mut tasks_skipped = 0_u32;
        let mut tasks_cancelled = 0_u32;
        let mut completed_at: Option<DateTime<Utc>> = None;

        for task in self.tasks.values().filter(|task| task.run_id == run_id) {
            tasks_total = tasks_total.saturating_add(1);
            if task.state.is_terminal() {
                tasks_completed = tasks_completed.saturating_add(1);
                match task.state {
                    TaskState::Succeeded => tasks_succeeded = tasks_succeeded.saturating_add(1),
                    TaskState::Failed => tasks_failed = tasks_failed.saturating_add(1),
                    TaskState::Skipped => tasks_skipped = tasks_skipped.saturating_add(1),
                    TaskState::Cancelled => tasks_cancelled = tasks_cancelled.saturating_add(1),
                    _ => {}
                }
                completed_at = match (completed_at, task.completed_at) {
                    (Some(current), Some(candidate)) => Some(current.max(candidate)),
                    (None, Some(candidate)) => Some(candidate),
                    (current, None) => current,
                };
            }
        }

        if self.task_counts.is_some() {
            tasks_total = self.expected_run_tasks(run_id, tasks_total);
        }

        // Task rows can fold before their run when the trigger's event ID
        // sorts after them. The run's state then follows from those rows,
        // under the same settlement rule as every later event: a bound run
        // whose required output is not yet verified is not finished.
        let mut run = RunRow {
            run_id: run_id.to_string(),
            plan_id: plan_id.to_string(),
            state: RunState::Triggered,
            run_key,
            labels,
            code_version,
            fold_capabilities: fold_capabilities.clone(),
            cancel_requested: false,
            tasks_total,
            tasks_completed,
            tasks_succeeded,
            tasks_failed,
            tasks_skipped,
            tasks_cancelled,
            triggered_at: timestamp,
            completed_at: None,
            row_version: event_id.to_string(),
        };
        run.state = self.settled_run_state(&run);
        if run.state.is_terminal() {
            run.completed_at = if dependency_release::releases_on_verified_output(&run) {
                self.verified_output_run_completed_at(run_id, run.state)
            } else {
                completed_at
            };
        }
        self.runs.insert(run_id.to_string(), run);
        true
    }

    fn fold_plan_created(
        &mut self,
        run_id: &str,
        task_defs: &[TaskDef],
        fold_capabilities: &BTreeSet<String>,
        event_id: &str,
        timestamp: DateTime<Utc>,
    ) -> bool {
        if self.tasks.keys().any(|(r, _)| r == run_id) {
            return false;
        }
        // Without task rows the run may still have had a plan. Another plan, or
        // the same one again, must not hide that the rows were lost. Before the
        // run exists, the idempotency row of the first plan stops a second one.
        if self.recounts_runs() && self.runs.get(run_id).is_some_and(|run| run.tasks_total > 0) {
            return false;
        }
        // Update run with task count
        let mut changed = if let Some(run) = self.runs.get_mut(run_id) {
            run.tasks_total = u32::try_from(task_defs.len()).unwrap_or(u32::MAX);
            run.state = RunState::Running;
            run.row_version = event_id.to_string();
            true
        } else {
            false
        };

        // Build dependency graph
        for task_def in task_defs {
            let task_key = (run_id.to_string(), task_def.key.clone());

            // Store dependencies
            self.task_dependencies
                .insert(task_key.clone(), task_def.depends_on.clone());

            // Store dependents (reverse lookup)
            for upstream in &task_def.depends_on {
                self.task_dependents
                    .entry((run_id.to_string(), upstream.clone()))
                    .or_default()
                    .push(task_def.key.clone());
            }
        }

        // Create task rows and dependency edges
        for task_def in task_defs {
            let deps_total = u32::try_from(task_def.depends_on.len()).unwrap_or(u32::MAX);
            let initial_state = if deps_total == 0 {
                TaskState::Ready
            } else {
                TaskState::Blocked
            };

            let task_row = TaskRow {
                run_id: run_id.to_string(),
                task_key: task_def.key.clone(),
                state: initial_state,
                attempt: 0,
                attempt_id: None,
                started_at: None,
                completed_at: None,
                error_message: None,
                deps_total,
                deps_satisfied_count: 0,
                max_attempts: task_def.max_attempts,
                heartbeat_timeout_sec: task_def.heartbeat_timeout_sec,
                last_heartbeat_at: None,
                ready_at: if initial_state == TaskState::Ready {
                    Some(timestamp)
                } else {
                    None
                },
                asset_key: task_def.asset_key.clone(),
                partition_key: task_def.partition_key.clone(),
                requires_visible_output: task_def.requires_visible_output,
                fold_capabilities: fold_capabilities.clone(),
                materialization_code_version: None,
                materialization_event_id: None,
                held_output_visibility: Vec::new(),
                materialization_id: None,
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                publication: None,
                retry_not_before: None,
                delta_table: None,
                delta_version: None,
                delta_partition: None,
                execution_lineage_ref: None,
                row_version: event_id.to_string(),
            };

            let replaced = self
                .tasks
                .insert((run_id.to_string(), task_def.key.clone()), task_row);
            if replaced.is_none()
                && let Some(counts) = self.task_counts.as_mut()
            {
                counts.add_row(run_id, initial_state);
            }
            changed = true;

            // Create dependency satisfaction edges
            for upstream in &task_def.depends_on {
                let edge_key = (run_id.to_string(), upstream.clone(), task_def.key.clone());
                self.dep_satisfaction.insert(
                    edge_key,
                    DepSatisfactionRow {
                        run_id: run_id.to_string(),
                        upstream_task_key: upstream.clone(),
                        downstream_task_key: task_def.key.clone(),
                        satisfied: false,
                        resolution: None,
                        satisfied_at: None,
                        satisfying_attempt: None,
                        row_version: event_id.to_string(),
                    },
                );
            }
        }

        changed
    }

    fn fold_task_lease_expired(&mut self, event: &OrchestrationEvent, rivers_retry: bool) -> bool {
        let OrchestrationEventData::TaskLeaseExpired {
            run_id,
            task_key,
            attempt,
            attempt_id,
            observed_row_version,
            ..
        } = &event.data
        else {
            return false;
        };
        let key = (run_id.clone(), task_key.clone());
        let matches = self.tasks.get(&key).is_some_and(|task| {
            task.state == TaskState::Running
                && task.attempt == *attempt
                && task.attempt_id.as_deref() == Some(attempt_id.as_str())
                && task.row_version == *observed_row_version
        });
        let applied = matches
            && self.fold_task_finished(
                run_id,
                task_key,
                *attempt,
                attempt_id,
                TaskOutcome::Failed,
                Some(true),
                None,
                Some("lease_expired".to_string()),
                None,
                None,
                None,
                None,
                &event.event_id,
                event.timestamp,
                &event.tenant_id,
                &event.workspace_id,
                rivers_retry,
            );
        if applied {
            if let Some(task) = self.tasks.get_mut(&key)
                && let Some(deadline) = task.retry_not_before
            {
                let anchor =
                    Self::server_reference_time(&event.event_id).unwrap_or(event.timestamp);
                let backoff = deadline.signed_duration_since(anchor);
                let deadline = event
                    .timestamp
                    .checked_add_signed(backoff)
                    .map_or(deadline, |from_observation| deadline.max(from_observation));
                let width = (backoff.num_seconds() / 4).max(1);
                let hash = sha2::Sha256::digest(event.event_id.as_bytes());
                let jitter = 1 + i64::from(hash.first().copied().unwrap_or(0)) % width;
                task.retry_not_before = deadline
                    .checked_add_signed(chrono::Duration::seconds(jitter))
                    .or(Some(deadline));
            }
            self.finish_run_event(event, run_id, None);
        } else {
            counter!(metrics_names::LEASE_EXPIRY_PRECONDITION_FAILED_TOTAL).increment(1);
        }
        applied
    }

    /// Returns whether the selected task identity was closed by a durable lease expiry.
    #[must_use]
    pub fn is_expired_attempt(
        &self,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
    ) -> bool {
        self.tasks
            .get(&(run_id.to_string(), task_key.to_string()))
            .is_some_and(|task| {
                task.attempt == attempt
                    && task.attempt_id.as_deref() == Some(attempt_id)
                    && self.expired_attempt_versions.contains(&task.row_version)
            })
    }

    fn fold_task_started(
        &mut self,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        timestamp: DateTime<Utc>,
        event_id: &str,
    ) -> bool {
        if self.is_expired_attempt(run_id, task_key, attempt, attempt_id) {
            return false;
        }
        let key = (run_id.to_string(), task_key.to_string());

        if let Some(task) = self.tasks.get_mut(&key) {
            if task.state.is_terminal() {
                return false;
            }
            // Update if this is a newer or equal attempt (handles retries).
            // A TaskStarted for attempt N should always override attempt < N.
            if attempt >= task.attempt {
                if attempt == task.attempt
                    && let Some(current_attempt_id) = task.attempt_id.as_deref()
                    && current_attempt_id != attempt_id
                {
                    return false;
                }
                task.state = TaskState::Running;
                task.attempt = attempt;
                task.attempt_id = Some(attempt_id.to_string());
                task.started_at = Some(timestamp);
                task.row_version = event_id.to_string();
                self.prune_dispatch_outbox_row(run_id, task_key, attempt);
                return true;
            }
        }
        false
    }

    fn fold_task_heartbeat(
        &mut self,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        heartbeat_at: DateTime<Utc>,
        event: &OrchestrationEvent,
    ) -> bool {
        if self.is_expired_attempt(run_id, task_key, attempt, attempt_id) {
            return false;
        }
        let key = (run_id.to_string(), task_key.to_string());
        if let Some(task) = self.tasks.get_mut(&key) {
            if task.state.is_terminal() {
                return false;
            }
            // Only update if attempt_id matches (concurrency guard per ADR-022)
            if task.attempt_id.as_deref() == Some(attempt_id) && task.attempt == attempt {
                task.last_heartbeat_at = Some(if event.server_heartbeat_version == Some(2) {
                    task.last_heartbeat_at
                        .map_or(heartbeat_at, |previous| previous.max(heartbeat_at))
                } else {
                    heartbeat_at
                });
                task.row_version.clone_from(&event.event_id);
                return true;
            }
        }
        false
    }

    /// Deterministic retry backoff for a failed attempt entering `RetryWait`.
    ///
    /// The deadline this produces activates the anti-entropy
    /// `retry_wait_bootstrap` repair (issue #337 / #250): the sweeper creates
    /// the next attempt's dispatch once `retry_not_before` has passed, so no
    /// separate retry timer bootstrap is required. Derived only from event
    /// data (`attempt`), so replay is byte-stable.
    ///
    /// Backoff doubles per completed attempt from a 30-second base and is
    /// capped at 15 minutes. The deployed sweeper cadence (one scan per
    /// minute to five minutes) means short backoffs round up to the next
    /// sweep, which is acceptable slack for a repair path.
    fn retry_backoff(attempt: u32) -> chrono::Duration {
        const BASE_SECONDS: i64 = 30;
        const MAX_SECONDS: i64 = 15 * 60;
        let doublings = attempt.saturating_sub(1).min(6);
        let seconds = BASE_SECONDS.saturating_mul(1_i64 << doublings);
        chrono::Duration::seconds(seconds.min(MAX_SECONDS))
    }

    /// Server-minted reference time for an event, from its event-id ULID.
    ///
    /// Event ids are ULIDs generated by the process that appends the event, so
    /// their embedded millisecond is a server clock reading that no worker can
    /// influence. Anything scheduled from event data — most importantly the
    /// retry deadline — is anchored here rather than on `event.timestamp`,
    /// which carries producer-supplied metadata.
    ///
    /// Returns `None` for ids that are not ULIDs (deterministic test ids,
    /// legacy events) or whose millisecond falls outside the representable
    /// range. Retry scheduling falls back to the event timestamp in that case.
    /// No wall clock is consulted, so replay stays byte-stable.
    pub(crate) fn server_reference_time(event_id: &str) -> Option<DateTime<Utc>> {
        let ulid = Ulid::from_string(event_id).ok()?;
        let millis = i64::try_from(ulid.timestamp_ms()).ok()?;
        DateTime::<Utc>::from_timestamp_millis(millis)
    }

    /// Computes the deadline before which a `RetryWait` attempt must not be
    /// redispatched.
    ///
    /// Anchored on server-minted event-id time and computed with checked
    /// arithmetic. An overflow yields `None`, which the anti-entropy sweeper
    /// reads as "no deadline recorded" and bootstraps immediately: a retry that
    /// happens too early is recoverable, a retry that never happens is not.
    fn retry_deadline(
        event_id: &str,
        timestamp: DateTime<Utc>,
        attempt: u32,
    ) -> Option<DateTime<Utc>> {
        let anchor = Self::server_reference_time(event_id).unwrap_or(timestamp);
        anchor.checked_add_signed(Self::retry_backoff(attempt))
    }

    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_lines)]
    #[allow(clippy::cognitive_complexity)]
    fn fold_task_finished(
        &mut self,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        outcome: TaskOutcome,
        failure_retryable: Option<bool>,
        materialization_id: Option<&str>,
        error_message: Option<String>,
        output: Option<&CallbackTaskOutput>,
        asset_key: Option<&str>,
        partition_key: Option<&str>,
        code_version: Option<&str>,
        event_id: &str,
        timestamp: DateTime<Utc>,
        tenant_id: &str,
        workspace_id: &str,
        rivers_retry: bool,
    ) -> bool {
        if self.is_expired_attempt(run_id, task_key, attempt, attempt_id) {
            return false;
        }
        let key = (run_id.to_string(), task_key.to_string());

        if let Some(task) = self.tasks.get(&key)
            && (task.state.is_terminal() || (rivers_retry && task.state == TaskState::RetryWait))
            && task.attempt == attempt
            && task.attempt_id.as_deref() == Some(attempt_id)
        {
            return false;
        }

        // Check if this is a stale attempt event (INV-8)
        let is_current_attempt = self
            .tasks
            .get(&key)
            .is_some_and(|t| t.attempt_id.as_deref() == Some(attempt_id) && t.attempt == attempt);

        if !is_current_attempt && self.tasks.contains_key(&key) {
            // Stale attempt event - reject to prevent state regression
            return false;
        }

        let metadata = Self::extract_execution_metadata(materialization_id, output, partition_key);
        let effective_partition_key = partition_key.or(metadata.delta_partition.as_deref());

        let retry_cancelled = rivers_retry
            && self
                .runs
                .get(run_id)
                .is_some_and(|run| run.cancel_requested);
        let verified_output_release = self.releases_on_verified_output(run_id);
        if let Some(task) = self.tasks.get_mut(&key) {
            let rivers_deadline = if rivers_retry
                && outcome == TaskOutcome::Failed
                && !retry_cancelled
            {
                super::super::retry_policy::retry_delay(
                    task.max_attempts,
                    attempt,
                    failure_retryable.unwrap_or(true),
                )
                .and_then(|delay| Self::server_reference_time(event_id)?.checked_add_signed(delay))
            } else {
                None
            };
            let can_retry = if rivers_retry {
                rivers_deadline.is_some()
            } else {
                failure_retryable.unwrap_or(true) && task.attempt < task.max_attempts
            };
            let new_state = match outcome {
                TaskOutcome::Succeeded => TaskState::Succeeded,
                TaskOutcome::Failed => {
                    // Legacy and controller-authored failure facts have no
                    // structured error, so preserve their retryable behavior.
                    if can_retry {
                        TaskState::RetryWait
                    } else {
                        TaskState::Failed
                    }
                }
                TaskOutcome::Skipped => TaskState::Skipped,
                TaskOutcome::Cancelled => TaskState::Cancelled,
            };

            if let Some(counts) = self.task_counts.as_mut() {
                counts.change_state(run_id, task.state, new_state);
            }
            task.state = new_state;
            task.row_version = event_id.to_string();
            if task.asset_key.is_none() {
                task.asset_key = asset_key.map(ToString::to_string);
            }
            if task.partition_key.is_none() {
                task.partition_key = effective_partition_key.map(ToString::to_string);
            }
            if new_state.is_terminal() {
                task.completed_at = Some(timestamp);
            }
            match outcome {
                TaskOutcome::Succeeded => {
                    task.error_message = None;
                    task.retry_not_before = None;
                }
                TaskOutcome::Failed | TaskOutcome::Skipped | TaskOutcome::Cancelled => {
                    task.error_message = error_message;
                    if new_state == TaskState::RetryWait {
                        // Schedule the retry at fold time (issue #337): nothing
                        // else durably emits a first retry deadline, and the
                        // anti-entropy sweeper only bootstraps the next attempt
                        // once `retry_not_before` has passed. The anchor is
                        // server-minted event-id time, never the worker's
                        // reported completion clock, and the addition is
                        // checked so a pathological id cannot panic or wrap.
                        task.retry_not_before = if rivers_retry {
                            rivers_deadline
                        } else {
                            Self::retry_deadline(event_id, timestamp, task.attempt)
                        };
                    } else {
                        task.retry_not_before = None;
                    }
                }
            }

            if outcome == TaskOutcome::Succeeded {
                let lineage_ref =
                    Self::build_execution_lineage_ref(run_id, task_key, attempt, &metadata);

                task.materialization_id
                    .clone_from(&metadata.materialization_id);
                task.publication = output.and_then(|output| output.publication.clone());
                if task.output_visibility_state.is_none() {
                    task.published_at = None;
                    task.publish_error = None;
                }
                task.delta_table.clone_from(&metadata.delta_table);
                task.delta_version = metadata.delta_version;
                task.delta_partition.clone_from(&metadata.delta_partition);
                task.execution_lineage_ref = Some(lineage_ref);
            } else if outcome != TaskOutcome::Succeeded {
                task.output_visibility_state = None;
                task.published_at = None;
                task.publish_error = None;
                task.publication = None;
            }

            // Update run counters
            if new_state.is_terminal()
                && self.task_counts.is_none()
                && let Some(run) = self.runs.get_mut(run_id)
            {
                run.tasks_completed += 1;
                match new_state {
                    TaskState::Succeeded => run.tasks_succeeded += 1,
                    TaskState::Failed => run.tasks_failed += 1,
                    TaskState::Skipped => run.tasks_skipped += 1,
                    TaskState::Cancelled => run.tasks_cancelled += 1,
                    _ => {}
                }
                run.row_version = event_id.to_string();

                // Check if run is complete. A run bound to the verified-output
                // rule is settled below instead, so it never enters a terminal
                // state it would have to leave.
                if run.tasks_completed == run.tasks_total && !verified_output_release {
                    run.state = if run.tasks_cancelled > 0 {
                        RunState::Cancelled
                    } else if run.tasks_failed > 0 {
                        RunState::Failed
                    } else {
                        RunState::Succeeded
                    };
                    run.completed_at = Some(timestamp);
                }
            }

            // Under the verified-output rule, a required output holds its
            // dependents and its materialization record until it is Visible.
            let awaits_verified_output = verified_output_release
                && task.requires_visible_output
                && task.output_visibility_state != Some(OutputVisibilityState::Visible);
            // The deferred materialization records the completion's code
            // version, as a materialization recorded at completion does.
            // An attempt that ended without success can no longer be
            // verified: drop the facts held for it (lease expiry included).
            if outcome != TaskOutcome::Succeeded {
                task.held_output_visibility
                    .retain(|held| held.attempt > attempt);
            }
            let defers_materialization =
                outcome == TaskOutcome::Succeeded && awaits_verified_output;
            task.materialization_code_version = defers_materialization
                .then(|| code_version.map(ToString::to_string))
                .flatten();
            task.materialization_event_id = defers_materialization.then(|| event_id.to_string());

            // Satisfy downstream dependencies (for success)
            if outcome == TaskOutcome::Succeeded {
                if !awaits_verified_output {
                    self.satisfy_downstream_edges(
                        run_id,
                        task_key,
                        DepResolution::Success,
                        attempt,
                        event_id,
                        timestamp,
                    );
                }

                // Update partition status (P0-5: only on success)
                if let (Some(asset_key), Some(partition_key)) = (asset_key, effective_partition_key)
                    && !awaits_verified_output
                {
                    let lineage_ref =
                        Self::build_execution_lineage_ref(run_id, task_key, attempt, &metadata);
                    self.update_partition_materialization(
                        tenant_id,
                        workspace_id,
                        asset_key,
                        partition_key,
                        run_id,
                        code_version,
                        metadata.delta_table.as_deref(),
                        metadata.delta_version,
                        metadata.delta_partition.as_deref(),
                        Some(lineage_ref.as_str()),
                        &timestamp,
                        event_id,
                        verified_output_release,
                    );
                }
            } else if outcome == TaskOutcome::Failed && new_state == TaskState::Failed {
                // Terminal failure - propagate to downstream
                self.propagate_failure(
                    run_id,
                    task_key,
                    DepResolution::Failed,
                    event_id,
                    timestamp,
                );
            } else if outcome == TaskOutcome::Skipped {
                self.propagate_failure(
                    run_id,
                    task_key,
                    DepResolution::Skipped,
                    event_id,
                    timestamp,
                );
            } else if outcome == TaskOutcome::Cancelled {
                self.propagate_failure(
                    run_id,
                    task_key,
                    DepResolution::Cancelled,
                    event_id,
                    timestamp,
                );
            }

            // Always update last_attempt_* fields (P0-5: every attempt, regardless of outcome)
            if let (Some(asset_key), Some(partition_key)) = (asset_key, effective_partition_key) {
                self.update_partition_attempt(
                    tenant_id,
                    workspace_id,
                    asset_key,
                    partition_key,
                    run_id,
                    outcome,
                    &timestamp,
                    event_id,
                    verified_output_release,
                );
            }
            if verified_output_release {
                self.settle_verified_output_run(run_id, event_id, timestamp);
            }
            return true;
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    fn fold_task_output_visibility_changed(
        &mut self,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        visibility_state: OutputVisibilityState,
        published_at: Option<DateTime<Utc>>,
        publish_error: Option<&str>,
        publication: Option<&arco_worker_contract::PublicationDescriptor>,
        event_id: &str,
        timestamp: DateTime<Utc>,
        tenant_id: &str,
        workspace_id: &str,
    ) -> bool {
        let key = (run_id.to_string(), task_key.to_string());
        let verified_output_release = self.releases_on_verified_output(run_id);

        let Some(task) = self.tasks.get_mut(&key) else {
            return false;
        };

        let is_current_attempt =
            task.attempt == attempt && task.attempt_id.as_deref() == Some(attempt_id);
        // A fact for an attempt whose completion has not folded yet: hold it
        // under the verified-output rule and apply it after that completion.
        // Only the attempt in flight and the next one can still complete, so
        // facts for later attempt numbers are not held.
        let completion_pending = attempt == task.attempt.saturating_add(1)
            || (is_current_attempt
                && matches!(task.state, TaskState::Dispatched | TaskState::Running));
        if verified_output_release && task.requires_visible_output && completion_pending {
            return hold_output_visibility(
                task,
                HeldOutputVisibility {
                    attempt,
                    attempt_id: attempt_id.to_string(),
                    visibility_state,
                    published_at,
                    publish_error: publish_error.map(ToString::to_string),
                    publication: publication.cloned(),
                    event_id: event_id.to_string(),
                    timestamp,
                },
            );
        }
        if !is_current_attempt || task.state != TaskState::Succeeded {
            return false;
        }

        if task.output_visibility_state == Some(OutputVisibilityState::Visible)
            && visibility_state != OutputVisibilityState::Visible
        {
            return false;
        }

        // Under the verified-output rule a definitive verification failure
        // fails the task below, so no later visibility event can apply.
        let gates_dependents = verified_output_release && task.requires_visible_output;
        let became_visible = visibility_state == OutputVisibilityState::Visible
            && task.output_visibility_state != Some(OutputVisibilityState::Visible);

        if let (Some(existing), Some(incoming)) = (&task.publication, publication)
            && !existing.same_immutable_claim(incoming)
        {
            return false;
        }

        task.output_visibility_state = Some(visibility_state);
        if let Some(publication) = publication {
            let should_enrich = publication.owner_evidence.is_some()
                || task
                    .publication
                    .as_ref()
                    .is_none_or(|existing| existing.owner_evidence.is_none());
            if should_enrich {
                task.publication = Some(publication.clone());
            }
        }
        task.row_version = event_id.to_string();
        match visibility_state {
            OutputVisibilityState::Pending => {
                task.published_at = None;
                task.publish_error = None;
            }
            OutputVisibilityState::Visible => {
                task.published_at = Some(published_at.unwrap_or(timestamp));
                task.publish_error = None;
            }
            OutputVisibilityState::Failed => {
                task.published_at = None;
                task.publish_error = publish_error.map(ToString::to_string);
            }
        }
        if gates_dependents {
            match visibility_state {
                OutputVisibilityState::Visible if became_visible => {
                    self.release_verified_output(
                        run_id,
                        task_key,
                        event_id,
                        timestamp,
                        tenant_id,
                        workspace_id,
                    );
                }
                OutputVisibilityState::Failed => {
                    self.fail_unverified_output(
                        run_id,
                        task_key,
                        event_id,
                        timestamp,
                        tenant_id,
                        workspace_id,
                    );
                }
                OutputVisibilityState::Pending | OutputVisibilityState::Visible => {}
            }
            self.settle_verified_output_run(run_id, event_id, timestamp);
        }
        true
    }

    /// Returns whether the run is bound to the verified-output
    /// dependency-release rule: by its frozen run event, or, while its
    /// `RunTriggered` has not folded yet, by its frozen plan, which carries the
    /// same binding. Runs without it fold as before.
    fn releases_on_verified_output(&self, run_id: &str) -> bool {
        self.runs.get(run_id).map_or_else(
            || {
                self.tasks.values().any(|task| {
                    task.run_id == run_id
                        && task
                            .fold_capabilities
                            .contains(dependency_release::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
                })
            },
            dependency_release::releases_on_verified_output,
        )
    }

    /// Settles the state of a run bound to the verified-output rule.
    ///
    /// Such a run is complete only when every task is terminal and no
    /// successful task still awaits verification of a required output, so the
    /// run row and the catalog run index agree with the public run state.
    ///
    /// A terminal run (`Succeeded`, `Failed` or `Cancelled`) is never moved:
    /// a late verification cannot change how a finished run ended. The fold
    /// leaves completion of a bound run to this function, so a bound run only
    /// becomes terminal here or through cancellation.
    fn settle_verified_output_run(
        &mut self,
        run_id: &str,
        event_id: &str,
        timestamp: DateTime<Utc>,
    ) {
        // A recounted run is settled once, after the whole event.
        if self.task_counts.is_some() {
            return;
        }
        let Some(run) = self.runs.get(run_id) else {
            return;
        };
        if run.state.is_terminal() || run.tasks_completed < run.tasks_total {
            return;
        }
        let state = self.settled_run_state(run);
        let completed_at = state.is_terminal().then(|| {
            self.verified_output_run_completed_at(run_id, state)
                .unwrap_or(timestamp)
        });
        let Some(run) = self.runs.get_mut(run_id) else {
            return;
        };
        if run.state == state {
            return;
        }
        run.state = state;
        run.completed_at = completed_at;
        run.row_version = event_id.to_string();
    }

    /// Fails a successful task whose required output definitively failed owner
    /// verification, and skips its dependents as after any upstream failure.
    #[allow(clippy::too_many_arguments)]
    fn fail_unverified_output(
        &mut self,
        run_id: &str,
        task_key: &str,
        event_id: &str,
        timestamp: DateTime<Utc>,
        tenant_id: &str,
        workspace_id: &str,
    ) {
        let key = (run_id.to_string(), task_key.to_string());
        let Some(task) = self.tasks.get_mut(&key) else {
            return;
        };
        if let Some(counts) = self.task_counts.as_mut() {
            counts.change_state(run_id, task.state, TaskState::Failed);
        }
        task.state = TaskState::Failed;
        task.error_message = Some(format!(
            "output verification failed: {}",
            task.publish_error
                .as_deref()
                .unwrap_or("publication rejected")
        ));
        task.retry_not_before = None;
        task.row_version = event_id.to_string();
        let partition = task.asset_key.clone().zip(task.partition_key.clone());
        // The verdict judges the attempt its completion recorded, so the
        // failed outcome replaces that attempt's record, versioned by it.
        let attempt_version = task
            .materialization_event_id
            .clone()
            .unwrap_or_else(|| event_id.to_string());
        if self.task_counts.is_none()
            && let Some(run) = self.runs.get_mut(run_id)
        {
            run.tasks_succeeded = run.tasks_succeeded.saturating_sub(1);
            run.tasks_failed = run.tasks_failed.saturating_add(1);
            run.row_version = event_id.to_string();
        }
        if let Some((asset_key, partition_key)) = partition {
            self.update_partition_attempt(
                tenant_id,
                workspace_id,
                &asset_key,
                &partition_key,
                run_id,
                TaskOutcome::Failed,
                &timestamp,
                &attempt_version,
                true,
            );
        }
        self.propagate_unverified_output(run_id, task_key, event_id, timestamp);
    }

    /// Releases the dependents of an upstream whose required output has just
    /// become Visible, and records the verified materialization.
    fn release_verified_output(
        &mut self,
        run_id: &str,
        task_key: &str,
        event_id: &str,
        timestamp: DateTime<Utc>,
        tenant_id: &str,
        workspace_id: &str,
    ) {
        let Some(task) = self
            .tasks
            .get(&(run_id.to_string(), task_key.to_string()))
            .cloned()
        else {
            return;
        };
        self.satisfy_downstream_edges(
            run_id,
            task_key,
            DepResolution::Success,
            task.attempt,
            event_id,
            timestamp,
        );
        let (Some(asset_key), Some(partition_key)) =
            (task.asset_key.as_deref(), task.partition_key.as_deref())
        else {
            return;
        };
        self.update_partition_materialization(
            tenant_id,
            workspace_id,
            asset_key,
            partition_key,
            run_id,
            task.materialization_code_version.as_deref(),
            task.delta_table.as_deref(),
            task.delta_version,
            task.delta_partition.as_deref(),
            task.execution_lineage_ref.as_deref(),
            &task.published_at.unwrap_or(timestamp),
            // Versioned by the completion that produced it.
            task.materialization_event_id.as_deref().unwrap_or(event_id),
            true,
        );
    }

    /// Treats a failed verification of a required output as an upstream
    /// failure: dependents are skipped with [`UPSTREAM_OUTPUT_UNVERIFIED`] as
    /// their reason.
    ///
    /// [`UPSTREAM_OUTPUT_UNVERIFIED`]: dependency_release::UPSTREAM_OUTPUT_UNVERIFIED
    fn propagate_unverified_output(
        &mut self,
        run_id: &str,
        task_key: &str,
        event_id: &str,
        timestamp: DateTime<Utc>,
    ) {
        self.propagate_failure(run_id, task_key, DepResolution::Failed, event_id, timestamp);
        let reason = format!(
            "{}: upstream task {task_key} output failed verification",
            dependency_release::UPSTREAM_OUTPUT_UNVERIFIED
        );
        let mut pending = VecDeque::from([task_key.to_string()]);
        let mut visited = HashSet::new();
        while let Some(upstream) = pending.pop_front() {
            for downstream in self.get_dependents(run_id, &upstream) {
                if !visited.insert(downstream.clone()) {
                    continue;
                }
                let Some(task) = self
                    .tasks
                    .get_mut(&(run_id.to_string(), downstream.clone()))
                else {
                    continue;
                };
                // Only tasks this propagation skipped carry its row version.
                if task.state == TaskState::Skipped && task.row_version == event_id {
                    task.error_message = Some(reason.clone());
                    pending.push_back(downstream);
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn fold_dispatch_requested(
        &mut self,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        worker_queue: &str,
        dispatch_id: &str,
        event_id: &str,
        timestamp: DateTime<Utc>,
    ) -> bool {
        let task_lookup_key = (run_id.to_string(), task_key.to_string());
        let mut outbox_attempt_id: Option<String> = None;
        let mut outbox_exists = false;
        let mut task_changed = false;
        let mut outbox_changed = false;

        if self.dispatch_attempt_consumed(run_id, task_key, attempt) {
            self.prune_dispatch_outbox_row(run_id, task_key, attempt);
            return false;
        }

        if let Some(existing) = self.dispatch_outbox.get_mut(dispatch_id) {
            outbox_exists = true;
            if existing.attempt_id.is_empty() {
                existing.attempt_id = attempt_id.to_string();
                outbox_changed = true;
            }
            if existing.worker_queue.is_empty()
                || (existing.worker_queue == "default-queue" && worker_queue != "default-queue")
            {
                existing.worker_queue = worker_queue.to_string();
                outbox_changed = true;
            }
            outbox_attempt_id = Some(existing.attempt_id.clone());
        }

        if let Some(task) = self.tasks.get_mut(&task_lookup_key)
            && !task.state.is_terminal()
            && matches!(
                task.state,
                TaskState::Ready | TaskState::RetryWait | TaskState::Dispatched
            )
            && attempt >= task.attempt
        {
            let desired_attempt_id = outbox_attempt_id.as_deref().unwrap_or(attempt_id);
            let should_update = task.state != TaskState::Dispatched
                || task.attempt != attempt
                || task.attempt_id.as_deref() != Some(desired_attempt_id);

            if should_update {
                task.state = TaskState::Dispatched;
                task.attempt = attempt;
                task.attempt_id = Some(desired_attempt_id.to_string());
                task.retry_not_before = None;
                task.row_version = event_id.to_string();
                task_changed = true;
            }
        }

        if outbox_exists {
            // Row already exists (e.g., DispatchEnqueued arrived first out-of-order)
            // Fill in missing critical fields regardless of event ordering
            // Don't update row_version or status - the existing row has newer state
            return task_changed || outbox_changed;
        }

        self.dispatch_outbox.insert(
            dispatch_id.to_string(),
            DispatchOutboxRow {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt,
                dispatch_id: dispatch_id.to_string(),
                cloud_task_id: None,
                status: DispatchStatus::Pending,
                attempt_id: attempt_id.to_string(),
                worker_queue: worker_queue.to_string(),
                created_at: timestamp,
                row_version: event_id.to_string(),
            },
        );
        true
    }

    #[allow(clippy::too_many_arguments)]
    fn fold_dispatch_enqueued(
        &mut self,
        dispatch_id: &str,
        run_id: Option<&str>,
        task_key: Option<&str>,
        attempt: Option<u32>,
        cloud_task_id: &str,
        event_id: &str,
        timestamp: DateTime<Utc>,
    ) -> bool {
        if let (Some(run_id), Some(task_key), Some(attempt)) = (run_id, task_key, attempt)
            && self.dispatch_attempt_consumed(run_id, task_key, attempt)
        {
            self.prune_dispatch_outbox_row(run_id, task_key, attempt);
            return false;
        }

        if let Some(existing) = self.dispatch_outbox.get_mut(dispatch_id) {
            if event_id <= existing.row_version.as_str() {
                return false;
            }
            existing.status = DispatchStatus::Created;
            existing.cloud_task_id = Some(cloud_task_id.to_string());
            existing.created_at = timestamp;
            existing.row_version = event_id.to_string();
            return true;
        }

        // Handle out-of-order event: create row if it doesn't exist
        // This handles the case where DispatchEnqueued arrives before DispatchRequested
        if let (Some(run_id), Some(task_key), Some(attempt)) = (run_id, task_key, attempt) {
            self.dispatch_outbox.insert(
                dispatch_id.to_string(),
                DispatchOutboxRow {
                    run_id: run_id.to_string(),
                    task_key: task_key.to_string(),
                    attempt,
                    dispatch_id: dispatch_id.to_string(),
                    cloud_task_id: Some(cloud_task_id.to_string()),
                    status: DispatchStatus::Created,
                    attempt_id: String::new(), // Will be filled by DispatchRequested when it arrives
                    worker_queue: "default-queue".to_string(),
                    created_at: timestamp,
                    row_version: event_id.to_string(),
                },
            );
            return true;
        }
        false
    }

    fn dispatch_attempt_consumed(&self, run_id: &str, task_key: &str, attempt: u32) -> bool {
        self.tasks
            .get(&(run_id.to_string(), task_key.to_string()))
            .is_some_and(|task| {
                task.attempt > attempt
                    || (task.attempt == attempt
                        && (matches!(task.state, TaskState::Running | TaskState::RetryWait)
                            || task.state.is_terminal()))
            })
    }

    fn prune_dispatch_outbox_row(&mut self, run_id: &str, task_key: &str, attempt: u32) -> bool {
        let dispatch_id = DispatchOutboxRow::dispatch_id(run_id, task_key, attempt);
        self.dispatch_outbox.remove(&dispatch_id).is_some()
    }

    #[allow(clippy::too_many_arguments)]
    fn fold_timer_requested(
        &mut self,
        timer_id: &str,
        timer_type: EventTimerType,
        run_id: Option<&str>,
        task_key: Option<&str>,
        attempt: Option<u32>,
        fire_at: DateTime<Utc>,
        event_id: &str,
    ) -> bool {
        self.clock_timers.remove(timer_id);
        if let Some(existing) = self.timers.get_mut(timer_id) {
            // Row already exists (e.g., TimerEnqueued arrived first out-of-order)
            // Fill in the authoritative fire_at from TimerRequested
            // The existing row may have a fire_at derived from parsing timer_id,
            // but TimerRequested has the canonical value
            let mut changed = existing.fire_at != fire_at;
            existing.fire_at = fire_at;
            if existing.run_id.is_none() {
                existing.run_id = run_id.map(ToString::to_string);
                changed |= existing.run_id.is_some();
            }
            if existing.task_key.is_none() {
                existing.task_key = task_key.map(ToString::to_string);
                changed |= existing.task_key.is_some();
            }
            if existing.attempt.is_none() {
                existing.attempt = attempt;
                changed |= existing.attempt.is_some();
            }
            // Don't update row_version or cloud_task_id - the existing row has newer state
            if map_timer_type(timer_type) == TimerType::Retry {
                changed |= self.set_retry_not_before(run_id, task_key, attempt, fire_at, event_id);
            }
            return changed;
        }

        self.timers.insert(
            timer_id.to_string(),
            TimerRow {
                timer_id: timer_id.to_string(),
                cloud_task_id: None,
                timer_type: map_timer_type(timer_type),
                run_id: run_id.map(ToString::to_string),
                task_key: task_key.map(ToString::to_string),
                attempt,
                fire_at,
                state: TimerState::Scheduled,
                payload: None,
                row_version: event_id.to_string(),
            },
        );
        let mut changed = true;
        if map_timer_type(timer_type) == TimerType::Retry {
            changed |= self.set_retry_not_before(run_id, task_key, attempt, fire_at, event_id);
        }
        changed
    }

    fn set_retry_not_before(
        &mut self,
        run_id: Option<&str>,
        task_key: Option<&str>,
        attempt: Option<u32>,
        fire_at: DateTime<Utc>,
        event_id: &str,
    ) -> bool {
        let (Some(run_id), Some(task_key), Some(attempt)) = (run_id, task_key, attempt) else {
            return false;
        };
        let key = (run_id.to_string(), task_key.to_string());
        if self.tasks.get(&key).is_some_and(|task| {
            task.attempt_id.as_deref().is_some_and(|attempt_id| {
                self.is_expired_attempt(run_id, task_key, attempt, attempt_id)
            })
        }) {
            return false;
        }
        let Some(task) = self.tasks.get_mut(&key) else {
            return false;
        };
        if task.state == TaskState::RetryWait && task.attempt == attempt {
            task.retry_not_before = Some(fire_at);
            task.row_version = event_id.to_string();
            return true;
        }
        false
    }

    fn fold_timer_enqueued(
        &mut self,
        timer_id: &str,
        run_id: Option<&str>,
        task_key: Option<&str>,
        attempt: Option<u32>,
        cloud_task_id: &str,
        event_id: &str,
    ) -> bool {
        if let Some(existing) = self.timers.get_mut(timer_id) {
            if event_id <= existing.row_version.as_str() {
                return false;
            }
            existing.cloud_task_id = Some(cloud_task_id.to_string());
            existing.row_version = event_id.to_string();
            return true;
        }

        // Handle out-of-order event: create row if it doesn't exist
        // This handles the case where TimerEnqueued arrives before TimerRequested
        // Parse timer_id to extract timer_type and fire_epoch
        if let Some(parsed) = TimerRow::parse_timer_id(timer_id) {
            let ParsedTimerId {
                timer_type,
                fire_epoch,
                run_id: parsed_run_id,
                task_key: parsed_task_key,
                attempt: parsed_attempt,
            } = parsed;

            let fire_at = self.parsed_fire_at(timer_id, fire_epoch);
            let resolved_run_id = run_id.map(ToString::to_string).or(parsed_run_id);
            let resolved_task_key = task_key.map(ToString::to_string).or(parsed_task_key);
            let resolved_attempt = attempt.or(parsed_attempt);

            self.timers.insert(
                timer_id.to_string(),
                TimerRow {
                    timer_id: timer_id.to_string(),
                    cloud_task_id: Some(cloud_task_id.to_string()),
                    timer_type,
                    run_id: resolved_run_id,
                    task_key: resolved_task_key,
                    attempt: resolved_attempt,
                    fire_at,
                    state: TimerState::Scheduled,
                    payload: None,
                    row_version: event_id.to_string(),
                },
            );
            return true;
        }
        false
    }

    /// The fire time that a timer ID names, or the current time if the ID names
    /// one that `DateTime` cannot represent.
    ///
    /// No event carries that current time, so a replay cannot compute it again.
    /// The timer is remembered until a `TimerRequested` supplies its fire time.
    fn parsed_fire_at(&mut self, timer_id: &str, fire_epoch: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(fire_epoch, 0).unwrap_or_else(|| {
            self.clock_timers.insert(timer_id.to_owned());
            Utc::now()
        })
    }

    /// A timer row that still holds a time read from this process's clock.
    pub(super) fn clock_timer(&self) -> Option<&str> {
        self.clock_timers
            .iter()
            .filter(|timer_id| self.timers.contains_key(*timer_id))
            .map(String::as_str)
            .min()
    }

    fn fold_timer_fired(
        &mut self,
        timer_id: &str,
        _timer_type: EventTimerType,
        run_id: Option<&str>,
        task_key: Option<&str>,
        attempt: Option<u32>,
        event_id: &str,
    ) -> bool {
        if let Some(existing) = self.timers.get_mut(timer_id) {
            if event_id <= existing.row_version.as_str() {
                return false;
            }
            existing.state = TimerState::Fired;
            existing.row_version = event_id.to_string();
            return true;
        }

        if let Some(parsed) = TimerRow::parse_timer_id(timer_id) {
            let ParsedTimerId {
                timer_type,
                fire_epoch,
                run_id: parsed_run_id,
                task_key: parsed_task_key,
                attempt: parsed_attempt,
            } = parsed;
            let fire_at = self.parsed_fire_at(timer_id, fire_epoch);
            let resolved_run_id = run_id.map(ToString::to_string).or(parsed_run_id);
            let resolved_task_key = task_key.map(ToString::to_string).or(parsed_task_key);
            let resolved_attempt = attempt.or(parsed_attempt);

            self.timers.insert(
                timer_id.to_string(),
                TimerRow {
                    timer_id: timer_id.to_string(),
                    cloud_task_id: None,
                    timer_type,
                    run_id: resolved_run_id,
                    task_key: resolved_task_key,
                    attempt: resolved_attempt,
                    fire_at,
                    state: TimerState::Fired,
                    payload: None,
                    row_version: event_id.to_string(),
                },
            );
            return true;
        }
        false
    }

    // ========================================================================
    // Layer 2: Schedule Fold Logic
    // ========================================================================

    #[allow(clippy::too_many_arguments)]
    fn fold_schedule_definition_upserted(
        &mut self,
        tenant_id: &str,
        workspace_id: &str,
        schedule_id: &str,
        cron_expression: &str,
        timezone: &str,
        catchup_window_minutes: u32,
        asset_selection: &[String],
        code_version: Option<String>,
        max_catchup_ticks: u32,
        enabled: bool,
        timestamp: DateTime<Utc>,
        event_id: &str,
    ) -> bool {
        let created_at = self
            .schedule_definitions
            .get(schedule_id)
            .map_or(timestamp, |row| row.created_at);

        if let Some(existing) = self.schedule_definitions.get(schedule_id)
            && event_id <= existing.row_version.as_str()
        {
            return false;
        }

        self.schedule_definitions.insert(
            schedule_id.to_string(),
            ScheduleDefinitionRow {
                tenant_id: tenant_id.to_string(),
                workspace_id: workspace_id.to_string(),
                schedule_id: schedule_id.to_string(),
                cron_expression: cron_expression.to_string(),
                timezone: timezone.to_string(),
                catchup_window_minutes,
                asset_selection: asset_selection.to_vec(),
                code_version,
                max_catchup_ticks,
                enabled,
                created_at,
                row_version: event_id.to_string(),
            },
        );
        true
    }

    /// Folds a `ScheduleTicked` event into state.
    ///
    /// Updates:
    /// 1. `schedule_state` - Last tick info for the schedule
    /// 2. `schedule_ticks` - Tick history row
    ///
    /// Per P0-1, this is pure projection - fold does NOT emit new events.
    /// The controller emits `ScheduleTicked` + `RunRequested` atomically.
    #[allow(clippy::too_many_arguments)]
    fn fold_schedule_ticked(
        &mut self,
        tenant_id: &str,
        workspace_id: &str,
        schedule_id: &str,
        scheduled_for: DateTime<Utc>,
        tick_id: &str,
        definition_version: &str,
        asset_selection: &[String],
        partition_selection: Option<Vec<String>>,
        status: TickStatus,
        run_key: Option<String>,
        request_fingerprint: Option<String>,
        event_id: &str,
    ) -> bool {
        let mut changed = false;
        // Update schedule state
        let state = self
            .schedule_state
            .entry(schedule_id.to_string())
            .or_insert_with(|| ScheduleStateRow {
                tenant_id: tenant_id.to_string(),
                workspace_id: workspace_id.to_string(),
                schedule_id: schedule_id.to_string(),
                last_scheduled_for: None,
                last_tick_id: None,
                last_run_key: None,
                row_version: String::new(),
            });

        // Only update if this event is newer
        if event_id > state.row_version.as_str() {
            state.last_scheduled_for = Some(scheduled_for);
            state.last_tick_id = Some(tick_id.to_string());
            state.last_run_key.clone_from(&run_key);
            state.row_version = event_id.to_string();
            changed = true;
        }

        // Create or update tick history row
        // Check for duplicate tick_id (idempotency)
        if let Some(existing) = self.schedule_ticks.get(tick_id) {
            // Duplicate event - only update if newer event_id
            if event_id <= existing.row_version.as_str() {
                return changed;
            }
        }

        let run_id = run_key.as_deref().map(|run_key| {
            run_id_from_run_key(
                tenant_id,
                workspace_id,
                run_key,
                self.tenant_secret.expose(),
            )
        });

        self.schedule_ticks.insert(
            tick_id.to_string(),
            ScheduleTickRow {
                tenant_id: tenant_id.to_string(),
                workspace_id: workspace_id.to_string(),
                tick_id: tick_id.to_string(),
                schedule_id: schedule_id.to_string(),
                scheduled_for,
                definition_version: definition_version.to_string(),
                asset_selection: asset_selection.to_vec(),
                partition_selection,
                status,
                run_key,
                run_id,
                request_fingerprint,
                row_version: event_id.to_string(),
            },
        );
        true
    }

    /// Fold a `SensorEvaluated` event.
    ///
    /// Updates projections:
    /// 1. `sensor_state` - Cursor and evaluation info (with CAS check)
    /// 2. `sensor_evals` - Evaluation history (including stale evals)
    ///
    /// Per P0-1, this is pure projection - fold does NOT emit new events.
    /// The controller emits `SensorEvaluated` + `RunRequested`(s) atomically.
    ///
    /// Per P0-2, poll sensors include `expected_state_version` for CAS.
    /// If the expected version doesn't match, the evaluation is stale and dropped.
    #[allow(clippy::too_many_arguments)]
    fn fold_sensor_evaluated(
        &mut self,
        tenant_id: &str,
        workspace_id: &str,
        sensor_id: &str,
        eval_id: &str,
        cursor_before: Option<String>,
        cursor_after: Option<String>,
        expected_state_version: Option<u32>,
        trigger_source: &TriggerSource,
        run_requests: &[RunRequest],
        status: &SensorEvalStatus,
        timestamp: DateTime<Utc>,
        event_id: &str,
    ) -> bool {
        let new_state = || SensorStateRow {
            tenant_id: tenant_id.to_string(),
            workspace_id: workspace_id.to_string(),
            sensor_id: sensor_id.to_string(),
            cursor: None,
            last_evaluation_at: None,
            last_eval_id: None,
            status: SensorStatus::Active,
            state_version: 0,
            row_version: String::new(),
        };

        // Get current state version without holding a mutable borrow.
        let state_version = {
            let state = self
                .sensor_state
                .entry(sensor_id.to_string())
                .or_insert_with(new_state);
            state.state_version
        };

        // CAS check for poll sensors (P0-2)
        // If expected_state_version is set and doesn't match, drop this stale evaluation
        let is_stale = expected_state_version.is_some_and(|expected| state_version != expected);

        let eval_status = if is_stale {
            SensorEvalStatus::SkippedStaleCursor
        } else {
            status.clone()
        };

        let mut changed = self.upsert_sensor_eval(SensorEvalRow {
            tenant_id: tenant_id.to_string(),
            workspace_id: workspace_id.to_string(),
            eval_id: eval_id.to_string(),
            sensor_id: sensor_id.to_string(),
            cursor_before,
            cursor_after: cursor_after.clone(),
            expected_state_version,
            trigger_source: trigger_source.clone(),
            run_requests: run_requests.to_vec(),
            status: eval_status,
            evaluated_at: timestamp,
            row_version: event_id.to_string(),
        });

        if is_stale {
            counter!(
                metrics_names::SENSOR_EVALS_TOTAL,
                metrics_labels::SENSOR_TYPE => "poll".to_string(),
                metrics_labels::STATUS => "skipped_stale".to_string(),
            )
            .increment(1);
            return changed;
        }

        let state = self
            .sensor_state
            .entry(sensor_id.to_string())
            .or_insert_with(new_state);

        // Only update if this event is newer (idempotency)
        if event_id <= state.row_version.as_str() {
            return changed;
        }

        // Update sensor state
        state.cursor = cursor_after;
        state.last_evaluation_at = Some(timestamp);
        state.last_eval_id = Some(eval_id.to_string());
        state.row_version = event_id.to_string();
        changed = true;

        // Increment state_version for CAS (poll sensors)
        state.state_version += 1;

        // NOTE: Per P0-1, fold does NOT emit RunRequested events.
        // The controller already emitted SensorEvaluated + RunRequested(s) atomically.
        // fold_run_requested handles each RunRequested event separately.
        changed
    }

    fn upsert_sensor_eval(&mut self, row: SensorEvalRow) -> bool {
        if let Some(existing) = self.sensor_evals.get(row.eval_id.as_str())
            && row.row_version <= existing.row_version
        {
            return false;
        }
        self.sensor_evals.insert(row.eval_id.clone(), row);
        true
    }

    // ========================================================================
    // Layer 2: RunRequested Fold Logic
    // ========================================================================

    /// Fold a `RunRequested` event.
    ///
    /// Implements L2-INV-4 (idempotent) and L2-INV-5 (conflict detection):
    /// - Same `run_key` + fingerprint = idempotent (no-op)
    /// - Same `run_key` + different fingerprint = conflict recorded
    /// - New `run_key` = creates `run_key_index` entry
    ///
    /// Creates the `run_key_index` entry used for deduplication and conflict detection.
    /// The `RunRow` is created by `fold_run_triggered` when the run is triggered (with a `plan_id`).
    #[allow(clippy::too_many_arguments)]
    fn fold_run_requested(
        &mut self,
        tenant_id: &str,
        workspace_id: &str,
        run_key: &str,
        request_fingerprint: &str,
        _asset_selection: &[String],
        _partition_selection: Option<&Vec<String>>,
        trigger_source_ref: &SourceRef,
        _labels: &HashMap<String, String>,
        code_version: Option<String>,
        timestamp: DateTime<Utc>,
        event_id: &str,
    ) -> bool {
        // Check if run_key already exists
        if let Some(existing) = self.run_key_index.get(run_key) {
            // Check for fingerprint conflict
            if existing.request_fingerprint != request_fingerprint {
                // Conflict: same run_key but different fingerprint
                let conflict_id = format!("conflict:{run_key}:{event_id}");
                self.run_key_conflicts.insert(
                    conflict_id,
                    RunKeyConflictRow {
                        tenant_id: tenant_id.to_string(),
                        workspace_id: workspace_id.to_string(),
                        run_key: run_key.to_string(),
                        existing_fingerprint: existing.request_fingerprint.clone(),
                        conflicting_fingerprint: request_fingerprint.to_string(),
                        conflicting_event_id: event_id.to_string(),
                        detected_at: timestamp,
                    },
                );
                return true;
            }
            // Same fingerprint = idempotent, skip
            return true;
        }

        // Generate deterministic run_id using HMAC
        let run_id = run_id_from_run_key(
            tenant_id,
            workspace_id,
            run_key,
            self.tenant_secret.expose(),
        );

        // Create run_key_index entry (the actual RunRow is created by RunTriggered)
        self.run_key_index.insert(
            run_key.to_string(),
            RunKeyIndexRow {
                tenant_id: tenant_id.to_string(),
                workspace_id: workspace_id.to_string(),
                run_key: run_key.to_string(),
                run_id: run_id.clone(),
                request_fingerprint: request_fingerprint.to_string(),
                code_version,
                created_at: timestamp,
                row_version: event_id.to_string(),
            },
        );

        // Correlate back to source (schedule tick, sensor eval, or backfill chunk)
        self.correlate_run_to_source(run_key, &run_id, trigger_source_ref);
        true
    }

    /// Correlates a `run_id` back to its trigger source.
    fn correlate_run_to_source(&mut self, _run_key: &str, run_id: &str, source: &SourceRef) {
        match source {
            SourceRef::Schedule { tick_id, .. } => {
                if let Some(tick) = self.schedule_ticks.get_mut(tick_id) {
                    tick.run_id = Some(run_id.to_string());
                }
            }
            SourceRef::Backfill { chunk_id, .. } => {
                if let Some(chunk) = self.backfill_chunks.get_mut(chunk_id)
                    && !chunk.is_partitioned_run_format()
                {
                    chunk.run_id = Some(run_id.to_string());
                }
            }
            SourceRef::Sensor { eval_id, .. } => {
                if let Some(eval) = self.sensor_evals.get_mut(eval_id) {
                    // The eval already has run_requests tracked, but we could
                    // add additional correlation if needed.
                    let _ = eval; // Avoid unused warning
                }
            }
            SourceRef::Manual { .. } => {
                // Manual triggers don't need correlation back
            }
        }
    }

    // ========================================================================
    // Layer 2: Backfill Fold Logic
    // ========================================================================

    #[allow(clippy::too_many_arguments)]
    fn fold_backfill_created(
        &mut self,
        tenant_id: &str,
        workspace_id: &str,
        backfill_id: &str,
        asset_selection: &[String],
        code_version: Option<String>,
        partition_selector: &PartitionSelector,
        total_partitions: u32,
        chunk_size: u32,
        max_concurrent_runs: u32,
        parent_backfill_id: Option<&String>,
        timestamp: DateTime<Utc>,
        event_id: &str,
    ) -> bool {
        if let Some(existing) = self.backfills.get(backfill_id) {
            if event_id <= existing.row_version.as_str() {
                return false;
            }
            // Do not overwrite existing backfills with the same ID.
            return false;
        }

        let mut planned_chunks = 0_u32;
        if chunk_size > 0 {
            loop {
                let chunk_id = format!("{backfill_id}:{planned_chunks}");
                if self.backfill_chunks.contains_key(&chunk_id) {
                    planned_chunks += 1;
                } else {
                    break;
                }
            }
        }

        let mut completed_chunks = 0_u32;
        let mut failed_chunks = 0_u32;
        let mut row_version = event_id.to_string();
        for chunk in self
            .backfill_chunks
            .values()
            .filter(|chunk| chunk.backfill_id == backfill_id && chunk.is_partitioned_run_format())
        {
            match chunk.state {
                ChunkState::Succeeded => completed_chunks = completed_chunks.saturating_add(1),
                ChunkState::Failed => failed_chunks = failed_chunks.saturating_add(1),
                _ => {}
            }
            if chunk.row_version > row_version {
                row_version.clone_from(&chunk.row_version);
            }
        }

        self.backfills.insert(
            backfill_id.to_string(),
            BackfillRow {
                tenant_id: tenant_id.to_string(),
                workspace_id: workspace_id.to_string(),
                backfill_id: backfill_id.to_string(),
                asset_selection: asset_selection.to_vec(),
                code_version,
                partition_selector: partition_selector.clone(),
                chunk_size,
                max_concurrent_runs,
                state: BackfillState::Running,
                state_version: 1,
                total_partitions,
                planned_chunks,
                completed_chunks,
                failed_chunks,
                parent_backfill_id: parent_backfill_id.cloned(),
                created_at: timestamp,
                row_version,
            },
        );
        true
    }

    #[allow(clippy::too_many_arguments)]
    fn fold_backfill_chunk_planned(
        &mut self,
        tenant_id: &str,
        workspace_id: &str,
        backfill_id: &str,
        chunk_id: &str,
        chunk_index: u32,
        partition_keys: &[String],
        run_key: &str,
        event_id: &str,
    ) -> bool {
        let existing_run_id = self
            .backfill_chunks
            .get(chunk_id)
            .and_then(|row| row.run_id.clone());

        if let Some(existing) = self.backfill_chunks.get(chunk_id)
            && event_id <= existing.row_version.as_str()
        {
            return false;
        }

        self.backfill_chunks.insert(
            chunk_id.to_string(),
            BackfillChunkRow {
                tenant_id: tenant_id.to_string(),
                workspace_id: workspace_id.to_string(),
                chunk_id: chunk_id.to_string(),
                backfill_id: backfill_id.to_string(),
                chunk_index,
                partition_keys: partition_keys.to_vec(),
                run_key: run_key.to_string(),
                run_id: existing_run_id,
                state: ChunkState::Planned,
                row_version: event_id.to_string(),
            },
        );
        let mut changed = true;

        if let Some(backfill) = self.backfills.get_mut(backfill_id) {
            let mut next_index = backfill.planned_chunks;
            loop {
                let contiguous_id = format!("{backfill_id}:{next_index}");
                if self.backfill_chunks.contains_key(&contiguous_id) {
                    next_index += 1;
                } else {
                    break;
                }
            }

            if next_index != backfill.planned_chunks {
                backfill.planned_chunks = next_index;
                if event_id > backfill.row_version.as_str() {
                    backfill.row_version = event_id.to_string();
                }
                changed = true;
            }
        }
        changed
    }

    fn fold_backfill_state_changed(
        &mut self,
        backfill_id: &str,
        from_state: BackfillState,
        to_state: BackfillState,
        state_version: u32,
        operator: bool,
        event_id: &str,
    ) -> bool {
        let Some(backfill) = self.backfills.get_mut(backfill_id) else {
            return false;
        };

        if !operator && backfill.state != from_state {
            return false;
        }

        if !BackfillState::is_valid_transition(backfill.state, to_state) {
            return false;
        }

        let expected_version = backfill.state_version.saturating_add(1);
        if !operator && state_version != expected_version {
            return false;
        }

        backfill.state = to_state;
        backfill.state_version = expected_version;
        if event_id > backfill.row_version.as_str() {
            backfill.row_version = event_id.to_string();
        }
        true
    }

    // ========================================================================
    // Partition Status Tracking (P0-5)
    // ========================================================================

    fn extract_execution_metadata(
        materialization_id: Option<&str>,
        output: Option<&CallbackTaskOutput>,
        partition_key: Option<&str>,
    ) -> ExecutionMetadata {
        let mut metadata = ExecutionMetadata {
            materialization_id: materialization_id.map(ToString::to_string),
            ..ExecutionMetadata::default()
        };

        if let Some(output) = output {
            if metadata.materialization_id.is_none() {
                metadata
                    .materialization_id
                    .clone_from(&output.materialization_id);
            }

            metadata.delta_table.clone_from(&output.delta_table);
            metadata.delta_version = output.delta_version;
            metadata.delta_partition.clone_from(&output.delta_partition);
        }

        if metadata.delta_partition.is_none() {
            metadata.delta_partition = partition_key.map(ToString::to_string);
        }

        metadata
    }

    fn build_execution_lineage_ref(
        run_id: &str,
        task_key: &str,
        attempt: u32,
        metadata: &ExecutionMetadata,
    ) -> String {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct ExecutionLineageRef<'a> {
            run_id: &'a str,
            task_key: &'a str,
            attempt: u32,
            #[serde(skip_serializing_if = "Option::is_none")]
            materialization_id: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            delta_table: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            delta_version: Option<i64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            delta_partition: Option<&'a str>,
        }

        let ref_payload = ExecutionLineageRef {
            run_id,
            task_key,
            attempt,
            materialization_id: metadata.materialization_id.as_deref(),
            delta_table: metadata.delta_table.as_deref(),
            delta_version: metadata.delta_version,
            delta_partition: metadata.delta_partition.as_deref(),
        };

        serde_json::to_string(&ref_payload).unwrap_or_else(|_| {
            format!(
                "run={run_id};task={task_key};attempt={attempt};delta_version={};delta_partition={}",
                metadata
                    .delta_version
                    .map_or_else(|| "null".to_string(), |v| v.to_string()),
                metadata.delta_partition.as_deref().unwrap_or("null")
            )
        })
    }

    /// Update partition materialization status on successful task completion.
    /// Per P0-5: Only updates `last_materialization_*` on SUCCESS.
    #[allow(clippy::too_many_arguments)]
    fn update_partition_materialization(
        &mut self,
        tenant_id: &str,
        workspace_id: &str,
        asset_key: &str,
        partition_key: &str,
        run_id: &str,
        code_version: Option<&str>,
        delta_table: Option<&str>,
        delta_version: Option<i64>,
        delta_partition: Option<&str>,
        execution_lineage_ref: Option<&str>,
        materialized_at: &DateTime<Utc>,
        version: &str,
        bound: bool,
    ) {
        let independent = bound || self.partition_materialization_order;
        let key = (asset_key.to_string(), partition_key.to_string());

        let row = self.partition_status.entry(key).or_insert_with(|| {
            PartitionStatusRow {
                tenant_id: tenant_id.to_string(),
                workspace_id: workspace_id.to_string(),
                asset_key: asset_key.to_string(),
                partition_key: partition_key.to_string(),
                last_materialization_run_id: None,
                last_materialization_at: None,
                last_materialization_code_version: None,
                last_materialization_version: None,
                last_attempt_run_id: None,
                last_attempt_at: None,
                last_attempt_outcome: None,
                stale_since: None,
                stale_reason_code: None,
                partition_values: HashMap::new(),
                delta_table: None,
                delta_version: None,
                delta_partition: None,
                execution_lineage_ref: None,
                // Use empty string so first event always wins
                row_version: String::new(),
            }
        });

        if orders_independently(row, independent) {
            // The row version bounds a historical materialization whose ID is missing.
            let latest_materialization = row.last_materialization_run_id.is_some().then(|| {
                row.last_materialization_version
                    .as_deref()
                    .unwrap_or(row.row_version.as_str())
            });
            if latest_materialization.is_some_and(|latest| version < latest) {
                return;
            }
            row.last_materialization_version = Some(version.to_string());
            if version > row.row_version.as_str() {
                row.row_version = version.to_string();
            }
        } else {
            // Only update if this event is newer (ULID comparison - lexicographic)
            // Use < (not <=) because the same event may update both materialization and attempt fields
            if version < row.row_version.as_str() {
                return;
            }
            row.row_version = version.to_string();
        }

        // Update materialization fields (success only - P0-5)
        row.last_materialization_run_id = Some(run_id.to_string());
        row.last_materialization_at = Some(*materialized_at);
        row.last_materialization_code_version = code_version.map(ToString::to_string);
        row.delta_table = delta_table.map(ToString::to_string);
        row.delta_version = delta_version;
        row.delta_partition = delta_partition.map(ToString::to_string);
        row.execution_lineage_ref = execution_lineage_ref.map(ToString::to_string);
        // Clear staleness since we just materialized
        row.stale_since = None;
        row.stale_reason_code = None;
    }

    /// Update partition attempt status on any task completion.
    /// Per P0-5: Updates `last_attempt_*` on EVERY outcome (success, failure, etc.).
    #[allow(clippy::too_many_arguments)]
    fn update_partition_attempt(
        &mut self,
        tenant_id: &str,
        workspace_id: &str,
        asset_key: &str,
        partition_key: &str,
        run_id: &str,
        outcome: TaskOutcome,
        attempted_at: &DateTime<Utc>,
        event_id: &str,
        bound: bool,
    ) {
        let independent = bound || self.partition_materialization_order;
        let key = (asset_key.to_string(), partition_key.to_string());

        let row = self.partition_status.entry(key).or_insert_with(|| {
            PartitionStatusRow {
                tenant_id: tenant_id.to_string(),
                workspace_id: workspace_id.to_string(),
                asset_key: asset_key.to_string(),
                partition_key: partition_key.to_string(),
                last_materialization_run_id: None,
                last_materialization_at: None,
                last_materialization_code_version: None,
                last_materialization_version: None,
                last_attempt_run_id: None,
                last_attempt_at: None,
                last_attempt_outcome: None,
                stale_since: None,
                stale_reason_code: None,
                partition_values: HashMap::new(),
                delta_table: None,
                delta_version: None,
                delta_partition: None,
                execution_lineage_ref: None,
                // Use empty string so first event always wins
                row_version: String::new(),
            }
        });

        // Only update if this event is newer (ULID comparison - lexicographic)
        // Use < (not <=) because the same event may update both materialization and attempt fields
        if event_id < row.row_version.as_str() {
            return;
        }
        // Preserve the prior completion ID or its historical upper bound before advancing.
        if orders_independently(row, independent)
            && row.last_materialization_version.is_none()
            && row.last_materialization_run_id.is_some()
            && event_id > row.row_version.as_str()
        {
            row.last_materialization_version = Some(row.row_version.clone());
        }

        // Update attempt fields (every attempt - P0-5)
        row.last_attempt_run_id = Some(run_id.to_string());
        row.last_attempt_at = Some(*attempted_at);
        row.last_attempt_outcome = Some(outcome);
        row.row_version = event_id.to_string();
    }

    fn record_idempotency_key(&mut self, event: &OrchestrationEvent) {
        if event.event_type == "TaskLeaseExpired"
            && event.idempotency_key.starts_with("lease_expired:")
        {
            self.expired_attempt_versions.insert(event.event_id.clone());
        }
        self.idempotency_keys
            .entry(event.idempotency_key.clone())
            .or_insert_with(|| IdempotencyKeyRow {
                tenant_id: event.tenant_id.clone(),
                workspace_id: event.workspace_id.clone(),
                idempotency_key: event.idempotency_key.clone(),
                event_id: event.event_id.clone(),
                event_type: event.event_type.clone(),
                recorded_at: event.timestamp,
                row_version: event.event_id.clone(),
            });
    }

    fn refresh_catalog_run_index_for_run(
        &mut self,
        org_id: &str,
        workspace_id: &str,
        run_id: &str,
        updated_at: DateTime<Utc>,
    ) {
        let Some(run) = self.runs.get(run_id).cloned() else {
            return;
        };

        let tasks: Vec<TaskRow> = self
            .tasks
            .iter()
            .filter(|((candidate_run_id, _), task)| {
                candidate_run_id == run_id && task.asset_key.is_some()
            })
            .map(|(_, task)| task.clone())
            .collect();

        for task in tasks {
            let Some(asset_key) = task.asset_key.clone() else {
                continue;
            };
            let (target_namespace, target_table) = parse_catalog_asset_key(&asset_key);
            let row_version = if task.row_version >= run.row_version {
                task.row_version.clone()
            } else {
                run.row_version.clone()
            };
            let primary_key = (
                org_id.to_string(),
                workspace_id.to_string(),
                run.run_id.clone(),
                task.task_key.clone(),
            );
            let row_updated_at = self
                .catalog_run_index
                .get(&primary_key)
                .filter(|existing| existing.row_version == row_version)
                .map_or(updated_at, |existing| existing.updated_at);

            let row = CatalogRunIndexRow {
                schema_version: 1,
                org_id: primary_key.0.clone(),
                workspace_id: primary_key.1.clone(),
                run_id: run.run_id.clone(),
                task_key: task.task_key.clone(),
                plan_id: run.plan_id.clone(),
                run_key: run.run_key.clone(),
                kind: label_value(&run.labels, &["kind", "run_kind"]),
                reference_id: label_value(&run.labels, &["reference_id", "referenceId"]),
                source_type: label_value(&run.labels, &["source_type", "sourceType"]),
                run_status: run.state,
                cancel_requested: run.cancel_requested,
                task_status: task.state,
                asset_key: Some(asset_key),
                target_namespace,
                target_table,
                partition_key: task.partition_key.clone(),
                attempt: task.attempt,
                attempt_id: task.attempt_id.clone(),
                requires_visible_output: task.requires_visible_output,
                materialization_id: task.materialization_id.clone(),
                output_visibility_state: task.output_visibility_state,
                published_at: task.published_at,
                publish_error: task.publish_error.clone(),
                delta_table: task.delta_table.clone(),
                delta_version: task.delta_version,
                delta_partition: task.delta_partition.clone(),
                execution_lineage_ref: task.execution_lineage_ref.clone(),
                started_at: task.started_at,
                last_heartbeat_at: task.last_heartbeat_at,
                triggered_at: run.triggered_at,
                completed_at: run.completed_at,
                updated_at: row_updated_at,
                code_version: run.code_version.clone(),
                error_message: task.error_message.clone(),
                row_version,
            };
            self.catalog_run_index.insert(primary_key, row);
        }
    }

    fn should_drop_run_requested_for_stale_sensor_eval(
        &self,
        trigger_source_ref: &SourceRef,
    ) -> bool {
        match trigger_source_ref {
            SourceRef::Sensor { eval_id, .. } => {
                let eval = self.sensor_evals.get(eval_id);
                debug_assert!(
                    eval.is_some(),
                    "expected SensorEvaluated to be folded before RunRequested for sensor sources"
                );
                eval.is_some_and(|e| matches!(e.status, SensorEvalStatus::SkippedStaleCursor))
            }
            _ => false,
        }
    }

    fn satisfy_downstream_edges(
        &mut self,
        run_id: &str,
        upstream_key: &str,
        resolution: DepResolution,
        attempt: u32,
        event_id: &str,
        timestamp: DateTime<Utc>,
    ) {
        let dependents_key = (run_id.to_string(), upstream_key.to_string());
        let dependents = self
            .task_dependents
            .get(&dependents_key)
            .cloned()
            .unwrap_or_default();

        for downstream_key in dependents {
            let edge_key = (
                run_id.to_string(),
                upstream_key.to_string(),
                downstream_key.clone(),
            );

            // Check if edge was already satisfied (duplicate-safe per ADR-022)
            let was_satisfied = self
                .dep_satisfaction
                .get(&edge_key)
                .is_some_and(|e| e.satisfied);

            // Upsert edge (idempotent)
            self.dep_satisfaction.insert(
                edge_key.clone(),
                DepSatisfactionRow {
                    run_id: run_id.to_string(),
                    upstream_task_key: upstream_key.to_string(),
                    downstream_task_key: downstream_key.clone(),
                    satisfied: true,
                    resolution: Some(resolution),
                    satisfied_at: Some(timestamp),
                    satisfying_attempt: Some(attempt),
                    row_version: event_id.to_string(),
                },
            );

            // Only increment if newly satisfied (critical for duplicate safety)
            if !was_satisfied {
                let task_key = (run_id.to_string(), downstream_key.clone());
                if let Some(downstream_task) = self.tasks.get_mut(&task_key) {
                    downstream_task.deps_satisfied_count += 1;

                    // Check if downstream is now ready
                    if downstream_task.deps_satisfied_count == downstream_task.deps_total
                        && downstream_task.state == TaskState::Blocked
                    {
                        downstream_task.state = TaskState::Ready;
                        downstream_task.ready_at = Some(timestamp);
                        downstream_task.row_version = event_id.to_string();
                    }
                }
            }
        }
    }

    fn propagate_failure(
        &mut self,
        run_id: &str,
        failed_task_key: &str,
        initial_resolution: DepResolution,
        event_id: &str,
        timestamp: DateTime<Utc>,
    ) {
        // A run bound to the verified-output rule is completed by
        // `settle_verified_output_run`, which every caller runs afterwards.
        let verified_output_release = self.releases_on_verified_output(run_id);
        // Queue of (upstream_key, resolution_for_this_edge)
        // The first task uses the initial resolution (FAILED/SKIPPED/CANCELLED)
        // Transitive resolution depends on the initial outcome.
        let mut to_propagate: VecDeque<(String, DepResolution)> = VecDeque::new();
        to_propagate.push_back((failed_task_key.to_string(), initial_resolution));

        while let Some((upstream_key, edge_resolution)) = to_propagate.pop_front() {
            let dependents_key = (run_id.to_string(), upstream_key.clone());
            let dependents = self
                .task_dependents
                .get(&dependents_key)
                .cloned()
                .unwrap_or_default();

            for downstream_key in dependents {
                let edge_key = (
                    run_id.to_string(),
                    upstream_key.clone(),
                    downstream_key.clone(),
                );

                // Mark edge as resolved (not satisfied)
                self.dep_satisfaction.insert(
                    edge_key,
                    DepSatisfactionRow {
                        run_id: run_id.to_string(),
                        upstream_task_key: upstream_key.clone(),
                        downstream_task_key: downstream_key.clone(),
                        satisfied: false,
                        resolution: Some(edge_resolution),
                        satisfied_at: Some(timestamp),
                        satisfying_attempt: None,
                        row_version: event_id.to_string(),
                    },
                );

                // Skip/cancel downstream if not already terminal
                let task_key = (run_id.to_string(), downstream_key.clone());
                if let Some(downstream_task) = self.tasks.get_mut(&task_key)
                    && !downstream_task.state.is_terminal()
                {
                    let (new_state, next_resolution) = match edge_resolution {
                        DepResolution::Cancelled => {
                            (TaskState::Cancelled, DepResolution::Cancelled)
                        }
                        _ => (TaskState::Skipped, DepResolution::Skipped),
                    };

                    if let Some(counts) = self.task_counts.as_mut() {
                        counts.change_state(run_id, downstream_task.state, new_state);
                    }
                    downstream_task.state = new_state;
                    downstream_task.row_version = event_id.to_string();
                    to_propagate.push_back((downstream_key, next_resolution));

                    // Update run counters
                    if self.task_counts.is_none()
                        && let Some(run) = self.runs.get_mut(run_id)
                    {
                        run.tasks_completed += 1;
                        match new_state {
                            TaskState::Skipped => run.tasks_skipped += 1,
                            TaskState::Cancelled => run.tasks_cancelled += 1,
                            _ => {}
                        }
                        run.row_version = event_id.to_string();

                        // Check if run is complete
                        if run.tasks_completed == run.tasks_total && !verified_output_release {
                            run.state = if run.tasks_cancelled > 0 {
                                RunState::Cancelled
                            } else if run.tasks_failed > 0 {
                                RunState::Failed
                            } else {
                                RunState::Succeeded
                            };
                            run.completed_at = Some(timestamp);
                        }
                    }
                }
            }
        }
    }

    /// Returns all tasks that are ready but not yet dispatched.
    #[must_use]
    pub fn ready_tasks(&self) -> Vec<&TaskRow> {
        self.tasks
            .values()
            .filter(|t| t.state == TaskState::Ready)
            .collect()
    }

    /// Returns the dependents of a task.
    #[must_use]
    pub fn get_dependents(&self, run_id: &str, task_key: &str) -> Vec<String> {
        self.task_dependents
            .get(&(run_id.to_string(), task_key.to_string()))
            .cloned()
            .unwrap_or_default()
    }
}

fn label_value(labels: &HashMap<String, String>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| labels.get(*key).cloned())
}

fn parse_catalog_asset_key(asset_key: &str) -> (Option<String>, Option<String>) {
    if let Some((namespace, table)) = asset_key.split_once('/') {
        return (
            (!namespace.is_empty()).then(|| namespace.to_string()),
            (!table.is_empty()).then(|| table.to_string()),
        );
    }

    if let Some((namespace, table)) = asset_key.split_once('.') {
        return (
            (!namespace.is_empty()).then(|| namespace.to_string()),
            (!table.is_empty()).then(|| table.to_string()),
        );
    }

    (None, Some(asset_key.to_string()))
}

// ============================================================================
// Merge Functions for Base + L0 Delta Compaction
// ============================================================================

/// Merges task rows from base snapshot and L0 deltas.
///
/// Uses `row_version` (ULID) as primary ordering key, with `state_rank` as tiebreaker.
/// If both are equal, prefer the later row to preserve updates from newer deltas.
#[must_use]
pub fn merge_task_rows(rows: Vec<TaskRow>) -> Option<TaskRow> {
    rows.into_iter().reduce(|best, row| {
        // Compare by row_version first (ULID lexicographic ordering)
        match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Greater => row,
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal => {
                // Same row_version: use state_rank as tiebreaker
                // Higher rank = more terminal = preferred
                match row.state.rank().cmp(&best.state.rank()) {
                    std::cmp::Ordering::Less => best,
                    std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
                }
            }
        }
    })
}

/// Merges run rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_run_rows(rows: Vec<RunRow>) -> Option<RunRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges catalog run index rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_catalog_run_index_rows(rows: Vec<CatalogRunIndexRow>) -> Option<CatalogRunIndexRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges dependency satisfaction rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_dep_satisfaction_rows(rows: Vec<DepSatisfactionRow>) -> Option<DepSatisfactionRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges dispatch outbox rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_dispatch_outbox_rows(rows: Vec<DispatchOutboxRow>) -> Option<DispatchOutboxRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges timer rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_timer_rows(rows: Vec<TimerRow>) -> Option<TimerRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges sensor state rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_sensor_state_rows(rows: Vec<SensorStateRow>) -> Option<SensorStateRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges sensor evaluation rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_sensor_eval_rows(rows: Vec<SensorEvalRow>) -> Option<SensorEvalRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges idempotency key rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_idempotency_key_rows(rows: Vec<IdempotencyKeyRow>) -> Option<IdempotencyKeyRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges partition status rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_partition_status_rows(rows: Vec<PartitionStatusRow>) -> Option<PartitionStatusRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges schedule definition rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_schedule_definition_rows(
    rows: Vec<ScheduleDefinitionRow>,
) -> Option<ScheduleDefinitionRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges schedule state rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_schedule_state_rows(rows: Vec<ScheduleStateRow>) -> Option<ScheduleStateRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges schedule tick rows from base snapshot and L0 deltas.
#[must_use]
pub fn merge_schedule_tick_rows(rows: Vec<ScheduleTickRow>) -> Option<ScheduleTickRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

/// Merges backfill rows from base snapshot and L0 deltas.
///
/// Uses `state_version` as the primary ordering key, with `row_version` (ULID)
/// as a tiebreaker.
#[must_use]
pub fn merge_backfill_rows(rows: Vec<BackfillRow>) -> Option<BackfillRow> {
    rows.into_iter().reduce(
        |best, row| match row.state_version.cmp(&best.state_version) {
            std::cmp::Ordering::Greater => row,
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal => match row.row_version.cmp(&best.row_version) {
                std::cmp::Ordering::Less => best,
                std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
            },
        },
    )
}

/// Merges backfill chunk rows from base snapshot and L0 deltas.
///
/// Uses `row_version` (ULID) as the ordering key.
#[must_use]
pub fn merge_backfill_chunk_rows(rows: Vec<BackfillChunkRow>) -> Option<BackfillChunkRow> {
    rows.into_iter()
        .reduce(|best, row| match row.row_version.cmp(&best.row_version) {
            std::cmp::Ordering::Less => best,
            std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => row,
        })
}

#[cfg(test)]
// Advisory lint scope for test code (#331), as for `tests` below.
#[allow(clippy::cognitive_complexity)]
mod dependency_release_tests;

#[cfg(test)]
// Advisory lint scope for test code (#331), as for `tests` below.
#[allow(clippy::cognitive_complexity)]
mod run_counter_tests;

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::cognitive_complexity, clippy::manual_let_else)]
mod tests {
    use super::*;
    use crate::orchestration::callbacks::{ErrorCategory, TaskError};
    use crate::orchestration::compactor::manifest::Watermarks;
    use crate::orchestration::controllers::{AntiEntropySweeper, Repair};
    use crate::orchestration::events::{
        OrchestrationEventData, OutputVisibilityState, OutputVisibilityUpdate, SourceRef,
        TimerType as EventTimerType, TriggerInfo, TriggerSource,
    };
    use arco_worker_contract::{PublicationDescriptor, PublicationOwnerEvidence};
    use ulid::Ulid;

    #[test]
    fn fold_state_diagnostics_redact_tenant_key() {
        let sentinel = b"fold-tenant-key-sentinel".to_vec();
        let raw_debug = format!("{sentinel:?}");
        let state = FoldState {
            tenant_secret: sentinel.into(),
            ..FoldState::default()
        };
        assert!(!format!("{state:?}").contains(&raw_debug));
    }

    fn make_event(data: OrchestrationEventData) -> OrchestrationEvent {
        OrchestrationEvent::new("tenant-test", "workspace-test", data)
    }

    #[test]
    fn non_retryable_failure_is_terminal() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));
        state.fold_event(&task_started_event("run1", "extract", 1, &attempt_id));

        let mut failed =
            task_finished_event("run1", "extract", 1, &attempt_id, TaskOutcome::Failed);
        if let OrchestrationEventData::TaskFinished { error, .. } = &mut failed.data {
            *error = Some(TaskError {
                category: ErrorCategory::DataQuality,
                message: "invalid input".to_string(),
                stack_trace: None,
                retryable: Some(false),
            });
        }

        state.fold_event(&failed);

        let task = state
            .tasks
            .get(&("run1".to_string(), "extract".to_string()))
            .expect("task row");
        assert_eq!(task.state, TaskState::Failed);
        assert_eq!(task.retry_not_before, None);
        assert_eq!(
            state.runs.get("run1").expect("run row").state,
            RunState::Failed
        );
    }

    fn run_triggered_event(run_id: &str) -> OrchestrationEvent {
        make_event(OrchestrationEventData::RunTriggered {
            run_id: run_id.to_string(),
            plan_id: "plan-01".to_string(),
            trigger: TriggerInfo::Manual {
                user_id: "user@test.com".to_string(),
            },
            root_assets: vec![],
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
        })
    }

    fn plan_created_event(run_id: &str, tasks: Vec<TaskDef>) -> OrchestrationEvent {
        make_event(OrchestrationEventData::PlanCreated {
            run_id: run_id.to_string(),
            plan_id: "plan-01".to_string(),
            tasks,
        })
    }

    fn task_finished_event(
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        outcome: TaskOutcome,
    ) -> OrchestrationEvent {
        task_finished_event_with_asset(run_id, task_key, attempt, attempt_id, outcome, None, None)
    }

    fn task_finished_event_with_asset(
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        outcome: TaskOutcome,
        asset_key: Option<&str>,
        partition_key: Option<&str>,
    ) -> OrchestrationEvent {
        make_event(OrchestrationEventData::TaskFinished {
            run_id: run_id.to_string(),
            task_key: task_key.to_string(),
            attempt,
            attempt_id: attempt_id.to_string(),
            worker_id: "worker-01".to_string(),
            outcome,
            materialization_id: None,
            error_message: None,
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: asset_key.map(ToString::to_string),
            partition_key: partition_key.map(ToString::to_string),
            code_version: None,
        })
    }

    fn task_started_event(
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
    ) -> OrchestrationEvent {
        make_event(OrchestrationEventData::TaskStarted {
            run_id: run_id.to_string(),
            task_key: task_key.to_string(),
            attempt,
            attempt_id: attempt_id.to_string(),
            worker_id: "worker-01".to_string(),
        })
    }

    fn task_heartbeat_event(
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        heartbeat_at: DateTime<Utc>,
    ) -> OrchestrationEvent {
        make_event(OrchestrationEventData::TaskHeartbeat {
            run_id: run_id.to_string(),
            task_key: task_key.to_string(),
            attempt,
            attempt_id: attempt_id.to_string(),
            worker_id: "worker-01".to_string(),
            heartbeat_at: Some(heartbeat_at),
            progress_pct: Some(50),
            message: Some("halfway".to_string()),
        })
    }

    #[test]
    fn heartbeat_timestamps_do_not_move_backwards() {
        let newer = Utc::now();
        let mut first = task_heartbeat_event("run1", "extract", 1, "attempt1", newer);
        let mut second = task_heartbeat_event(
            "run1",
            "extract",
            1,
            "attempt1",
            newer - chrono::Duration::seconds(10),
        );
        first.server_heartbeat_version = Some(2);
        second.server_heartbeat_version = Some(2);
        let events = vec![
            run_triggered_event("run1"),
            plan_created_event(
                "run1",
                vec![TaskDef {
                    key: "extract".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                }],
            ),
            task_started_event("run1", "extract", 1, "attempt1"),
            first,
            second,
        ];
        assert!(
            events
                .iter()
                .filter(|event| matches!(event.data, OrchestrationEventData::TaskHeartbeat { .. }))
                .all(|event| event.server_heartbeat_version == Some(2))
        );
        let stored = serde_json::to_string(&events).unwrap();
        let replayed: Vec<OrchestrationEvent> = serde_json::from_str(&stored).unwrap();
        let mut state = FoldState::new();
        for event in &replayed {
            state.fold_event(event);
        }
        assert_eq!(
            state
                .tasks
                .get(&("run1".into(), "extract".into()))
                .unwrap()
                .last_heartbeat_at,
            Some(newer)
        );
    }

    #[test]
    fn lease_expiry_consumes_the_running_attempt_once() {
        let mut state = FoldState::new();
        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));
        state.fold_event(&task_started_event("run1", "extract", 1, "attempt1"));
        let row = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
        let data: OrchestrationEventData = serde_json::from_value(serde_json::json!({
            "type": "task_lease_expired", "run_id": "run1", "task_key": "extract",
            "attempt": 1, "attempt_id": "attempt1", "observed_row_version": row.row_version,
            "observed_last_heartbeat_at": row.last_heartbeat_at, "heartbeat_timeout_sec": 300
        }))
        .unwrap();
        let expiry = make_event(data);
        assert_eq!(expiry.event_type, "TaskLeaseExpired");
        assert_eq!(
            expiry.idempotency_key,
            format!("lease_expired:run1:extract:1:attempt1:{}", row.row_version)
        );
        let unknown = OrchestrationEvent::new_with_idempotency_key(
            "tenant-test",
            "workspace-test",
            OrchestrationEventData::Unknown,
            expiry.idempotency_key.clone(),
        );
        state.fold_event(&unknown);
        assert!(!state.idempotency_keys.contains_key(&expiry.idempotency_key));
        let mut replay = state.clone();
        replay.fold_event(&expiry);
        state.fold_event(&expiry);
        let duplicate = make_event(expiry.data.clone());
        assert_ne!(duplicate.event_id, expiry.event_id);
        assert_eq!(duplicate.idempotency_key, expiry.idempotency_key);
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || state.fold_event(&duplicate));
        assert!(
            handle
                .render()
                .contains("arco_flow_lease_expiry_precondition_failed_total 1")
        );
        let task = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
        assert_eq!(task.state, TaskState::RetryWait);
        assert_eq!(task.attempt, 1);
        assert_eq!(task.row_version, expiry.event_id);
        assert!(
            task.retry_not_before
                > FoldState::retry_deadline(&expiry.event_id, expiry.timestamp, 1)
        );
        assert_eq!(
            task.retry_not_before,
            replay
                .tasks
                .get(&("run1".into(), "extract".into()))
                .unwrap()
                .retry_not_before
        );
        let deadline = task.retry_not_before;
        state.fold_event(&make_event(OrchestrationEventData::TimerRequested {
            timer_id: "late-retry-timer".into(),
            timer_type: EventTimerType::Retry,
            run_id: Some("run1".into()),
            task_key: Some("extract".into()),
            attempt: Some(1),
            fire_at: Utc::now() - chrono::Duration::seconds(1),
        }));
        let task = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
        assert_eq!(task.retry_not_before, deadline);
        assert_eq!(task.row_version, expiry.event_id);
        state.fold_event(&task_heartbeat_event(
            "run1",
            "extract",
            1,
            "attempt1",
            Utc::now(),
        ));
        state.fold_event(&task_finished_event(
            "run1",
            "extract",
            1,
            "attempt1",
            TaskOutcome::Succeeded,
        ));
        let task = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
        assert_eq!(task.state, TaskState::RetryWait);
        assert_eq!(task.row_version, expiry.event_id);
        state.idempotency_keys.remove("started:run1:extract:1");
        state.fold_event(&task_started_event("run1", "extract", 1, "attempt1"));
        assert_eq!(
            state
                .tasks
                .get(&("run1".into(), "extract".into()))
                .unwrap()
                .state,
            TaskState::RetryWait
        );
    }

    #[test]
    fn lease_expiry_rechecks_the_observed_row_after_heartbeat_or_completion() {
        for completed in [false, true] {
            let mut state = FoldState::new();
            state.fold_event(&run_triggered_event("run1"));
            state.fold_event(&plan_created_event(
                "run1",
                vec![TaskDef {
                    key: "extract".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                }],
            ));
            state.fold_event(&task_started_event("run1", "extract", 1, "attempt1"));
            let row = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
            let data: OrchestrationEventData = serde_json::from_value(serde_json::json!({
                "type": "task_lease_expired", "run_id": "run1", "task_key": "extract",
                "attempt": 1, "attempt_id": "attempt1", "observed_row_version": row.row_version,
                "observed_last_heartbeat_at": row.last_heartbeat_at, "heartbeat_timeout_sec": 300
            }))
            .unwrap();
            let expiry = make_event(data);
            let intervening = if completed {
                task_finished_event("run1", "extract", 1, "attempt1", TaskOutcome::Succeeded)
            } else {
                task_heartbeat_event("run1", "extract", 1, "attempt1", Utc::now())
            };
            state.fold_event(&intervening);
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            metrics::with_local_recorder(&recorder, || state.fold_event(&expiry));
            assert!(
                handle
                    .render()
                    .contains("arco_flow_lease_expiry_precondition_failed_total 1")
            );
            let row = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
            assert_eq!(
                row.state,
                if completed {
                    TaskState::Succeeded
                } else {
                    TaskState::Running
                }
            );
            assert_eq!(row.row_version, intervening.event_id);
            assert!(!state.idempotency_keys.contains_key(&expiry.idempotency_key));
        }
    }

    #[test]
    fn unknown_event_does_not_consume_expiry_idempotency_key() {
        let mut state = FoldState::new();
        let mut event = OrchestrationEvent::new_with_idempotency_key(
            "tenant-test",
            "workspace-test",
            OrchestrationEventData::Unknown,
            "lease_expired:run1:extract:1:attempt1:version1",
        );
        event.event_type = "FutureExpiry".into();
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || state.fold_event(&event));
        assert!(
            handle
                .render()
                .contains("arco_flow_unknown_event_folds_total{event_type=\"other\"} 1")
        );
        assert!(!state.idempotency_keys.contains_key(&event.idempotency_key));
    }

    #[test]
    fn lease_expiry_for_a_stale_attempt_is_ignored() {
        let mut state = FoldState::new();
        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));
        state.fold_event(&task_started_event("run1", "extract", 2, "attempt2"));
        let row = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
        let data = OrchestrationEventData::TaskLeaseExpired {
            run_id: "run1".into(),
            task_key: "extract".into(),
            attempt: 1,
            attempt_id: "attempt1".into(),
            observed_row_version: row.row_version.clone(),
            observed_last_heartbeat_at: row.last_heartbeat_at,
            heartbeat_timeout_sec: 300,
        };
        let expiry = make_event(data);
        state.fold_event(&expiry);
        let task = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
        assert_eq!(task.state, TaskState::Running);
        assert_eq!(task.attempt, 2);
        assert!(!state.idempotency_keys.contains_key(&expiry.idempotency_key));
    }

    #[test]
    fn base_fold_golden_history_replays_identically() {
        // Expected rows were captured by replaying these same events on 7185fa02.
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/lease_expiry_base_replay.json"
        ))
        .unwrap();
        let events: Vec<OrchestrationEvent> =
            serde_json::from_value(fixture["events"].clone()).unwrap();
        let (failure, before_failure) = events.split_last().unwrap();
        let mut state = FoldState::new();
        for event in before_failure {
            state.fold_event(event);
        }
        let key = ("run1".into(), "extract".into());
        assert_eq!(
            serde_json::to_value(&state.tasks[&key]).unwrap(),
            fixture["task_before_failure"]
        );

        state.fold_event(failure);
        assert_eq!(
            serde_json::to_value(&state.tasks[&key]).unwrap(),
            fixture["task"]
        );
        assert_eq!(
            serde_json::to_value(&state.runs["run1"]).unwrap(),
            fixture["run"]
        );
        assert_eq!(
            serde_json::to_value(&state.idempotency_keys).unwrap(),
            fixture["idempotency_keys"]
        );

        let terminal_events: Vec<OrchestrationEvent> =
            serde_json::from_value(fixture["terminal_events"].clone()).unwrap();
        for event in &terminal_events {
            state.fold_event(event);
        }
        assert_eq!(
            serde_json::to_value(&state.runs["run-terminal"]).unwrap(),
            fixture["terminal_run"]
        );
        assert_eq!(
            serde_json::to_value(&state.tasks[&("run-terminal".into(), "extract".into())]).unwrap(),
            fixture["terminal_task"]
        );
        assert_eq!(
            serde_json::to_value(&state.idempotency_keys).unwrap(),
            fixture["terminal_idempotency_keys"]
        );
    }

    #[test]
    fn existing_shape_task_history_replays_identically() {
        let heartbeat = Utc::now();
        let older = heartbeat - chrono::Duration::seconds(10);
        let mut triggered = run_triggered_event("run1");
        if let OrchestrationEventData::RunTriggered { labels, .. } = &mut triggered.data {
            labels.insert("fold_capabilities".into(), "lease_expiry.v1".into());
        }
        let mut first = task_heartbeat_event("run1", "extract", 1, "attempt1", heartbeat);
        let mut second = task_heartbeat_event("run1", "extract", 1, "attempt1", older);
        first.event_version = 1;
        second.event_version = 2; // Historical clients could set the envelope version.
        let events = vec![
            triggered,
            plan_created_event(
                "run1",
                vec![TaskDef {
                    key: "extract".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                }],
            ),
            task_started_event("run1", "extract", 1, "attempt1"),
            first,
            second,
            task_finished_event("run1", "extract", 1, "attempt1", TaskOutcome::Succeeded),
        ];
        let stored = serde_json::to_string(&events).unwrap();
        let replayed: Vec<OrchestrationEvent> = serde_json::from_str(&stored).unwrap();
        let mut original = FoldState::new();
        let mut replay = FoldState::new();
        for event in &events {
            original.fold_event(event);
        }
        for event in &replayed {
            replay.fold_event(event);
        }
        assert_eq!(original.tasks, replay.tasks);
        let task = replay
            .tasks
            .get(&("run1".into(), "extract".into()))
            .unwrap();
        assert_eq!(task.state, TaskState::Succeeded);
        assert_eq!(task.last_heartbeat_at, Some(older));
    }

    #[test]
    fn legacy_failure_message_does_not_claim_expiry_semantics() {
        let mut state = FoldState::new();
        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));
        state.fold_event(&task_started_event("run1", "extract", 1, "attempt1"));
        let mut failure =
            task_finished_event("run1", "extract", 1, "attempt1", TaskOutcome::Failed);
        if let OrchestrationEventData::TaskFinished { error_message, .. } = &mut failure.data {
            *error_message = Some("lease_expired".into());
        }
        state.fold_event(&failure);
        let heartbeat = task_heartbeat_event("run1", "extract", 1, "attempt1", Utc::now());
        state.fold_event(&heartbeat);
        assert_eq!(
            state
                .tasks
                .get(&("run1".into(), "extract".into()))
                .unwrap()
                .row_version,
            heartbeat.event_id
        );
    }

    fn task_finished_success_with_materialization(
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        materialization_id: &str,
    ) -> OrchestrationEvent {
        make_event(OrchestrationEventData::TaskFinished {
            run_id: run_id.to_string(),
            task_key: task_key.to_string(),
            attempt,
            attempt_id: attempt_id.to_string(),
            worker_id: "worker-01".to_string(),
            outcome: TaskOutcome::Succeeded,
            materialization_id: Some(materialization_id.to_string()),
            error_message: None,
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: Some(task_key.to_string()),
            partition_key: Some("2026-03-24".to_string()),
            code_version: Some("sha-123".to_string()),
        })
    }

    fn task_output_visibility_changed_event(
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        visibility_state: OutputVisibilityState,
        published_at: Option<DateTime<Utc>>,
        publish_error: Option<&str>,
    ) -> OrchestrationEvent {
        make_event(OrchestrationEventData::TaskOutputVisibilityChanged {
            run_id: run_id.to_string(),
            task_key: task_key.to_string(),
            attempt,
            attempt_id: attempt_id.to_string(),
            visibility_state,
            published_at,
            publish_error: publish_error.map(ToString::to_string),
            publication: None,
        })
    }

    fn publication_descriptor(label: &str) -> PublicationDescriptor {
        let checksum = match label {
            "a" => "a".repeat(64),
            "b" => "b".repeat(64),
            _ => panic!("unsupported publication label"),
        };
        PublicationDescriptor {
            version: 1,
            manifest_id: format!("sha256:{checksum}"),
            object_path: format!("outputs/{label}.parquet"),
            object_version: format!("version-{label}"),
            checksum_sha256: checksum.clone(),
            byte_size: 4,
            format: "parquet".to_string(),
            schema_ref: format!("sha256:{checksum}#parquet-schema"),
            owner_evidence: None,
        }
    }

    fn dispatch_requested_event(
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
    ) -> OrchestrationEvent {
        let dispatch_id = DispatchOutboxRow::dispatch_id(run_id, task_key, attempt);
        make_event(OrchestrationEventData::DispatchRequested {
            run_id: run_id.to_string(),
            task_key: task_key.to_string(),
            attempt,
            attempt_id: attempt_id.to_string(),
            worker_queue: "default-queue".to_string(),
            dispatch_id,
        })
    }

    fn dispatch_enqueued_event(dispatch_id: &str) -> OrchestrationEvent {
        make_event(OrchestrationEventData::DispatchEnqueued {
            dispatch_id: dispatch_id.to_string(),
            run_id: Some("run1".to_string()),
            task_key: Some("extract".to_string()),
            attempt: Some(1),
            cloud_task_id: "d_cloud123".to_string(),
        })
    }

    fn timer_requested_event(timer_id: &str, fire_at: DateTime<Utc>) -> OrchestrationEvent {
        make_event(OrchestrationEventData::TimerRequested {
            timer_id: timer_id.to_string(),
            timer_type: EventTimerType::Retry,
            run_id: Some("run1".to_string()),
            task_key: Some("extract".to_string()),
            attempt: Some(1),
            fire_at,
        })
    }

    fn timer_fired_event(timer_id: &str) -> OrchestrationEvent {
        make_event(OrchestrationEventData::TimerFired {
            timer_id: timer_id.to_string(),
            timer_type: EventTimerType::Retry,
            run_id: Some("run1".to_string()),
            task_key: Some("extract".to_string()),
            attempt: Some(1),
        })
    }

    #[test]
    fn test_fold_plan_created_initializes_tasks() {
        let mut state = FoldState::new();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![
                TaskDef {
                    key: "extract".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
                TaskDef {
                    key: "transform".into(),
                    depends_on: vec!["extract".into()],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
                TaskDef {
                    key: "load".into(),
                    depends_on: vec!["transform".into()],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
            ],
        ));

        // Extract has no deps, should be READY
        let extract = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
        assert_eq!(extract.state, TaskState::Ready);
        assert_eq!(extract.deps_total, 0);

        // Transform depends on extract, should be BLOCKED
        let transform = state
            .tasks
            .get(&("run1".into(), "transform".into()))
            .unwrap();
        assert_eq!(transform.state, TaskState::Blocked);
        assert_eq!(transform.deps_total, 1);

        // Load depends on transform, should be BLOCKED
        let load = state.tasks.get(&("run1".into(), "load".into())).unwrap();
        assert_eq!(load.state, TaskState::Blocked);
        assert_eq!(load.deps_total, 1);

        // Dep satisfaction edges should be created
        assert!(state.dep_satisfaction.contains_key(&(
            "run1".into(),
            "extract".into(),
            "transform".into()
        )));
        assert!(state.dep_satisfaction.contains_key(&(
            "run1".into(),
            "transform".into(),
            "load".into()
        )));
    }

    #[test]
    fn test_run_triggered_after_plan_created_recovers_task_totals() {
        let mut state = FoldState::new();
        let attempt_id = "att-1";

        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));
        state.fold_event(&run_triggered_event("run1"));

        let run = state.runs.get("run1").expect("run should exist");
        assert_eq!(run.tasks_total, 1);
        assert_eq!(run.state, RunState::Running);

        state.fold_event(&dispatch_requested_event("run1", "extract", 1, attempt_id));
        state.fold_event(&task_started_event("run1", "extract", 1, attempt_id));
        state.fold_event(&task_finished_event(
            "run1",
            "extract",
            1,
            attempt_id,
            TaskOutcome::Succeeded,
        ));

        let run = state.runs.get("run1").expect("run should exist");
        assert_eq!(run.tasks_total, 1);
        assert_eq!(run.tasks_completed, 1);
        assert_eq!(run.tasks_succeeded, 1);
        assert_eq!(run.state, RunState::Succeeded);
    }

    #[test]
    fn test_run_triggered_is_idempotent() {
        let mut state = FoldState::new();

        let first = run_triggered_event("run1");
        let second = run_triggered_event("run1");

        state.fold_event(&first);
        state.fold_event(&second);

        let run = state.runs.get("run1").unwrap();
        assert_eq!(run.row_version, first.event_id);
        assert_eq!(run.state, RunState::Triggered);
    }

    #[test]
    fn test_plan_created_is_idempotent() {
        let mut state = FoldState::new();

        state.fold_event(&run_triggered_event("run1"));
        let plan = plan_created_event(
            "run1",
            vec![
                TaskDef {
                    key: "A".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
                TaskDef {
                    key: "B".into(),
                    depends_on: vec!["A".into()],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
            ],
        );

        state.fold_event(&plan);
        let task_count = state.tasks.len();
        let edge_count = state.dep_satisfaction.len();

        state.fold_event(&plan);

        assert_eq!(state.tasks.len(), task_count);
        assert_eq!(state.dep_satisfaction.len(), edge_count);
    }

    #[test]
    fn test_duplicate_task_finished_does_not_double_increment() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![
                TaskDef {
                    key: "A".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
                TaskDef {
                    key: "B".into(),
                    depends_on: vec!["A".into()],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
            ],
        ));

        // Start task A
        state.fold_event(&task_started_event("run1", "A", 1, &attempt_id));

        // First TaskFinished(A, succeeded)
        state.fold_event(&task_finished_event(
            "run1",
            "A",
            1,
            &attempt_id,
            TaskOutcome::Succeeded,
        ));

        let b_after_first = state.tasks.get(&("run1".into(), "B".into())).unwrap();
        assert_eq!(b_after_first.deps_satisfied_count, 1);
        assert_eq!(b_after_first.state, TaskState::Ready);

        // Duplicate TaskFinished(A, succeeded) - should be no-op
        state.fold_event(&task_finished_event(
            "run1",
            "A",
            1,
            &attempt_id,
            TaskOutcome::Succeeded,
        ));

        // Should still be 1, not 2
        let b_after_dup = state.tasks.get(&("run1".into(), "B".into())).unwrap();
        assert_eq!(b_after_dup.deps_satisfied_count, 1);
    }

    #[test]
    fn test_duplicate_task_finished_does_not_double_increment_run_counters() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "A".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));

        state.fold_event(&task_started_event("run1", "A", 1, &attempt_id));
        state.fold_event(&task_finished_event(
            "run1",
            "A",
            1,
            &attempt_id,
            TaskOutcome::Succeeded,
        ));

        let run_after_first = state.runs.get("run1").unwrap();
        assert_eq!(run_after_first.tasks_completed, 1);
        assert_eq!(run_after_first.tasks_succeeded, 1);

        state.fold_event(&task_finished_event(
            "run1",
            "A",
            1,
            &attempt_id,
            TaskOutcome::Succeeded,
        ));

        let run_after_dup = state.runs.get("run1").unwrap();
        assert_eq!(run_after_dup.tasks_completed, 1);
        assert_eq!(run_after_dup.tasks_succeeded, 1);
    }

    #[test]
    fn test_stale_attempt_event_is_rejected() {
        let mut state = FoldState::new();
        let attempt_1_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));

        // Start attempt 1
        state.fold_event(&task_started_event("run1", "extract", 1, &attempt_1_id));
        assert_eq!(
            state
                .tasks
                .get(&("run1".into(), "extract".into()))
                .unwrap()
                .attempt,
            1
        );

        // Start attempt 2 (retry)
        let attempt_2_id = Ulid::new().to_string();
        state.fold_event(&task_started_event("run1", "extract", 2, &attempt_2_id));
        assert_eq!(
            state
                .tasks
                .get(&("run1".into(), "extract".into()))
                .unwrap()
                .attempt,
            2
        );
        assert_eq!(
            state
                .tasks
                .get(&("run1".into(), "extract".into()))
                .unwrap()
                .state,
            TaskState::Running
        );

        // Late TaskFinished for attempt 1 arrives (out-of-order) - should be rejected
        state.fold_event(&task_finished_event(
            "run1",
            "extract",
            1,
            &attempt_1_id,
            TaskOutcome::Failed,
        ));

        // State should NOT regress - attempt 2 is still running
        let task = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
        assert_eq!(task.attempt, 2);
        assert_eq!(task.attempt_id.as_deref(), Some(attempt_2_id.as_str()));
        assert_eq!(task.state, TaskState::Running);
    }

    #[test]
    fn test_task_started_attempt_id_mismatch_is_ignored() {
        let mut state = FoldState::new();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));

        state.fold_event(&dispatch_requested_event("run1", "extract", 1, "att-1"));
        state.fold_event(&task_started_event("run1", "extract", 1, "att-2"));

        let task = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
        assert_eq!(task.state, TaskState::Dispatched);
        assert_eq!(task.attempt_id.as_deref(), Some("att-1"));
    }

    #[test]
    fn test_upstream_failure_skips_downstream() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![
                TaskDef {
                    key: "A".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 1,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
                TaskDef {
                    key: "B".into(),
                    depends_on: vec!["A".into()],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 1,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
                TaskDef {
                    key: "C".into(),
                    depends_on: vec!["B".into()],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 1,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
            ],
        ));

        // Start A
        state.fold_event(&task_started_event("run1", "A", 1, &attempt_id));

        // A fails terminally (max_attempts = 1)
        state.fold_event(&task_finished_event(
            "run1",
            "A",
            1,
            &attempt_id,
            TaskOutcome::Failed,
        ));

        // A should be FAILED
        assert_eq!(
            state.tasks.get(&("run1".into(), "A".into())).unwrap().state,
            TaskState::Failed
        );

        // B should be SKIPPED (direct downstream)
        assert_eq!(
            state.tasks.get(&("run1".into(), "B".into())).unwrap().state,
            TaskState::Skipped
        );

        // C should also be SKIPPED (transitive)
        assert_eq!(
            state.tasks.get(&("run1".into(), "C".into())).unwrap().state,
            TaskState::Skipped
        );

        // dep_satisfaction edges should have correct resolution
        let ab_edge = state
            .dep_satisfaction
            .get(&("run1".into(), "A".into(), "B".into()))
            .unwrap();
        assert_eq!(ab_edge.resolution, Some(DepResolution::Failed));
        assert!(!ab_edge.satisfied);

        let bc_edge = state
            .dep_satisfaction
            .get(&("run1".into(), "B".into(), "C".into()))
            .unwrap();
        assert_eq!(bc_edge.resolution, Some(DepResolution::Skipped));
    }

    #[test]
    fn test_cancelled_task_cascades_and_cancels_run() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![
                TaskDef {
                    key: "A".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 1,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
                TaskDef {
                    key: "B".into(),
                    depends_on: vec!["A".into()],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 1,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
            ],
        ));

        state.fold_event(&task_started_event("run1", "A", 1, &attempt_id));
        state.fold_event(&task_finished_event(
            "run1",
            "A",
            1,
            &attempt_id,
            TaskOutcome::Cancelled,
        ));

        assert_eq!(
            state.tasks.get(&("run1".into(), "A".into())).unwrap().state,
            TaskState::Cancelled
        );
        assert_eq!(
            state.tasks.get(&("run1".into(), "B".into())).unwrap().state,
            TaskState::Cancelled
        );

        let run = state.runs.get("run1").unwrap();
        assert_eq!(run.tasks_completed, 2);
        assert_eq!(run.tasks_cancelled, 2);
        assert_eq!(run.state, RunState::Cancelled);
        assert!(run.completed_at.is_some());

        let ab_edge = state
            .dep_satisfaction
            .get(&("run1".into(), "A".into(), "B".into()))
            .unwrap();
        assert_eq!(ab_edge.resolution, Some(DepResolution::Cancelled));
        assert!(!ab_edge.satisfied);
    }

    #[test]
    fn test_task_state_ranks_are_monotonic() {
        assert!(TaskState::Planned.rank() < TaskState::Ready.rank());
        assert!(TaskState::Ready.rank() < TaskState::Running.rank());
        assert!(TaskState::Running.rank() < TaskState::Succeeded.rank());
        assert!(TaskState::Failed.rank() > TaskState::Running.rank());
        assert!(TaskState::Skipped.rank() > TaskState::Running.rank());
    }

    #[test]
    fn test_terminal_states() {
        assert!(!TaskState::Ready.is_terminal());
        assert!(!TaskState::Running.is_terminal());
        assert!(TaskState::Succeeded.is_terminal());
        assert!(TaskState::Failed.is_terminal());
        assert!(TaskState::Skipped.is_terminal());
        assert!(TaskState::Cancelled.is_terminal());
    }

    #[test]
    fn test_successful_required_output_remains_ungated_without_visibility_event() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "analytics.daily".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2026-03-24".into()),
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));

        state.fold_event(&task_started_event(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
        ));
        state.fold_event(&task_finished_success_with_materialization(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
            "mat_01",
        ));

        let task = state
            .tasks
            .get(&("run1".into(), "analytics.daily".into()))
            .unwrap();
        assert_eq!(task.state, TaskState::Succeeded);
        assert!(task.output_visibility_state.is_none());
        assert!(task.published_at.is_none());
        assert!(task.publish_error.is_none());
    }

    #[test]
    fn test_output_visibility_event_updates_required_output_state() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();
        let published_at = Utc::now();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "analytics.daily".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2026-03-24".into()),
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));
        state.fold_event(&task_started_event(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
        ));
        state.fold_event(&task_finished_success_with_materialization(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
            "mat_01",
        ));

        state.fold_event(&task_output_visibility_changed_event(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
            OutputVisibilityState::Visible,
            Some(published_at),
            None,
        ));

        let task = state
            .tasks
            .get(&("run1".into(), "analytics.daily".into()))
            .unwrap();
        assert_eq!(
            task.output_visibility_state,
            Some(OutputVisibilityState::Visible)
        );
        assert_eq!(task.published_at, Some(published_at));
        assert!(task.publish_error.is_none());
    }

    #[test]
    fn test_task_completion_recorded_applies_completion_and_visibility_atomically() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();
        let published_at = Utc::now();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "analytics.daily".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2026-03-24".into()),
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));
        state.fold_event(&task_started_event(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
        ));

        state.fold_event(&make_event(
            OrchestrationEventData::TaskCompletionRecorded {
                run_id: "run1".into(),
                task_key: "analytics.daily".into(),
                attempt: 1,
                attempt_id,
                worker_id: "worker-1".into(),
                outcome: TaskOutcome::Succeeded,
                materialization_id: Some("mat_01".into()),
                error_message: None,
                output: None,
                error: None,
                metrics: None,
                cancelled_during_phase: None,
                partial_progress_json: None,
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2026-03-24".into()),
                code_version: Some("code-v1".into()),
                output_visibility: Some(OutputVisibilityUpdate {
                    visibility_state: OutputVisibilityState::Visible,
                    published_at: Some(published_at),
                    publish_error: None,
                    publication: None,
                }),
            },
        ));

        let task = state
            .tasks
            .get(&("run1".into(), "analytics.daily".into()))
            .unwrap();
        assert_eq!(task.state, TaskState::Succeeded);
        assert_eq!(task.materialization_id.as_deref(), Some("mat_01"));
        assert_eq!(
            task.output_visibility_state,
            Some(OutputVisibilityState::Visible)
        );
        assert_eq!(task.published_at, Some(published_at));
        assert!(task.publish_error.is_none());
    }

    #[test]
    fn publication_identity_is_immutable_across_duplicate_completion_and_visibility_race() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();
        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "analytics.daily".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: None,
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));
        state.fold_event(&task_started_event(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
        ));

        let completion = |publication: PublicationDescriptor| {
            make_event(OrchestrationEventData::TaskCompletionRecorded {
                run_id: "run1".into(),
                task_key: "analytics.daily".into(),
                attempt: 1,
                attempt_id: attempt_id.clone(),
                worker_id: "worker-1".into(),
                outcome: TaskOutcome::Succeeded,
                materialization_id: Some("mat-01".into()),
                error_message: None,
                output: None,
                error: None,
                metrics: None,
                cancelled_during_phase: None,
                partial_progress_json: None,
                asset_key: Some("analytics.daily".into()),
                partition_key: None,
                code_version: Some("code-v1".into()),
                output_visibility: Some(OutputVisibilityUpdate {
                    visibility_state: OutputVisibilityState::Pending,
                    published_at: None,
                    publish_error: None,
                    publication: Some(publication),
                }),
            })
        };
        let publication_a = publication_descriptor("a");
        let publication_b = publication_descriptor("b");
        state.fold_event(&completion(publication_a.clone()));
        state.fold_event(&completion(publication_b.clone()));

        let visible_event = |publication: PublicationDescriptor| {
            make_event(OrchestrationEventData::TaskOutputVisibilityChanged {
                run_id: "run1".into(),
                task_key: "analytics.daily".into(),
                attempt: 1,
                attempt_id: attempt_id.clone(),
                visibility_state: OutputVisibilityState::Visible,
                published_at: Some(Utc::now()),
                publish_error: None,
                publication: Some(publication),
            })
        };
        state.fold_event(&visible_event(publication_b));

        let task = state
            .tasks
            .get(&("run1".into(), "analytics.daily".into()))
            .expect("task");
        assert_eq!(
            task.output_visibility_state,
            Some(OutputVisibilityState::Pending)
        );
        assert_eq!(task.publication.as_ref(), Some(&publication_a));

        let mut verified_a = publication_a;
        verified_a.owner_evidence = Some(PublicationOwnerEvidence {
            verified_at: Utc::now(),
            object_version: verified_a.object_version.clone(),
            etag: Some("etag-a".to_string()),
        });
        state.fold_event(&visible_event(verified_a.clone()));

        let task = state
            .tasks
            .get(&("run1".into(), "analytics.daily".into()))
            .expect("task");
        assert_eq!(
            task.output_visibility_state,
            Some(OutputVisibilityState::Visible)
        );
        assert_eq!(task.publication.as_ref(), Some(&verified_a));
    }

    #[test]
    fn first_terminal_publication_binding_cannot_be_replaced() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();
        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "analytics.daily".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: None,
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));
        state.fold_event(&task_started_event(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
        ));
        state.fold_event(&task_finished_success_with_materialization(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
            "mat-01",
        ));

        let mut publication_a = publication_descriptor("a");
        publication_a.owner_evidence = Some(PublicationOwnerEvidence {
            verified_at: Utc::now(),
            object_version: publication_a.object_version.clone(),
            etag: None,
        });
        let mut publication_b = publication_descriptor("b");
        publication_b.owner_evidence = Some(PublicationOwnerEvidence {
            verified_at: Utc::now(),
            object_version: publication_b.object_version.clone(),
            etag: None,
        });
        let visible = |publication: PublicationDescriptor| {
            make_event(OrchestrationEventData::TaskOutputVisibilityChanged {
                run_id: "run1".into(),
                task_key: "analytics.daily".into(),
                attempt: 1,
                attempt_id: attempt_id.clone(),
                visibility_state: OutputVisibilityState::Visible,
                published_at: Some(Utc::now()),
                publish_error: None,
                publication: Some(publication),
            })
        };
        state.fold_event(&visible(publication_a.clone()));
        state.fold_event(&visible(publication_b));

        let task = state
            .tasks
            .get(&("run1".into(), "analytics.daily".into()))
            .expect("task");
        assert_eq!(task.publication.as_ref(), Some(&publication_a));
    }

    #[test]
    fn test_output_visibility_event_does_not_regress_visible_task_back_to_pending() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();
        let visible_at = Utc::now();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "analytics.daily".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2026-03-24".into()),
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));
        state.fold_event(&task_started_event(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
        ));
        state.fold_event(&task_finished_success_with_materialization(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
            "mat_01",
        ));
        state.fold_event(&task_output_visibility_changed_event(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
            OutputVisibilityState::Visible,
            Some(visible_at),
            None,
        ));

        state.fold_event(&task_output_visibility_changed_event(
            "run1",
            "analytics.daily",
            1,
            &attempt_id,
            OutputVisibilityState::Pending,
            None,
            None,
        ));

        let task = state
            .tasks
            .get(&("run1".into(), "analytics.daily".into()))
            .unwrap();
        assert_eq!(
            task.output_visibility_state,
            Some(OutputVisibilityState::Visible)
        );
        assert_eq!(task.published_at, Some(visible_at));
        assert!(task.publish_error.is_none());
    }

    #[test]
    fn test_stale_output_visibility_event_is_rejected() {
        let mut state = FoldState::new();
        let attempt_1_id = Ulid::new().to_string();
        let attempt_2_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "analytics.daily".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2026-03-24".into()),
                max_attempts: 2,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));
        state.fold_event(&task_started_event(
            "run1",
            "analytics.daily",
            1,
            &attempt_1_id,
        ));
        state.fold_event(&task_started_event(
            "run1",
            "analytics.daily",
            2,
            &attempt_2_id,
        ));

        state.fold_event(&task_output_visibility_changed_event(
            "run1",
            "analytics.daily",
            1,
            &attempt_1_id,
            OutputVisibilityState::Failed,
            None,
            Some("publisher exhausted retries"),
        ));

        let task = state
            .tasks
            .get(&("run1".into(), "analytics.daily".into()))
            .unwrap();
        assert_eq!(task.attempt, 2);
        assert_eq!(task.attempt_id.as_deref(), Some(attempt_2_id.as_str()));
        assert_eq!(task.state, TaskState::Running);
        assert!(task.output_visibility_state.is_none());
        assert!(task.publish_error.is_none());
    }

    // ========================================================================
    // Merge Function Tests
    // ========================================================================

    fn make_task_row(task_key: &str, state: TaskState, row_version: &str) -> TaskRow {
        TaskRow {
            fold_capabilities: BTreeSet::default(),
            materialization_code_version: None,
            materialization_event_id: None,
            held_output_visibility: Vec::new(),
            run_id: "run1".into(),
            task_key: task_key.into(),
            state,
            attempt: 1,
            attempt_id: None,
            started_at: None,
            completed_at: None,
            error_message: None,
            deps_total: 0,
            deps_satisfied_count: 0,
            max_attempts: 3,
            heartbeat_timeout_sec: 300,
            last_heartbeat_at: None,
            ready_at: None,
            asset_key: None,
            partition_key: None,
            requires_visible_output: false,
            materialization_id: None,
            output_visibility_state: None,
            published_at: None,
            publish_error: None,
            publication: None,
            retry_not_before: None,
            delta_table: None,
            delta_version: None,
            delta_partition: None,
            execution_lineage_ref: None,
            row_version: row_version.into(),
        }
    }

    #[test]
    fn test_merge_uses_row_version_not_file_order() {
        // Simulate base + L0 delta with out-of-order row_version
        let base_row = make_task_row("extract", TaskState::Running, "01A");
        let delta_row = make_task_row("extract", TaskState::Succeeded, "01B");

        // Pass in "wrong" order (newer first)
        let merged = merge_task_rows(vec![delta_row, base_row]).unwrap();

        // Should pick row with max row_version
        assert_eq!(merged.state, TaskState::Succeeded);
        assert_eq!(merged.row_version, "01B");

        // Also test correct order
        let base_row2 = make_task_row("extract", TaskState::Running, "01A");
        let delta_row2 = make_task_row("extract", TaskState::Succeeded, "01B");
        let merged2 = merge_task_rows(vec![base_row2, delta_row2]).unwrap();
        assert_eq!(merged2.state, TaskState::Succeeded);
    }

    #[test]
    fn test_merge_uses_state_rank_as_tiebreaker() {
        // Same row_version, different states
        let row1 = make_task_row("extract", TaskState::Running, "01A");
        let row2 = make_task_row("extract", TaskState::Succeeded, "01A");

        let merged = merge_task_rows(vec![row1, row2]).unwrap();

        // Should pick higher state rank (Succeeded > Running)
        assert_eq!(merged.state, TaskState::Succeeded);
    }

    #[test]
    fn test_merge_prefers_later_row_on_equal_rank() {
        let mut row1 = make_task_row("extract", TaskState::Running, "01A");
        row1.attempt_id = Some("attempt-1".to_string());

        let mut row2 = row1.clone();
        row2.attempt_id = Some("attempt-2".to_string());

        let merged = merge_task_rows(vec![row1, row2]).unwrap();
        assert_eq!(merged.attempt_id.as_deref(), Some("attempt-2"));
    }

    #[test]
    fn test_merge_empty_returns_none() {
        let result = merge_task_rows(vec![]);
        assert!(result.is_none());
    }

    #[test]
    fn test_merge_single_row_returns_it() {
        let row = make_task_row("extract", TaskState::Running, "01A");
        let merged = merge_task_rows(vec![row]).unwrap();
        assert_eq!(merged.state, TaskState::Running);
    }

    #[test]
    fn test_merge_multiple_deltas() {
        // Simulate base + multiple L0 deltas
        let base = make_task_row("extract", TaskState::Ready, "01A");
        let delta1 = make_task_row("extract", TaskState::Running, "01B");
        let delta2 = make_task_row("extract", TaskState::Succeeded, "01C");

        let merged = merge_task_rows(vec![base, delta1, delta2]).unwrap();

        // Should pick the newest (01C)
        assert_eq!(merged.state, TaskState::Succeeded);
        assert_eq!(merged.row_version, "01C");
    }

    #[test]
    fn test_rebuild_dependency_graph_from_edges() {
        let mut state = FoldState::new();

        state.tasks.insert(
            ("run1".into(), "A".into()),
            make_task_row("A", TaskState::Ready, "01A"),
        );
        state.tasks.insert(
            ("run1".into(), "B".into()),
            make_task_row("B", TaskState::Blocked, "01A"),
        );
        state.dep_satisfaction.insert(
            ("run1".into(), "A".into(), "B".into()),
            DepSatisfactionRow {
                run_id: "run1".into(),
                upstream_task_key: "A".into(),
                downstream_task_key: "B".into(),
                satisfied: false,
                resolution: None,
                satisfied_at: None,
                satisfying_attempt: None,
                row_version: "01A".into(),
            },
        );

        state.rebuild_dependency_graph();

        let dependents = state.get_dependents("run1", "A");
        assert_eq!(dependents, vec!["B".to_string()]);
    }

    // ========================================================================
    // Dispatch Outbox Tests
    // ========================================================================

    #[test]
    fn test_dispatch_id_format() {
        let id = DispatchOutboxRow::dispatch_id("run123", "extract", 1);
        assert_eq!(id, "dispatch:run123:extract:1");

        let id2 = DispatchOutboxRow::dispatch_id("run123", "extract", 2);
        assert_eq!(id2, "dispatch:run123:extract:2");
        assert_ne!(id, id2);
    }

    #[test]
    fn test_dispatch_outbox_serialization() {
        let row = DispatchOutboxRow {
            run_id: "run123".into(),
            task_key: "extract".into(),
            attempt: 1,
            dispatch_id: "dispatch:run123:extract:1".into(),
            cloud_task_id: Some("d_abc123".into()),
            status: DispatchStatus::Pending,
            attempt_id: "01HQ123ATT".into(),
            worker_queue: "default-queue".into(),
            created_at: Utc::now(),
            row_version: "01HQ123EVT".into(),
        };

        let json = serde_json::to_string(&row).unwrap();
        assert!(json.contains("PENDING"));
        assert!(json.contains("dispatch:run123:extract:1"));

        let parsed: DispatchOutboxRow = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.status, DispatchStatus::Pending);
    }

    #[test]
    fn test_dispatch_requested_creates_outbox_row() {
        let mut state = FoldState::new();
        let dispatch_id = DispatchOutboxRow::dispatch_id("run1", "extract", 1);
        let event = make_event(OrchestrationEventData::DispatchRequested {
            run_id: "run1".to_string(),
            task_key: "extract".to_string(),
            attempt: 1,
            attempt_id: "01HQ123ATT".to_string(),
            worker_queue: "priority-queue".to_string(),
            dispatch_id: dispatch_id.clone(),
        });

        state.fold_event(&event);

        let row = state.dispatch_outbox.get(&dispatch_id).expect("outbox row");
        assert_eq!(row.status, DispatchStatus::Pending);
        assert_eq!(row.attempt_id, "01HQ123ATT");
        assert_eq!(row.worker_queue, "priority-queue");
    }

    #[test]
    fn test_dispatch_enqueued_updates_outbox_row() {
        let mut state = FoldState::new();
        let mut requested = dispatch_requested_event("run1", "extract", 1, "01HQ123ATT");
        let dispatch_id = DispatchOutboxRow::dispatch_id("run1", "extract", 1);
        let mut enqueued = dispatch_enqueued_event(&dispatch_id);
        requested.event_id = "01A".to_string();
        enqueued.event_id = "01B".to_string();

        state.fold_event(&requested);
        state.fold_event(&enqueued);

        let row = state.dispatch_outbox.get(&dispatch_id).expect("outbox row");
        assert_eq!(row.status, DispatchStatus::Created);
        assert_eq!(row.cloud_task_id.as_deref(), Some("d_cloud123"));
    }

    #[test]
    fn test_dispatch_out_of_order_events_do_not_regress() {
        let mut state = FoldState::new();
        let mut requested = dispatch_requested_event("run1", "extract", 1, "01HQ123ATT");
        let dispatch_id = DispatchOutboxRow::dispatch_id("run1", "extract", 1);
        let mut enqueued = dispatch_enqueued_event(&dispatch_id);
        requested.event_id = "01A".to_string();
        enqueued.event_id = "01B".to_string();

        // Apply newer event first
        state.fold_event(&enqueued);
        state.fold_event(&requested);

        let row = state.dispatch_outbox.get(&dispatch_id).expect("outbox row");
        assert_eq!(row.status, DispatchStatus::Created);
    }

    /// P0 regression test: out-of-order DispatchEnqueued followed by DispatchRequested
    /// must populate attempt_id (critical for worker concurrency guard).
    #[test]
    fn test_dispatch_out_of_order_fills_attempt_id() {
        let mut state = FoldState::new();
        let dispatch_id = DispatchOutboxRow::dispatch_id("run1", "extract", 1);

        // DispatchEnqueued arrives FIRST (out-of-order)
        let mut enqueued = dispatch_enqueued_event(&dispatch_id);
        enqueued.event_id = "01B".to_string(); // Newer ULID

        state.fold_event(&enqueued);

        // Row should exist but with empty attempt_id
        let row = state.dispatch_outbox.get(&dispatch_id).expect("outbox row");
        assert_eq!(row.status, DispatchStatus::Created);
        assert!(
            row.attempt_id.is_empty(),
            "attempt_id should be empty before DispatchRequested"
        );

        // DispatchRequested arrives SECOND (but has older ULID)
        let mut requested = make_event(OrchestrationEventData::DispatchRequested {
            run_id: "run1".to_string(),
            task_key: "extract".to_string(),
            attempt: 1,
            attempt_id: "01HQ123ATT".to_string(),
            worker_queue: "priority-queue".to_string(),
            dispatch_id: dispatch_id.clone(),
        });
        requested.event_id = "01A".to_string(); // Older ULID

        state.fold_event(&requested);

        // Row should now have attempt_id filled in
        let row = state.dispatch_outbox.get(&dispatch_id).expect("outbox row");
        assert_eq!(
            row.attempt_id, "01HQ123ATT",
            "attempt_id should be filled by DispatchRequested"
        );
        assert_eq!(row.worker_queue, "priority-queue");
        // Status should NOT regress from CREATED to PENDING
        assert_eq!(row.status, DispatchStatus::Created);
        // cloud_task_id should be preserved
        assert_eq!(row.cloud_task_id.as_deref(), Some("d_cloud123"));
    }

    #[test]
    fn test_task_started_prunes_consumed_dispatch_outbox_row() {
        let mut state = FoldState::new();
        let dispatch_id = DispatchOutboxRow::dispatch_id("run1", "extract", 1);

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));
        state.fold_event(&dispatch_requested_event(
            "run1",
            "extract",
            1,
            "01HQ123ATT",
        ));
        state.fold_event(&dispatch_enqueued_event(&dispatch_id));

        assert!(
            state.dispatch_outbox.contains_key(&dispatch_id),
            "dispatch row should remain until the worker starts the matching attempt"
        );

        state.fold_event(&task_started_event("run1", "extract", 1, "01HQ123ATT"));

        assert!(
            !state.dispatch_outbox.contains_key(&dispatch_id),
            "matching TaskStarted should prune the consumed dispatch outbox row"
        );
    }

    #[test]
    fn test_duplicate_dispatch_requested_does_not_override_attempt_id() {
        let mut state = FoldState::new();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));

        let dispatch_id = DispatchOutboxRow::dispatch_id("run1", "extract", 1);
        let mut first = dispatch_requested_event("run1", "extract", 1, "att-1");
        let mut second = dispatch_requested_event("run1", "extract", 1, "att-2");
        first.event_id = "01A".to_string();
        second.event_id = "01B".to_string();

        state.fold_event(&first);
        state.fold_event(&second);

        let task = state.tasks.get(&("run1".into(), "extract".into())).unwrap();
        assert_eq!(task.state, TaskState::Dispatched);
        assert_eq!(task.attempt_id.as_deref(), Some("att-1"));

        let row = state.dispatch_outbox.get(&dispatch_id).expect("outbox row");
        assert_eq!(row.attempt_id, "att-1");
    }

    // ========================================================================
    // Timer Tests
    // ========================================================================

    /// Test that parse_timer_id correctly extracts timer type and fire epoch.
    #[test]
    fn test_parse_timer_id() {
        // Retry timer
        let parsed = TimerRow::parse_timer_id("timer:retry:run1:extract:1:1705320000").unwrap();
        assert_eq!(parsed.timer_type, TimerType::Retry);
        assert_eq!(parsed.fire_epoch, 1705320000);
        assert_eq!(parsed.run_id.as_deref(), Some("run1"));
        assert_eq!(parsed.task_key.as_deref(), Some("extract"));
        assert_eq!(parsed.attempt, Some(1));

        // Heartbeat timer
        let parsed = TimerRow::parse_timer_id("timer:heartbeat:run1:extract:1:1705320000").unwrap();
        assert_eq!(parsed.timer_type, TimerType::HeartbeatCheck);
        assert_eq!(parsed.fire_epoch, 1705320000);
        assert_eq!(parsed.run_id.as_deref(), Some("run1"));
        assert_eq!(parsed.task_key.as_deref(), Some("extract"));
        assert_eq!(parsed.attempt, Some(1));

        // Cron timer
        let parsed = TimerRow::parse_timer_id("timer:cron:daily-etl:1705320000").unwrap();
        assert_eq!(parsed.timer_type, TimerType::Cron);
        assert_eq!(parsed.fire_epoch, 1705320000);
        assert!(parsed.run_id.is_none());
        assert!(parsed.task_key.is_none());
        assert!(parsed.attempt.is_none());

        // SLA timer
        let parsed = TimerRow::parse_timer_id("timer:sla:run1:extract:1:1705320000").unwrap();
        assert_eq!(parsed.timer_type, TimerType::SlaCheck);
        assert_eq!(parsed.fire_epoch, 1705320000);
        assert_eq!(parsed.run_id.as_deref(), Some("run1"));
        assert_eq!(parsed.task_key.as_deref(), Some("extract"));
        assert_eq!(parsed.attempt, Some(1));

        // Invalid timer ID
        assert!(TimerRow::parse_timer_id("invalid:format").is_none());
        assert!(TimerRow::parse_timer_id("timer:unknown:1705320000").is_none());
    }

    /// P1 regression test: out-of-order TimerEnqueued followed by TimerRequested
    /// must create a timer row and then fill in canonical fire_at.
    #[test]
    fn test_timer_out_of_order_enqueued_before_requested() {
        let mut state = FoldState::new();
        let fire_epoch = 1705320000i64;
        let timer_id = TimerRow::retry_timer_id("run1", "extract", 1, fire_epoch);

        // Create TimerEnqueued event (arrives FIRST, out-of-order)
        let mut enqueued = make_event(OrchestrationEventData::TimerEnqueued {
            timer_id: timer_id.clone(),
            run_id: Some("run1".to_string()),
            task_key: Some("extract".to_string()),
            attempt: Some(1),
            cloud_task_id: "t_cloud456".to_string(),
        });
        enqueued.event_id = "01B".to_string(); // Newer ULID

        state.fold_event(&enqueued);

        // Row should be created with parsed fire_at
        let row = state.timers.get(&timer_id).expect("timer row should exist");
        assert_eq!(row.timer_type, TimerType::Retry);
        assert_eq!(row.cloud_task_id.as_deref(), Some("t_cloud456"));
        assert_eq!(row.state, TimerState::Scheduled);
        // fire_at should be derived from fire_epoch
        assert_eq!(row.fire_at.timestamp(), fire_epoch);

        // TimerRequested arrives SECOND (but has older ULID)
        let canonical_fire_at = DateTime::from_timestamp(fire_epoch + 30, 0).unwrap(); // Slightly different
        let mut requested = timer_requested_event(&timer_id, canonical_fire_at);
        requested.event_id = "01A".to_string(); // Older ULID

        state.fold_event(&requested);

        // fire_at should be updated to canonical value from TimerRequested
        let row = state.timers.get(&timer_id).expect("timer row");
        assert_eq!(
            row.fire_at, canonical_fire_at,
            "fire_at should be updated to canonical value"
        );
        // cloud_task_id should be preserved
        assert_eq!(row.cloud_task_id.as_deref(), Some("t_cloud456"));
        // State should remain SCHEDULED
        assert_eq!(row.state, TimerState::Scheduled);
    }

    #[test]
    fn test_timer_fired_creates_row_from_timer_id() {
        let mut state = FoldState::new();
        let fire_epoch = 1705320000i64;
        let timer_id = TimerRow::retry_timer_id("run1", "extract", 1, fire_epoch);

        let mut fired = make_event(OrchestrationEventData::TimerFired {
            timer_id: timer_id.clone(),
            timer_type: EventTimerType::Retry,
            run_id: None,
            task_key: None,
            attempt: None,
        });
        fired.event_id = "01B".to_string();

        state.fold_event(&fired);

        let row = state.timers.get(&timer_id).expect("timer row");
        assert_eq!(row.timer_type, TimerType::Retry);
        assert_eq!(row.state, TimerState::Fired);
        assert_eq!(row.run_id.as_deref(), Some("run1"));
        assert_eq!(row.task_key.as_deref(), Some("extract"));
        assert_eq!(row.attempt, Some(1));
        assert_eq!(row.fire_at.timestamp(), fire_epoch);
    }

    /// Test that timer events in normal order work correctly.
    #[test]
    fn test_timer_normal_order_requested_then_enqueued() {
        let mut state = FoldState::new();
        let fire_epoch = 1705320000i64;
        let timer_id = TimerRow::retry_timer_id("run1", "extract", 1, fire_epoch);
        let fire_at = DateTime::from_timestamp(fire_epoch, 0).unwrap();

        // TimerRequested first (normal order)
        let mut requested = timer_requested_event(&timer_id, fire_at);
        requested.event_id = "01A".to_string();
        state.fold_event(&requested);

        let row = state.timers.get(&timer_id).expect("timer row");
        assert_eq!(row.state, TimerState::Scheduled);
        assert!(row.cloud_task_id.is_none());

        // TimerEnqueued second
        let mut enqueued = make_event(OrchestrationEventData::TimerEnqueued {
            timer_id: timer_id.clone(),
            run_id: Some("run1".to_string()),
            task_key: Some("extract".to_string()),
            attempt: Some(1),
            cloud_task_id: "t_cloud456".to_string(),
        });
        enqueued.event_id = "01B".to_string();
        state.fold_event(&enqueued);

        let row = state.timers.get(&timer_id).expect("timer row");
        assert_eq!(row.cloud_task_id.as_deref(), Some("t_cloud456"));
    }

    #[test]
    fn test_timer_id_includes_epoch_for_uniqueness() {
        let fire_epoch1 = 1705320000i64;
        let fire_epoch2 = 1705320060i64;

        let id1 = TimerRow::retry_timer_id("run1", "task1", 1, fire_epoch1);
        let id2 = TimerRow::retry_timer_id("run1", "task1", 1, fire_epoch2);

        // Different fire times = different timer IDs
        assert_ne!(id1, id2);
        assert!(id1.starts_with("timer:retry:run1:task1:1:"));
        assert!(id2.starts_with("timer:retry:run1:task1:1:"));
    }

    #[test]
    fn test_heartbeat_timer_id() {
        let id = TimerRow::heartbeat_timer_id("run1", "extract", 1, 1705320000);
        assert_eq!(id, "timer:heartbeat:run1:extract:1:1705320000");
    }

    #[test]
    fn test_cron_timer_id() {
        let id = TimerRow::cron_timer_id("daily-etl", 1705320000);
        assert_eq!(id, "timer:cron:daily-etl:1705320000");
    }

    #[test]
    fn test_timer_row_serialization() {
        let row = TimerRow {
            timer_id: "timer:retry:run1:extract:1:1705320000".into(),
            cloud_task_id: Some("t_xyz789".into()),
            timer_type: TimerType::Retry,
            run_id: Some("run1".into()),
            task_key: Some("extract".into()),
            attempt: Some(1),
            fire_at: Utc::now(),
            state: TimerState::Scheduled,
            payload: Some(r#"{"backoff_seconds":30}"#.into()),
            row_version: "01HQ123EVT".into(),
        };

        let json = serde_json::to_string(&row).unwrap();
        assert!(json.contains("SCHEDULED"));
        assert!(json.contains("RETRY"));

        let parsed: TimerRow = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.timer_type, TimerType::Retry);
        assert_eq!(parsed.state, TimerState::Scheduled);
    }

    #[test]
    fn test_timer_requested_and_fired_updates_state() {
        let mut state = FoldState::new();
        let timer_id = TimerRow::retry_timer_id("run1", "extract", 1, 1705320000);
        let fire_at = Utc::now();

        let mut requested = timer_requested_event(&timer_id, fire_at);
        requested.event_id = "01A".to_string();
        state.fold_event(&requested);

        let row = state.timers.get(&timer_id).expect("timer row");
        assert_eq!(row.timer_type, TimerType::Retry);
        assert_eq!(row.state, TimerState::Scheduled);
        assert_eq!(row.fire_at, fire_at);

        let mut fired = timer_fired_event(&timer_id);
        fired.event_id = "01B".to_string();
        state.fold_event(&fired);

        let row = state.timers.get(&timer_id).expect("timer row");
        assert_eq!(row.state, TimerState::Fired);
    }

    #[test]
    fn test_merge_dispatch_outbox_rows() {
        let row1 = DispatchOutboxRow {
            run_id: "run1".into(),
            task_key: "extract".into(),
            attempt: 1,
            dispatch_id: "dispatch:run1:extract:1".into(),
            cloud_task_id: None,
            status: DispatchStatus::Pending,
            attempt_id: "01HQ123ATT".into(),
            worker_queue: "default-queue".into(),
            created_at: Utc::now(),
            row_version: "01A".into(),
        };

        let row2 = DispatchOutboxRow {
            status: DispatchStatus::Created,
            cloud_task_id: Some("d_abc123".into()),
            row_version: "01B".into(),
            ..row1.clone()
        };

        let merged = merge_dispatch_outbox_rows(vec![row1, row2]).unwrap();
        assert_eq!(merged.status, DispatchStatus::Created);
        assert_eq!(merged.row_version, "01B");
    }

    #[test]
    fn test_merge_dispatch_outbox_rows_prefers_later_on_equal_row_version() {
        let row1 = DispatchOutboxRow {
            run_id: "run1".into(),
            task_key: "extract".into(),
            attempt: 1,
            dispatch_id: "dispatch:run1:extract:1".into(),
            cloud_task_id: Some("d_abc123".into()),
            status: DispatchStatus::Created,
            attempt_id: String::new(),
            worker_queue: "default-queue".into(),
            created_at: Utc::now(),
            row_version: "01A".into(),
        };

        let row2 = DispatchOutboxRow {
            attempt_id: "01HQ123ATT".into(),
            ..row1.clone()
        };

        let merged = merge_dispatch_outbox_rows(vec![row1, row2]).unwrap();
        assert_eq!(merged.attempt_id, "01HQ123ATT");
        assert_eq!(merged.row_version, "01A");
    }

    #[test]
    fn test_merge_timer_rows() {
        let row1 = TimerRow {
            timer_id: "timer:retry:run1:extract:1:1705320000".into(),
            cloud_task_id: None,
            timer_type: TimerType::Retry,
            run_id: Some("run1".into()),
            task_key: Some("extract".into()),
            attempt: Some(1),
            fire_at: Utc::now(),
            state: TimerState::Scheduled,
            payload: None,
            row_version: "01A".into(),
        };

        let row2 = TimerRow {
            state: TimerState::Fired,
            row_version: "01B".into(),
            ..row1.clone()
        };

        let merged = merge_timer_rows(vec![row1, row2]).unwrap();
        assert_eq!(merged.state, TimerState::Fired);
        assert_eq!(merged.row_version, "01B");
    }

    #[test]
    fn test_merge_timer_rows_prefers_later_on_equal_row_version() {
        let row1 = TimerRow {
            timer_id: "timer:retry:run1:extract:1:1705320000".into(),
            cloud_task_id: Some("t_abc123".into()),
            timer_type: TimerType::Retry,
            run_id: Some("run1".into()),
            task_key: Some("extract".into()),
            attempt: Some(1),
            fire_at: DateTime::from_timestamp(1705320000, 0).unwrap(),
            state: TimerState::Scheduled,
            payload: None,
            row_version: "01A".into(),
        };

        let row2 = TimerRow {
            fire_at: DateTime::from_timestamp(1705320030, 0).unwrap(),
            ..row1.clone()
        };

        let merged = merge_timer_rows(vec![row1, row2]).unwrap();
        assert_eq!(merged.fire_at.timestamp(), 1705320030);
        assert_eq!(merged.row_version, "01A");
    }

    // ========================================================================
    // Cloud Tasks ID Generation Tests (ADR-021)
    // ========================================================================

    #[test]
    fn test_cloud_task_id_is_deterministic() {
        let internal_id = "dispatch:run123:extract:1";

        let id1 = cloud_task_id("d", internal_id);
        let id2 = cloud_task_id("d", internal_id);

        // Same input = same output
        assert_eq!(id1, id2);
    }

    #[test]
    fn test_cloud_task_id_is_unique() {
        let id1 = cloud_task_id("d", "dispatch:run123:extract:1");
        let id2 = cloud_task_id("d", "dispatch:run123:extract:2");

        // Different input = different output
        assert_ne!(id1, id2);
    }

    #[test]
    fn test_cloud_task_id_format() {
        let id = cloud_task_id("d", "dispatch:run123:extract:1");

        // Starts with prefix + underscore
        assert!(id.starts_with("d_"));

        // All chars are alphanumeric or underscore (Cloud Tasks compliant)
        assert!(id.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'));

        // Total length: 1 (prefix) + 1 (_) + 26 (hash) = 28
        assert_eq!(id.len(), 28);
    }

    #[test]
    fn test_dispatch_cloud_task_id() {
        let id = dispatch_cloud_task_id("run123", "extract", 1);

        assert!(id.starts_with("d_"));
        assert_eq!(id.len(), 28);

        // Different attempts produce different IDs
        let id2 = dispatch_cloud_task_id("run123", "extract", 2);
        assert_ne!(id, id2);
    }

    #[test]
    fn test_timer_cloud_task_id() {
        let timer_id = TimerRow::retry_timer_id("run1", "extract", 1, 1705320000);
        let cloud_id = timer_cloud_task_id(&timer_id);

        assert!(cloud_id.starts_with("t_"));
        assert_eq!(cloud_id.len(), 28);
    }

    // ========================================================================
    // Run Cancellation Tests (P0)
    // ========================================================================

    fn run_cancel_requested_event(run_id: &str, reason: &str) -> OrchestrationEvent {
        make_event(OrchestrationEventData::RunCancelRequested {
            run_id: run_id.to_string(),
            reason: Some(reason.to_string()),
            requested_by: "user@test.com".to_string(),
        })
    }

    /// P0: Run cancellation must transition pending tasks to CANCELLED.
    /// A cancelled run with non-terminal tasks is inconsistent and can strand work.
    #[test]
    fn test_run_cancel_requested_cancels_pending_tasks() {
        let mut state = FoldState::new();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![
                TaskDef {
                    key: "A".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
                TaskDef {
                    key: "B".into(),
                    depends_on: vec!["A".into()],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
                TaskDef {
                    key: "C".into(),
                    depends_on: vec!["B".into()],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
            ],
        ));

        // A is READY, B and C are BLOCKED
        assert_eq!(
            state.tasks.get(&("run1".into(), "A".into())).unwrap().state,
            TaskState::Ready
        );
        assert_eq!(
            state.tasks.get(&("run1".into(), "B".into())).unwrap().state,
            TaskState::Blocked
        );
        assert_eq!(
            state.tasks.get(&("run1".into(), "C".into())).unwrap().state,
            TaskState::Blocked
        );

        // Request cancellation
        state.fold_event(&run_cancel_requested_event("run1", "user_requested"));

        // All non-terminal tasks should be CANCELLED
        assert_eq!(
            state.tasks.get(&("run1".into(), "A".into())).unwrap().state,
            TaskState::Cancelled
        );
        assert_eq!(
            state.tasks.get(&("run1".into(), "B".into())).unwrap().state,
            TaskState::Cancelled
        );
        assert_eq!(
            state.tasks.get(&("run1".into(), "C".into())).unwrap().state,
            TaskState::Cancelled
        );

        // Run should be CANCELLED with correct counters
        let run = state.runs.get("run1").unwrap();
        assert!(run.cancel_requested);
        assert_eq!(run.state, RunState::Cancelled);
        assert_eq!(run.tasks_cancelled, 3);
        assert_eq!(run.tasks_completed, 3);
        assert!(run.completed_at.is_some());
    }

    /// P0: Running tasks should NOT be immediately cancelled - they check cancel_requested on heartbeat.
    #[test]
    fn test_run_cancel_requested_does_not_cancel_running_tasks() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![
                TaskDef {
                    key: "A".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
                TaskDef {
                    key: "B".into(),
                    depends_on: vec!["A".into()],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
            ],
        ));

        // Start task A (transitions to RUNNING)
        state.fold_event(&task_started_event("run1", "A", 1, &attempt_id));
        assert_eq!(
            state.tasks.get(&("run1".into(), "A".into())).unwrap().state,
            TaskState::Running
        );

        // Request cancellation
        state.fold_event(&run_cancel_requested_event("run1", "user_requested"));

        // Running task should remain RUNNING (worker will check cancel_requested on heartbeat)
        assert_eq!(
            state.tasks.get(&("run1".into(), "A".into())).unwrap().state,
            TaskState::Running
        );

        // Blocked task should be CANCELLED
        assert_eq!(
            state.tasks.get(&("run1".into(), "B".into())).unwrap().state,
            TaskState::Cancelled
        );

        // Run should have cancel_requested but NOT be terminal yet (A is still running)
        let run = state.runs.get("run1").unwrap();
        assert!(run.cancel_requested);
        assert_eq!(run.state, RunState::Running); // Not CANCELLED yet
        assert_eq!(run.tasks_cancelled, 1); // Only B was cancelled
        assert_eq!(run.tasks_completed, 1);
    }

    /// P0: Already terminal tasks should not be re-cancelled.
    #[test]
    fn test_run_cancel_requested_preserves_terminal_tasks() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![
                TaskDef {
                    key: "A".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 1,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
                TaskDef {
                    key: "B".into(),
                    depends_on: vec!["A".into()],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 1,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                },
            ],
        ));

        // A succeeds
        state.fold_event(&task_started_event("run1", "A", 1, &attempt_id));
        state.fold_event(&task_finished_event(
            "run1",
            "A",
            1,
            &attempt_id,
            TaskOutcome::Succeeded,
        ));

        // B is now READY
        assert_eq!(
            state.tasks.get(&("run1".into(), "B".into())).unwrap().state,
            TaskState::Ready
        );

        // Request cancellation
        state.fold_event(&run_cancel_requested_event("run1", "user_requested"));

        // A should remain SUCCEEDED (not re-cancelled)
        assert_eq!(
            state.tasks.get(&("run1".into(), "A".into())).unwrap().state,
            TaskState::Succeeded
        );

        // B should be CANCELLED (was READY)
        assert_eq!(
            state.tasks.get(&("run1".into(), "B".into())).unwrap().state,
            TaskState::Cancelled
        );

        // Run counters should reflect both states
        let run = state.runs.get("run1").unwrap();
        assert!(run.cancel_requested);
        assert_eq!(run.tasks_succeeded, 1);
        assert_eq!(run.tasks_cancelled, 1);
        assert_eq!(run.tasks_completed, 2);
        assert_eq!(run.state, RunState::Cancelled); // Still cancelled because at least one task was cancelled
    }

    // ========================================================================
    // Layer 2: Schedule Fold Tests
    // ========================================================================

    fn schedule_ticked_event(
        schedule_id: &str,
        scheduled_for: DateTime<Utc>,
        status: TickStatus,
        run_key: Option<&str>,
    ) -> OrchestrationEvent {
        let tick_id = format!("{}:{}", schedule_id, scheduled_for.timestamp());
        OrchestrationEvent::new(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::ScheduleTicked {
                schedule_id: schedule_id.to_string(),
                scheduled_for,
                tick_id,
                definition_version: "def_01HQ123".into(),
                asset_selection: vec!["analytics.summary".into()],
                partition_selection: None,
                status,
                run_key: run_key.map(ToString::to_string),
                request_fingerprint: Some("fp_abc123".into()),
            },
        )
    }

    fn schedule_definition_upserted_event(
        schedule_id: &str,
        cron_expression: &str,
        code_version: Option<&str>,
        event_id: &str,
    ) -> OrchestrationEvent {
        OrchestrationEvent::new_with_event_id(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::ScheduleDefinitionUpserted {
                schedule_id: schedule_id.to_string(),
                cron_expression: cron_expression.to_string(),
                timezone: "UTC".to_string(),
                catchup_window_minutes: 0,
                asset_selection: vec!["analytics.summary".into()],
                code_version: code_version.map(ToString::to_string),
                max_catchup_ticks: 1,
                enabled: true,
            },
            event_id,
        )
    }

    #[test]
    fn test_stale_schedule_definition_upsert_does_not_consume_idempotency_key() {
        let mut state = FoldState::new();

        let current = schedule_definition_upserted_event(
            "daily-etl",
            "0 0 * * *",
            Some("sha-a"),
            "evt_sched_02_current",
        );
        state.fold_event(&current);

        let stale_event = schedule_definition_upserted_event(
            "daily-etl",
            "0 6 * * *",
            Some("sha-b"),
            "evt_sched_01_stale",
        );
        let retry_key = stale_event.idempotency_key.clone();
        state.fold_event(&stale_event);
        assert!(
            !state.idempotency_keys.contains_key(&retry_key),
            "stale projection no-ops must not consume the stable idempotency key"
        );

        let retry = schedule_definition_upserted_event(
            "daily-etl",
            "0 6 * * *",
            Some("sha-b"),
            "evt_sched_03_retry",
        );
        assert_eq!(retry.idempotency_key, retry_key);
        state.fold_event(&retry);

        let row = state.schedule_definitions.get("daily-etl").unwrap();
        assert_eq!(row.cron_expression, "0 6 * * *");
        assert_eq!(row.code_version.as_deref(), Some("sha-b"));
        assert_eq!(row.row_version, "evt_sched_03_retry");
    }

    #[test]
    fn test_fold_schedule_ticked_updates_state_and_creates_tick_row() {
        let mut state = FoldState::new();
        let scheduled_for = Utc::now();

        let event = schedule_ticked_event(
            "daily-etl",
            scheduled_for,
            TickStatus::Triggered,
            Some("sched:daily-etl:1736935200"),
        );

        state.fold_event(&event);

        // Should update schedule_state
        let schedule_state = state.schedule_state.get("daily-etl").unwrap();
        assert!(schedule_state.last_scheduled_for.is_some());
        assert_eq!(
            schedule_state.last_run_key,
            Some("sched:daily-etl:1736935200".into())
        );

        // Should create tick history row
        let tick_id = format!("daily-etl:{}", scheduled_for.timestamp());
        let tick = state.schedule_ticks.get(&tick_id).unwrap();
        assert!(matches!(tick.status, TickStatus::Triggered));
        assert_eq!(tick.schedule_id, "daily-etl");
        assert_eq!(tick.run_key, Some("sched:daily-etl:1736935200".to_string()));
    }

    /// NOTE: Per P0-1, fold does NOT emit events. Controllers emit all events atomically.
    /// This test verifies fold only updates projections.
    #[test]
    fn test_fold_schedule_ticked_is_pure_projection() {
        let mut state = FoldState::new();

        let event = schedule_ticked_event(
            "daily-etl",
            Utc::now(),
            TickStatus::Triggered,
            Some("sched:daily-etl:1736935200"),
        );

        // fold_event returns nothing (pure projection)
        state.fold_event(&event);

        // Verify projections updated
        assert!(state.schedule_state.contains_key("daily-etl"));
        // RunRequested should come from controller, not fold - no runs should be created
        assert!(state.runs.is_empty());
    }

    #[test]
    fn test_fold_schedule_ticked_idempotent_with_same_tick_id() {
        let mut state = FoldState::new();
        let scheduled_for = Utc::now();

        // First tick
        let event1 = schedule_ticked_event(
            "daily-etl",
            scheduled_for,
            TickStatus::Triggered,
            Some("sched:daily-etl:run1"),
        );
        state.fold_event(&event1);

        let tick_id = format!("daily-etl:{}", scheduled_for.timestamp());
        let first_version = state
            .schedule_ticks
            .get(&tick_id)
            .unwrap()
            .row_version
            .clone();

        // Duplicate event with older event_id (simulating replay)
        // Create event with older ULID
        let mut event2 = schedule_ticked_event(
            "daily-etl",
            scheduled_for,
            TickStatus::Triggered,
            Some("sched:daily-etl:run1"),
        );
        // Manually set to older event_id - normally events are newer, but this simulates duplicate
        // The fold logic should ignore events with equal or older event_id
        event2.event_id = String::new(); // Empty string is "older" than any ULID

        state.fold_event(&event2);

        // Version should NOT change (duplicate was ignored)
        assert_eq!(
            state.schedule_ticks.get(&tick_id).unwrap().row_version,
            first_version
        );
    }

    #[test]
    fn test_fold_schedule_ticked_failed_status_has_no_run_key() {
        let mut state = FoldState::new();

        let event = schedule_ticked_event(
            "daily-etl",
            Utc::now(),
            TickStatus::Failed {
                error: "invalid cron".into(),
            },
            None, // Failed ticks have no run_key
        );

        state.fold_event(&event);

        let schedule_state = state.schedule_state.get("daily-etl").unwrap();
        assert!(schedule_state.last_scheduled_for.is_some());
        assert!(schedule_state.last_run_key.is_none());

        // Tick row should show failed status
        let tick = state.schedule_ticks.values().next().unwrap();
        assert!(matches!(tick.status, TickStatus::Failed { .. }));
        assert!(tick.run_key.is_none());
    }

    #[test]
    fn test_fold_schedule_ticked_skipped_status_has_no_run_key() {
        let mut state = FoldState::new();

        let event = schedule_ticked_event(
            "daily-etl",
            Utc::now(),
            TickStatus::Skipped {
                reason: "paused".into(),
            },
            None,
        );

        state.fold_event(&event);

        let schedule_state = state.schedule_state.get("daily-etl").unwrap();
        assert!(schedule_state.last_scheduled_for.is_some());
        assert!(schedule_state.last_run_key.is_none());

        let tick = state.schedule_ticks.values().next().unwrap();
        assert!(matches!(tick.status, TickStatus::Skipped { .. }));
        assert!(tick.run_key.is_none());
    }

    #[test]
    fn test_fold_schedule_ticked_updates_existing_state() {
        let mut state = FoldState::new();

        // First tick
        let event1 = schedule_ticked_event(
            "daily-etl",
            Utc::now() - chrono::Duration::hours(1),
            TickStatus::Triggered,
            Some("run1"),
        );
        state.fold_event(&event1);

        // Ensure second event has a larger ULID (wait for next millisecond)
        std::thread::sleep(std::time::Duration::from_millis(2));

        // Second tick (newer)
        let event2 =
            schedule_ticked_event("daily-etl", Utc::now(), TickStatus::Triggered, Some("run2"));
        state.fold_event(&event2);

        // State should reflect the latest tick
        let schedule_state = state.schedule_state.get("daily-etl").unwrap();
        assert_eq!(schedule_state.last_run_key, Some("run2".into()));

        // Both ticks should be in history
        assert_eq!(state.schedule_ticks.len(), 2);
    }

    // ========================================================================
    // Layer 2: Backfill Fold Tests
    // ========================================================================

    // Use deterministic event IDs to avoid parallel test flakiness.
    // Event IDs incorporate backfill_id and a sequence number to ensure
    // proper ordering within a test and isolation across tests.
    fn backfill_created_event(backfill_id: &str) -> OrchestrationEvent {
        OrchestrationEvent::new_with_event_id(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::BackfillCreated {
                backfill_id: backfill_id.to_string(),
                client_request_id: "client_req_001".into(),
                asset_selection: vec!["analytics.daily".into()],
                code_version: None,
                partition_selector: PartitionSelector::Range {
                    start: "2025-01-01".into(),
                    end: "2025-01-03".into(),
                },
                total_partitions: 3,
                chunk_size: 2,
                max_concurrent_runs: 2,
                parent_backfill_id: None,
            },
            format!("evt_{backfill_id}_01_created"),
        )
    }

    fn backfill_chunk_planned_event(backfill_id: &str, chunk_index: u32) -> OrchestrationEvent {
        OrchestrationEvent::new_with_event_id(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::BackfillChunkPlanned {
                backfill_id: backfill_id.to_string(),
                chunk_id: format!("{backfill_id}:{chunk_index}"),
                chunk_index,
                partition_keys: vec!["2025-01-01".into(), "2025-01-02".into()],
                run_key: format!("backfill:{backfill_id}:chunk:{chunk_index}"),
                request_fingerprint: "fp_backfill_chunk".into(),
            },
            format!("evt_{backfill_id}_02_chunk_{chunk_index}"),
        )
    }

    fn backfill_state_changed_event(
        backfill_id: &str,
        from_state: BackfillState,
        to_state: BackfillState,
        state_version: u32,
    ) -> OrchestrationEvent {
        OrchestrationEvent::new_with_event_id(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::BackfillStateChanged {
                backfill_id: backfill_id.to_string(),
                from_state,
                to_state,
                state_version,
                changed_by: None,
            },
            // Use state_version to ensure ordering: state changes come after creation
            format!("evt_{backfill_id}_03_state_v{state_version}"),
        )
    }

    #[test]
    fn test_fold_backfill_created_inserts_backfill() {
        let mut state = FoldState::new();

        let event = backfill_created_event("bf_001");
        state.fold_event(&event);

        let backfill = state
            .backfills
            .get("bf_001")
            .expect("backfill should exist");
        assert_eq!(backfill.state, BackfillState::Running);
        assert_eq!(backfill.state_version, 1);
        assert_eq!(backfill.total_partitions, 3);
        assert_eq!(backfill.chunk_size, 2);
        assert_eq!(backfill.max_concurrent_runs, 2);
    }

    #[test]
    fn test_fold_backfill_chunk_planned_updates_chunks_and_backfill() {
        let mut state = FoldState::new();

        state.fold_event(&backfill_created_event("bf_002"));
        state.fold_event(&backfill_chunk_planned_event("bf_002", 0));

        let chunk = state
            .backfill_chunks
            .get("bf_002:0")
            .expect("chunk should exist");
        assert_eq!(chunk.state, ChunkState::Planned);
        assert_eq!(chunk.run_key, "backfill:bf_002:chunk:0");

        let backfill = state
            .backfills
            .get("bf_002")
            .expect("backfill should exist");
        assert_eq!(backfill.planned_chunks, 1);
    }

    #[test]
    fn legacy_backfill_chunk_replay_keeps_single_run_identity() {
        let mut state = FoldState::new();
        state.fold_event(&backfill_created_event("bf_legacy"));
        let planned = backfill_chunk_planned_event("bf_legacy", 0);
        state.fold_event(&planned);
        let request = OrchestrationEvent::new_with_event_id(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::RunRequested {
                run_key: "backfill:bf_legacy:chunk:0".into(),
                request_fingerprint: "fp_backfill_chunk".into(),
                asset_selection: vec!["analytics.daily".into()],
                partition_selection: Some(vec!["2025-01-01".into(), "2025-01-02".into()]),
                trigger_source_ref: SourceRef::Backfill {
                    backfill_id: "bf_legacy".into(),
                    chunk_id: "bf_legacy:0".into(),
                },
                labels: HashMap::new(),
                code_version: None,
            },
            "evt_bf_legacy_03_request",
        );
        state.fold_event(&request);
        let before = state.backfill_chunks["bf_legacy:0"].clone();
        assert_eq!(before.run_keys(), vec!["backfill:bf_legacy:chunk:0"]);
        assert!(before.run_id.is_some());
        let bytes =
            super::super::parquet_util::write_backfill_chunks(std::slice::from_ref(&before))
                .unwrap();
        let restored = super::super::parquet_util::read_backfill_chunks(&bytes).unwrap();
        assert_eq!(restored, vec![before.clone()]);
        state.fold_event(&planned);
        state.fold_event(&request);
        assert_eq!(state.backfill_chunks["bf_legacy:0"], before);
    }

    #[test]
    fn rejected_partition_requests_fail_the_chunk() {
        #[derive(Debug)]
        struct Resolver;
        impl crate::orchestration::controllers::PartitionResolver for Resolver {
            fn count_range(&self, _: &str, _: &str, _: &str) -> u32 {
                2
            }
            fn list_range_chunk(&self, _: &str, _: &str, _: &str, _: u32, _: u32) -> Vec<String> {
                vec![]
            }
        }
        let mut state = FoldState::new();
        state.fold_event(&backfill_created_event("bf_rejected"));
        let mut chunk = backfill_chunk_planned_event("bf_rejected", 0);
        let OrchestrationEventData::BackfillChunkPlanned { run_key, .. } = &mut chunk.data else {
            unreachable!()
        };
        *run_key = "backfill:bf_rejected:chunk:0:v2".into();
        state.fold_event(&chunk);
        let keys = state.backfill_chunks["bf_rejected:0"].run_keys();
        for (i, key) in keys.iter().enumerate() {
            state.fold_event(&OrchestrationEvent::new_with_event_id(
                "tenant-abc",
                "workspace-prod",
                OrchestrationEventData::RunRequestRejected {
                    run_key: key.clone(),
                    reason: "AssetNotInManifest".into(),
                    message: "asset removed".into(),
                    manifest_sha256: None,
                    planner_version: 1,
                },
                format!("evt_rejected_{i}"),
            ));
        }
        assert_eq!(
            state.backfill_chunks["bf_rejected:0"].state,
            ChunkState::Failed
        );
        assert_eq!(state.backfills["bf_rejected"].failed_chunks, 1);
        state
            .backfills
            .get_mut("bf_rejected")
            .unwrap()
            .total_partitions = 2;
        let controller = crate::orchestration::controllers::BackfillController::new(
            std::sync::Arc::new(Resolver),
        );
        let completion = controller.reconcile(
            crate::orchestration::controllers::LedgerFreshness::Current,
            &state.backfills,
            &state.backfill_chunks,
            &state.runs,
        );
        assert_eq!(completion.len(), 1);
        state.fold_event(&completion[0]);
        assert_eq!(state.backfills["bf_rejected"].state, BackfillState::Failed);
        let child = controller
            .retry_failed(
                "retry",
                &state.backfills["bf_rejected"],
                &[state.backfill_chunks["bf_rejected:0"].clone()],
                "request",
                "tenant-abc",
                "workspace-prod",
            )
            .unwrap();
        assert!(
            matches!(child.data, OrchestrationEventData::BackfillCreated { parent_backfill_id: Some(parent), .. } if parent == "bf_rejected")
        );
    }

    #[test]
    fn partitioned_chunk_completes_only_after_every_run_finishes() {
        let mut state = FoldState::new();
        state.fold_event(&backfill_created_event("bf_new"));
        let mut chunk = backfill_chunk_planned_event("bf_new", 0);
        let OrchestrationEventData::BackfillChunkPlanned { run_key, .. } = &mut chunk.data else {
            unreachable!()
        };
        *run_key = "backfill:bf_new:chunk:0:v2".into();
        state.fold_event(&chunk);
        for (index, key) in state.backfill_chunks["bf_new:0"]
            .run_keys()
            .iter()
            .enumerate()
        {
            state.fold_event(&OrchestrationEvent::new_with_event_id(
                "tenant-abc",
                "workspace-prod",
                OrchestrationEventData::RunRequested {
                    run_key: key.clone(),
                    request_fingerprint: format!("fp{index}"),
                    asset_selection: vec!["analytics.daily".into()],
                    partition_selection: Some(vec![format!("part{index}")]),
                    trigger_source_ref: SourceRef::Backfill {
                        backfill_id: "bf_new".into(),
                        chunk_id: "bf_new:0".into(),
                    },
                    labels: HashMap::new(),
                    code_version: None,
                },
                format!("evt_bf_new_03_req_{index}"),
            ));
            let run_id = state.run_key_index[key].run_id.clone();
            state.fold_event(&OrchestrationEvent::new_with_event_id(
                "tenant-abc",
                "workspace-prod",
                OrchestrationEventData::RunTriggered {
                    run_id,
                    plan_id: format!("plan{index}"),
                    trigger: TriggerInfo::Manual {
                        user_id: "backfill".into(),
                    },
                    root_assets: vec!["analytics.daily".into()],
                    run_key: Some(key.clone()),
                    labels: HashMap::new(),
                    code_version: None,
                },
                format!("evt_bf_new_04_run_{index}"),
            ));
        }
        let keys = state.backfill_chunks["bf_new:0"].run_keys();
        let first = state.run_key_index[&keys[0]].run_id.clone();
        let second = state.run_key_index[&keys[1]].run_id.clone();
        let mut out_of_order = state.clone();
        let late_index = out_of_order.run_key_index.remove(&keys[1]).unwrap();
        for run_id in [&first, &second] {
            let run = out_of_order.runs.get_mut(run_id).unwrap();
            run.state = RunState::Succeeded;
            run.row_version = "evt_bf_new_06_all_done".into();
        }
        out_of_order.refresh_partitioned_backfill_chunk("bf_new:0", "evt_bf_new_06_all_done");
        assert_eq!(
            out_of_order.backfill_chunks["bf_new:0"].state,
            ChunkState::Running
        );
        out_of_order
            .run_key_index
            .insert(keys[1].clone(), late_index);
        out_of_order.refresh_partitioned_backfill_chunk("bf_new:0", "evt_bf_new_03_late_request");
        assert_eq!(
            out_of_order.backfill_chunks["bf_new:0"].state,
            ChunkState::Succeeded
        );
        let mut visibility = state.clone();
        visibility.fold_event(&OrchestrationEvent::new_with_event_id(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::PlanCreated {
                run_id: first.clone(),
                plan_id: "plan0".into(),
                tasks: vec![TaskDef {
                    key: "analytics.daily".into(),
                    depends_on: vec![],
                    asset_key: Some("analytics.daily".into()),
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: true,
                }],
            },
            "evt_bf_new_05_plan",
        ));
        for run_id in [&first, &second] {
            visibility.runs.get_mut(run_id).unwrap().state = RunState::Succeeded;
        }
        let task_key = (first.clone(), "analytics.daily".to_string());
        visibility.tasks.get_mut(&task_key).unwrap().state = TaskState::Succeeded;
        visibility.refresh_partitioned_backfill_chunk("bf_new:0", "evt_bf_new_06_computed");
        assert_eq!(
            visibility.backfill_chunks["bf_new:0"].state,
            ChunkState::Running
        );
        let mut failed = visibility.clone();
        let failed_task = failed.tasks.get_mut(&task_key).unwrap();
        failed_task.output_visibility_state = Some(OutputVisibilityState::Failed);
        failed_task.row_version = "evt_bf_new_07_failed".into();
        failed.refresh_partitioned_backfill_chunk("bf_new:0", "evt_bf_new_07_failed");
        assert_eq!(failed.backfill_chunks["bf_new:0"].state, ChunkState::Failed);
        assert_eq!(failed.backfills["bf_new"].failed_chunks, 1);
        let task = visibility.tasks.get_mut(&task_key).unwrap();
        task.output_visibility_state = Some(OutputVisibilityState::Visible);
        task.row_version = "evt_bf_new_07_visible".into();
        visibility.refresh_partitioned_backfill_chunk("bf_new:0", "evt_bf_new_07_visible");
        assert_eq!(
            visibility.backfill_chunks["bf_new:0"].state,
            ChunkState::Succeeded
        );
        state.runs.get_mut(&first).unwrap().state = RunState::Succeeded;
        state.refresh_partitioned_backfill_chunk("bf_new:0", "evt_bf_new_05_first_done");
        assert_eq!(state.backfill_chunks["bf_new:0"].state, ChunkState::Running);
        let mut paused = state.clone();
        paused.fold_event(&backfill_state_changed_event(
            "bf_new",
            BackfillState::Running,
            BackfillState::Paused,
            2,
        ));
        assert_eq!(paused.backfills["bf_new"].state, BackfillState::Paused);
        let reloaded = merge_backfill_rows(vec![
            state.backfills["bf_new"].clone(),
            paused.backfills["bf_new"].clone(),
        ])
        .unwrap();
        assert_eq!(reloaded.state, BackfillState::Paused);
        assert!(reloaded.row_version >= state.backfills["bf_new"].row_version);
        paused.fold_event(&backfill_state_changed_event(
            "bf_new",
            BackfillState::Paused,
            BackfillState::Running,
            3,
        ));
        assert_eq!(paused.backfills["bf_new"].state, BackfillState::Running);
        let mut cancelled = state.clone();
        cancelled.fold_event(&backfill_state_changed_event(
            "bf_new",
            BackfillState::Running,
            BackfillState::Cancelled,
            2,
        ));
        assert_eq!(
            cancelled.backfills["bf_new"].state,
            BackfillState::Cancelled
        );
        assert_eq!(state.backfills["bf_new"].completed_chunks, 0);
        state.runs.get_mut(&second).unwrap().state = RunState::Succeeded;
        state.refresh_partitioned_backfill_chunk("bf_new:0", "evt_bf_new_06_all_done");
        assert_eq!(
            state.backfill_chunks["bf_new:0"].state,
            ChunkState::Succeeded
        );
        assert_eq!(state.backfills["bf_new"].completed_chunks, 1);
        state.refresh_partitioned_backfill_chunk("bf_new:0", "evt_bf_new_07_replay");
        assert_eq!(state.backfills["bf_new"].completed_chunks, 1);
        let created = backfill_created_event("bf_new");
        state.backfills.remove("bf_new");
        state.idempotency_keys.remove(&created.idempotency_key);
        state.fold_event(&created);
        assert_eq!(state.backfills["bf_new"].completed_chunks, 1);
    }

    #[test]
    fn legacy_rejection_fails_running_backfill_once_and_respects_cancel() {
        let mut state = FoldState::new();
        state.fold_event(&backfill_created_event("bf_legacy"));
        let data: OrchestrationEventData = serde_json::from_value(serde_json::json!({
            "type": "backfill_legacy_rejected", "backfill_id": "bf_legacy",
            "reason": "legacy_shape_unsupported/unpinned_range"
        }))
        .unwrap();
        let event = OrchestrationEvent::new("tenant-abc", "workspace-prod", data);
        let mut cancelled = state.clone();
        cancelled.fold_event(&backfill_state_changed_event(
            "bf_legacy",
            BackfillState::Running,
            BackfillState::Cancelled,
            2,
        ));
        cancelled.fold_event(&event);
        assert_eq!(
            cancelled.backfills["bf_legacy"].state,
            BackfillState::Cancelled
        );
        state.fold_event(&event);
        state.fold_event(&event);
        assert_eq!(state.backfills["bf_legacy"].state, BackfillState::Failed);
        assert_eq!(state.backfills["bf_legacy"].state_version, 2);
    }

    #[test]
    fn operator_pause_then_same_version_cancel_is_not_dropped() {
        let mut state = FoldState::new();
        state.fold_event(&backfill_created_event("bf_race"));
        let pause = backfill_state_changed_event(
            "bf_race",
            BackfillState::Running,
            BackfillState::Paused,
            2,
        );
        let mut cancel = backfill_state_changed_event(
            "bf_race",
            BackfillState::Running,
            BackfillState::Cancelled,
            2,
        );
        cancel.event_id = "evt_bf_race_04_cancel".into();
        state.fold_event(&pause);
        state.fold_event(&cancel);
        assert_eq!(state.backfills["bf_race"].state, BackfillState::Cancelled);
        state.fold_event(&cancel);
        assert_eq!(state.backfills["bf_race"].state_version, 3);
    }

    #[test]
    fn terminal_backfill_rejects_later_operator_change() {
        let mut state = FoldState::new();
        state.fold_event(&backfill_created_event("bf_terminal"));
        state.fold_event(&backfill_state_changed_event(
            "bf_terminal",
            BackfillState::Running,
            BackfillState::Succeeded,
            2,
        ));
        let mut cancel = backfill_state_changed_event(
            "bf_terminal",
            BackfillState::Running,
            BackfillState::Cancelled,
            2,
        );
        cancel.event_id = "evt_terminal_cancel".into();
        state.fold_event(&cancel);
        state.fold_event(&cancel);
        assert_eq!(
            state.backfills["bf_terminal"].state,
            BackfillState::Succeeded
        );
        assert!(
            state
                .idempotency_keys
                .contains_key("backfill_state_rejected:evt_terminal_cancel")
        );
    }

    #[test]
    fn test_fold_backfill_state_changed_updates_state() {
        let mut state = FoldState::new();

        state.fold_event(&backfill_created_event("bf_003"));
        let event = backfill_state_changed_event(
            "bf_003",
            BackfillState::Running,
            BackfillState::Paused,
            2,
        );
        state.fold_event(&event);

        let backfill = state
            .backfills
            .get("bf_003")
            .expect("backfill should exist");
        assert_eq!(backfill.state, BackfillState::Paused);
        assert_eq!(backfill.state_version, 2);
    }

    #[test]
    fn test_operator_state_changed_uses_current_version() {
        let mut state = FoldState::new();

        state.fold_event(&backfill_created_event("bf_004"));
        let event = backfill_state_changed_event(
            "bf_004",
            BackfillState::Running,
            BackfillState::Paused,
            4,
        );
        state.fold_event(&event);

        let backfill = state
            .backfills
            .get("bf_004")
            .expect("backfill should exist");
        assert_eq!(backfill.state, BackfillState::Paused);
        assert_eq!(backfill.state_version, 2);
    }

    #[test]
    fn distinct_operator_events_with_same_version_are_not_dropped() {
        let mut state = FoldState::new();
        state.fold_event(&backfill_created_event("bf_same"));
        let mut pause = backfill_state_changed_event(
            "bf_same",
            BackfillState::Running,
            BackfillState::Paused,
            2,
        );
        pause.event_id = "evt_pause_1".into();
        state.fold_event(&pause);
        let mut resume = backfill_state_changed_event(
            "bf_same",
            BackfillState::Paused,
            BackfillState::Running,
            2,
        );
        resume.event_id = "evt_resume".into();
        state.fold_event(&resume);
        let mut second_pause = pause.clone();
        second_pause.event_id = "evt_pause_2".into();
        state.fold_event(&second_pause);
        assert_eq!(state.backfills["bf_same"].state, BackfillState::Paused);
        assert_eq!(state.backfills["bf_same"].state_version, 4);
        state.fold_event(&second_pause);
        assert_eq!(state.backfills["bf_same"].state_version, 4);
        let mut invalid = pause;
        invalid.event_id = "evt_pause_3".into();
        state.fold_event(&invalid);
        assert!(
            state
                .idempotency_keys
                .contains_key("backfill_state_rejected:evt_pause_3")
        );
    }

    #[test]
    fn test_rejected_backfill_state_changed_records_rejection() {
        let mut state = FoldState::new();

        state.fold_event(&backfill_created_event("bf_005"));
        let mut rejected = backfill_state_changed_event(
            "bf_005",
            BackfillState::Paused,
            BackfillState::Succeeded,
            2,
        );
        rejected.event_id = "evt_bf_005_03_rejected".to_string();
        let rejected_key = rejected.idempotency_key.clone();
        state.fold_event(&rejected);

        let backfill = state
            .backfills
            .get("bf_005")
            .expect("backfill should exist");
        assert_eq!(backfill.state, BackfillState::Running);
        assert_eq!(backfill.state_version, 1);
        assert!(
            state
                .idempotency_keys
                .contains_key("backfill_state_rejected:evt_bf_005_03_rejected"),
            "rejected transition must record its outcome without poisoning the shared key"
        );

        let mut accepted = backfill_state_changed_event(
            "bf_005",
            BackfillState::Running,
            BackfillState::Succeeded,
            2,
        );
        accepted.event_id = "evt_bf_005_04_accepted".to_string();
        assert_eq!(accepted.idempotency_key, rejected_key);
        state.fold_event(&accepted);

        let backfill = state
            .backfills
            .get("bf_005")
            .expect("backfill should exist");
        assert_eq!(backfill.state, BackfillState::Succeeded);
        assert_eq!(backfill.state_version, 2);
        assert_eq!(
            state
                .idempotency_keys
                .get(&rejected_key)
                .expect("accepted event should record idempotency")
                .event_id,
            "evt_bf_005_04_accepted"
        );
    }

    // ========================================================================
    // Layer 2: Sensor Fold Tests
    // ========================================================================

    fn sensor_evaluated_event(
        sensor_id: &str,
        cursor_before: Option<&str>,
        cursor_after: Option<&str>,
        expected_state_version: Option<u32>,
        trigger_source: TriggerSource,
    ) -> OrchestrationEvent {
        OrchestrationEvent::new(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::SensorEvaluated {
                sensor_id: sensor_id.to_string(),
                eval_id: format!("eval_{}_{}", sensor_id, Ulid::new()),
                cursor_before: cursor_before.map(ToString::to_string),
                cursor_after: cursor_after.map(ToString::to_string),
                expected_state_version,
                trigger_source,
                run_requests: vec![],
                status: SensorEvalStatus::NoNewData,
            },
        )
    }

    #[test]
    fn test_fold_sensor_evaluated_updates_state() {
        let mut state = FoldState::new();

        let event = sensor_evaluated_event(
            "01HQ123SENSORXYZ",
            None,
            Some("cursor_v1"),
            None, // Push sensor - no CAS
            TriggerSource::Push {
                message_id: "msg_001".into(),
            },
        );

        state.fold_event(&event);

        // Should create sensor state
        let sensor_state = state.sensor_state.get("01HQ123SENSORXYZ").unwrap();
        assert_eq!(sensor_state.cursor, Some("cursor_v1".into()));
        assert!(sensor_state.last_evaluation_at.is_some());
        assert!(sensor_state.last_eval_id.is_some());
        assert_eq!(sensor_state.state_version, 1);
        assert_eq!(sensor_state.status, SensorStatus::Active);

        // Should record evaluation history
        let eval_id = match &event.data {
            OrchestrationEventData::SensorEvaluated { eval_id, .. } => eval_id,
            _ => unreachable!("expected SensorEvaluated"),
        };
        let eval_row = state.sensor_evals.get(eval_id).unwrap();
        assert_eq!(eval_row.cursor_after, Some("cursor_v1".into()));
        assert!(matches!(eval_row.status, SensorEvalStatus::NoNewData));
    }

    /// Per P0-1, fold does NOT emit events. Controllers emit all events atomically.
    /// This test verifies fold only updates projections.
    #[test]
    fn test_fold_sensor_evaluated_is_pure_projection() {
        let mut state = FoldState::new();

        let event = sensor_evaluated_event(
            "01HQ123SENSORXYZ",
            None,
            Some("cursor_v1"),
            None,
            TriggerSource::Push {
                message_id: "msg_001".into(),
            },
        );

        // fold_event returns nothing (pure projection)
        state.fold_event(&event);

        // Verify projections updated
        assert!(state.sensor_state.contains_key("01HQ123SENSORXYZ"));
        // RunRequested should come from controller, not fold
    }

    /// Per P0-2, poll sensors use CAS for cursor serialization.
    /// If expected_state_version doesn't match, the stale eval is dropped.
    #[test]
    fn test_fold_sensor_evaluated_drops_on_version_mismatch() {
        let mut state = FoldState::new();

        // Create initial sensor state with version 2
        state.sensor_state.insert(
            "01HQ456POLLSENSOR".into(),
            SensorStateRow {
                tenant_id: "tenant-abc".into(),
                workspace_id: "workspace-prod".into(),
                sensor_id: "01HQ456POLLSENSOR".into(),
                cursor: Some("cursor_v1".into()),
                last_evaluation_at: None,
                last_eval_id: None,
                status: SensorStatus::Active,
                state_version: 2,
                row_version: "initial".into(),
            },
        );

        // Try to evaluate with stale expected_state_version (1 != 2)
        let event = sensor_evaluated_event(
            "01HQ456POLLSENSOR",
            Some("cursor_v1"),
            Some("cursor_v2"), // Would update cursor if accepted
            Some(1),           // Stale! Current is 2
            TriggerSource::Poll {
                poll_epoch: 1736935200,
            },
        );

        state.fold_event(&event);

        // Stale eval should be dropped - cursor unchanged
        let sensor_state = state.sensor_state.get("01HQ456POLLSENSOR").unwrap();
        assert_eq!(
            sensor_state.cursor,
            Some("cursor_v1".into()),
            "Cursor should NOT be updated for stale eval"
        );
        assert_eq!(
            sensor_state.state_version, 2,
            "state_version should NOT increment for stale eval"
        );

        let eval_id = match &event.data {
            OrchestrationEventData::SensorEvaluated { eval_id, .. } => eval_id,
            _ => unreachable!("expected SensorEvaluated"),
        };
        let eval_row = state.sensor_evals.get(eval_id).unwrap();
        assert!(
            matches!(eval_row.status, SensorEvalStatus::SkippedStaleCursor),
            "stale eval should be recorded as SkippedStaleCursor"
        );
    }

    #[test]
    fn test_run_requested_is_dropped_for_stale_sensor_eval() {
        let mut state = FoldState::new();

        state.sensor_state.insert(
            "01HQ456POLLSENSOR".into(),
            SensorStateRow {
                tenant_id: "tenant-abc".into(),
                workspace_id: "workspace-prod".into(),
                sensor_id: "01HQ456POLLSENSOR".into(),
                cursor: Some("cursor_v1".into()),
                last_evaluation_at: None,
                last_eval_id: None,
                status: SensorStatus::Active,
                state_version: 2,
                row_version: "initial".into(),
            },
        );

        let event = sensor_evaluated_event(
            "01HQ456POLLSENSOR",
            Some("cursor_v1"),
            Some("cursor_v2"),
            Some(1),
            TriggerSource::Poll {
                poll_epoch: 1736935200,
            },
        );
        state.fold_event(&event);

        let eval_id = match &event.data {
            OrchestrationEventData::SensorEvaluated { eval_id, .. } => eval_id,
            _ => unreachable!("expected SensorEvaluated"),
        };

        let source_ref = SourceRef::Sensor {
            sensor_id: "01HQ456POLLSENSOR".into(),
            eval_id: eval_id.clone(),
        };

        assert!(
            state.should_drop_run_requested_for_stale_sensor_eval(&source_ref),
            "RunRequested should be dropped when eval is stale"
        );
    }

    /// CAS should accept eval when expected_state_version matches.
    #[test]
    fn test_fold_sensor_evaluated_accepts_on_version_match() {
        let mut state = FoldState::new();

        // Create initial sensor state with version 2
        state.sensor_state.insert(
            "01HQ456POLLSENSOR".into(),
            SensorStateRow {
                tenant_id: "tenant-abc".into(),
                workspace_id: "workspace-prod".into(),
                sensor_id: "01HQ456POLLSENSOR".into(),
                cursor: Some("cursor_v1".into()),
                last_evaluation_at: None,
                last_eval_id: None,
                status: SensorStatus::Active,
                state_version: 2,
                row_version: String::new(),
            },
        );

        // Evaluate with matching expected_state_version
        let event = sensor_evaluated_event(
            "01HQ456POLLSENSOR",
            Some("cursor_v1"),
            Some("cursor_v2"),
            Some(2), // Matches current state_version
            TriggerSource::Poll {
                poll_epoch: 1736935200,
            },
        );

        state.fold_event(&event);

        // Eval should be accepted - cursor updated
        let sensor_state = state.sensor_state.get("01HQ456POLLSENSOR").unwrap();
        assert_eq!(
            sensor_state.cursor,
            Some("cursor_v2".into()),
            "Cursor should be updated for valid eval"
        );
        assert_eq!(
            sensor_state.state_version, 3,
            "state_version should increment after valid eval"
        );
    }

    /// Push sensors (no expected_state_version) should always be accepted.
    #[test]
    fn test_fold_sensor_evaluated_push_bypasses_cas() {
        let mut state = FoldState::new();

        // Create initial sensor state with version 5
        state.sensor_state.insert(
            "01HQ789PUSHSENSOR".into(),
            SensorStateRow {
                tenant_id: "tenant-abc".into(),
                workspace_id: "workspace-prod".into(),
                sensor_id: "01HQ789PUSHSENSOR".into(),
                cursor: None,
                last_evaluation_at: None,
                last_eval_id: None,
                status: SensorStatus::Active,
                state_version: 5,
                row_version: String::new(),
            },
        );

        // Push sensor eval (no expected_state_version)
        let event = sensor_evaluated_event(
            "01HQ789PUSHSENSOR",
            None,
            Some("msg_001"),
            None, // No CAS for push sensors
            TriggerSource::Push {
                message_id: "msg_001".into(),
            },
        );

        state.fold_event(&event);

        // Push eval should be accepted regardless of state_version
        let sensor_state = state.sensor_state.get("01HQ789PUSHSENSOR").unwrap();
        assert_eq!(sensor_state.cursor, Some("msg_001".into()));
        assert_eq!(
            sensor_state.state_version, 6,
            "state_version should increment after push eval"
        );
    }

    #[test]
    fn test_fold_sensor_evaluated_error_does_not_update_status() {
        let mut state = FoldState::new();

        let event = OrchestrationEvent::new(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::SensorEvaluated {
                sensor_id: "01HQ123ERRORSENSOR".to_string(),
                eval_id: format!("eval_error_{}", Ulid::new()),
                cursor_before: None,
                cursor_after: None,
                expected_state_version: None,
                trigger_source: TriggerSource::Push {
                    message_id: "msg_error".into(),
                },
                run_requests: vec![],
                status: SensorEvalStatus::Error {
                    message: "Connection failed".into(),
                },
            },
        );

        state.fold_event(&event);

        let sensor_state = state.sensor_state.get("01HQ123ERRORSENSOR").unwrap();
        assert_eq!(sensor_state.status, SensorStatus::Active);

        let eval_id = match &event.data {
            OrchestrationEventData::SensorEvaluated { eval_id, .. } => eval_id,
            _ => unreachable!("expected SensorEvaluated"),
        };
        let eval_row = state.sensor_evals.get(eval_id).unwrap();
        assert!(matches!(eval_row.status, SensorEvalStatus::Error { .. }));
    }

    /// State version should increment on each evaluation.
    #[test]
    fn test_fold_sensor_evaluated_increments_state_version() {
        let mut state = FoldState::new();

        // First evaluation
        let event1 = sensor_evaluated_event(
            "01HQ123SENSORXYZ",
            None,
            Some("cursor_v1"),
            None,
            TriggerSource::Push {
                message_id: "msg_001".into(),
            },
        );
        state.fold_event(&event1);

        assert_eq!(
            state
                .sensor_state
                .get("01HQ123SENSORXYZ")
                .unwrap()
                .state_version,
            1
        );

        // Ensure second event has a larger ULID (wait for next millisecond)
        std::thread::sleep(std::time::Duration::from_millis(2));

        // Second evaluation
        let event2 = sensor_evaluated_event(
            "01HQ123SENSORXYZ",
            None,
            Some("cursor_v2"),
            None,
            TriggerSource::Push {
                message_id: "msg_002".into(),
            },
        );
        state.fold_event(&event2);

        assert_eq!(
            state
                .sensor_state
                .get("01HQ123SENSORXYZ")
                .unwrap()
                .state_version,
            2
        );
    }

    // ========================================================================
    // Partition Status Tracking Tests (Epic 5)
    // ========================================================================

    #[test]
    fn test_partition_status_updated_on_task_success() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2025-01-15".into()),
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));

        state.fold_event(&task_started_event("run1", "extract", 1, &attempt_id));
        state.fold_event(&task_finished_event_with_asset(
            "run1",
            "extract",
            1,
            &attempt_id,
            TaskOutcome::Succeeded,
            Some("analytics.daily"),
            Some("2025-01-15"),
        ));

        // Verify partition status updated
        let key = ("analytics.daily".to_string(), "2025-01-15".to_string());
        let status = state
            .partition_status
            .get(&key)
            .expect("partition status should exist");

        assert_eq!(status.asset_key, "analytics.daily");
        assert_eq!(status.partition_key, "2025-01-15");
        assert!(status.last_materialization_run_id.is_some());
        assert!(status.last_materialization_at.is_some());
        assert!(status.last_attempt_run_id.is_some());
        assert_eq!(status.last_attempt_outcome, Some(TaskOutcome::Succeeded));
    }

    #[test]
    fn test_catalog_run_index_tracks_asset_task_lifecycle() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();
        let heartbeat_at = Utc::now();
        let published_at = heartbeat_at + chrono::Duration::seconds(5);

        let mut triggered = run_triggered_event("run1");
        if let OrchestrationEventData::RunTriggered {
            labels,
            run_key,
            code_version,
            ..
        } = &mut triggered.data
        {
            *run_key = Some("manual:analytics.daily:2026-05-26".to_string());
            *code_version = Some("sha-123".to_string());
            labels.insert("kind".to_string(), "materialization".to_string());
            labels.insert("reference_id".to_string(), "catalog-refresh-01".to_string());
            labels.insert("source_type".to_string(), "delta".to_string());
        }

        state.fold_event(&triggered);
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2026-05-26".into()),
                max_attempts: 2,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));
        state.fold_event(&dispatch_requested_event("run1", "extract", 1, &attempt_id));
        let dispatched_row = state
            .catalog_run_index
            .get(&(
                "tenant-test".to_string(),
                "workspace-test".to_string(),
                "run1".to_string(),
                "extract".to_string(),
            ))
            .expect("catalog run index row should update on dispatch");
        assert_eq!(dispatched_row.task_status, TaskState::Dispatched);
        assert_eq!(dispatched_row.attempt, 1);
        assert_eq!(
            dispatched_row.attempt_id.as_deref(),
            Some(attempt_id.as_str())
        );

        state.fold_event(&task_started_event("run1", "extract", 1, &attempt_id));
        state.fold_event(&task_heartbeat_event(
            "run1",
            "extract",
            1,
            &attempt_id,
            heartbeat_at,
        ));
        state.fold_event(&make_event(OrchestrationEventData::TaskFinished {
            run_id: "run1".to_string(),
            task_key: "extract".to_string(),
            attempt: 1,
            attempt_id: attempt_id.clone(),
            worker_id: "worker-01".to_string(),
            outcome: TaskOutcome::Succeeded,
            materialization_id: Some("mat_01".to_string()),
            error_message: None,
            output: Some(CallbackTaskOutput {
                materialization_id: Some("mat_01".to_string()),
                row_count: Some(10),
                byte_size: Some(1024),
                output_path: Some("s3://bucket/analytics/daily".to_string()),
                delta_table: Some("analytics.daily".to_string()),
                delta_version: Some(42),
                delta_partition: Some("date=2026-05-26".to_string()),
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                publication: None,
            }),
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: Some("analytics.daily".to_string()),
            partition_key: Some("2026-05-26".to_string()),
            code_version: Some("sha-123".to_string()),
        }));
        state.fold_event(&task_output_visibility_changed_event(
            "run1",
            "extract",
            1,
            &attempt_id,
            OutputVisibilityState::Visible,
            Some(published_at),
            None,
        ));

        let row = state
            .catalog_run_index
            .get(&(
                "tenant-test".to_string(),
                "workspace-test".to_string(),
                "run1".to_string(),
                "extract".to_string(),
            ))
            .expect("catalog run index row should be derived for asset task");

        assert_eq!(row.schema_version, 1);
        assert_eq!(row.org_id, "tenant-test");
        assert_eq!(row.workspace_id, "workspace-test");
        assert_eq!(row.run_id, "run1");
        assert_eq!(row.task_key, "extract");
        assert_eq!(row.plan_id, "plan-01");
        assert_eq!(row.run_status, RunState::Succeeded);
        assert!(!row.cancel_requested);
        assert_eq!(row.task_status, TaskState::Succeeded);
        assert_eq!(
            row.run_key.as_deref(),
            Some("manual:analytics.daily:2026-05-26")
        );
        assert_eq!(row.kind.as_deref(), Some("materialization"));
        assert_eq!(row.reference_id.as_deref(), Some("catalog-refresh-01"));
        assert_eq!(row.source_type.as_deref(), Some("delta"));
        assert_eq!(row.asset_key.as_deref(), Some("analytics.daily"));
        assert_eq!(row.target_namespace.as_deref(), Some("analytics"));
        assert_eq!(row.target_table.as_deref(), Some("daily"));
        assert_eq!(row.partition_key.as_deref(), Some("2026-05-26"));
        assert_eq!(row.attempt, 1);
        assert_eq!(row.attempt_id.as_deref(), Some(attempt_id.as_str()));
        assert_eq!(row.last_heartbeat_at, Some(heartbeat_at));
        assert_eq!(row.materialization_id.as_deref(), Some("mat_01"));
        assert_eq!(
            row.output_visibility_state,
            Some(OutputVisibilityState::Visible)
        );
        assert_eq!(row.published_at, Some(published_at));
        assert_eq!(row.delta_table.as_deref(), Some("analytics.daily"));
        assert_eq!(row.delta_version, Some(42));
        assert_eq!(row.delta_partition.as_deref(), Some("date=2026-05-26"));
        assert!(row.execution_lineage_ref.is_some());
        assert_eq!(row.code_version.as_deref(), Some("sha-123"));
        assert!(row.completed_at.is_some());
    }

    #[test]
    fn test_catalog_run_index_rejects_stale_attempt_regression() {
        let mut state = FoldState::new();
        let attempt_1_id = Ulid::new().to_string();
        let attempt_2_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2026-05-26".into()),
                max_attempts: 2,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));
        state.fold_event(&task_started_event("run1", "extract", 1, &attempt_1_id));
        state.fold_event(&task_started_event("run1", "extract", 2, &attempt_2_id));
        state.fold_event(&task_finished_event_with_asset(
            "run1",
            "extract",
            1,
            &attempt_1_id,
            TaskOutcome::Succeeded,
            Some("analytics.daily"),
            Some("2026-05-26"),
        ));
        state.fold_event(&run_cancel_requested_event("run1", "user_requested"));

        let row = state
            .catalog_run_index
            .get(&(
                "tenant-test".to_string(),
                "workspace-test".to_string(),
                "run1".to_string(),
                "extract".to_string(),
            ))
            .expect("catalog run index row should exist");

        assert_eq!(row.attempt, 2);
        assert_eq!(row.attempt_id.as_deref(), Some(attempt_2_id.as_str()));
        assert_eq!(row.run_status, RunState::Running);
        assert!(row.cancel_requested);
        assert_eq!(row.task_status, TaskState::Running);
        assert!(row.materialization_id.is_none());
        assert!(row.completed_at.is_none());
    }

    #[test]
    fn test_retry_backoff_doubles_and_caps() {
        assert_eq!(FoldState::retry_backoff(1), chrono::Duration::seconds(30));
        assert_eq!(FoldState::retry_backoff(2), chrono::Duration::seconds(60));
        assert_eq!(FoldState::retry_backoff(3), chrono::Duration::seconds(120));
        assert_eq!(
            FoldState::retry_backoff(100),
            chrono::Duration::seconds(900)
        );
    }

    /// Issue #337: entering `RetryWait` must durably schedule the retry
    /// deadline at fold time — this is what makes the anti-entropy
    /// `retry_wait_bootstrap` repair reachable for a first failure.
    #[test]
    fn test_failed_attempt_enters_retry_wait_with_scheduled_deadline() {
        let mut state = FoldState::new();
        let attempt_1_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));
        state.fold_event(&dispatch_requested_event(
            "run1",
            "extract",
            1,
            &attempt_1_id,
        ));
        state.fold_event(&task_started_event("run1", "extract", 1, &attempt_1_id));

        let failure = task_finished_event_with_asset(
            "run1",
            "extract",
            1,
            &attempt_1_id,
            TaskOutcome::Failed,
            None,
            None,
        );
        let server_anchor = FoldState::server_reference_time(&failure.event_id)
            .expect("a runtime event id is a server-minted ULID");
        state.fold_event(&failure);

        let task = state
            .tasks
            .get(&("run1".to_string(), "extract".to_string()))
            .expect("task row should exist");
        assert_eq!(task.state, TaskState::RetryWait);
        assert_eq!(
            task.retry_not_before,
            Some(server_anchor + FoldState::retry_backoff(1)),
            "fold must schedule the first retry deadline deterministically \
             from server-minted event-id time"
        );
    }

    /// H3: `retry_not_before` must be anchored on server-minted event-id time,
    /// never on the worker-reported completion clock. A worker reporting a
    /// completion decades away in either direction must still have its attempt
    /// retried inside the configured backoff.
    #[test]
    fn retry_deadline_ignores_extreme_worker_reported_completion_times() {
        for skew_days in [-3650_i64, 3650_i64] {
            let mut state = FoldState::new();
            let attempt_1_id = Ulid::new().to_string();

            state.fold_event(&run_triggered_event("run1"));
            state.fold_event(&plan_created_event(
                "run1",
                vec![TaskDef {
                    key: "extract".into(),
                    depends_on: vec![],
                    asset_key: Some("analytics.daily".into()),
                    partition_key: None,
                    max_attempts: 3,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                }],
            ));
            state.fold_event(&dispatch_requested_event(
                "run1",
                "extract",
                1,
                &attempt_1_id,
            ));
            state.fold_event(&task_started_event("run1", "extract", 1, &attempt_1_id));

            let mut failure = task_finished_event_with_asset(
                "run1",
                "extract",
                1,
                &attempt_1_id,
                TaskOutcome::Failed,
                None,
                None,
            );
            failure.timestamp = Utc::now() + chrono::Duration::days(skew_days);
            let server_anchor = FoldState::server_reference_time(&failure.event_id)
                .expect("a runtime event id is a server-minted ULID");
            state.fold_event(&failure);

            let task = state
                .tasks
                .get(&("run1".to_string(), "extract".to_string()))
                .expect("task row should exist");
            assert_eq!(task.state, TaskState::RetryWait);
            let deadline = task
                .retry_not_before
                .expect("a retry deadline must be scheduled");
            assert_eq!(
                deadline,
                server_anchor + FoldState::retry_backoff(1),
                "a worker clock {skew_days} days off must not move the retry deadline"
            );
            assert!(
                deadline <= Utc::now() + FoldState::retry_backoff(1),
                "the retry must fall inside the configured backoff, not decades away"
            );
        }
    }

    /// H3: extreme event-id timestamps must not panic or wrap the deadline.
    /// An unrepresentable deadline is recorded as `None`, which the sweeper
    /// bootstraps immediately rather than deferring the retry forever.
    #[test]
    fn retry_deadline_uses_checked_arithmetic_at_the_representable_maximum() {
        // The largest millisecond a ULID can encode (48 bits).
        let max_ulid = Ulid::from_parts((1_u64 << 48) - 1, u128::MAX).to_string();
        let reference = FoldState::server_reference_time(&max_ulid)
            .expect("the maximum ULID millisecond is representable");
        assert!(
            reference > Utc::now(),
            "the maximum ULID time is far future"
        );
        assert!(
            FoldState::retry_deadline(&max_ulid, Utc::now(), 1).is_some(),
            "adding the backoff to the maximum ULID time must not panic"
        );

        // A non-ULID id falls back to the event timestamp; at the maximum
        // representable instant the addition overflows and must yield `None`
        // rather than wrapping into the past or panicking.
        let deadline = FoldState::retry_deadline("evt_not_a_ulid", DateTime::<Utc>::MAX_UTC, 1);
        assert!(
            deadline.is_none(),
            "an overflowing retry deadline must be recorded as absent, not wrapped"
        );
    }

    #[test]
    fn test_catalog_run_index_refreshes_retry_dispatch() {
        let mut state = FoldState::new();
        let attempt_1_id = Ulid::new().to_string();
        let attempt_2_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2026-05-26".into()),
                max_attempts: 2,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        ));
        state.fold_event(&dispatch_requested_event(
            "run1",
            "extract",
            1,
            &attempt_1_id,
        ));
        state.fold_event(&task_started_event("run1", "extract", 1, &attempt_1_id));
        let failed = task_finished_event_with_asset(
            "run1",
            "extract",
            1,
            &attempt_1_id,
            TaskOutcome::Failed,
            Some("analytics.daily"),
            Some("2026-05-26"),
        );
        let failed_at = failed.timestamp;
        state.fold_event(&failed);

        let retry_wait_row = state
            .catalog_run_index
            .get(&(
                "tenant-test".to_string(),
                "workspace-test".to_string(),
                "run1".to_string(),
                "extract".to_string(),
            ))
            .expect("catalog run index row should exist after failed retryable attempt");
        assert_eq!(retry_wait_row.task_status, TaskState::RetryWait);
        assert_eq!(retry_wait_row.attempt, 1);

        let retry_task = state
            .tasks
            .get(&("run1".to_string(), "extract".to_string()))
            .expect("retry task row")
            .clone();
        let retry_at = FoldState::retry_deadline(&failed.event_id, failed_at, 1)
            .expect("retry deadline should be representable");
        assert_eq!(retry_task.retry_not_before, Some(retry_at));

        let watermarks = Watermarks {
            last_committed_event_id: Some(failed.event_id.clone()),
            last_visible_event_id: Some(failed.event_id.clone()),
            events_processed_through: Some(failed.event_id.clone()),
            last_processed_file: None,
            last_processed_at: failed_at,
        };
        let repairs = AntiEntropySweeper::with_defaults().scan(
            &watermarks,
            std::slice::from_ref(&retry_task),
            &[],
            retry_at,
        );
        let [
            Repair::CreateDispatchOutbox {
                run_id,
                task_key,
                attempt,
                reason,
            },
        ] = repairs.as_slice()
        else {
            panic!("expected retry dispatch repair, got {repairs:?}");
        };
        assert_eq!(*attempt, 2);
        assert_eq!(reason, "retry_wait_bootstrap");

        state.fold_event(&dispatch_requested_event(
            run_id,
            task_key,
            *attempt,
            &attempt_2_id,
        ));

        let dispatched_retry_row = state
            .catalog_run_index
            .get(&(
                "tenant-test".to_string(),
                "workspace-test".to_string(),
                "run1".to_string(),
                "extract".to_string(),
            ))
            .expect("catalog run index row should refresh on retry dispatch");
        assert_eq!(dispatched_retry_row.task_status, TaskState::Dispatched);
        assert_eq!(dispatched_retry_row.attempt, 2);
        assert_eq!(
            dispatched_retry_row.attempt_id.as_deref(),
            Some(attempt_2_id.as_str())
        );
    }

    #[test]
    fn test_partition_status_attempt_only_on_failure() {
        let mut state = FoldState::new();
        let attempt_id = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2025-01-15".into()),
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));

        state.fold_event(&task_started_event("run1", "extract", 1, &attempt_id));
        state.fold_event(&task_finished_event_with_asset(
            "run1",
            "extract",
            1,
            &attempt_id,
            TaskOutcome::Failed,
            Some("analytics.daily"),
            Some("2025-01-15"),
        ));

        // Verify partition status
        let key = ("analytics.daily".to_string(), "2025-01-15".to_string());
        let status = state
            .partition_status
            .get(&key)
            .expect("partition status should exist");

        // Per P0-5: last_materialization_* should NOT be set on failure
        assert!(
            status.last_materialization_run_id.is_none(),
            "last_materialization_run_id should be None on failure"
        );
        assert!(
            status.last_materialization_at.is_none(),
            "last_materialization_at should be None on failure"
        );

        // But last_attempt_* should always be set
        assert!(status.last_attempt_run_id.is_some());
        assert!(status.last_attempt_at.is_some());
        assert_eq!(status.last_attempt_outcome, Some(TaskOutcome::Failed));
    }

    #[test]
    fn test_partition_status_materialization_only_updates_on_success() {
        let mut state = FoldState::new();
        let attempt_id_1 = Ulid::new().to_string();

        state.fold_event(&run_triggered_event("run1"));
        state.fold_event(&plan_created_event(
            "run1",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2025-01-15".into()),
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));

        // First attempt: SUCCESS
        state.fold_event(&task_started_event("run1", "extract", 1, &attempt_id_1));
        state.fold_event(&task_finished_event_with_asset(
            "run1",
            "extract",
            1,
            &attempt_id_1,
            TaskOutcome::Succeeded,
            Some("analytics.daily"),
            Some("2025-01-15"),
        ));

        let key = ("analytics.daily".to_string(), "2025-01-15".to_string());
        let status_after_success = state.partition_status.get(&key).unwrap().clone();
        let materialization_time = status_after_success.last_materialization_at;

        // Ensure next event has larger ULID
        std::thread::sleep(std::time::Duration::from_millis(2));

        // Now simulate a run2 that fails
        let attempt_id_2 = Ulid::new().to_string();
        state.fold_event(&run_triggered_event("run2"));
        state.fold_event(&plan_created_event(
            "run2",
            vec![TaskDef {
                key: "extract".into(),
                depends_on: vec![],
                asset_key: Some("analytics.daily".into()),
                partition_key: Some("2025-01-15".into()),
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        ));
        state.fold_event(&task_started_event("run2", "extract", 1, &attempt_id_2));
        state.fold_event(&task_finished_event_with_asset(
            "run2",
            "extract",
            1,
            &attempt_id_2,
            TaskOutcome::Failed,
            Some("analytics.daily"),
            Some("2025-01-15"),
        ));

        // Verify: last_materialization_* still points to successful run1
        let status = state.partition_status.get(&key).unwrap();
        assert_eq!(
            status.last_materialization_at, materialization_time,
            "Failure should not overwrite last_materialization_at"
        );

        // But last_attempt_* should point to run2
        assert_eq!(
            status.last_attempt_run_id,
            Some("run2".into()),
            "last_attempt_run_id should be from the latest attempt"
        );
        assert_eq!(status.last_attempt_outcome, Some(TaskOutcome::Failed));
    }

    #[test]
    fn event_id_from_ledger_path_extracts_suffix_without_extension() {
        let path = "ledger/orchestration/2026-02-21/01J1DRREBUILD00000000000013.json";
        assert_eq!(
            event_id_from_ledger_path(path),
            Some("01J1DRREBUILD00000000000013")
        );
    }

    #[test]
    fn event_id_from_ledger_path_rejects_invalid_paths() {
        assert_eq!(
            event_id_from_ledger_path("ledger/orchestration/2026-02-21/"),
            None
        );
        assert_eq!(
            event_id_from_ledger_path("ledger/orchestration/2026-02-21/event.txt"),
            None
        );
        assert_eq!(
            event_id_from_ledger_path("state/orchestration/rebuilds/event.json"),
            None
        );
        assert_eq!(
            event_id_from_ledger_path("ledger/orchestration/not-a-date/event.json"),
            None
        );
        assert_eq!(
            event_id_from_ledger_path("ledger/orchestration/2026-02-21/subdir/event.json"),
            None
        );
    }
}
