//! Anti-entropy sweeper for detecting and repairing stuck work.
//!
//! The anti-entropy sweeper scans for work that may have been lost due to:
//!
//! - Pub/Sub message loss (dispatch never created)
//! - Cloud Tasks failures (dispatch created but never started)
//! - Worker crashes (task started but never finished)
//!
//! ## Repair Actions
//!
//! The sweeper emits repair actions that are then executed by the dispatcher:
//!
//! - **`CreateDispatchOutbox`**: Task is READY but has no outbox entry
//! - **`CreateDispatchOutbox`**: Task is in `RETRY_WAIT` past its retry deadline
//! - **`RedispatchStuckTask`**: Task is DISPATCHED but hasn't started for too long
//! - **`FailStaleRunningTask`**: Task is RUNNING past heartbeat timeout plus grace
//!
//! The scan does not see runs, so it cannot tell that a run was cancelled. The
//! sweeper service settles those tasks itself and leaves them out of the scan.
//!
//! ## Watermark Freshness Guard
//!
//! The legacy failure event is guarded by watermark and ledger freshness.
//! When the selected manifest declares lease-expiry fold support, a reaper
//! proposes the observed row version instead. The fold checks that version at
//! acceptance, so the proposal can be made even after a long idle period.
//! Other repairs retain their existing freshness rules.

use chrono::{DateTime, Duration, Utc};
use metrics::{counter, histogram};
use std::collections::HashSet;

use crate::metrics::{TimingGuard, labels as metrics_labels, names as metrics_names};
use crate::orchestration::compactor::fold::{
    DispatchOutboxRow, DispatchStatus, TaskRow, TaskState,
};
use crate::orchestration::compactor::manifest::Watermarks;

/// Repair action emitted by the anti-entropy sweeper.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Repair {
    /// Create a dispatch outbox entry for a stuck READY task.
    CreateDispatchOutbox {
        /// Run ID.
        run_id: String,
        /// Task key.
        task_key: String,
        /// Attempt number.
        attempt: u32,
        /// Reason the repair was triggered.
        reason: String,
    },
    /// Redispatch a stuck DISPATCHED task.
    RedispatchStuckTask {
        /// Run ID.
        run_id: String,
        /// Task key.
        task_key: String,
        /// Current attempt number.
        attempt: u32,
        /// Original dispatch ID.
        original_dispatch_id: String,
        /// Reason the repair was triggered.
        reason: String,
    },
    /// Fail a stale RUNNING task so the fold can retry or terminally fail it.
    FailStaleRunningTask {
        /// Run ID.
        run_id: String,
        /// Task key.
        task_key: String,
        /// Current attempt number.
        attempt: u32,
        /// Current attempt ID.
        attempt_id: String,
        /// Version observed when deciding to expire the attempt.
        observed_row_version: String,
        /// Last heartbeat observed by the scanner.
        observed_last_heartbeat_at: Option<DateTime<Utc>>,
        /// Heartbeat timeout observed by the scanner.
        heartbeat_timeout_sec: u32,
        /// Reason the repair was triggered.
        reason: String,
    },
    /// Skip repair due to compaction lag.
    SkippedDueToLag {
        /// Run ID.
        run_id: String,
        /// Task key.
        task_key: String,
        /// Current lag.
        compaction_lag_secs: i64,
    },
}

impl Repair {
    /// Whether executing this repair destroys evidence that cannot be recovered.
    ///
    /// The legacy form of [`Repair::FailStaleRunningTask`] writes an
    /// unconditional failure. The conditional form carries a row version and
    /// is checked by the fold.
    ///
    /// The dispatch repairs are re-drives: they route work through
    /// deterministic dispatch ids that the control plane and the worker both
    /// deduplicate, so a repair issued on incomplete evidence costs at most a
    /// redundant delivery.
    #[must_use]
    pub const fn is_destructive(&self) -> bool {
        matches!(self, Self::FailStaleRunningTask { .. })
    }
}

/// What a caller has established about unfolded orchestration ledger events.
///
/// The states are deliberately distinct: "checked and looks current", "current as far
/// as this workspace's own entry shows", "checked and found behind", and "not
/// checked". Collapsing the last two lets an unchecked caller inherit the permissions
/// of a checked one, or the reverse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LedgerFreshness {
    /// No append epoch is open: the orchestration compaction lock is free and
    /// its fencing sequence equals the epoch of the visible manifest, so no
    /// acquisition has started since the last publish (see
    /// [`crate::orchestration::flow_service::orchestration_ledger_freshness`]).
    ///
    /// This is an epoch comparison, **not** a contiguous-frontier proof: an
    /// event that is durable but unfolded because it was appended outside the
    /// lock protocol, or by an earlier acquisition whose compaction failed
    /// before a later one published, is invisible to it. Non-destructive
    /// repairs may run on this evidence; legacy destructive ones may not.
    Current,
    /// The lock record keeps a confirmed publish of this workspace at the epoch of the
    /// visible manifest, but another acquisition, held or not, followed it.
    ///
    /// Nothing says that this workspace is behind, so planning may run, and so may
    /// dispatch recovery and retries while no RUNNING task can expire unconditionally.
    /// It does not allow a repair that fails work without a check at fold time. The entry cannot see an append that landed after its lease
    /// ended, or an earlier lost append that a later publish hid. Before the record kept
    /// entries, the other acquisition alone withheld such repairs, and it still does.
    CurrentForWorkspace,
    /// The check ran and did **not** find the ledger current: an append epoch
    /// is open or never published, or the witness could not be read.
    ///
    /// This is treated as positive evidence that the projection may be behind,
    /// so it blocks legacy destructive repair. A conditional expiry is checked
    /// against the selected state at acceptance instead.
    Stale,
    /// The caller did not check. Only the wall-clock compaction-lag guard
    /// applies, which is the behaviour that predates the freshness check.
    Unchecked,
}

impl LedgerFreshness {
    /// Whether work that is safe to repeat, or is checked again before it takes effect,
    /// may be planned from this projection.
    #[must_use]
    pub const fn allows_planning(self) -> bool {
        matches!(self, Self::Current | Self::CurrentForWorkspace)
    }

    /// Whether the check withholds unconditional repairs. Without a check, only the
    /// wall-clock guard does.
    #[must_use]
    pub const fn withholds_unconditional(self) -> bool {
        matches!(self, Self::Stale | Self::CurrentForWorkspace)
    }
}

/// Anti-entropy sweeper for detecting stuck work.
///
/// The sweeper scans tasks and dispatch outbox to find work that may have
/// been lost. It uses timeouts to determine when work should be repaired.
pub struct AntiEntropySweeper {
    /// How long a READY task can be without dispatch before repair.
    ready_timeout: Duration,
    /// How long a DISPATCHED task can wait before starting.
    dispatch_timeout: Duration,
    /// Maximum compaction lag before skipping repairs.
    max_compaction_lag: Duration,
    max_reaps: usize,
}

const DEFAULT_MAX_COMPACTION_LAG: Duration = Duration::minutes(5);

/// Grace added on top of a task's `heartbeat_timeout_sec` before a RUNNING
/// task is considered stale.
///
/// Constant relationships (issues #338 and #367):
///
/// - The force-fail window for a RUNNING task is
///   `heartbeat_timeout_sec + RUNNING_TASK_STALENESS_GRACE` — 300s + 30s =
///   330s at the planner default
///   (`RunRequestProcessor::default_heartbeat_timeout_sec`).
/// - The Python reference worker heartbeats every
///   `heartbeat_timeout_sec / 5` seconds, clamped to at most 60s
///   (`python/arco/src/arco_flow/worker/server.py`), so several consecutive
///   heartbeats must be lost before the window can expire.
/// - Legacy unconditioned failures retain the compaction-lag guard. Conditional
///   expiry uses the observed row version instead.
pub const RUNNING_TASK_STALENESS_GRACE: Duration = Duration::seconds(30);

impl AntiEntropySweeper {
    /// Creates a new anti-entropy sweeper.
    #[must_use]
    pub fn new(
        ready_timeout: Duration,
        dispatch_timeout: Duration,
        max_compaction_lag: Duration,
    ) -> Self {
        Self {
            ready_timeout,
            dispatch_timeout,
            max_compaction_lag,
            max_reaps: 100,
        }
    }

    /// Creates a sweeper with default settings.
    ///
    /// Default timeouts:
    /// - READY timeout: 5 minutes
    /// - DISPATCHED timeout: 10 minutes
    /// - Max compaction lag: 5 minutes
    #[must_use]
    pub fn with_defaults() -> Self {
        Self::new(
            Duration::minutes(5),
            Duration::minutes(10),
            DEFAULT_MAX_COMPACTION_LAG,
        )
    }

    /// Limits lease expiries emitted by one scan.
    #[must_use]
    pub const fn with_max_reaps(mut self, max_reaps: usize) -> Self {
        self.max_reaps = max_reaps;
        self
    }

    /// Scans for stuck work and returns repair actions.
    ///
    /// Equivalent to [`Self::scan_with_ledger_freshness`] with
    /// [`LedgerFreshness::Unchecked`]: the wall-clock compaction-lag guard
    /// applies unconditionally.
    ///
    /// # Arguments
    ///
    /// * `watermarks` - Current compaction watermarks
    /// * `tasks` - Task rows from Parquet (base + L0 deltas merged)
    /// * `outbox` - Dispatch outbox rows from Parquet
    /// * `now` - Current timestamp
    ///
    /// # Returns
    ///
    /// A list of repair actions to execute.
    #[must_use]
    pub fn scan(
        &self,
        watermarks: &Watermarks,
        tasks: &[TaskRow],
        outbox: &[DispatchOutboxRow],
        now: DateTime<Utc>,
    ) -> Vec<Repair> {
        self.scan_with_ledger_freshness(watermarks, LedgerFreshness::Unchecked, tasks, outbox, now)
    }

    /// Scans for stuck work with explicit knowledge of ledger freshness.
    ///
    /// When `ledger_freshness` is [`LedgerFreshness::Current`], the caller has
    /// shown that no append epoch is open, so the wall-clock compaction-lag
    /// guard is bypassed for **non-destructive** repairs. This keeps the
    /// dispatch re-drive and the retry bootstrap reachable in an idle
    /// workspace (issues #337 and #338): with no event flow the watermark
    /// cannot stay fresh, and a redundant re-dispatch is bounded by
    /// deterministic dispatch ids.
    ///
    /// # Why freshness does not authorize destructive repair
    ///
    /// [`LedgerFreshness::Current`] is an epoch comparison, not a proof that
    /// the ledger prefix is contiguous. A straggler event `E1` that is durable
    /// but unfolded, because it was appended outside the lock protocol or by
    /// an earlier acquisition whose compaction failed before a later writer
    /// published, is invisible to that check. If `E1` carries the terminal
    /// completion or a protective heartbeat for a task the projection still
    /// shows as RUNNING, force-failing that task overwrites durable evidence
    /// with a fabricated failure.
    ///
    /// A re-dispatch made on the same incomplete evidence is recoverable; a
    /// force-fail is not. Destructive repairs therefore still require the
    /// wall-clock guard, and are reported as
    /// [`Repair::SkippedDueToLag`] when only freshness would have allowed
    /// them, so the condition is observable rather than silent.
    #[must_use]
    pub fn scan_with_ledger_freshness(
        &self,
        watermarks: &Watermarks,
        ledger_freshness: LedgerFreshness,
        tasks: &[TaskRow],
        outbox: &[DispatchOutboxRow],
        now: DateTime<Utc>,
    ) -> Vec<Repair> {
        self.scan_with_lease_expiry(watermarks, ledger_freshness, tasks, outbox, now, false)
    }

    /// Scans with conditional lease expiry enabled only after reader rollout.
    #[must_use]
    pub fn scan_with_lease_expiry(
        &self,
        watermarks: &Watermarks,
        ledger_freshness: LedgerFreshness,
        tasks: &[TaskRow],
        outbox: &[DispatchOutboxRow],
        now: DateTime<Utc>,
        lease_expiry_supported: bool,
    ) -> Vec<Repair> {
        let _guard = TimingGuard::new(|duration| {
            histogram!(
                metrics_names::ORCH_CONTROLLER_RECONCILE_SECONDS,
                metrics_labels::CONTROLLER => "anti_entropy".to_string(),
            )
            .record(duration.as_secs_f64());
        });

        // These repairs publish, and that makes the lock sequence exact and the watermark
        // recent. The next scan could then fail a RUNNING task whose completion the
        // workspace entry could not see. The entry counts for nothing beside such a task.
        let ledger_freshness = if ledger_freshness == LedgerFreshness::CurrentForWorkspace
            && !lease_expiry_supported
            && tasks.iter().any(|task| task.state == TaskState::Running)
        {
            LedgerFreshness::Stale
        } else {
            ledger_freshness
        };

        // The lag and witness guards remain in force for legacy failures.
        let compaction_lag = now - watermarks.last_processed_at;
        let lag_exceeded = compaction_lag > self.max_compaction_lag;
        let skip_for_lag = self.withholds_for_lag(watermarks, ledger_freshness, now);
        // Destructive repair needs the wall-clock guard *and* the absence of
        // positive evidence that the ledger is behind. Freshness can only
        // withhold that permission, never grant it.
        let block_destructive = lag_exceeded || ledger_freshness.withholds_unconditional();
        let mut repairs = if skip_for_lag {
            // Conditional expiry remains safe when the watermark is old.
            tasks
                .iter()
                .filter(|t| self.needs_repair(t, now))
                .filter_map(|t| {
                    if lease_expiry_supported && t.state == TaskState::Running {
                        Self::check_running_task(t, now)
                    } else {
                        Some(Repair::SkippedDueToLag {
                            run_id: t.run_id.clone(),
                            task_key: t.task_key.clone(),
                            compaction_lag_secs: compaction_lag.num_seconds(),
                        })
                    }
                })
                .collect()
        } else {
            // Build set of tasks with active dispatches
            let dispatched_tasks: HashSet<(String, String, u32)> = outbox
                .iter()
                .filter(|o| matches!(o.status, DispatchStatus::Pending | DispatchStatus::Created))
                .map(|o| (o.run_id.clone(), o.task_key.clone(), o.attempt))
                .collect();

            let mut repairs = Vec::new();

            for task in tasks {
                if let Some(repair) = self.check_task(task, &dispatched_tasks, outbox, now) {
                    if block_destructive && repair.is_destructive() && !lease_expiry_supported {
                        repairs.push(Repair::SkippedDueToLag {
                            run_id: task.run_id.clone(),
                            task_key: task.task_key.clone(),
                            compaction_lag_secs: compaction_lag.num_seconds(),
                        });
                        continue;
                    }
                    repairs.push(repair);
                }
            }

            repairs
        };

        let mut reaps = 0;
        let mut deferred = 0;
        repairs.retain(|repair| {
            if matches!(repair, Repair::FailStaleRunningTask { .. }) {
                if reaps >= self.max_reaps {
                    deferred += 1;
                    return false;
                }
                reaps += 1;
            }
            true
        });
        if deferred > 0 {
            counter!(metrics_names::LEASE_EXPIRY_LIMIT_TOTAL).increment(deferred);
        }
        let count = u64::try_from(repairs.len()).unwrap_or(0);
        counter!(
            metrics_names::ORCH_CONTROLLER_ACTIONS_TOTAL,
            metrics_labels::CONTROLLER => "anti_entropy".to_string(),
        )
        .increment(count);

        repairs
    }

    /// Whether the projection may be too far behind for a non-destructive
    /// repair: it lags by wall clock and the ledger was not shown current.
    pub(crate) fn withholds_for_lag(
        &self,
        watermarks: &Watermarks,
        ledger_freshness: LedgerFreshness,
        now: DateTime<Utc>,
    ) -> bool {
        !ledger_freshness.allows_planning()
            && now - watermarks.last_processed_at > self.max_compaction_lag
    }

    /// Checks if a task might need repair (before watermark check).
    fn needs_repair(&self, task: &TaskRow, now: DateTime<Utc>) -> bool {
        match task.state {
            TaskState::Ready => task
                .ready_at
                .is_some_and(|ready_at| now - ready_at > self.ready_timeout),
            TaskState::Dispatched => true, // Will check dispatch age
            TaskState::RetryWait => {
                task.attempt < task.max_attempts
                    && task.retry_not_before.is_none_or(|deadline| now >= deadline)
            }
            TaskState::Running => Self::running_task_is_stale(task, now),
            _ => false,
        }
    }

    /// Checks a single task for repair needs.
    fn check_task(
        &self,
        task: &TaskRow,
        dispatched_tasks: &HashSet<(String, String, u32)>,
        outbox: &[DispatchOutboxRow],
        now: DateTime<Utc>,
    ) -> Option<Repair> {
        match task.state {
            TaskState::Ready => self.check_ready_task(task, dispatched_tasks, now),
            TaskState::Dispatched => self.check_dispatched_task(task, outbox, now),
            TaskState::RetryWait => Self::check_retry_wait_task(task, dispatched_tasks, now),
            TaskState::Running => Self::check_running_task(task, now),
            _ => None,
        }
    }

    /// Checks a READY task for missing dispatch.
    fn check_ready_task(
        &self,
        task: &TaskRow,
        dispatched_tasks: &HashSet<(String, String, u32)>,
        now: DateTime<Utc>,
    ) -> Option<Repair> {
        // Check if task has been READY for too long
        let ready_at = task.ready_at?;
        if now - ready_at <= self.ready_timeout {
            return None;
        }

        // Check if there's a pending/created dispatch for this task
        // Note: attempt for READY task is 0, but dispatch uses attempt 1
        let next_attempt = task.attempt.max(1);
        let key = (task.run_id.clone(), task.task_key.clone(), next_attempt);
        if dispatched_tasks.contains(&key) {
            return None;
        }

        // Task is stuck READY with no dispatch - create one
        Some(Repair::CreateDispatchOutbox {
            run_id: task.run_id.clone(),
            task_key: task.task_key.clone(),
            attempt: next_attempt,
            reason: format!("stuck_ready_{}s", (now - ready_at).num_seconds()),
        })
    }

    /// Checks a DISPATCHED task for stuck dispatch.
    fn check_dispatched_task(
        &self,
        task: &TaskRow,
        outbox: &[DispatchOutboxRow],
        now: DateTime<Utc>,
    ) -> Option<Repair> {
        // Find the dispatch for this task
        let dispatch = outbox.iter().find(|o| {
            o.run_id == task.run_id && o.task_key == task.task_key && o.attempt == task.attempt
        });

        let Some(dispatch) = dispatch else {
            return Some(Repair::CreateDispatchOutbox {
                run_id: task.run_id.clone(),
                task_key: task.task_key.clone(),
                attempt: task.attempt,
                reason: "missing_dispatch_outbox".to_string(),
            });
        };

        // Check if dispatch has been pending/created for too long
        if now - dispatch.created_at <= self.dispatch_timeout {
            return None;
        }

        // Dispatch is stuck - worker never picked it up
        Some(Repair::RedispatchStuckTask {
            run_id: task.run_id.clone(),
            task_key: task.task_key.clone(),
            attempt: task.attempt,
            original_dispatch_id: dispatch.dispatch_id.clone(),
            reason: format!(
                "stuck_dispatched_{}s",
                (now - dispatch.created_at).num_seconds()
            ),
        })
    }

    fn check_retry_wait_task(
        task: &TaskRow,
        dispatched_tasks: &HashSet<(String, String, u32)>,
        now: DateTime<Utc>,
    ) -> Option<Repair> {
        let next_attempt = Self::due_retry_attempt(task, now)?;
        let key = (task.run_id.clone(), task.task_key.clone(), next_attempt);
        if dispatched_tasks.contains(&key) {
            return None;
        }
        Some(Repair::CreateDispatchOutbox {
            run_id: task.run_id.clone(),
            task_key: task.task_key.clone(),
            attempt: next_attempt,
            reason: "retry_wait_bootstrap".to_string(),
        })
    }

    pub(crate) fn due_retry_attempt(task: &TaskRow, now: DateTime<Utc>) -> Option<u32> {
        if task.attempt >= task.max_attempts {
            return None;
        }
        // A missing deadline means the task predates the fold-time retry
        // scheduling introduced for issue #337 (nothing else ever set
        // `retry_not_before`). Such a task is already wedged, so bootstrap it
        // immediately; only a deadline still in the future defers the retry.
        if task.retry_not_before.is_some_and(|deadline| now < deadline) {
            return None;
        }
        Some(task.attempt + 1)
    }

    fn check_running_task(task: &TaskRow, now: DateTime<Utc>) -> Option<Repair> {
        if !Self::running_task_is_stale(task, now) {
            return None;
        }
        let attempt_id = task.attempt_id.clone()?;
        Some(Repair::FailStaleRunningTask {
            run_id: task.run_id.clone(),
            task_key: task.task_key.clone(),
            attempt: task.attempt,
            attempt_id,
            observed_row_version: task.row_version.clone(),
            observed_last_heartbeat_at: task.last_heartbeat_at,
            heartbeat_timeout_sec: task.heartbeat_timeout_sec,
            reason: "heartbeat_timeout_anti_entropy".to_string(),
        })
    }

    fn running_task_is_stale(task: &TaskRow, now: DateTime<Utc>) -> bool {
        let Some(reference_time) = task.last_heartbeat_at.max(task.started_at) else {
            return false;
        };
        let timeout = Duration::seconds(i64::from(task.heartbeat_timeout_sec));
        now - reference_time > timeout + RUNNING_TASK_STALENESS_GRACE
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::orchestration_event_path;

    fn make_task_row(task_key: &str, state: TaskState, ready_at: Option<DateTime<Utc>>) -> TaskRow {
        TaskRow {
            fold_capabilities: std::collections::BTreeSet::default(),
            materialization_code_version: None,
            materialization_event_id: None,
            held_output_visibility: Vec::new(),
            run_id: "run1".to_string(),
            task_key: task_key.to_string(),
            state,
            attempt: u32::from(state != TaskState::Ready),
            attempt_id: Some("01HQ123ATT".to_string()),
            started_at: None,
            completed_at: None,
            error_message: None,
            deps_total: 0,
            deps_satisfied_count: 0,
            max_attempts: 3,
            heartbeat_timeout_sec: 60,
            last_heartbeat_at: None,
            ready_at,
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
            row_version: "01HQ123EVT".to_string(),
        }
    }

    fn make_outbox_row(
        task_key: &str,
        attempt: u32,
        status: DispatchStatus,
        created_at: DateTime<Utc>,
    ) -> DispatchOutboxRow {
        DispatchOutboxRow {
            run_id: "run1".to_string(),
            task_key: task_key.to_string(),
            attempt,
            dispatch_id: format!("dispatch:run1:{}:{}", task_key, attempt),
            cloud_task_id: Some(format!("d_abc{}", attempt)),
            status,
            attempt_id: "01HQ123ATT".to_string(),
            worker_queue: "default-queue".to_string(),
            created_at,
            row_version: "01HQ123EVT".to_string(),
        }
    }

    fn fresh_watermarks(now: DateTime<Utc>) -> Watermarks {
        Watermarks {
            last_committed_event_id: Some("01HQ123EVT".to_string()),
            last_visible_event_id: Some("01HQ123EVT".to_string()),
            events_processed_through: Some("01HQ123EVT".to_string()),
            last_processed_file: Some(orchestration_event_path("2025-01-15", "01HQ123")),
            last_processed_at: now - Duration::seconds(5),
        }
    }

    fn stale_watermarks(now: DateTime<Utc>) -> Watermarks {
        Watermarks {
            last_committed_event_id: Some("01HQ123EVT".to_string()),
            last_visible_event_id: Some("01HQ123EVT".to_string()),
            events_processed_through: Some("01HQ123EVT".to_string()),
            last_processed_file: Some(orchestration_event_path("2025-01-15", "01HQ123")),
            last_processed_at: now - Duration::minutes(10),
        }
    }

    fn scheduler_cadence_watermarks(now: DateTime<Utc>) -> Watermarks {
        Watermarks {
            last_committed_event_id: Some("01HQ123EVT".to_string()),
            last_visible_event_id: Some("01HQ123EVT".to_string()),
            events_processed_through: Some("01HQ123EVT".to_string()),
            last_processed_file: Some(orchestration_event_path("2025-01-15", "01HQ123")),
            last_processed_at: now - Duration::seconds(75),
        }
    }

    #[test]
    fn test_anti_entropy_recovers_stuck_ready_tasks() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let tasks = vec![make_task_row(
            "extract",
            TaskState::Ready,
            Some(now - Duration::minutes(10)), // Stuck for 10 min
        )];

        let outbox = vec![]; // No dispatch outbox entry

        let repairs = sweeper.scan(&watermarks, &tasks, &outbox, now);

        assert_eq!(repairs.len(), 1);
        match &repairs[0] {
            Repair::CreateDispatchOutbox {
                task_key,
                attempt,
                reason,
                ..
            } => {
                assert_eq!(task_key, "extract");
                assert_eq!(*attempt, 1);
                assert!(reason.contains("stuck_ready"));
            }
            _ => panic!("Expected CreateDispatchOutbox repair"),
        }
    }

    #[test]
    fn test_anti_entropy_skips_recently_ready_tasks() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let tasks = vec![make_task_row(
            "extract",
            TaskState::Ready,
            Some(now - Duration::minutes(2)), // Only 2 min, not stuck yet
        )];

        let outbox = vec![];

        let repairs = sweeper.scan(&watermarks, &tasks, &outbox, now);

        // Should not create repair - task hasn't been READY long enough
        assert!(repairs.is_empty());
    }

    #[test]
    fn test_anti_entropy_skips_tasks_with_pending_dispatch() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let tasks = vec![make_task_row(
            "extract",
            TaskState::Ready,
            Some(now - Duration::minutes(10)),
        )];

        let outbox = vec![make_outbox_row(
            "extract",
            1,
            DispatchStatus::Pending,
            now - Duration::minutes(5),
        )];

        let repairs = sweeper.scan(&watermarks, &tasks, &outbox, now);

        // Should not create repair - there's already a pending dispatch
        assert!(repairs.is_empty());
    }

    #[test]
    fn test_anti_entropy_recovers_stuck_dispatched_tasks() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let mut task = make_task_row("extract", TaskState::Dispatched, None);
        task.attempt = 1;

        let tasks = vec![task];

        let outbox = vec![make_outbox_row(
            "extract",
            1,
            DispatchStatus::Created,
            now - Duration::minutes(15), // Stuck for 15 min
        )];

        let repairs = sweeper.scan(&watermarks, &tasks, &outbox, now);

        assert_eq!(repairs.len(), 1);
        match &repairs[0] {
            Repair::RedispatchStuckTask {
                task_key,
                attempt,
                reason,
                ..
            } => {
                assert_eq!(task_key, "extract");
                assert_eq!(*attempt, 1);
                assert!(reason.contains("stuck_dispatched"));
            }
            _ => panic!("Expected RedispatchStuckTask repair"),
        }
    }

    #[test]
    fn test_anti_entropy_repairs_dispatched_without_outbox() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let mut task = make_task_row("extract", TaskState::Dispatched, None);
        task.attempt = 1;

        let tasks = vec![task];
        let outbox = vec![];

        let repairs = sweeper.scan(&watermarks, &tasks, &outbox, now);

        assert_eq!(repairs.len(), 1);
        match &repairs[0] {
            Repair::CreateDispatchOutbox {
                task_key,
                attempt,
                reason,
                ..
            } => {
                assert_eq!(task_key, "extract");
                assert_eq!(*attempt, 1);
                assert_eq!(reason, "missing_dispatch_outbox");
            }
            _ => panic!("Expected CreateDispatchOutbox repair"),
        }
    }

    #[test]
    fn test_anti_entropy_bootstraps_retry_wait_tasks() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let mut task = make_task_row("extract", TaskState::RetryWait, None);
        task.attempt = 1;
        task.max_attempts = 3;
        task.retry_not_before = Some(now);

        let repairs = sweeper.scan(&watermarks, &[task], &[], now);

        assert_eq!(repairs.len(), 1);
        match &repairs[0] {
            Repair::CreateDispatchOutbox {
                task_key,
                attempt,
                reason,
                ..
            } => {
                assert_eq!(task_key, "extract");
                assert_eq!(*attempt, 2);
                assert_eq!(reason, "retry_wait_bootstrap");
            }
            _ => panic!("Expected CreateDispatchOutbox repair"),
        }
    }

    #[test]
    fn test_anti_entropy_rescues_legacy_retry_wait_without_deadline() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let mut task = make_task_row("extract", TaskState::RetryWait, None);
        task.attempt = 1;
        task.max_attempts = 3;
        task.retry_not_before = None;

        let repairs = sweeper.scan(&watermarks, &[task], &[], now);

        assert!(matches!(
            repairs.as_slice(),
            [Repair::CreateDispatchOutbox {
                attempt: 2,
                reason,
                ..
            }] if reason == "retry_wait_bootstrap"
        ));
    }

    #[test]
    fn test_anti_entropy_does_not_bootstrap_retry_wait_before_deadline() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let mut task = make_task_row("extract", TaskState::RetryWait, None);
        task.attempt = 1;
        task.max_attempts = 3;
        task.retry_not_before = Some(now + Duration::minutes(5));

        let repairs = sweeper.scan(&watermarks, &[task], &[], now);

        assert!(
            repairs.is_empty(),
            "anti-entropy must preserve retry backoff deadlines"
        );
    }

    #[test]
    fn test_anti_entropy_bootstraps_retry_wait_after_deadline() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let mut task = make_task_row("extract", TaskState::RetryWait, None);
        task.attempt = 1;
        task.max_attempts = 3;
        task.retry_not_before = Some(now - Duration::seconds(1));

        let repairs = sweeper.scan(&watermarks, &[task], &[], now);

        assert_eq!(repairs.len(), 1);
        assert!(matches!(
            repairs[0],
            Repair::CreateDispatchOutbox { attempt: 2, .. }
        ));
    }

    /// The bootstrap PR #303 intended (issue #337): a RetryWait task with no
    /// retry deadline at all — folded before fold-time retry scheduling
    /// existed — must be rescued immediately, not skipped forever.
    #[test]
    fn test_anti_entropy_bootstraps_retry_wait_without_deadline() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let mut task = make_task_row("extract", TaskState::RetryWait, None);
        task.attempt = 1;
        task.max_attempts = 3;
        task.retry_not_before = None;

        let repairs = sweeper.scan(&watermarks, &[task], &[], now);

        assert_eq!(repairs.len(), 1);
        match &repairs[0] {
            Repair::CreateDispatchOutbox {
                task_key,
                attempt,
                reason,
                ..
            } => {
                assert_eq!(task_key, "extract");
                assert_eq!(*attempt, 2);
                assert_eq!(reason, "retry_wait_bootstrap");
            }
            _ => panic!("Expected CreateDispatchOutbox repair"),
        }
    }

    #[test]
    fn test_anti_entropy_fails_stale_running_tasks() {
        // Single coherent clock: the task's last heartbeat was also the last
        // compacted event, so the watermark froze at the same instant the
        // task went silent. The 3-minute silence exceeds the 60s + 30s
        // staleness window while compaction lag (3 minutes) is still inside
        // the 5-minute guard.
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let silence_started = now - Duration::minutes(3);

        let mut watermarks = fresh_watermarks(now);
        watermarks.last_processed_at = silence_started;

        let mut task = make_task_row("extract", TaskState::Running, None);
        task.attempt = 1;
        task.last_heartbeat_at = Some(silence_started);

        let repairs = sweeper.scan(&watermarks, &[task], &[], now);

        assert_eq!(repairs.len(), 1);
        match &repairs[0] {
            Repair::FailStaleRunningTask {
                task_key,
                attempt,
                attempt_id,
                reason,
                ..
            } => {
                assert_eq!(task_key, "extract");
                assert_eq!(*attempt, 1);
                assert_eq!(attempt_id, "01HQ123ATT");
                assert!(reason.contains("heartbeat_timeout"));
            }
            _ => panic!("Expected FailStaleRunningTask repair"),
        }
    }

    #[test]
    fn idle_running_attempt_is_reaped_after_heartbeat_timeout() {
        let now = Utc::now();
        let silence_started = now - Duration::seconds(331);
        let mut watermarks = fresh_watermarks(now);
        watermarks.last_processed_at = silence_started;
        let mut task = make_task_row("extract", TaskState::Running, None);
        task.heartbeat_timeout_sec = 300;
        task.last_heartbeat_at = Some(silence_started);

        let repairs = AntiEntropySweeper::with_defaults().scan_with_lease_expiry(
            &watermarks,
            LedgerFreshness::Current,
            &[task],
            &[],
            now,
            true,
        );
        assert!(matches!(
            repairs.as_slice(),
            [Repair::FailStaleRunningTask { .. }]
        ));
    }

    #[test]
    fn heartbeat_deadline_uses_the_later_of_start_and_heartbeat() {
        let now = Utc::now();
        let mut task = make_task_row("extract", TaskState::Running, None);
        task.started_at = Some(now - Duration::seconds(10));
        task.last_heartbeat_at = Some(now - Duration::seconds(200));
        assert!(!AntiEntropySweeper::running_task_is_stale(&task, now));
        task.started_at = Some(now - Duration::seconds(200));
        task.last_heartbeat_at = None;
        assert!(AntiEntropySweeper::running_task_is_stale(&task, now));
    }

    #[test]
    fn expiry_burst_is_bounded_per_activation() {
        let now = Utc::now();
        let mut watermarks = fresh_watermarks(now);
        watermarks.last_processed_at = now - Duration::hours(1);
        let tasks: Vec<_> = (0..101)
            .map(|index| {
                let mut task = make_task_row(&format!("task{index}"), TaskState::Running, None);
                task.started_at = Some(now - Duration::hours(1));
                task
            })
            .collect();
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let repairs = metrics::with_local_recorder(&recorder, || {
            AntiEntropySweeper::with_defaults().scan_with_lease_expiry(
                &watermarks,
                LedgerFreshness::Stale,
                &tasks,
                &[],
                now,
                true,
            )
        });
        assert_eq!(repairs.len(), 100);
        assert!(
            handle
                .render()
                .contains("arco_flow_lease_expiry_limit_total 1")
        );
        let limited = AntiEntropySweeper::with_defaults()
            .with_max_reaps(2)
            .scan_with_lease_expiry(&watermarks, LedgerFreshness::Stale, &tasks, &[], now, true);
        assert_eq!(limited.len(), 2);
    }

    /// Issue #338 regression: at default configuration
    /// (`heartbeat_timeout_sec` = 300 from the planner default, 30s grace,
    /// 5-minute compaction-lag guard) a zombie task in an idle workspace MUST
    /// be reaped. The task's own last heartbeat is the last workspace event,
    /// so the watermark is exactly as old as the silence — the wall-clock
    /// guard alone would skip forever (330s staleness > 300s guard), which is
    /// why a proven-current ledger bypasses it.
    #[test]
    fn test_anti_entropy_reaps_zombie_task_at_default_configuration() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();

        // Default staleness window: 300s timeout + 30s grace.
        let silence_started = now - Duration::seconds(331);

        // Coherent clock: the dead worker's heartbeat was the last event the
        // compactor processed, so watermark age == task silence.
        let mut watermarks = fresh_watermarks(now);
        watermarks.last_processed_at = silence_started;

        let mut task = make_task_row("extract", TaskState::Running, None);
        task.attempt = 1;
        task.heartbeat_timeout_sec = 300;
        task.last_heartbeat_at = Some(silence_started);

        // Without any freshness signal the wall-clock guard skips.
        let unproven = sweeper.scan(&watermarks, std::slice::from_ref(&task), &[], now);
        assert_eq!(unproven.len(), 1);
        assert!(matches!(unproven[0], Repair::SkippedDueToLag { .. }));

        // Current freshness is an epoch comparison, not a proof that the
        // folded prefix is contiguous, so it must NOT authorise the
        // destructive reap while the watermark is stale.
        let with_freshness = sweeper.scan_with_ledger_freshness(
            &watermarks,
            LedgerFreshness::Current,
            std::slice::from_ref(&task),
            &[],
            now,
        );
        assert_eq!(with_freshness.len(), 1);
        assert!(
            matches!(with_freshness[0], Repair::SkippedDueToLag { .. }),
            "ledger freshness must not authorise force-failing a RUNNING task \
             on evidence that cannot exclude an unfolded straggler: {:?}",
            with_freshness[0]
        );

        // Once compaction is demonstrably current by wall clock, the reaper runs.
        let repairs = sweeper.scan_with_ledger_freshness(
            &fresh_watermarks(now),
            LedgerFreshness::Current,
            &[task],
            &[],
            now,
        );

        assert_eq!(repairs.len(), 1);
        match &repairs[0] {
            Repair::FailStaleRunningTask {
                task_key, reason, ..
            } => {
                assert_eq!(task_key, "extract");
                assert_eq!(reason, "heartbeat_timeout_anti_entropy");
            }
            _ => panic!("Expected FailStaleRunningTask repair"),
        }
    }

    /// H4: a durable-but-unfolded straggler the freshness witness cannot see
    /// makes the projection's RUNNING row untrustworthy. Freshness must not
    /// turn that row into a fabricated terminal failure, while the
    /// non-destructive dispatch re-drive that issue #338 needs stays
    /// reachable.
    #[test]
    fn ledger_freshness_bypass_covers_redrive_but_not_force_fail() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();

        // Compaction looks stale by wall clock (idle workspace).
        let mut watermarks = fresh_watermarks(now);
        watermarks.last_processed_at = now - Duration::seconds(3_600);

        let mut running = make_task_row("publish", TaskState::Running, None);
        running.attempt = 1;
        running.heartbeat_timeout_sec = 300;
        running.last_heartbeat_at = Some(now - Duration::seconds(3_600));

        let mut ready = make_task_row("extract", TaskState::Ready, Some(now - Duration::hours(1)));
        ready.attempt = 0;

        let repairs = sweeper.scan_with_ledger_freshness(
            &watermarks,
            LedgerFreshness::Current,
            &[ready, running],
            &[],
            now,
        );

        assert!(
            repairs.iter().any(|repair| matches!(
                repair,
                Repair::CreateDispatchOutbox { task_key, .. } if task_key == "extract"
            )),
            "non-destructive re-drive must still bypass the wall-clock guard: {repairs:?}"
        );
        assert!(
            !repairs.iter().any(Repair::is_destructive),
            "no destructive repair may be emitted on freshness alone: {repairs:?}"
        );
        assert!(
            repairs.iter().any(|repair| matches!(
                repair,
                Repair::SkippedDueToLag { task_key, .. } if task_key == "publish"
            )),
            "the suppressed force-fail must be reported, not silently dropped: {repairs:?}"
        );
    }

    /// A RUNNING task inside its staleness window must not be reaped even
    /// when the ledger is proven current.
    #[test]
    fn test_anti_entropy_keeps_live_running_task_with_current_ledger() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();

        let heartbeat_at = now - Duration::seconds(329);
        let mut watermarks = fresh_watermarks(now);
        watermarks.last_processed_at = heartbeat_at;

        let mut task = make_task_row("extract", TaskState::Running, None);
        task.attempt = 1;
        task.heartbeat_timeout_sec = 300;
        task.last_heartbeat_at = Some(heartbeat_at);

        let repairs = sweeper.scan_with_ledger_freshness(
            &watermarks,
            LedgerFreshness::Current,
            &[task],
            &[],
            now,
        );

        assert!(repairs.is_empty(), "329s silence is inside the 330s window");
    }

    #[test]
    fn test_anti_entropy_guards_against_compaction_lag() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = stale_watermarks(now);

        let tasks = vec![make_task_row(
            "extract",
            TaskState::Ready,
            Some(now - Duration::minutes(10)),
        )];

        let outbox = vec![];

        let repairs = sweeper.scan(&watermarks, &tasks, &outbox, now);

        // Should skip repairs due to compaction lag
        assert_eq!(repairs.len(), 1);
        assert!(matches!(repairs[0], Repair::SkippedDueToLag { .. }));
    }

    #[test]
    fn test_anti_entropy_allows_one_minute_scheduler_cadence() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = scheduler_cadence_watermarks(now);

        let tasks = vec![make_task_row(
            "extract",
            TaskState::Ready,
            Some(now - Duration::minutes(10)),
        )];

        let outbox = vec![];

        let repairs = sweeper.scan(&watermarks, &tasks, &outbox, now);

        assert_eq!(repairs.len(), 1);
        assert!(matches!(repairs[0], Repair::CreateDispatchOutbox { .. }));
    }

    #[test]
    fn test_anti_entropy_ignores_terminal_tasks() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let tasks = vec![
            make_task_row("extract", TaskState::Succeeded, None),
            make_task_row("transform", TaskState::Failed, None),
            make_task_row("load", TaskState::Skipped, None),
        ];

        let outbox = vec![];

        let repairs = sweeper.scan(&watermarks, &tasks, &outbox, now);

        // Should not create repairs for terminal tasks
        assert!(repairs.is_empty());
    }

    #[test]
    fn test_anti_entropy_ignores_running_tasks() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = fresh_watermarks(now);

        let tasks = vec![make_task_row("extract", TaskState::Running, None)];

        let outbox = vec![];

        let repairs = sweeper.scan(&watermarks, &tasks, &outbox, now);

        // Running tasks are handled by heartbeat, not anti-entropy
        assert!(repairs.is_empty());
    }

    /// #337: in an idle workspace the watermark is stale only because nothing
    /// happened. A due retry may bypass the compaction-lag guard on Current
    /// freshness and on nothing weaker: Stale and Unchecked keep the guard.
    #[test]
    fn retry_wait_bootstrap_bypasses_lag_guard_only_on_current_freshness() {
        let now = Utc::now();
        let sweeper = AntiEntropySweeper::with_defaults();
        let watermarks = stale_watermarks(now);

        let mut task = make_task_row("extract", TaskState::RetryWait, None);
        task.attempt = 1;
        task.max_attempts = 3;
        task.retry_not_before = Some(now - Duration::seconds(1));

        let current = sweeper.scan_with_ledger_freshness(
            &watermarks,
            LedgerFreshness::Current,
            std::slice::from_ref(&task),
            &[],
            now,
        );
        assert!(
            matches!(
                current.as_slice(),
                [Repair::CreateDispatchOutbox { attempt: 2, reason, .. }]
                    if reason == "retry_wait_bootstrap"
            ),
            "Current freshness must bootstrap the due retry: {current:?}"
        );

        for freshness in [LedgerFreshness::Stale, LedgerFreshness::Unchecked] {
            let repairs = sweeper.scan_with_ledger_freshness(
                &watermarks,
                freshness,
                std::slice::from_ref(&task),
                &[],
                now,
            );
            assert!(
                matches!(repairs.as_slice(), [Repair::SkippedDueToLag { .. }]),
                "{freshness:?} freshness must keep the compaction-lag guard: {repairs:?}"
            );
        }
    }
}
