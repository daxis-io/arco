//! Flow-owned orchestration read models.

#[cfg(feature = "test-utils")]
pub mod test_support;

use std::collections::{BTreeSet, HashMap, HashSet};

use arco_core::lock::{DEFAULT_LOCK_TTL, DistributedLock};
use arco_core::{Redacted, ScopedStorage, VisibilityStatus};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::orchestration::compactor::pointer::{self, DecodedPointer, ReadPointer};
use crate::orchestration::compactor::protection::{
    ProtectedIds, WorkspaceMode, damaged_state, parse_manifest, parse_protected_manifest,
};
use crate::orchestration::compactor::{
    DepResolution, FoldState, MicroCompactor, OrchestrationManifest, OrchestrationManifestPointer,
    RunRow, RunState as FoldRunState, TaskRow, TaskState as FoldTaskState,
};
use crate::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, OutputVisibilityState,
};
use crate::orchestration::flow_service::{AdmittedWorkspace, admit_workspace};
use crate::orchestration::ledger::LedgerWriter;
use crate::orchestration_compaction_lock_path;
use crate::paths::orchestration_manifest_snapshot_path;

pub use crate::orchestration::compactor::OrchestrationPublicationWitness;

const DEFAULT_RUN_LIST_LIMIT: usize = 20;
const DEFAULT_MAX_RUN_LIST_LIMIT: usize = 100;
const LABEL_PARENT_RUN_ID: &str = "arco.parent_run_id";
const LABEL_RERUN_KIND: &str = "arco.rerun.kind";

/// Checks that the workspace has a selected or pending pointer before staging effects.
///
/// The probe fetches the body so it can refuse a claim before callers create a
/// snapshot hold or freeze a plan. A healthy pointer takes one storage request.
///
/// # Errors
/// Returns an error if the pointer is absent, unreadable, or claimed.
pub async fn require_workspace_pointer(storage: &ScopedStorage) -> crate::error::Result<()> {
    pointer::read(storage, ReadPointer::LegacyEffects).await?;
    Ok(())
}

/// Checks that the workspace has a pointer for a writer that takes the pointer claim itself.
///
/// Unlike [`require_workspace_pointer`], a claimed pointer passes: the caller's transaction
/// acquires and verifies its own claim before it publishes.
///
/// # Errors
/// Returns an error if the pointer is absent or unreadable, or durable push owns the workspace.
pub async fn require_claim_aware_workspace_pointer(
    storage: &ScopedStorage,
) -> crate::error::Result<()> {
    crate::orchestration::compactor::service::refuse_durable_push_journal(storage).await?;
    pointer::read(storage, ReadPointer::Logical).await?;
    Ok(())
}

/// Proves that an exact orchestration manifest and event batch belong to the
/// currently selected immutable manifest lineage.
///
/// The target may be historical. Validation follows only exact predecessor
/// paths from the current pointer. Listing is used only to diagnose pointer loss.
///
/// Pass the compactor of the component that published. It decides whether the
/// workspace must be protected, so a component cannot publish and then refuse its
/// own publication.
///
/// # Errors
///
/// Returns an error when the pointer or lineage is missing, corrupt, cyclic,
/// divergent from canonical paths, does not contain the target manifest, or
/// lacks the exact event-batch witness at or before the target revision.
#[allow(clippy::too_many_lines)]
pub async fn validate_selected_orchestration_publication(
    compactor: &MicroCompactor,
    target_manifest_id: &str,
    target_revision: &str,
    target_epoch: u64,
    target_delta_id: Option<&str>,
    expected_witness: &OrchestrationPublicationWitness,
) -> crate::error::Result<DateTime<Utc>> {
    if expected_witness.events.is_empty() {
        return Err(crate::error::Error::serialization(
            "orchestration publication witness is empty",
        ));
    }

    let (storage, workspace) = (compactor.scoped_storage(), compactor.workspace_mode());
    let pointer = pointer::read_as(storage, workspace, ReadPointer::Logical)
        .await?
        .decoded;
    pointer.require_kind(storage, workspace).await?;
    let mut ancestry = SelectedAncestry::new(storage, &pointer)?;
    let target_path = orchestration_manifest_snapshot_path(target_manifest_id);
    let mut target_published_at = None;
    while let Some((current_path, _, manifest)) = ancestry.next().await? {
        if current_path == target_path {
            if manifest.manifest_id != target_manifest_id
                || manifest.revision_ulid != target_revision
                || manifest.epoch != target_epoch
                || target_delta_id.is_some_and(|delta_id| {
                    !manifest
                        .l0_deltas
                        .iter()
                        .any(|delta| delta.delta_id == delta_id)
                })
            {
                return Err(crate::error::Error::serialization(
                    "selected orchestration target manifest authority diverges",
                ));
            }
            target_published_at = Some(manifest.published_at);
        }
        if target_published_at.is_some()
            && manifest.publication_witness.as_ref() == Some(expected_witness)
        {
            return target_published_at.ok_or_else(|| {
                crate::error::Error::serialization(
                    "selected orchestration target publication time is missing",
                )
            });
        }
    }

    if target_published_at.is_none() {
        return Err(crate::error::Error::serialization(
            "orchestration target manifest is absent from the selected lineage",
        ));
    }
    Err(crate::error::Error::serialization(
        "selected orchestration lineage does not prove the exact reviewed event batch",
    ))
}

/// Reads only canonical predecessor paths below a pinned pointer. Receipt
/// validation stops at its witness; retained cuts exhaust the same walk.
///
/// The walk from a protected pointer accepts only manifests of its origin. There,
/// a manifest that is missing or cannot be read is damage of the workspace.
pub(crate) struct SelectedAncestry<'a> {
    storage: &'a ScopedStorage,
    pointer: OrchestrationManifestPointer,
    protected: Option<ProtectedIds>,
    path: Option<String>,
    child: Option<OrchestrationManifest>,
}

impl<'a> SelectedAncestry<'a> {
    pub(in crate::orchestration) fn new(
        storage: &'a ScopedStorage,
        decoded: &DecodedPointer,
    ) -> crate::error::Result<Self> {
        use crate::error::Error;
        let pointer = decoded.selected()?;
        if pointer.manifest_path != orchestration_manifest_snapshot_path(&pointer.manifest_id) {
            return Err(Error::serialization(
                "orchestration manifest pointer path is non-canonical",
            ));
        }
        Ok(Self {
            storage,
            path: Some(pointer.manifest_path.clone()),
            pointer: pointer.clone(),
            protected: decoded.protected,
            child: None,
        })
    }

    /// Returns whether the walk has read the first manifest of the history.
    pub(in crate::orchestration) const fn is_finished(&self) -> bool {
        self.path.is_none()
    }

    pub(crate) async fn next(
        &mut self,
    ) -> crate::error::Result<Option<(String, bytes::Bytes, OrchestrationManifest)>> {
        self.next_with_limit(None).await
    }

    pub(crate) async fn next_with_limit(
        &mut self,
        max_snapshot_bytes: Option<usize>,
    ) -> crate::error::Result<Option<(String, bytes::Bytes, OrchestrationManifest)>> {
        use crate::error::Error;
        use arco_core::Error as CoreError;
        let protected = self.protected.is_some();
        self.step(max_snapshot_bytes)
            .await
            .map_err(|error| match error {
                Error::Core(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. })
                    if protected =>
                {
                    damaged_state("a manifest of its history is missing")
                }
                // The text can quote a stored path or value of any length.
                Error::Serialization { .. } if protected => {
                    damaged_state("its manifests do not form one history")
                }
                error => error,
            })
    }

    async fn step(
        &mut self,
        max_snapshot_bytes: Option<usize>,
    ) -> crate::error::Result<Option<(String, bytes::Bytes, OrchestrationManifest)>> {
        use crate::error::Error;
        let Some(path) = self.path.take() else {
            return Ok(None);
        };
        let id = path
            .rsplit('/')
            .next()
            .and_then(|s| s.strip_suffix(".json"))
            .unwrap_or_default();
        crate::orchestration::compactor::parse_manifest_id(id).map_err(Error::serialization)?;
        if path != orchestration_manifest_snapshot_path(id) {
            return Err(Error::serialization(
                "non-canonical manifest predecessor path",
            ));
        }
        let bytes = if let Some(limit) = max_snapshot_bytes {
            let (bytes, meta) = self.storage.get_bounded_with_meta(&path, limit).await?;
            if meta.size != bytes.len() as u64 {
                return Err(Error::serialization(
                    "inconsistent manifest evidence metadata",
                ));
            }
            bytes
        } else {
            self.storage.get_raw(&path).await?
        };
        let manifest = match self.protected {
            Some(ids) => parse_protected_manifest(&bytes, ids.origin_id, id)?,
            None => parse_manifest(&bytes, |e| {
                Error::serialization(format!("invalid selected manifest at {path}: {e}"))
            })?,
        };
        if id != manifest.manifest_id {
            return Err(Error::serialization(
                "orchestration manifest lineage contains a non-canonical path binding",
            ));
        }
        if let Some(child) = &self.child {
            // Strict numeric descent also rejects cycles, while allowing occupied ID gaps.
            child
                .validate_succession(&manifest)
                .map_err(Error::serialization)?;
        } else if manifest.epoch != self.pointer.epoch {
            return Err(Error::serialization(
                "orchestration manifest pointer diverges from its selected manifest",
            ));
        }
        self.path.clone_from(&manifest.previous_manifest_path);
        self.child = Some(manifest.clone());
        Ok(Some((path, bytes, manifest)))
    }
}

/// Public run state exposed by flow-owned read models.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RunStateView {
    /// Run is pending and has not started.
    Pending,
    /// Run is actively executing.
    Running,
    /// Run cancellation has been requested and is still propagating.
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

/// Public task state exposed by flow-owned read models.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskStateView {
    /// Task is pending dependency satisfaction or retry delay.
    Pending,
    /// Task is ready or dispatched.
    Queued,
    /// Task is actively running.
    Running,
    /// Task completed successfully.
    Succeeded,
    /// Task failed.
    Failed,
    /// Task was skipped.
    Skipped,
    /// Task was cancelled.
    Cancelled,
}

/// Public output visibility state for output-producing tasks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OutputVisibilityStateView {
    /// Output exists but is not yet consumable.
    Pending,
    /// Output is visible and consumable.
    Visible,
    /// Output permanently failed to become visible.
    Failed,
}

/// Task counts grouped by public state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskCounts {
    /// Total number of tasks in the run.
    pub total: u32,
    /// Number of public-pending tasks.
    pub pending: u32,
    /// Number of public-queued tasks.
    pub queued: u32,
    /// Number of running tasks.
    pub running: u32,
    /// Number of succeeded tasks.
    pub succeeded: u32,
    /// Number of failed tasks.
    pub failed: u32,
    /// Number of skipped tasks.
    pub skipped: u32,
    /// Number of cancelled tasks.
    pub cancelled: u32,
}

/// Retry attribution for tasks that consumed retries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskRetryAttribution {
    /// Number of retries consumed before the current attempt.
    pub retries: u32,
    /// Stable reason code for the retry attribution.
    pub reason: String,
}

/// Skip attribution for tasks skipped due to upstream outcomes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskSkipAttribution {
    /// Upstream task key that caused this skip.
    pub upstream_task_key: String,
    /// Upstream dependency resolution that propagated the skip.
    pub upstream_resolution: String,
}

/// Summary of one task within a run detail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskSummary {
    /// Task key within the run.
    pub task_key: String,
    /// Asset key associated with the task, when this is an asset task.
    pub asset_key: Option<String>,
    /// Public task state.
    pub state: TaskStateView,
    /// Whether successful completion requires a visible output.
    #[serde(default)]
    pub requires_visible_output: bool,
    /// Current attempt number.
    pub attempt: u32,
    /// Timestamp when the current task attempt started.
    pub started_at: Option<DateTime<Utc>>,
    /// Timestamp when the task reached a terminal state.
    pub completed_at: Option<DateTime<Utc>>,
    /// Terminal error message, when available.
    pub error_message: Option<String>,
    /// Deterministic execution lineage reference for successful materializations.
    pub execution_lineage_ref: Option<String>,
    /// Delta table recorded for this materialization.
    pub delta_table: Option<String>,
    /// Delta version recorded for this materialization.
    pub delta_version: Option<i64>,
    /// Delta partition recorded for this materialization.
    pub delta_partition: Option<String>,
    /// Retry attribution for tasks that consumed retries.
    pub retry_attribution: Option<TaskRetryAttribution>,
    /// Skip attribution for tasks skipped due to upstream outcomes.
    pub skip_attribution: Option<TaskSkipAttribution>,
    /// Output visibility state for required-output tasks.
    pub output_visibility_state: Option<OutputVisibilityStateView>,
    /// Timestamp when output became visible.
    pub published_at: Option<DateTime<Utc>>,
    /// Publish failure details for output visibility failures.
    pub publish_error: Option<String>,
}

/// Full run read model built from the compacted projection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunDetail {
    /// Run identifier.
    pub run_id: String,
    /// Plan identifier.
    pub plan_id: String,
    /// Public run state.
    pub state: RunStateView,
    /// Timestamp when the run was created.
    pub created_at: DateTime<Utc>,
    /// Earliest task start timestamp in the run.
    pub started_at: Option<DateTime<Utc>>,
    /// Public completion timestamp, hidden while the public state is non-terminal.
    pub completed_at: Option<DateTime<Utc>>,
    /// Task summaries for the run.
    pub tasks: Vec<TaskSummary>,
    /// Task counts grouped by public state.
    pub task_counts: TaskCounts,
    /// Run labels.
    pub labels: HashMap<String, String>,
    /// Parent run identifier for reruns.
    pub parent_run_id: Option<String>,
    /// Rerun kind label when present and recognized.
    pub rerun_kind: Option<String>,
    /// Stable operator-facing rerun reason when present and recognized.
    pub rerun_reason: Option<String>,
}

/// Summary read model for listing runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunListItem {
    /// Run identifier.
    pub run_id: String,
    /// Public run state.
    pub state: RunStateView,
    /// Timestamp when the run was created.
    pub created_at: DateTime<Utc>,
    /// Public completion timestamp, hidden while the public state is non-terminal.
    pub completed_at: Option<DateTime<Utc>>,
    /// Total task count.
    pub task_count: u32,
    /// Number of succeeded tasks.
    pub tasks_succeeded: u32,
    /// Number of failed tasks.
    pub tasks_failed: u32,
    /// Parent run identifier for reruns.
    pub parent_run_id: Option<String>,
    /// Rerun kind label when present and recognized.
    pub rerun_kind: Option<String>,
}

/// Page of run list items.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunListPage {
    /// Runs in the current page.
    pub runs: Vec<RunListItem>,
    /// Cursor for the next page, when more items exist.
    pub next_cursor: Option<String>,
}

/// Query options for listing runs from a projection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunListQuery {
    /// Maximum number of runs to return.
    pub limit: usize,
    /// Opaque cursor returned by prior pages.
    ///
    /// Legacy numeric offset cursors are accepted as input for compatibility,
    /// but newly emitted cursors are keyset cursors.
    pub cursor: Option<String>,
    /// Optional public state filter.
    pub state: Option<RunStateView>,
}

impl Default for RunListQuery {
    fn default() -> Self {
        Self {
            limit: DEFAULT_RUN_LIST_LIMIT,
            cursor: None,
            state: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct RunListKeysetCursor {
    triggered_at: DateTime<Utc>,
    run_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DecodedRunListCursor {
    Keyset(RunListKeysetCursor),
    LegacyOffset(usize),
}

/// Full task read model built from the compacted projection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskDetail {
    /// Run identifier.
    pub run_id: String,
    /// Task key within the run.
    pub task_key: String,
    /// Asset key associated with the task, when this is an asset task.
    pub asset_key: Option<String>,
    /// Partition key associated with the task, when present.
    pub partition_key: Option<String>,
    /// Public task state.
    pub state: TaskStateView,
    /// Current attempt number.
    pub attempt: u32,
    /// Current attempt identifier.
    pub attempt_id: Option<String>,
    /// Timestamp when the current task attempt started.
    pub started_at: Option<DateTime<Utc>>,
    /// Timestamp when the task reached a terminal state.
    pub completed_at: Option<DateTime<Utc>>,
    /// Terminal error message, when available.
    pub error_message: Option<String>,
    /// Total dependency count for this task.
    pub deps_total: u32,
    /// Number of dependencies currently satisfied.
    pub deps_satisfied_count: u32,
    /// Maximum allowed attempts.
    pub max_attempts: u32,
    /// Heartbeat timeout in seconds.
    pub heartbeat_timeout_sec: u32,
    /// Last heartbeat timestamp.
    pub last_heartbeat_at: Option<DateTime<Utc>>,
    /// Timestamp when the task became ready.
    pub ready_at: Option<DateTime<Utc>>,
    /// Whether this task requires visible output before public run success.
    pub requires_visible_output: bool,
    /// Materialization identifier from worker output.
    pub materialization_id: Option<String>,
    /// Output visibility state for output-producing tasks.
    pub output_visibility_state: Option<OutputVisibilityStateView>,
    /// Timestamp when output became visible.
    pub published_at: Option<DateTime<Utc>>,
    /// Publish failure details for output visibility failures.
    pub publish_error: Option<String>,
    /// Delta table recorded for this materialization.
    pub delta_table: Option<String>,
    /// Delta version recorded for this materialization.
    pub delta_version: Option<i64>,
    /// Delta partition recorded for this materialization.
    pub delta_partition: Option<String>,
    /// Deterministic execution lineage reference for successful materializations.
    pub execution_lineage_ref: Option<String>,
}

/// Snapshot of orchestration read models derived from a projection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrchestrationSnapshot {
    /// Visible manifest identifier used to load this snapshot.
    pub manifest_id: String,
    /// Manifest revision ULID used to load this snapshot.
    pub manifest_revision: String,
    /// Timestamp when the manifest was published.
    pub published_at: DateTime<Utc>,
    /// Run details in newest-first order.
    pub runs: Vec<RunDetail>,
}

/// Embeddable orchestration read/mutation service over scoped object storage.
#[derive(Clone)]
pub struct OrchestrationStateService {
    storage: ScopedStorage,
    options: OrchestrationStateServiceOptions,
    workspace: WorkspaceMode,
}

/// Options for embeddable orchestration state service behavior.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestrationStateServiceOptions {
    /// Optional remote orchestration compactor base URL.
    pub orchestration_compactor_url: Option<Redacted<String>>,
    /// Optional request identifier forwarded to remote compaction.
    pub request_id: Option<String>,
    /// Maximum service-level list limit accepted by API adapters.
    pub max_run_list_limit: usize,
}

impl Default for OrchestrationStateServiceOptions {
    fn default() -> Self {
        Self {
            orchestration_compactor_url: None,
            request_id: None,
            max_run_list_limit: DEFAULT_MAX_RUN_LIST_LIMIT,
        }
    }
}

impl OrchestrationStateService {
    /// Creates a state service for one tenant/workspace storage scope.
    #[must_use]
    pub fn new(storage: ScopedStorage) -> Self {
        Self::with_options(storage, OrchestrationStateServiceOptions::default())
    }

    /// Creates a state service with explicit options.
    #[must_use]
    pub fn with_options(storage: ScopedStorage, options: OrchestrationStateServiceOptions) -> Self {
        Self {
            storage,
            options,
            workspace: WorkspaceMode::UNPROTECTED,
        }
    }

    /// Sets which workspaces this service serves.
    #[cfg(test)]
    #[must_use]
    pub(in crate::orchestration) const fn with_workspace_mode(
        mut self,
        workspace: WorkspaceMode,
    ) -> Self {
        self.workspace = workspace;
        self
    }

    fn compactor(&self) -> MicroCompactor {
        MicroCompactor::new(self.storage.clone()).with_workspace_mode(self.workspace)
    }

    /// Configures a remote orchestration compactor URL for mutations.
    #[must_use]
    pub fn with_orchestration_compactor_url(mut self, url: impl Into<Redacted<String>>) -> Self {
        self.options.orchestration_compactor_url = Some(url.into());
        self
    }

    /// Configures a request identifier forwarded to remote compaction.
    #[must_use]
    pub fn with_request_id(mut self, request_id: impl Into<String>) -> Self {
        self.options.request_id = Some(request_id.into());
        self
    }

    /// Configures the maximum accepted run-list limit.
    #[must_use]
    pub const fn with_max_run_list_limit(mut self, max_run_list_limit: usize) -> Self {
        self.options.max_run_list_limit = max_run_list_limit;
        self
    }

    /// Loads the visible orchestration projection as stable read models.
    ///
    /// # Errors
    ///
    /// Returns an error if the compacted projection cannot be loaded.
    pub async fn load_snapshot(&self) -> StateServiceResult<OrchestrationSnapshot> {
        let (manifest, state) = self.load_state().await?;
        Ok(snapshot_from_state(&manifest, &state))
    }

    /// Looks up one run from the visible projection.
    ///
    /// # Errors
    ///
    /// Returns an error if the compacted projection cannot be loaded.
    pub async fn get_run(&self, run_id: &str) -> StateServiceResult<Option<RunDetail>> {
        let (_, state) = self.load_state().await?;
        Ok(run_detail_from_state(&state, run_id))
    }

    /// Lists runs from the visible projection.
    ///
    /// # Errors
    ///
    /// Returns an error if the compacted projection cannot be loaded.
    pub async fn list_runs(&self, query: RunListQuery) -> StateServiceResult<RunListPage> {
        self.validate_run_list_query(&query)?;
        let (_, state) = self.load_state().await?;
        Ok(list_runs_from_state(&state, &query))
    }

    /// Looks up one task by run identifier and task key from the visible projection.
    ///
    /// # Errors
    ///
    /// Returns an error if the compacted projection cannot be loaded.
    pub async fn get_task(
        &self,
        run_id: &str,
        task_key: &str,
    ) -> StateServiceResult<Option<TaskDetail>> {
        let (_, state) = self.load_state().await?;
        Ok(task_detail_from_state(&state, run_id, task_key))
    }

    /// Requests cooperative cancellation for a non-terminal run.
    ///
    /// # Errors
    ///
    /// Returns not-found for missing runs, terminal-run rejection for terminal
    /// runs, [`StateServiceError::AwaitingPublication`] for a run that has
    /// finished executing and only awaits owner verification of its output, or
    /// storage/compaction errors from the underlying ledger path.
    pub async fn cancel_run(
        &self,
        request: CancelRunRequest,
    ) -> StateServiceResult<CancelRunOutcome> {
        let CancelRunRequest {
            run_id,
            reason,
            requested_by,
        } = request;
        let lock_path = orchestration_compaction_lock_path();
        let lock = DistributedLock::new(self.storage.backend().clone(), lock_path)
            .with_workspace_appends(self.storage.tenant_id(), self.storage.workspace_id());
        let guard = lock
            .acquire(DEFAULT_LOCK_TTL, 10)
            .await
            .map_err(crate::error::Error::from)?;

        let (mut appending, mut published) = (false, false);
        let outcome = async {
            let compactor = self.compactor();
            let (_, state) = compactor.load_state_for_legacy_effects().await?;
            let run = state
                .runs
                .get(&run_id)
                .ok_or_else(|| StateServiceError::RunNotFound {
                    run_id: run_id.clone(),
                })?;
            let tasks = tasks_for_run(&state, &run_id);
            let current_state = public_run_state(run, &tasks);

            if run.cancel_requested {
                return Ok(CancelRunOutcome {
                    run_id,
                    state: current_state,
                    disposition: CancelRunDisposition::AlreadyRequested,
                });
            }

            if run.state.is_terminal() {
                return Err(StateServiceError::TerminalRun {
                    run_id,
                    state: map_run_state(run.state),
                });
            }

            // Cancelling stops execution. A run whose tasks have all finished
            // and that only awaits owner verification of its output has
            // nothing left to stop; the fold would ignore the request too.
            if state.run_awaits_publication(&run_id) {
                return Err(StateServiceError::AwaitingPublication { run_id });
            }

            let workspace = admit_workspace(&compactor).await?;
            let event = OrchestrationEvent::new(
                self.storage.tenant_id(),
                self.storage.workspace_id(),
                OrchestrationEventData::RunCancelRequested {
                    run_id: run_id.clone(),
                    reason,
                    requested_by,
                },
            );
            let event_paths = vec![LedgerWriter::event_path(&event)];
            appending = true;
            workspace.append(vec![event]).await?;
            published = self
                .compact_event_paths_visible(
                    &workspace,
                    event_paths,
                    guard.fencing_token().sequence(),
                )
                .await?;

            let (_, state) = self.load_state().await?;
            let run = run_detail_from_state(&state, &run_id).ok_or_else(|| {
                StateServiceError::RunNotFound {
                    run_id: run_id.clone(),
                }
            })?;

            Ok(CancelRunOutcome {
                run_id,
                state: run.state,
                disposition: CancelRunDisposition::Requested,
            })
        }
        .await;

        let released = if published {
            guard.release_published().await
        } else if appending {
            guard.release().await
        } else {
            guard.release_unappended().await
        };
        if let Err(error) = released {
            tracing::warn!(
                error = %error,
                "failed to release orchestration compaction lock after state service cancel"
            );
        }

        outcome
    }

    /// Requests cancellation for executing children of cancelled backfills in this workspace.
    /// A repeat request or automation activation picks up any unfinished cancellations.
    ///
    /// # Errors
    /// Returns the first run cancellation error other than a child that is
    /// already terminal or only awaits publication. `cancel_run` decides both
    /// under the compaction lock, so a child that finishes after the snapshot
    /// is skipped too.
    pub async fn cancel_backfill_children(
        &self,
        state: &FoldState,
        backfill_id: Option<&str>,
        requested_by: &str,
    ) -> StateServiceResult<usize> {
        let mut run_ids = HashSet::new();
        let mut legacy_keys = HashSet::new();
        for chunk in state.backfill_chunks.values().filter(|chunk| {
            backfill_id.is_none_or(|id| id == chunk.backfill_id)
                && state.backfills.get(&chunk.backfill_id).is_some_and(|row| {
                    row.state == crate::orchestration::events::BackfillState::Cancelled
                })
        }) {
            if let Some(id) = &chunk.run_id {
                run_ids.insert(id.as_str());
            }
            if !chunk.is_partitioned_run_format() {
                legacy_keys.insert(chunk.run_key.as_str());
            }
            for key in chunk.run_keys() {
                if let Some(index) = state.run_key_index.get(&key) {
                    run_ids.insert(index.run_id.as_str());
                }
            }
        }
        if !legacy_keys.is_empty() {
            run_ids.extend(
                state
                    .runs
                    .values()
                    .filter(|run| {
                        run.run_key
                            .as_deref()
                            .is_some_and(|key| legacy_keys.contains(key))
                    })
                    .map(|run| run.run_id.as_str()),
            );
        }
        let mut requested = 0;
        let mut first_error = None;
        for id in run_ids {
            let Some(run) = state.runs.get(id) else {
                continue;
            };
            if (run.tasks_total > 0 && run.tasks_completed == run.tasks_total)
                || run.cancel_requested
            {
                continue;
            }
            let result = self
                .cancel_run(CancelRunRequest {
                    run_id: run.run_id.clone(),
                    reason: Some("Parent backfill cancelled".into()),
                    requested_by: requested_by.to_string(),
                })
                .await;
            match result {
                Ok(outcome) => {
                    requested +=
                        usize::from(outcome.disposition == CancelRunDisposition::Requested);
                }
                // A child that finished between the snapshot and the lock,
                // or that only awaits publication, has nothing left to stop.
                Err(
                    StateServiceError::TerminalRun { .. }
                    | StateServiceError::AwaitingPublication { .. },
                ) => {}
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(requested), Err)
    }

    async fn load_state(&self) -> StateServiceResult<(OrchestrationManifest, FoldState)> {
        Ok(self.compactor().load_state().await?)
    }

    fn validate_run_list_query(&self, query: &RunListQuery) -> StateServiceResult<()> {
        let max = self.options.max_run_list_limit;
        if query.limit == 0 {
            return Err(StateServiceError::ZeroRunListLimit { max });
        }
        if query.limit > max {
            return Err(StateServiceError::RunListLimitTooLarge {
                limit: query.limit,
                max,
            });
        }
        if let Some(cursor) = &query.cursor {
            decode_run_list_cursor(cursor).map_err(|()| {
                StateServiceError::InvalidRunListCursor {
                    cursor: cursor.clone(),
                }
            })?;
        }
        Ok(())
    }

    /// Returns whether the compaction published a manifest.
    async fn compact_event_paths_visible(
        &self,
        workspace: &AdmittedWorkspace<'_>,
        event_paths: Vec<String>,
        fencing_token: u64,
    ) -> StateServiceResult<bool> {
        let url = self.options.orchestration_compactor_url.as_ref();
        let response = workspace
            .compact_fenced(
                url.map(Redacted::expose_str),
                event_paths,
                &BTreeSet::new(),
                fencing_token,
                self.options.request_id.as_deref(),
            )
            .await?;
        if response.visibility_status != VisibilityStatus::Visible {
            return Err(crate::error::Error::dispatch(format!(
                "orchestration compaction did not become visible: {}",
                response.visibility_status.as_str()
            ))
            .into());
        }
        Ok(response.published)
    }
}

impl From<ScopedStorage> for OrchestrationStateService {
    fn from(storage: ScopedStorage) -> Self {
        Self::new(storage)
    }
}

/// Request to cancel a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelRunRequest {
    /// Run identifier.
    pub run_id: String,
    /// Optional operator-facing cancellation reason.
    pub reason: Option<String>,
    /// Principal or service that requested cancellation.
    pub requested_by: String,
}

/// Outcome of a cancel request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelRunOutcome {
    /// Run identifier.
    pub run_id: String,
    /// Public run state after the request was evaluated.
    pub state: RunStateView,
    /// Whether this call appended a new cancel event or observed an existing request.
    pub disposition: CancelRunDisposition,
}

/// Disposition for a successful cancel request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CancelRunDisposition {
    /// A new `RunCancelRequested` event was appended and visibly compacted.
    Requested,
    /// Cancellation had already been requested for this non-terminal run.
    AlreadyRequested,
}

/// Errors returned by the embeddable orchestration state service.
#[derive(Debug, thiserror::Error)]
pub enum StateServiceError {
    /// The run was not found in the visible projection.
    #[error("run not found: {run_id}")]
    RunNotFound {
        /// Run identifier.
        run_id: String,
    },
    /// The run is already terminal and cannot accept a new cancellation request.
    #[error("run {run_id} is already terminal: {state:?}")]
    TerminalRun {
        /// Run identifier.
        run_id: String,
        /// Public terminal state.
        state: RunStateView,
    },
    /// Every task of the run is terminal, and the run is held open only by
    /// owner verification of a required output (a run bound to
    /// `dependency_release.verified_output.v1`). It has stopped executing, so
    /// there is nothing to cancel; the verification settles it. A caller that
    /// cancels many runs, such as a backfill cancel, can skip such a run as it
    /// skips a terminal one.
    #[error("run {run_id} is awaiting publication verification and cannot be cancelled")]
    AwaitingPublication {
        /// Run identifier.
        run_id: String,
    },
    /// Run list cursor was not a valid numeric offset.
    #[error("invalid run list cursor: {cursor}")]
    InvalidRunListCursor {
        /// Invalid cursor value.
        cursor: String,
    },
    /// Run list limit was zero.
    #[error("run list limit must be at least 1 and at most {max}")]
    ZeroRunListLimit {
        /// Maximum configured list limit.
        max: usize,
    },
    /// Run list limit exceeded the configured maximum.
    #[error("run list limit {limit} exceeds maximum {max}")]
    RunListLimitTooLarge {
        /// Requested list limit.
        limit: usize,
        /// Maximum configured list limit.
        max: usize,
    },
    /// Underlying flow storage, serialization, or compaction error.
    #[error(transparent)]
    Flow(#[from] crate::error::Error),
}

/// Result type for the embeddable orchestration state service.
pub type StateServiceResult<T> = Result<T, StateServiceError>;

/// Builds a run detail from the compacted fold state.
#[must_use]
pub fn run_detail_from_state(state: &FoldState, run_id: &str) -> Option<RunDetail> {
    let run = state.runs.get(run_id)?;
    let tasks = tasks_for_run(state, run_id);
    let skip_attribution_index = build_skip_attribution_index(state, run_id);
    Some(run_detail_from_row(run, &tasks, &skip_attribution_index))
}

/// Lists runs from the compacted fold state.
#[must_use]
pub fn list_runs_from_state(state: &FoldState, query: &RunListQuery) -> RunListPage {
    let tasks_by_run = build_tasks_by_run(state);
    let decoded_cursor = query
        .cursor
        .as_deref()
        .and_then(|cursor| decode_run_list_cursor(cursor).ok());
    let mut runs = state
        .runs
        .values()
        .filter(|run| {
            query.state.is_none_or(|state_filter| {
                let tasks = indexed_tasks_for_run(&tasks_by_run, &run.run_id);
                public_run_state(run, tasks) == state_filter
            })
        })
        .collect::<Vec<_>>();

    if let Some(DecodedRunListCursor::Keyset(cursor)) = decoded_cursor.as_ref() {
        runs.retain(|run| run_sorts_after_cursor(run, cursor));
    }

    runs.sort_by(|left, right| {
        right
            .triggered_at
            .cmp(&left.triggered_at)
            .then_with(|| left.run_id.cmp(&right.run_id))
    });

    let offset = match decoded_cursor {
        Some(DecodedRunListCursor::LegacyOffset(offset)) => offset,
        Some(DecodedRunListCursor::Keyset(_)) | None => 0,
    };
    let limit = if query.limit == 0 {
        DEFAULT_RUN_LIST_LIMIT
    } else {
        query.limit
    };
    let end = offset.saturating_add(limit).min(runs.len());
    let page = runs.get(offset..end).unwrap_or_default();

    let items = page
        .iter()
        .map(|run| {
            let tasks = indexed_tasks_for_run(&tasks_by_run, &run.run_id);
            run_list_item_from_row(run, tasks)
        })
        .collect();

    RunListPage {
        runs: items,
        next_cursor: (end < runs.len()).then(|| {
            page.last()
                .map_or_else(|| end.to_string(), |run| encode_run_list_cursor(run))
        }),
    }
}

fn decode_run_list_cursor(cursor: &str) -> Result<DecodedRunListCursor, ()> {
    if let Ok(offset) = cursor.parse::<usize>() {
        return Ok(DecodedRunListCursor::LegacyOffset(offset));
    }

    let decoded = URL_SAFE_NO_PAD.decode(cursor.as_bytes()).map_err(|_| ())?;
    let keyset = serde_json::from_slice::<RunListKeysetCursor>(&decoded).map_err(|_| ())?;
    Ok(DecodedRunListCursor::Keyset(keyset))
}

fn encode_run_list_cursor(run: &RunRow) -> String {
    let cursor = RunListKeysetCursor {
        triggered_at: run.triggered_at,
        run_id: run.run_id.clone(),
    };
    #[allow(clippy::expect_used)]
    let encoded = serde_json::to_vec(&cursor).expect("run list cursor serialization is infallible");
    URL_SAFE_NO_PAD.encode(encoded)
}

fn run_sorts_after_cursor(run: &RunRow, cursor: &RunListKeysetCursor) -> bool {
    run.triggered_at < cursor.triggered_at
        || (run.triggered_at == cursor.triggered_at && run.run_id > cursor.run_id)
}

/// Looks up a task detail by run identifier and task key.
#[must_use]
pub fn task_detail_from_state(
    state: &FoldState,
    run_id: &str,
    task_key: &str,
) -> Option<TaskDetail> {
    state
        .tasks
        .get(&(run_id.to_string(), task_key.to_string()))
        .map(task_detail_from_row)
}

fn snapshot_from_state(
    manifest: &OrchestrationManifest,
    state: &FoldState,
) -> OrchestrationSnapshot {
    let tasks_by_run = build_tasks_by_run(state);
    let skip_attribution_by_run = build_skip_attribution_indexes_by_run(state);
    let empty_skip_attribution = HashMap::new();
    let mut run_rows = state.runs.values().collect::<Vec<_>>();
    run_rows.sort_by(|left, right| {
        right
            .triggered_at
            .cmp(&left.triggered_at)
            .then_with(|| left.run_id.cmp(&right.run_id))
    });
    let runs = run_rows
        .into_iter()
        .map(|run| {
            let tasks = indexed_tasks_for_run(&tasks_by_run, &run.run_id);
            let skip_attribution_index = skip_attribution_by_run
                .get(&run.run_id)
                .unwrap_or(&empty_skip_attribution);
            run_detail_from_row(run, tasks, skip_attribution_index)
        })
        .collect();

    OrchestrationSnapshot {
        manifest_id: manifest.manifest_id.clone(),
        manifest_revision: manifest.revision_ulid.clone(),
        published_at: manifest.published_at,
        runs,
    }
}

fn run_detail_from_row(
    run: &RunRow,
    tasks: &[&TaskRow],
    skip_attribution_index: &HashMap<String, TaskSkipAttribution>,
) -> RunDetail {
    let public_state = public_run_state(run, tasks);
    let (parent_run_id, rerun_kind) = lineage_from_labels(&run.labels);
    let rerun_reason = rerun_kind
        .as_deref()
        .and_then(rerun_reason_for_kind)
        .map(ToString::to_string);

    RunDetail {
        run_id: run.run_id.clone(),
        plan_id: run.plan_id.clone(),
        state: public_state,
        created_at: run.triggered_at,
        started_at: tasks.iter().filter_map(|task| task.started_at).min(),
        completed_at: public_run_completed_at(public_state, run.completed_at),
        tasks: tasks
            .iter()
            .map(|task| task_summary_from_row(task, skip_attribution_index))
            .collect(),
        task_counts: task_counts_from_rows(run, tasks),
        labels: run.labels.clone(),
        parent_run_id,
        rerun_kind,
        rerun_reason,
    }
}

fn run_list_item_from_row(run: &RunRow, tasks: &[&TaskRow]) -> RunListItem {
    let public_state = public_run_state(run, tasks);
    let (parent_run_id, rerun_kind) = lineage_from_labels(&run.labels);

    RunListItem {
        run_id: run.run_id.clone(),
        state: public_state,
        created_at: run.triggered_at,
        completed_at: public_run_completed_at(public_state, run.completed_at),
        task_count: run.tasks_total,
        tasks_succeeded: run.tasks_succeeded,
        tasks_failed: run.tasks_failed,
        parent_run_id,
        rerun_kind,
    }
}

fn task_summary_from_row(
    task: &TaskRow,
    skip_attribution_index: &HashMap<String, TaskSkipAttribution>,
) -> TaskSummary {
    TaskSummary {
        task_key: task.task_key.clone(),
        asset_key: task.asset_key.clone(),
        state: map_task_state(task.state),
        requires_visible_output: task.requires_visible_output,
        attempt: task.attempt,
        started_at: task.started_at,
        completed_at: task.completed_at,
        error_message: task.error_message.clone(),
        execution_lineage_ref: task.execution_lineage_ref.clone(),
        delta_table: task.delta_table.clone(),
        delta_version: task.delta_version,
        delta_partition: task.delta_partition.clone(),
        retry_attribution: task_retry_attribution(task),
        skip_attribution: task_skip_attribution(task, skip_attribution_index),
        output_visibility_state: task
            .output_visibility_state
            .map(map_output_visibility_state),
        published_at: task.published_at,
        publish_error: task.publish_error.clone(),
    }
}

fn task_detail_from_row(task: &TaskRow) -> TaskDetail {
    TaskDetail {
        run_id: task.run_id.clone(),
        task_key: task.task_key.clone(),
        asset_key: task.asset_key.clone(),
        partition_key: task.partition_key.clone(),
        state: map_task_state(task.state),
        attempt: task.attempt,
        attempt_id: task.attempt_id.clone(),
        started_at: task.started_at,
        completed_at: task.completed_at,
        error_message: task.error_message.clone(),
        deps_total: task.deps_total,
        deps_satisfied_count: task.deps_satisfied_count,
        max_attempts: task.max_attempts,
        heartbeat_timeout_sec: task.heartbeat_timeout_sec,
        last_heartbeat_at: task.last_heartbeat_at,
        ready_at: task.ready_at,
        requires_visible_output: task.requires_visible_output,
        materialization_id: task.materialization_id.clone(),
        output_visibility_state: task
            .output_visibility_state
            .map(map_output_visibility_state),
        published_at: task.published_at,
        publish_error: task.publish_error.clone(),
        delta_table: task.delta_table.clone(),
        delta_version: task.delta_version,
        delta_partition: task.delta_partition.clone(),
        execution_lineage_ref: task.execution_lineage_ref.clone(),
    }
}

fn tasks_for_run<'a>(state: &'a FoldState, run_id: &str) -> Vec<&'a TaskRow> {
    let mut tasks = state
        .tasks
        .values()
        .filter(|task| task.run_id == run_id)
        .collect::<Vec<_>>();
    tasks.sort_by(|left, right| left.task_key.cmp(&right.task_key));
    tasks
}

fn build_tasks_by_run(state: &FoldState) -> HashMap<&str, Vec<&TaskRow>> {
    let mut tasks_by_run: HashMap<&str, Vec<&TaskRow>> = HashMap::new();
    for task in state.tasks.values() {
        tasks_by_run
            .entry(task.run_id.as_str())
            .or_default()
            .push(task);
    }
    for tasks in tasks_by_run.values_mut() {
        tasks.sort_by(|left, right| left.task_key.cmp(&right.task_key));
    }
    tasks_by_run
}

fn indexed_tasks_for_run<'a>(
    tasks_by_run: &'a HashMap<&str, Vec<&'a TaskRow>>,
    run_id: &str,
) -> &'a [&'a TaskRow] {
    tasks_by_run
        .get(run_id)
        .map_or(&[], |tasks| tasks.as_slice())
}

fn task_counts_from_rows(run: &RunRow, tasks: &[&TaskRow]) -> TaskCounts {
    let mut counts = TaskCounts {
        total: run.tasks_total,
        succeeded: run.tasks_succeeded,
        failed: run.tasks_failed,
        skipped: run.tasks_skipped,
        cancelled: run.tasks_cancelled,
        ..TaskCounts::default()
    };

    for task in tasks {
        match map_task_state(task.state) {
            TaskStateView::Pending => counts.pending += 1,
            TaskStateView::Queued => counts.queued += 1,
            TaskStateView::Running => counts.running += 1,
            TaskStateView::Succeeded
            | TaskStateView::Failed
            | TaskStateView::Skipped
            | TaskStateView::Cancelled => {}
        }
    }

    counts
}

fn public_run_state(run: &RunRow, tasks: &[&TaskRow]) -> RunStateView {
    if run.cancel_requested && !run.state.is_terminal() {
        return RunStateView::Cancelling;
    }
    if run.state == FoldRunState::Cancelled {
        return RunStateView::Cancelled;
    }
    if run.state == FoldRunState::Failed
        || tasks
            .iter()
            .any(|task| task_has_failed_required_output(task))
    {
        return RunStateView::Failed;
    }
    if run.state == FoldRunState::Succeeded
        && tasks
            .iter()
            .any(|task| task_has_pending_required_output(task))
    {
        return RunStateView::Running;
    }
    map_run_state(run.state)
}

fn public_run_completed_at(
    state: RunStateView,
    completed_at: Option<DateTime<Utc>>,
) -> Option<DateTime<Utc>> {
    match state {
        RunStateView::Pending | RunStateView::Running | RunStateView::Cancelling => None,
        RunStateView::Succeeded
        | RunStateView::Failed
        | RunStateView::Cancelled
        | RunStateView::TimedOut => completed_at,
    }
}

fn map_run_state(state: FoldRunState) -> RunStateView {
    match state {
        FoldRunState::Triggered => RunStateView::Pending,
        FoldRunState::Running => RunStateView::Running,
        FoldRunState::Succeeded => RunStateView::Succeeded,
        FoldRunState::Failed => RunStateView::Failed,
        FoldRunState::Cancelled => RunStateView::Cancelled,
    }
}

fn map_task_state(state: FoldTaskState) -> TaskStateView {
    match state {
        FoldTaskState::Planned | FoldTaskState::Blocked | FoldTaskState::RetryWait => {
            TaskStateView::Pending
        }
        FoldTaskState::Ready | FoldTaskState::Dispatched => TaskStateView::Queued,
        FoldTaskState::Running => TaskStateView::Running,
        FoldTaskState::Succeeded => TaskStateView::Succeeded,
        FoldTaskState::Failed => TaskStateView::Failed,
        FoldTaskState::Skipped => TaskStateView::Skipped,
        FoldTaskState::Cancelled => TaskStateView::Cancelled,
    }
}

fn map_output_visibility_state(state: OutputVisibilityState) -> OutputVisibilityStateView {
    match state {
        OutputVisibilityState::Pending => OutputVisibilityStateView::Pending,
        OutputVisibilityState::Visible => OutputVisibilityStateView::Visible,
        OutputVisibilityState::Failed => OutputVisibilityStateView::Failed,
    }
}

fn task_retry_attribution(task: &TaskRow) -> Option<TaskRetryAttribution> {
    if task.attempt <= 1 {
        return None;
    }

    Some(TaskRetryAttribution {
        retries: task.attempt.saturating_sub(1),
        reason: "prior_attempt_failed".to_string(),
    })
}

fn dep_resolution_str(resolution: DepResolution) -> &'static str {
    match resolution {
        DepResolution::Success => "SUCCESS",
        DepResolution::Failed => "FAILED",
        DepResolution::Skipped => "SKIPPED",
        DepResolution::Cancelled => "CANCELLED",
    }
}

fn build_skip_attribution_index(
    state: &FoldState,
    run_id: &str,
) -> HashMap<String, TaskSkipAttribution> {
    build_skip_attribution_indexes_by_run(state)
        .remove(run_id)
        .unwrap_or_default()
}

fn build_skip_attribution_indexes_by_run(
    state: &FoldState,
) -> HashMap<String, HashMap<String, TaskSkipAttribution>> {
    let mut first_causes: HashMap<(String, String), (i64, String, String, DepResolution)> =
        HashMap::new();

    for edge in state.dep_satisfaction.values() {
        let Some(resolution) = edge.resolution else {
            continue;
        };
        if matches!(resolution, DepResolution::Success) {
            continue;
        }

        let satisfied_at = edge
            .satisfied_at
            .map_or(0, |timestamp| timestamp.timestamp_millis());
        let upstream_task_key = edge.upstream_task_key.clone();
        let row_version = edge.row_version.clone();

        let replace = first_causes
            .get(&(edge.run_id.clone(), edge.downstream_task_key.clone()))
            .is_none_or(|current| {
                (
                    satisfied_at,
                    upstream_task_key.as_str(),
                    row_version.as_str(),
                ) < (current.0, current.1.as_str(), current.2.as_str())
            });

        if replace {
            first_causes.insert(
                (edge.run_id.clone(), edge.downstream_task_key.clone()),
                (satisfied_at, upstream_task_key, row_version, resolution),
            );
        }
    }

    let mut by_run: HashMap<String, HashMap<String, TaskSkipAttribution>> = HashMap::new();
    for ((run_id, downstream_task_key), (_, upstream_task_key, _, resolution)) in first_causes {
        by_run.entry(run_id).or_default().insert(
            downstream_task_key,
            TaskSkipAttribution {
                upstream_task_key,
                upstream_resolution: dep_resolution_str(resolution).to_string(),
            },
        );
    }
    by_run
}

fn task_skip_attribution(
    task: &TaskRow,
    skip_attribution_index: &HashMap<String, TaskSkipAttribution>,
) -> Option<TaskSkipAttribution> {
    if task.state != FoldTaskState::Skipped {
        return None;
    }

    skip_attribution_index.get(&task.task_key).cloned()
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

fn lineage_from_labels(labels: &HashMap<String, String>) -> (Option<String>, Option<String>) {
    let parent = labels.get(LABEL_PARENT_RUN_ID).cloned();
    let kind = labels
        .get(LABEL_RERUN_KIND)
        .and_then(|value| rerun_kind_from_label(value));
    (parent, kind)
}

fn rerun_kind_from_label(value: &str) -> Option<String> {
    match value {
        "FROM_FAILURE" | "SUBSET" => Some(value.to_string()),
        _ => None,
    }
}

fn rerun_reason_for_kind(kind: &str) -> Option<&'static str> {
    match kind {
        "FROM_FAILURE" => Some("from_failure_unsucceeded_tasks"),
        "SUBSET" => Some("subset_selection"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arco_core::lock::{DEFAULT_LOCK_TTL, DistributedLock};
    use arco_core::{MemoryBackend, Redacted, ScopedStorage, WritePrecondition};
    use bytes::Bytes;
    use chrono::{TimeZone, Utc};

    use super::{
        CancelRunDisposition, CancelRunRequest, OrchestrationStateService, RunDetail, RunListQuery,
        RunStateView, StateServiceError, TaskDetail, TaskRetryAttribution, TaskSkipAttribution,
        TaskStateView, list_runs_from_state, run_detail_from_state, task_detail_from_state,
        validate_selected_orchestration_publication,
    };
    use crate::orchestration::LedgerWriter;
    use crate::orchestration::compactor::{
        DepResolution, DepSatisfactionRow, FoldState, MicroCompactor,
        OrchestrationPublicationWitness, RunRow, RunState as FoldRunState, TaskRow,
        TaskState as FoldTaskState,
    };
    use crate::orchestration::events::{
        OrchestrationEvent, OrchestrationEventData, OutputVisibilityState, TaskDef, TaskOutcome,
        TriggerInfo,
    };
    use crate::paths::orchestration_manifest_snapshot_path;

    #[tokio::test]
    async fn selected_orchestration_publication_rejects_orphans_and_wrong_middle_events() {
        let storage = test_storage();
        let mut first = run_triggered_event(&storage, "authority-first", 1);
        let mut reviewed_middle = run_triggered_event(&storage, "authority-reviewed-middle", 2);
        let mut published_middle = run_triggered_event(&storage, "authority-published-middle", 3);
        let mut last = run_triggered_event(&storage, "authority-last", 4);
        first.event_id = "01KXAUTHORITY000000000001".to_string();
        reviewed_middle.event_id = "01KXAUTHORITY000000000002".to_string();
        published_middle.event_id = "01KXAUTHORITY000000000003".to_string();
        last.event_id = "01KXAUTHORITY000000000004".to_string();

        let ledger = LedgerWriter::new(storage.clone());
        ledger
            .append_all(vec![
                first.clone(),
                reviewed_middle.clone(),
                published_middle.clone(),
                last.clone(),
            ])
            .await
            .expect("append authority events");
        let published_events = [first.clone(), published_middle, last.clone()];
        let published_paths = published_events
            .iter()
            .map(LedgerWriter::event_path)
            .collect::<Vec<_>>();
        let published = MicroCompactor::new(storage.clone())
            .compact_events(published_paths)
            .await
            .expect("publish selected authority");
        let reviewed = OrchestrationPublicationWitness::for_events(&[first, reviewed_middle, last])
            .expect("reviewed witness");

        validate_selected_orchestration_publication(
            &MicroCompactor::new(storage.clone()),
            &published.manifest_id,
            &published.manifest_revision,
            0,
            published.delta_id.as_deref(),
            &reviewed,
        )
        .await
        .expect_err("same endpoints and count must not prove a different middle event");

        let (mut orphan, _) = MicroCompactor::new(storage.clone())
            .load_state()
            .await
            .expect("load selected manifest");
        orphan.manifest_id = "00000000000000000099".to_string();
        orphan.revision_ulid = ulid::Ulid::new().to_string();
        orphan.publication_witness = Some(reviewed);
        storage
            .put_raw(
                &orchestration_manifest_snapshot_path(&orphan.manifest_id),
                Bytes::from(serde_json::to_vec(&orphan).expect("encode orphan manifest")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("seed immutable orphan manifest");

        validate_selected_orchestration_publication(
            &MicroCompactor::new(storage.clone()),
            &orphan.manifest_id,
            &orphan.revision_ulid,
            orphan.epoch,
            None,
            orphan.publication_witness.as_ref().expect("orphan witness"),
        )
        .await
        .expect_err("unselected immutable manifest must not prove visibility");
    }

    #[tokio::test]
    async fn selected_orchestration_publication_accepts_historical_lineage_witness() {
        let storage = test_storage();
        let historical_events = vec![
            run_triggered_event(&storage, "authority-history-a", 10),
            run_triggered_event(&storage, "authority-history-b", 11),
        ];
        let historical_witness = OrchestrationPublicationWitness::for_events(&historical_events)
            .expect("historical witness");
        let ledger = LedgerWriter::new(storage.clone());
        ledger
            .append_all(historical_events.clone())
            .await
            .expect("append historical events");
        let historical = MicroCompactor::new(storage.clone())
            .compact_events(
                historical_events
                    .iter()
                    .map(LedgerWriter::event_path)
                    .collect(),
            )
            .await
            .expect("publish historical manifest");

        let successor = run_triggered_event(&storage, "authority-successor", 12);
        ledger
            .append(successor.clone())
            .await
            .expect("append successor");
        MicroCompactor::new(storage.clone())
            .compact_events(vec![LedgerWriter::event_path(&successor)])
            .await
            .expect("publish successor manifest");

        validate_selected_orchestration_publication(
            &MicroCompactor::new(storage.clone()),
            &historical.manifest_id,
            &historical.manifest_revision,
            0,
            historical.delta_id.as_deref(),
            &historical_witness,
        )
        .await
        .expect("selected historical manifest remains valid through exact lineage");
    }

    #[test]
    fn run_detail_from_projection_maps_cancel_requested_to_cancelling() {
        let mut state = FoldState::new();
        state.runs.insert(
            "run-cancel".to_string(),
            run_row("run-cancel", FoldRunState::Running, 1, 1_000, None, true),
        );
        state.tasks.insert(
            ("run-cancel".to_string(), "extract".to_string()),
            task_row("run-cancel", "extract", FoldTaskState::Running, 1),
        );

        let detail = run_detail_from_state(&state, "run-cancel");

        assert_eq!(
            detail,
            Some(RunDetail {
                run_id: "run-cancel".to_string(),
                plan_id: "plan-run-cancel".to_string(),
                state: RunStateView::Cancelling,
                created_at: ts(1_000),
                started_at: Some(ts(1_100)),
                completed_at: None,
                tasks: vec![super::TaskSummary {
                    requires_visible_output: false,
                    task_key: "extract".to_string(),
                    asset_key: Some("asset.extract".to_string()),
                    state: TaskStateView::Running,
                    attempt: 1,
                    started_at: Some(ts(1_100)),
                    completed_at: None,
                    error_message: None,
                    execution_lineage_ref: None,
                    delta_table: None,
                    delta_version: None,
                    delta_partition: None,
                    retry_attribution: None,
                    skip_attribution: None,
                    output_visibility_state: None,
                    published_at: None,
                    publish_error: None,
                }],
                task_counts: super::TaskCounts {
                    total: 1,
                    pending: 0,
                    queued: 0,
                    running: 1,
                    succeeded: 0,
                    failed: 0,
                    skipped: 0,
                    cancelled: 0,
                },
                labels: HashMap::new(),
                parent_run_id: None,
                rerun_kind: None,
                rerun_reason: None,
            })
        );
    }

    #[test]
    fn run_list_from_projection_sorts_newest_first_and_filters_state() {
        let mut state = FoldState::new();
        state.runs.insert(
            "run-old".to_string(),
            run_row("run-old", FoldRunState::Triggered, 0, 1_000, None, false),
        );
        state.runs.insert(
            "run-output-pending".to_string(),
            run_row(
                "run-output-pending",
                FoldRunState::Succeeded,
                1,
                2_000,
                Some(2_500),
                false,
            ),
        );
        state.tasks.insert(
            ("run-output-pending".to_string(), "publish".to_string()),
            required_output_task(
                "run-output-pending",
                "publish",
                OutputVisibilityState::Pending,
            ),
        );
        state.runs.insert(
            "run-new".to_string(),
            run_row("run-new", FoldRunState::Running, 1, 3_000, None, false),
        );
        state.tasks.insert(
            ("run-new".to_string(), "extract".to_string()),
            task_row("run-new", "extract", FoldTaskState::Running, 1),
        );

        let page = list_runs_from_state(
            &state,
            &RunListQuery {
                limit: 10,
                cursor: None,
                state: Some(RunStateView::Running),
            },
        );

        assert_eq!(page.next_cursor, None);
        assert_eq!(
            page.runs
                .iter()
                .map(|run| (run.run_id.as_str(), run.state, run.completed_at))
                .collect::<Vec<_>>(),
            vec![
                ("run-new", RunStateView::Running, None),
                ("run-output-pending", RunStateView::Running, None),
            ]
        );
    }

    #[test]
    fn run_list_cursor_is_stable_when_newer_runs_are_inserted_between_pages() {
        let mut state = FoldState::new();
        state.runs.insert(
            "run-old".to_string(),
            run_row("run-old", FoldRunState::Triggered, 0, 1_000, None, false),
        );
        state.runs.insert(
            "run-mid".to_string(),
            run_row("run-mid", FoldRunState::Running, 1, 2_000, None, false),
        );
        state.runs.insert(
            "run-new".to_string(),
            run_row("run-new", FoldRunState::Running, 1, 3_000, None, false),
        );

        let first_page = list_runs_from_state(
            &state,
            &RunListQuery {
                limit: 1,
                cursor: None,
                state: None,
            },
        );
        assert_eq!(first_page.runs[0].run_id, "run-new");

        state.runs.insert(
            "run-later".to_string(),
            run_row("run-later", FoldRunState::Running, 1, 4_000, None, false),
        );

        let second_page = list_runs_from_state(
            &state,
            &RunListQuery {
                limit: 1,
                cursor: first_page.next_cursor,
                state: None,
            },
        );

        assert_eq!(
            second_page.runs[0].run_id, "run-mid",
            "cursor should resume after the previous page's last row, not after a shifted offset"
        );
    }

    #[test]
    fn run_detail_includes_retry_and_skip_attribution() {
        let mut state = FoldState::new();
        state.runs.insert(
            "run-attribution".to_string(),
            run_row(
                "run-attribution",
                FoldRunState::Failed,
                3,
                4_000,
                Some(4_500),
                false,
            ),
        );
        state.tasks.insert(
            ("run-attribution".to_string(), "retry".to_string()),
            task_row("run-attribution", "retry", FoldTaskState::Failed, 3),
        );
        state.tasks.insert(
            ("run-attribution".to_string(), "upstream-a".to_string()),
            task_row("run-attribution", "upstream-a", FoldTaskState::Failed, 1),
        );
        state.tasks.insert(
            ("run-attribution".to_string(), "skipped".to_string()),
            task_row("run-attribution", "skipped", FoldTaskState::Skipped, 1),
        );
        state.dep_satisfaction.insert(
            (
                "run-attribution".to_string(),
                "upstream-b".to_string(),
                "skipped".to_string(),
            ),
            dep_row(
                "run-attribution",
                "upstream-b",
                "skipped",
                DepResolution::Skipped,
                Some(4_200),
                "02",
            ),
        );
        state.dep_satisfaction.insert(
            (
                "run-attribution".to_string(),
                "upstream-a".to_string(),
                "skipped".to_string(),
            ),
            dep_row(
                "run-attribution",
                "upstream-a",
                "skipped",
                DepResolution::Failed,
                Some(4_100),
                "03",
            ),
        );
        state.dep_satisfaction.insert(
            (
                "run-attribution".to_string(),
                "upstream-c".to_string(),
                "skipped".to_string(),
            ),
            dep_row(
                "run-attribution",
                "upstream-c",
                "skipped",
                DepResolution::Success,
                Some(4_000),
                "01",
            ),
        );

        let detail = run_detail_from_state(&state, "run-attribution").unwrap();
        let retry = detail
            .tasks
            .iter()
            .find(|task| task.task_key == "retry")
            .unwrap();
        let skipped = detail
            .tasks
            .iter()
            .find(|task| task.task_key == "skipped")
            .unwrap();

        assert_eq!(
            retry.retry_attribution,
            Some(TaskRetryAttribution {
                retries: 2,
                reason: "prior_attempt_failed".to_string(),
            })
        );
        assert_eq!(
            skipped.skip_attribution,
            Some(TaskSkipAttribution {
                upstream_task_key: "upstream-a".to_string(),
                upstream_resolution: "FAILED".to_string(),
            })
        );
    }

    #[test]
    fn run_detail_maps_failed_required_output_to_failed() {
        let mut state = FoldState::new();
        state.runs.insert(
            "run-output-failed".to_string(),
            run_row(
                "run-output-failed",
                FoldRunState::Succeeded,
                1,
                4_000,
                Some(4_500),
                false,
            ),
        );
        state.tasks.insert(
            ("run-output-failed".to_string(), "publish".to_string()),
            required_output_task(
                "run-output-failed",
                "publish",
                OutputVisibilityState::Failed,
            ),
        );

        let detail = run_detail_from_state(&state, "run-output-failed").unwrap();

        assert_eq!(detail.state, RunStateView::Failed);
        assert_eq!(detail.completed_at, Some(ts(4_500)));
    }

    #[test]
    fn task_detail_lookup_requires_run_id_and_task_key() {
        let mut state = FoldState::new();
        state.runs.insert(
            "run-a".to_string(),
            run_row("run-a", FoldRunState::Failed, 1, 1_000, Some(1_500), false),
        );
        state.tasks.insert(
            ("run-a".to_string(), "extract".to_string()),
            task_row("run-a", "extract", FoldTaskState::Failed, 1),
        );
        state.runs.insert(
            "run-b".to_string(),
            run_row(
                "run-b",
                FoldRunState::Succeeded,
                1,
                2_000,
                Some(2_500),
                false,
            ),
        );
        state.tasks.insert(
            ("run-b".to_string(), "extract".to_string()),
            task_row("run-b", "extract", FoldTaskState::Succeeded, 2),
        );

        let detail = task_detail_from_state(&state, "run-b", "extract");

        assert_eq!(
            detail,
            Some(TaskDetail {
                run_id: "run-b".to_string(),
                task_key: "extract".to_string(),
                asset_key: Some("asset.extract".to_string()),
                partition_key: None,
                state: TaskStateView::Succeeded,
                attempt: 2,
                attempt_id: Some("attempt-run-b-extract-2".to_string()),
                started_at: Some(ts(2_100)),
                completed_at: Some(ts(2_400)),
                error_message: None,
                deps_total: 0,
                deps_satisfied_count: 0,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                last_heartbeat_at: Some(ts(2_150)),
                ready_at: Some(ts(2_050)),
                requires_visible_output: false,
                materialization_id: None,
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                delta_table: None,
                delta_version: None,
                delta_partition: None,
                execution_lineage_ref: None,
            })
        );
        assert_eq!(
            task_detail_from_state(&state, "missing-run", "extract"),
            None
        );
    }

    #[tokio::test]
    async fn state_service_load_snapshot_reads_compacted_projection() {
        let storage = test_storage();
        let manifest = seed_events(&storage, active_run_events(&storage, "run-visible")).await;
        let service = OrchestrationStateService::new(storage);

        let snapshot = service.load_snapshot().await.expect("load snapshot");

        assert_eq!(snapshot.manifest_id, manifest.manifest_id);
        assert_eq!(snapshot.manifest_revision, manifest.revision_ulid);
        assert_eq!(snapshot.runs.len(), 1);
        assert_eq!(snapshot.runs[0].run_id, "run-visible");

        let run = service
            .get_run("run-visible")
            .await
            .expect("get run")
            .expect("run exists");
        assert_eq!(run.state, RunStateView::Running);

        let page = service
            .list_runs(RunListQuery {
                limit: 10,
                cursor: None,
                state: Some(RunStateView::Running),
            })
            .await
            .expect("list runs");
        assert_eq!(page.runs.len(), 1);
        assert_eq!(page.runs[0].run_id, "run-visible");

        let task = service
            .get_task("run-visible", "extract")
            .await
            .expect("get task")
            .expect("task exists");
        assert_eq!(task.state, TaskStateView::Queued);
    }

    #[tokio::test]
    async fn state_service_cancel_before_start_keeps_dispatched_task_cancelled() {
        let storage = test_storage();
        let run_id = "run-cancel-before-start";
        let attempt_id = attempt_id(run_id, "extract", 1);
        let mut events = active_run_events(&storage, run_id);
        events.push(dispatch_requested_event(
            &storage,
            run_id,
            "extract",
            1,
            &attempt_id,
            3,
        ));
        events.push(run_cancel_requested_event(
            &storage,
            run_id,
            Some("operator_requested"),
            4,
        ));
        events.push(task_started_event(
            &storage,
            run_id,
            "extract",
            1,
            &attempt_id,
            5,
        ));
        seed_events(&storage, events).await;
        let service = OrchestrationStateService::new(storage);

        let task = service
            .get_task(run_id, "extract")
            .await
            .expect("get task")
            .expect("task exists");
        assert_eq!(task.state, TaskStateView::Cancelled);
        assert_eq!(task.attempt, 1);
        assert_eq!(task.attempt_id.as_deref(), Some(attempt_id.as_str()));
        assert_eq!(task.started_at, None);

        let run = service
            .get_run(run_id)
            .await
            .expect("get run")
            .expect("run exists");
        assert_eq!(run.state, RunStateView::Cancelled);
        assert_eq!(run.task_counts.cancelled, 1);
        assert_eq!(run.task_counts.running, 0);
    }

    #[tokio::test]
    async fn state_service_stale_finish_events_do_not_overwrite_succeeded_task() {
        let storage = test_storage();
        let run_id = "run-stale-finish";
        let attempt_1_id = attempt_id(run_id, "extract", 1);
        let attempt_2_id = attempt_id(run_id, "extract", 2);
        let mut events = active_run_events(&storage, run_id);
        events.push(task_started_event(
            &storage,
            run_id,
            "extract",
            1,
            &attempt_1_id,
            3,
        ));
        events.push(task_started_event(
            &storage,
            run_id,
            "extract",
            2,
            &attempt_2_id,
            4,
        ));
        events.push(task_finished_event(
            &storage,
            run_id,
            "extract",
            2,
            &attempt_2_id,
            5,
        ));
        events.push(task_finished_event_with_outcome(
            &storage,
            run_id,
            "extract",
            1,
            &attempt_1_id,
            TaskOutcome::Failed,
            6,
        ));
        events.push(task_finished_event_with_outcome_and_idempotency_key(
            &storage,
            run_id,
            "extract",
            2,
            &attempt_2_id,
            TaskOutcome::Failed,
            "late-conflicting-finish:run-stale-finish:extract:2",
            7,
        ));
        seed_events(&storage, events).await;
        let service = OrchestrationStateService::new(storage);

        let task = service
            .get_task(run_id, "extract")
            .await
            .expect("get task")
            .expect("task exists");
        assert_eq!(task.state, TaskStateView::Succeeded);
        assert_eq!(task.attempt, 2);
        assert_eq!(task.attempt_id.as_deref(), Some(attempt_2_id.as_str()));
        assert_eq!(task.completed_at, Some(ts(10_005)));
        assert_eq!(task.error_message, None);

        let run = service
            .get_run(run_id)
            .await
            .expect("get run")
            .expect("run exists");
        assert_eq!(run.state, RunStateView::Succeeded);
        assert_eq!(run.task_counts.succeeded, 1);
        assert_eq!(run.task_counts.failed, 0);
    }

    #[tokio::test]
    async fn state_service_get_task_scopes_same_task_key_by_run_id() {
        let storage = test_storage();
        let mut events = terminal_run_events(&storage, "run-same-key-a");
        events.extend(active_run_events(&storage, "run-same-key-b"));
        seed_events(&storage, events).await;
        let service = OrchestrationStateService::new(storage);

        let run_a_task = service
            .get_task("run-same-key-a", "extract")
            .await
            .expect("get run a task")
            .expect("run a task exists");
        let run_b_task = service
            .get_task("run-same-key-b", "extract")
            .await
            .expect("get run b task")
            .expect("run b task exists");

        assert_eq!(run_a_task.run_id, "run-same-key-a");
        assert_eq!(run_a_task.state, TaskStateView::Succeeded);
        assert_eq!(run_b_task.run_id, "run-same-key-b");
        assert_eq!(run_b_task.state, TaskStateView::Queued);
    }

    #[tokio::test]
    async fn state_service_cancel_run_appends_visible_cancel_event() {
        let storage = test_storage();
        seed_events(&storage, active_run_events(&storage, "run-cancel-visible")).await;
        let service = OrchestrationStateService::new(storage.clone());
        let before_count = ledger_event_count(&storage).await;

        let outcome = service
            .cancel_run(CancelRunRequest {
                run_id: "run-cancel-visible".to_string(),
                reason: Some("operator_requested".to_string()),
                requested_by: "operator@example.com".to_string(),
            })
            .await
            .expect("cancel run");

        assert_eq!(outcome.disposition, CancelRunDisposition::Requested);
        assert_eq!(outcome.run_id, "run-cancel-visible");
        assert_eq!(outcome.state, RunStateView::Cancelled);
        assert_eq!(ledger_event_count(&storage).await, before_count + 1);

        let run = service
            .get_run("run-cancel-visible")
            .await
            .expect("get run")
            .expect("run exists");
        assert_eq!(run.state, RunStateView::Cancelled);
    }

    #[tokio::test]
    async fn state_service_refuses_to_cancel_a_run_awaiting_publication() {
        use crate::orchestration::dependency_release::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;

        let storage = test_storage();
        let run_id = "run-awaiting-publication";
        let attempt_id = attempt_id(run_id, "extract", 1);
        let mut triggered = run_triggered_event(&storage, run_id, 1);
        triggered
            .fold_capabilities
            .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
        seed_events(
            &storage,
            vec![
                triggered,
                plan_created_event(
                    &storage,
                    run_id,
                    vec![required_output_task_def("extract", vec![])],
                    2,
                ),
                task_started_event(&storage, run_id, "extract", 1, &attempt_id, 3),
                // Computation succeeded; the output is not yet verified.
                task_finished_event(&storage, run_id, "extract", 1, &attempt_id, 4),
            ],
        )
        .await;
        let service = OrchestrationStateService::new(storage.clone());
        let before_count = ledger_event_count(&storage).await;

        let error = service
            .cancel_run(CancelRunRequest {
                run_id: run_id.to_string(),
                reason: Some("operator_requested".to_string()),
                requested_by: "operator@example.com".to_string(),
            })
            .await
            .expect_err("a run awaiting publication is not cancellable");

        assert!(
            matches!(&error, StateServiceError::AwaitingPublication { run_id: id } if id == run_id),
            "{error:?}"
        );
        assert_eq!(ledger_event_count(&storage).await, before_count);
        let run = service
            .get_run(run_id)
            .await
            .expect("get run")
            .expect("run exists");
        assert_eq!(run.state, RunStateView::Running);
    }

    /// A replay sorted by event ID can fold a bound run's plan and finished
    /// task before its `RunTriggered`. The run is created awaiting
    /// publication, not finished, so cancellation is refused with the typed
    /// outcome and a rejected verification fails it everywhere.
    #[tokio::test]
    async fn late_triggered_run_awaiting_publication_is_refused_then_fails_on_rejection() {
        use crate::orchestration::compactor::RunState as FoldRunState;
        use crate::orchestration::dependency_release::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;
        use crate::orchestration::events::OutputVisibilityState;

        let storage = test_storage();
        let run_id = "run-late-trigger";
        let attempt_id = attempt_id(run_id, "extract", 1);
        // Event IDs follow the offsets, so the trigger sorts after the task.
        let mut triggered = run_triggered_event(&storage, run_id, 10);
        triggered
            .fold_capabilities
            .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
        seed_events(
            &storage,
            vec![
                plan_created_event(
                    &storage,
                    run_id,
                    vec![required_output_task_def("extract", vec![])],
                    2,
                ),
                task_started_event(&storage, run_id, "extract", 1, &attempt_id, 3),
                task_finished_event(&storage, run_id, "extract", 1, &attempt_id, 4),
                triggered,
            ],
        )
        .await;
        let service = OrchestrationStateService::new(storage.clone());
        let (_, folded) = service.load_state().await.expect("load state");
        assert_eq!(folded.runs[run_id].state, FoldRunState::Running);
        assert!(folded.run_awaits_publication(run_id));

        let before_count = ledger_event_count(&storage).await;
        let error = service
            .cancel_run(CancelRunRequest {
                run_id: run_id.to_string(),
                reason: None,
                requested_by: "operator@example.com".to_string(),
            })
            .await
            .expect_err("a run awaiting publication is not cancellable");
        assert!(
            matches!(&error, StateServiceError::AwaitingPublication { run_id: id } if id == run_id),
            "{error:?}"
        );
        assert_eq!(ledger_event_count(&storage).await, before_count);

        seed_events(
            &storage,
            vec![event(
                &storage,
                OrchestrationEventData::TaskOutputVisibilityChanged {
                    run_id: run_id.to_string(),
                    task_key: "extract".to_string(),
                    attempt: 1,
                    attempt_id: attempt_id.clone(),
                    visibility_state: OutputVisibilityState::Failed,
                    published_at: None,
                    publish_error: Some("publication checksum mismatch".to_string()),
                    publication: None,
                },
                11,
            )],
        )
        .await;
        let (_, folded) = service.load_state().await.expect("load state");
        assert_eq!(folded.runs[run_id].state, FoldRunState::Failed);
        let statuses: Vec<_> = folded
            .catalog_run_index
            .values()
            .filter(|row| row.run_id == run_id)
            .map(|row| row.run_status)
            .collect();
        assert!(!statuses.is_empty());
        assert!(
            statuses
                .iter()
                .all(|status| *status == FoldRunState::Failed)
        );
        let run = service
            .get_run(run_id)
            .await
            .expect("get run")
            .expect("run");
        assert_eq!(run.state, RunStateView::Failed);
    }

    /// A replay sorted by event ID can fold a bound plan and its upstream's
    /// successful completion before the run's `RunTriggered`. The plan carries
    /// the binding, so the dependent stays held and no materialization is
    /// recorded until owner verification, which then releases or skips it.
    #[tokio::test]
    async fn late_triggered_bound_plan_holds_its_dependent_until_verification() {
        use crate::orchestration::compactor::{RunState as FoldRunState, TaskState};
        use crate::orchestration::dependency_release::{
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1, UPSTREAM_OUTPUT_UNVERIFIED,
        };

        for verdict in [
            OutputVisibilityState::Visible,
            OutputVisibilityState::Failed,
        ] {
            let storage = test_storage();
            let run_id = "run-late-plan";
            let partition = "2026-12-06";
            let attempt_id = attempt_id(run_id, "up", 1);
            let partitioned = |key: &str, depends_on: Vec<&str>| TaskDef {
                partition_key: Some(partition.to_string()),
                ..required_output_task_def(key, depends_on)
            };
            let mut plan = plan_created_event(
                &storage,
                run_id,
                vec![partitioned("up", vec![]), partitioned("down", vec!["up"])],
                2,
            );
            plan.fold_capabilities
                .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
            let mut finished = task_finished_event(&storage, run_id, "up", 1, &attempt_id, 4);
            if let OrchestrationEventData::TaskFinished { partition_key, .. } = &mut finished.data {
                *partition_key = Some(partition.to_string());
            }
            // Event IDs follow the offsets, so the trigger sorts last.
            let mut triggered = run_triggered_event(&storage, run_id, 10);
            triggered
                .fold_capabilities
                .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
            seed_events(
                &storage,
                vec![
                    plan,
                    task_started_event(&storage, run_id, "up", 1, &attempt_id, 3),
                    finished,
                    triggered,
                ],
            )
            .await;
            let service = OrchestrationStateService::new(storage.clone());
            let (_, folded) = service.load_state().await.expect("load state");
            let key = |task: &str| (run_id.to_string(), task.to_string());
            let materialization = |folded: &FoldState| {
                folded
                    .partition_status
                    .get(&("asset.up".to_string(), partition.to_string()))
                    .and_then(|row| row.last_materialization_run_id.clone())
            };
            assert_eq!(folded.tasks[&key("up")].state, TaskState::Succeeded);
            assert_eq!(folded.tasks[&key("down")].state, TaskState::Blocked);
            assert!(folded.ready_tasks().is_empty());
            assert_eq!(
                folded.partition_status[&("asset.up".to_string(), partition.to_string())]
                    .last_attempt_outcome,
                Some(TaskOutcome::Succeeded)
            );
            assert_eq!(materialization(&folded), None);
            assert_eq!(folded.runs[run_id].state, FoldRunState::Running);

            seed_events(
                &storage,
                vec![event(
                    &storage,
                    OrchestrationEventData::TaskOutputVisibilityChanged {
                        run_id: run_id.to_string(),
                        task_key: "up".to_string(),
                        attempt: 1,
                        attempt_id: attempt_id.clone(),
                        visibility_state: verdict,
                        published_at: None,
                        publish_error: (verdict == OutputVisibilityState::Failed)
                            .then(|| "publication checksum mismatch".to_string()),
                        publication: None,
                    },
                    11,
                )],
            )
            .await;
            let (_, folded) = service.load_state().await.expect("load state");
            let down = &folded.tasks[&key("down")];
            if verdict == OutputVisibilityState::Visible {
                assert_eq!(down.state, TaskState::Ready);
                assert_eq!(materialization(&folded).as_deref(), Some(run_id));
                assert_eq!(folded.runs[run_id].state, FoldRunState::Running);
            } else {
                assert_eq!(down.state, TaskState::Skipped);
                assert!(
                    down.error_message
                        .as_deref()
                        .is_some_and(|reason| reason.starts_with(UPSTREAM_OUTPUT_UNVERIFIED)),
                    "{down:?}"
                );
                assert_eq!(materialization(&folded), None);
                assert_eq!(folded.runs[run_id].state, FoldRunState::Failed);
                assert!(
                    folded
                        .catalog_run_index
                        .values()
                        .filter(|row| row.run_id == run_id)
                        .all(|row| row.run_status == FoldRunState::Failed)
                );
            }
        }
    }

    /// The same bound history compacted with its `RunTriggered` first and with
    /// it last (after the output's verification), each batch reloaded from the
    /// persisted projection, records identical partition rows, so freshness
    /// detects a code change the same way, and finishes the run at the same
    /// time.
    #[tokio::test]
    async fn fold_order_does_not_change_materialization_after_reload() {
        use crate::orchestration::compactor::RunState as FoldRunState;
        use crate::orchestration::controllers::partition_status::{
            FreshnessPolicy, StalenessReason, compute_staleness,
        };
        use crate::orchestration::dependency_release::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;

        let template = test_storage();
        let run_id = "run-fold-order";
        let partition = "2026-12-06";
        let attempt_id = attempt_id(run_id, "leaf", 1);
        let bind = |event: &mut OrchestrationEvent| {
            event
                .fold_capabilities
                .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
        };
        let mut trigger = run_triggered_event(&template, run_id, 12);
        bind(&mut trigger);
        if let OrchestrationEventData::RunTriggered { code_version, .. } = &mut trigger.data {
            *code_version = Some("code-v1".to_string());
        }
        let mut plan = plan_created_event(
            &template,
            run_id,
            vec![TaskDef {
                partition_key: Some(partition.to_string()),
                ..required_output_task_def("leaf", vec![])
            }],
            2,
        );
        bind(&mut plan);
        let started = task_started_event(&template, run_id, "leaf", 1, &attempt_id, 3);
        let mut finished = task_finished_event(&template, run_id, "leaf", 1, &attempt_id, 4);
        if let OrchestrationEventData::TaskFinished {
            partition_key,
            code_version,
            ..
        } = &mut finished.data
        {
            // The server stamps a completion with its run's code version.
            *partition_key = Some(partition.to_string());
            *code_version = Some("code-v1".to_string());
        }
        let mut verified = event(
            &template,
            OrchestrationEventData::TaskOutputVisibilityChanged {
                run_id: run_id.to_string(),
                task_key: "leaf".to_string(),
                attempt: 1,
                attempt_id: attempt_id.clone(),
                visibility_state: OutputVisibilityState::Visible,
                published_at: None,
                publish_error: None,
                publication: None,
            },
            11,
        );
        let verified_at = verified.timestamp;
        if let OrchestrationEventData::TaskOutputVisibilityChanged { published_at, .. } =
            &mut verified.data
        {
            *published_at = Some(verified_at);
        }
        let task_batch = vec![plan, started, finished];

        let mut folded = Vec::new();
        for batches in [
            vec![
                vec![trigger.clone()],
                task_batch.clone(),
                vec![verified.clone()],
            ],
            vec![
                task_batch.clone(),
                vec![verified.clone()],
                vec![trigger.clone()],
            ],
        ] {
            let storage = test_storage();
            for batch in batches {
                seed_events(&storage, batch).await;
            }
            let (_, state) = OrchestrationStateService::new(storage)
                .load_state()
                .await
                .expect("load state");
            folded.push(state);
        }
        let [first, last] = folded.as_slice() else {
            panic!("two fold orders");
        };

        let key = ("asset.leaf".to_string(), partition.to_string());
        assert_eq!(
            first.partition_status[&key]
                .last_materialization_code_version
                .as_deref(),
            Some("code-v1")
        );
        assert_eq!(last.partition_status, first.partition_status);
        for state in [first, last] {
            assert_eq!(state.runs[run_id].state, FoldRunState::Succeeded);
        }
        assert_eq!(
            last.runs[run_id].completed_at,
            first.runs[run_id].completed_at
        );

        let policy = FreshnessPolicy {
            maximum_lag_minutes: u32::MAX,
        };
        for state in [first, last] {
            let row = &state.partition_status[&key];
            assert_eq!(
                compute_staleness(row, &policy, Some("code-v2"), verified_at).reason,
                Some(StalenessReason::CodeChanged)
            );
            assert!(!compute_staleness(row, &policy, Some("code-v1"), verified_at).is_stale);
        }
    }

    /// A backfill cancel requests cancellation of children that still have
    /// work to stop and skips children that only await publication. That holds
    /// both for a child the sweep's snapshot already shows as finished and for
    /// one whose last task finishes between the snapshot and the compaction
    /// lock, which `cancel_run` refuses with `AwaitingPublication`.
    #[tokio::test]
    async fn backfill_cancel_skips_children_awaiting_publication() {
        use crate::orchestration::compactor::fold::{BackfillChunkRow, BackfillRow};
        use crate::orchestration::dependency_release::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;
        use crate::orchestration::events::{BackfillState, ChunkState, PartitionSelector};

        let storage = test_storage();
        let bound_run = |run_id: &str, offset: i64| {
            let mut triggered = run_triggered_event(&storage, run_id, offset);
            triggered
                .fold_capabilities
                .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
            let mut plan = plan_created_event(
                &storage,
                run_id,
                vec![required_output_task_def("extract", vec![])],
                offset + 1,
            );
            plan.fold_capabilities
                .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
            let attempt = attempt_id(run_id, "extract", 1);
            vec![
                triggered,
                plan,
                task_started_event(&storage, run_id, "extract", 1, &attempt, offset + 2),
            ]
        };
        // `child-retry` awaits a retry; `child-published` finished computing
        // and awaits publication; `child-racing` is still executing.
        let mut events = bound_run("child-retry", 10);
        events.push(task_finished_event_with_outcome(
            &storage,
            "child-retry",
            "extract",
            1,
            &attempt_id("child-retry", "extract", 1),
            TaskOutcome::Failed,
            13,
        ));
        events.extend(bound_run("child-published", 20));
        events.push(task_finished_event(
            &storage,
            "child-published",
            "extract",
            1,
            &attempt_id("child-published", "extract", 1),
            23,
        ));
        events.extend(bound_run("child-racing", 30));
        seed_events(&storage, events).await;
        let service = OrchestrationStateService::new(storage.clone());
        let (_, mut snapshot) = service.load_state().await.expect("load state");
        assert_eq!(
            snapshot.tasks[&("child-retry".to_string(), "extract".to_string())].state,
            FoldTaskState::RetryWait
        );
        assert!(snapshot.run_awaits_publication("child-published"));
        assert_eq!(
            snapshot.tasks[&("child-racing".to_string(), "extract".to_string())].state,
            FoldTaskState::Running
        );

        // The sweep's snapshot: a cancelled backfill with one chunk per child.
        snapshot.backfills.insert(
            "bf".to_string(),
            BackfillRow {
                tenant_id: "tenant".to_string(),
                workspace_id: "workspace".to_string(),
                backfill_id: "bf".to_string(),
                asset_selection: vec!["asset.extract".to_string()],
                code_version: None,
                partition_selector: PartitionSelector::Explicit {
                    partition_keys: vec!["a".to_string(), "b".to_string(), "c".to_string()],
                },
                chunk_size: 1,
                max_concurrent_runs: 3,
                state: BackfillState::Cancelled,
                state_version: 2,
                total_partitions: 3,
                planned_chunks: 3,
                completed_chunks: 0,
                failed_chunks: 0,
                parent_backfill_id: None,
                created_at: ts(10_000),
                row_version: "bf".to_string(),
            },
        );
        for (index, child) in ["child-retry", "child-published", "child-racing"]
            .into_iter()
            .enumerate()
        {
            let index = u32::try_from(index).expect("index");
            snapshot.backfill_chunks.insert(
                format!("bf:{index}"),
                BackfillChunkRow {
                    tenant_id: "tenant".to_string(),
                    workspace_id: "workspace".to_string(),
                    chunk_id: format!("bf:{index}"),
                    backfill_id: "bf".to_string(),
                    chunk_index: index,
                    partition_keys: vec![format!("p{index}")],
                    run_key: format!("backfill:bf:chunk:{index}"),
                    run_id: Some(child.to_string()),
                    state: ChunkState::Running,
                    row_version: format!("chunk-{index}"),
                },
            );
        }

        // Between the snapshot and the lock, the racing child's last task
        // finishes; its output now awaits publication.
        seed_events(
            &storage,
            vec![task_finished_event(
                &storage,
                "child-racing",
                "extract",
                1,
                &attempt_id("child-racing", "extract", 1),
                33,
            )],
        )
        .await;
        let before = ledger_event_count(&storage).await;

        let requested = service
            .cancel_backfill_children(&snapshot, Some("bf"), "operator@example.com")
            .await
            .expect("children awaiting publication are skipped, not errors");

        assert_eq!(requested, 1);
        assert_eq!(ledger_event_count(&storage).await, before + 1);
        let (_, folded) = service.load_state().await.expect("load state");
        assert!(folded.runs["child-retry"].cancel_requested);
        assert_eq!(folded.runs["child-retry"].state, FoldRunState::Cancelled);
        for child in ["child-published", "child-racing"] {
            assert!(!folded.runs[child].cancel_requested, "{child}");
            assert_eq!(folded.runs[child].state, FoldRunState::Running, "{child}");
            assert!(folded.run_awaits_publication(child), "{child}");
        }
    }

    #[tokio::test]
    async fn state_service_cancel_run_is_idempotent_when_cancel_already_requested() {
        let storage = test_storage();
        seed_events(
            &storage,
            running_cancel_requested_run_events(&storage, "run-cancel-idempotent"),
        )
        .await;
        let service = OrchestrationStateService::new(storage.clone());
        let before_count = ledger_event_count(&storage).await;

        let outcome = service
            .cancel_run(CancelRunRequest {
                run_id: "run-cancel-idempotent".to_string(),
                reason: Some("duplicate_request".to_string()),
                requested_by: "operator@example.com".to_string(),
            })
            .await
            .expect("cancel run");

        assert_eq!(outcome.disposition, CancelRunDisposition::AlreadyRequested);
        assert_eq!(outcome.state, RunStateView::Cancelling);
        assert_eq!(ledger_event_count(&storage).await, before_count);
    }

    #[tokio::test]
    async fn state_service_cancel_run_is_idempotent_after_cancel_reaches_terminal_state() {
        let storage = test_storage();
        seed_events(&storage, active_run_events(&storage, "run-cancel-terminal")).await;
        let service = OrchestrationStateService::new(storage.clone());
        let first_count = ledger_event_count(&storage).await;

        let first = service
            .cancel_run(CancelRunRequest {
                run_id: "run-cancel-terminal".to_string(),
                reason: Some("operator_requested".to_string()),
                requested_by: "operator@example.com".to_string(),
            })
            .await
            .expect("first cancel");
        assert_eq!(first.disposition, CancelRunDisposition::Requested);
        assert_eq!(first.state, RunStateView::Cancelled);
        assert_eq!(ledger_event_count(&storage).await, first_count + 1);

        let second_count = ledger_event_count(&storage).await;
        let second = service
            .cancel_run(CancelRunRequest {
                run_id: "run-cancel-terminal".to_string(),
                reason: Some("duplicate_request".to_string()),
                requested_by: "operator@example.com".to_string(),
            })
            .await
            .expect("second cancel should be idempotent");

        assert_eq!(second.disposition, CancelRunDisposition::AlreadyRequested);
        assert_eq!(second.state, RunStateView::Cancelled);
        assert_eq!(ledger_event_count(&storage).await, second_count);
    }

    #[tokio::test]
    async fn state_service_cancel_run_observes_terminal_state_after_lock_wait() {
        let storage = test_storage();
        seed_events(&storage, active_run_events(&storage, "run-lock-race")).await;
        let lock_path = crate::orchestration_compaction_lock_path();
        let lock = DistributedLock::new(storage.backend().clone(), lock_path);
        let guard = lock
            .acquire(DEFAULT_LOCK_TTL, 10)
            .await
            .expect("hold compaction lock");

        let terminal_events = terminal_task_transition_events(&storage, "run-lock-race", 3);
        append_events_and_compact_with_guard(&storage, terminal_events, &guard, lock_path).await;
        let terminal_event_count = ledger_event_count(&storage).await;
        guard.release().await.expect("release compaction lock");

        let error = OrchestrationStateService::new(storage.clone())
            .cancel_run(CancelRunRequest {
                run_id: "run-lock-race".to_string(),
                reason: Some("stale_request".to_string()),
                requested_by: "operator@example.com".to_string(),
            })
            .await
            .expect_err("cancel should observe terminal state before appending");

        assert!(matches!(
            error,
            StateServiceError::TerminalRun {
                run_id,
                state: RunStateView::Succeeded,
            } if run_id == "run-lock-race"
        ));
        assert_eq!(
            ledger_event_count(&storage).await,
            terminal_event_count,
            "cancel request must not append after terminal state wins the lock"
        );
    }

    #[tokio::test]
    async fn state_service_cancel_run_rejects_terminal_run() {
        let storage = test_storage();
        seed_events(&storage, terminal_run_events(&storage, "run-terminal")).await;
        let service = OrchestrationStateService::new(storage);

        let error = service
            .cancel_run(CancelRunRequest {
                run_id: "run-terminal".to_string(),
                reason: Some("too_late".to_string()),
                requested_by: "operator@example.com".to_string(),
            })
            .await
            .expect_err("terminal run should reject cancellation");

        assert!(matches!(
            error,
            StateServiceError::TerminalRun {
                run_id,
                state: RunStateView::Succeeded,
            } if run_id == "run-terminal"
        ));
    }

    #[tokio::test]
    async fn state_service_cancel_run_reports_internal_terminal_state_for_output_pending_run() {
        let storage = test_storage();
        let run_id = "run-output-pending-terminal";
        let attempt_id = attempt_id(run_id, "publish", 1);
        seed_events(
            &storage,
            vec![
                run_triggered_event(&storage, run_id, 1),
                plan_created_event(
                    &storage,
                    run_id,
                    vec![required_output_task_def("publish", vec![])],
                    2,
                ),
                task_started_event(&storage, run_id, "publish", 1, &attempt_id, 3),
                task_finished_event(&storage, run_id, "publish", 1, &attempt_id, 4),
                task_output_visibility_event(
                    &storage,
                    run_id,
                    "publish",
                    1,
                    &attempt_id,
                    OutputVisibilityState::Pending,
                    5,
                ),
            ],
        )
        .await;
        let service = OrchestrationStateService::new(storage);

        let run = service
            .get_run(run_id)
            .await
            .expect("get run")
            .expect("run exists");
        assert_eq!(run.state, RunStateView::Running);

        let error = service
            .cancel_run(CancelRunRequest {
                run_id: run_id.to_string(),
                reason: Some("too_late".to_string()),
                requested_by: "operator@example.com".to_string(),
            })
            .await
            .expect_err("internally terminal run should reject cancellation");

        assert!(matches!(
            error,
            StateServiceError::TerminalRun {
                run_id: error_run_id,
                state: RunStateView::Succeeded,
            } if error_run_id == run_id
        ));
    }

    #[tokio::test]
    async fn state_service_cancel_run_returns_not_found_for_missing_run() {
        let storage = test_storage();
        let service = OrchestrationStateService::new(storage);

        let error = service
            .cancel_run(CancelRunRequest {
                run_id: "missing-run".to_string(),
                reason: None,
                requested_by: "operator@example.com".to_string(),
            })
            .await
            .expect_err("missing run should return not found");

        assert!(matches!(
            error,
            StateServiceError::RunNotFound { run_id } if run_id == "missing-run"
        ));
    }

    #[tokio::test]
    async fn state_service_list_runs_rejects_api_invalid_queries() {
        let storage = test_storage();
        let service = OrchestrationStateService::new(storage).with_max_run_list_limit(2);

        let zero_limit = service
            .list_runs(RunListQuery {
                limit: 0,
                cursor: None,
                state: None,
            })
            .await
            .expect_err("zero limit should be rejected");
        assert!(matches!(
            zero_limit,
            StateServiceError::ZeroRunListLimit { max: 2 }
        ));

        let too_large = service
            .list_runs(RunListQuery {
                limit: 3,
                cursor: None,
                state: None,
            })
            .await
            .expect_err("limit above max should be rejected");
        assert!(matches!(
            too_large,
            StateServiceError::RunListLimitTooLarge { limit: 3, max: 2 }
        ));

        let invalid_cursor = service
            .list_runs(RunListQuery {
                limit: 1,
                cursor: Some("not-a-cursor".to_string()),
                state: None,
            })
            .await
            .expect_err("invalid cursor should be rejected");
        assert!(matches!(
            invalid_cursor,
            StateServiceError::InvalidRunListCursor { cursor } if cursor == "not-a-cursor"
        ));
    }

    #[test]
    fn state_service_options_configure_remote_compaction_and_request_id() {
        let service = OrchestrationStateService::new(test_storage())
            .with_orchestration_compactor_url("https://compactor.example")
            .with_request_id("req-123")
            .with_max_run_list_limit(50);

        assert_eq!(
            service
                .options
                .orchestration_compactor_url
                .as_ref()
                .map(Redacted::expose_str),
            Some("https://compactor.example")
        );
        assert_eq!(service.options.request_id.as_deref(), Some("req-123"));
        assert_eq!(service.options.max_run_list_limit, 50);
    }

    fn run_row(
        run_id: &str,
        state: FoldRunState,
        tasks_total: u32,
        triggered_at: i64,
        completed_at: Option<i64>,
        cancel_requested: bool,
    ) -> RunRow {
        RunRow {
            fold_capabilities: std::collections::BTreeSet::default(),
            run_id: run_id.to_string(),
            plan_id: format!("plan-{run_id}"),
            state,
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
            cancel_requested,
            tasks_total,
            tasks_completed: if state.is_terminal() { tasks_total } else { 0 },
            tasks_succeeded: if state == FoldRunState::Succeeded {
                tasks_total
            } else {
                0
            },
            tasks_failed: if state == FoldRunState::Failed {
                tasks_total
            } else {
                0
            },
            tasks_skipped: 0,
            tasks_cancelled: if state == FoldRunState::Cancelled {
                tasks_total
            } else {
                0
            },
            triggered_at: ts(triggered_at),
            completed_at: completed_at.map(ts),
            row_version: format!("version-{run_id}"),
        }
    }

    fn task_row(run_id: &str, task_key: &str, state: FoldTaskState, attempt: u32) -> TaskRow {
        let terminal = state.is_terminal();
        TaskRow {
            fold_capabilities: std::collections::BTreeSet::default(),
            materialization_code_version: None,
            materialization_event_id: None,
            held_output_visibility: Vec::new(),
            run_id: run_id.to_string(),
            task_key: task_key.to_string(),
            state,
            attempt,
            attempt_id: Some(format!("attempt-{run_id}-{task_key}-{attempt}")),
            started_at: Some(ts(run_base(run_id) + 100)),
            completed_at: terminal.then(|| ts(run_base(run_id) + 400)),
            error_message: (state == FoldTaskState::Failed).then(|| "task failed".to_string()),
            deps_total: 0,
            deps_satisfied_count: 0,
            max_attempts: 3,
            heartbeat_timeout_sec: 300,
            last_heartbeat_at: Some(ts(run_base(run_id) + 150)),
            ready_at: Some(ts(run_base(run_id) + 50)),
            asset_key: Some(format!("asset.{task_key}")),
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
            row_version: format!("version-{run_id}-{task_key}"),
        }
    }

    fn required_output_task(
        run_id: &str,
        task_key: &str,
        visibility_state: OutputVisibilityState,
    ) -> TaskRow {
        TaskRow {
            fold_capabilities: std::collections::BTreeSet::default(),
            materialization_code_version: None,
            materialization_event_id: None,
            held_output_visibility: Vec::new(),
            requires_visible_output: true,
            output_visibility_state: Some(visibility_state),
            ..task_row(run_id, task_key, FoldTaskState::Succeeded, 1)
        }
    }

    fn dep_row(
        run_id: &str,
        upstream_task_key: &str,
        downstream_task_key: &str,
        resolution: DepResolution,
        satisfied_at: Option<i64>,
        row_version: &str,
    ) -> DepSatisfactionRow {
        DepSatisfactionRow {
            run_id: run_id.to_string(),
            upstream_task_key: upstream_task_key.to_string(),
            downstream_task_key: downstream_task_key.to_string(),
            satisfied: true,
            resolution: Some(resolution),
            satisfied_at: satisfied_at.map(ts),
            satisfying_attempt: Some(1),
            row_version: row_version.to_string(),
        }
    }

    fn run_base(run_id: &str) -> i64 {
        match run_id {
            "run-a" | "run-cancel" => 1_000,
            "run-b" | "run-output-pending" => 2_000,
            "run-new" => 3_000,
            _ => 4_000,
        }
    }

    fn ts(seconds: i64) -> chrono::DateTime<Utc> {
        Utc.timestamp_opt(seconds, 0).single().unwrap()
    }

    fn test_storage() -> ScopedStorage {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace").expect("scoped storage");
        futures::executor::block_on(MicroCompactor::provision_workspace(&storage)).unwrap();
        storage
    }

    async fn seed_events(
        storage: &ScopedStorage,
        events: Vec<OrchestrationEvent>,
    ) -> crate::orchestration::compactor::OrchestrationManifest {
        let ledger = LedgerWriter::new(storage.clone());
        let event_paths = events
            .iter()
            .map(LedgerWriter::event_path)
            .collect::<Vec<_>>();
        ledger.append_all(events).await.expect("append events");
        let result = MicroCompactor::new(storage.clone())
            .compact_events(event_paths)
            .await
            .expect("compact events");
        assert_eq!(result.visibility_status.as_str(), "visible");

        let (manifest, _) = MicroCompactor::new(storage.clone())
            .load_state()
            .await
            .expect("load compacted state");
        manifest
    }

    async fn append_events_and_compact_with_guard(
        storage: &ScopedStorage,
        events: Vec<OrchestrationEvent>,
        guard: &arco_core::LockGuard<dyn arco_core::storage::StorageBackend>,
        lock_path: &str,
    ) {
        let ledger = LedgerWriter::new(storage.clone());
        let event_paths = events
            .iter()
            .map(LedgerWriter::event_path)
            .collect::<Vec<_>>();
        ledger.append_all(events).await.expect("append events");
        let result = MicroCompactor::new(storage.clone())
            .compact_events_fenced(event_paths, guard.fencing_token().sequence(), lock_path)
            .await
            .expect("compact events");
        assert_eq!(result.visibility_status.as_str(), "visible");
    }

    async fn ledger_event_count(storage: &ScopedStorage) -> usize {
        storage
            .list("ledger/orchestration")
            .await
            .expect("list ledger")
            .len()
    }

    fn active_run_events(storage: &ScopedStorage, run_id: &str) -> Vec<OrchestrationEvent> {
        vec![
            run_triggered_event(storage, run_id, 1),
            plan_created_event(storage, run_id, vec![task_def("extract", vec![])], 2),
        ]
    }

    fn running_cancel_requested_run_events(
        storage: &ScopedStorage,
        run_id: &str,
    ) -> Vec<OrchestrationEvent> {
        let attempt_id = attempt_id(run_id, "extract", 1);
        vec![
            run_triggered_event(storage, run_id, 1),
            plan_created_event(
                storage,
                run_id,
                vec![
                    task_def("extract", vec![]),
                    task_def("load", vec!["extract"]),
                ],
                2,
            ),
            task_started_event(storage, run_id, "extract", 1, &attempt_id, 3),
            run_cancel_requested_event(storage, run_id, Some("already_requested"), 4),
        ]
    }

    fn terminal_run_events(storage: &ScopedStorage, run_id: &str) -> Vec<OrchestrationEvent> {
        let attempt_id = attempt_id(run_id, "extract", 1);
        vec![
            run_triggered_event(storage, run_id, 1),
            plan_created_event(storage, run_id, vec![task_def("extract", vec![])], 2),
            task_started_event(storage, run_id, "extract", 1, &attempt_id, 3),
            task_finished_event(storage, run_id, "extract", 1, &attempt_id, 4),
        ]
    }

    fn terminal_task_transition_events(
        storage: &ScopedStorage,
        run_id: &str,
        first_timestamp_offset_seconds: i64,
    ) -> Vec<OrchestrationEvent> {
        let attempt_id = attempt_id(run_id, "extract", 1);
        vec![
            task_started_event(
                storage,
                run_id,
                "extract",
                1,
                &attempt_id,
                first_timestamp_offset_seconds,
            ),
            task_finished_event(
                storage,
                run_id,
                "extract",
                1,
                &attempt_id,
                first_timestamp_offset_seconds + 1,
            ),
        ]
    }

    fn run_triggered_event(
        storage: &ScopedStorage,
        run_id: &str,
        timestamp_offset_seconds: i64,
    ) -> OrchestrationEvent {
        event(
            storage,
            OrchestrationEventData::RunTriggered {
                run_id: run_id.to_string(),
                plan_id: format!("plan-{run_id}"),
                trigger: TriggerInfo::Manual {
                    user_id: "operator@example.com".to_string(),
                },
                root_assets: vec!["asset.extract".to_string()],
                run_key: None,
                labels: HashMap::new(),
                code_version: None,
            },
            timestamp_offset_seconds,
        )
    }

    fn plan_created_event(
        storage: &ScopedStorage,
        run_id: &str,
        tasks: Vec<TaskDef>,
        timestamp_offset_seconds: i64,
    ) -> OrchestrationEvent {
        event(
            storage,
            OrchestrationEventData::PlanCreated {
                run_id: run_id.to_string(),
                plan_id: format!("plan-{run_id}"),
                tasks,
            },
            timestamp_offset_seconds,
        )
    }

    fn task_started_event(
        storage: &ScopedStorage,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        timestamp_offset_seconds: i64,
    ) -> OrchestrationEvent {
        event(
            storage,
            OrchestrationEventData::TaskStarted {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt,
                attempt_id: attempt_id.to_string(),
                worker_id: "worker-01".to_string(),
            },
            timestamp_offset_seconds,
        )
    }

    fn dispatch_requested_event(
        storage: &ScopedStorage,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        timestamp_offset_seconds: i64,
    ) -> OrchestrationEvent {
        event(
            storage,
            OrchestrationEventData::DispatchRequested {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt,
                attempt_id: attempt_id.to_string(),
                worker_queue: "default-queue".to_string(),
                dispatch_id: format!("dispatch-{run_id}-{task_key}-{attempt}"),
            },
            timestamp_offset_seconds,
        )
    }

    fn task_finished_event(
        storage: &ScopedStorage,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        timestamp_offset_seconds: i64,
    ) -> OrchestrationEvent {
        task_finished_event_with_outcome(
            storage,
            run_id,
            task_key,
            attempt,
            attempt_id,
            TaskOutcome::Succeeded,
            timestamp_offset_seconds,
        )
    }

    fn task_finished_event_with_outcome(
        storage: &ScopedStorage,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        outcome: TaskOutcome,
        timestamp_offset_seconds: i64,
    ) -> OrchestrationEvent {
        event(
            storage,
            OrchestrationEventData::TaskFinished {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt,
                attempt_id: attempt_id.to_string(),
                worker_id: "worker-01".to_string(),
                outcome,
                materialization_id: None,
                error_message: (outcome == TaskOutcome::Failed)
                    .then(|| "late worker failure".to_string()),
                output: None,
                error: None,
                metrics: None,
                cancelled_during_phase: None,
                partial_progress_json: None,
                asset_key: Some(format!("asset.{task_key}")),
                partition_key: None,
                code_version: None,
            },
            timestamp_offset_seconds,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn task_finished_event_with_outcome_and_idempotency_key(
        storage: &ScopedStorage,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        outcome: TaskOutcome,
        idempotency_key: &str,
        timestamp_offset_seconds: i64,
    ) -> OrchestrationEvent {
        let mut event = OrchestrationEvent::new_with_timestamp_and_idempotency_key(
            storage.tenant_id(),
            storage.workspace_id(),
            OrchestrationEventData::TaskFinished {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt,
                attempt_id: attempt_id.to_string(),
                worker_id: "worker-01".to_string(),
                outcome,
                materialization_id: None,
                error_message: (outcome == TaskOutcome::Failed)
                    .then(|| "late worker failure".to_string()),
                output: None,
                error: None,
                metrics: None,
                cancelled_during_phase: None,
                partial_progress_json: None,
                asset_key: Some(format!("asset.{task_key}")),
                partition_key: None,
                code_version: None,
            },
            idempotency_key,
            ts(10_000 + timestamp_offset_seconds),
        );
        event.event_id = test_event_id(timestamp_offset_seconds, &event.idempotency_key);
        event
    }

    fn task_output_visibility_event(
        storage: &ScopedStorage,
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
        visibility_state: OutputVisibilityState,
        timestamp_offset_seconds: i64,
    ) -> OrchestrationEvent {
        event(
            storage,
            OrchestrationEventData::TaskOutputVisibilityChanged {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt,
                attempt_id: attempt_id.to_string(),
                visibility_state,
                published_at: None,
                publish_error: None,
                publication: None,
            },
            timestamp_offset_seconds,
        )
    }

    fn run_cancel_requested_event(
        storage: &ScopedStorage,
        run_id: &str,
        reason: Option<&str>,
        timestamp_offset_seconds: i64,
    ) -> OrchestrationEvent {
        event(
            storage,
            OrchestrationEventData::RunCancelRequested {
                run_id: run_id.to_string(),
                reason: reason.map(ToString::to_string),
                requested_by: "operator@example.com".to_string(),
            },
            timestamp_offset_seconds,
        )
    }

    fn event(
        storage: &ScopedStorage,
        data: OrchestrationEventData,
        timestamp_offset_seconds: i64,
    ) -> OrchestrationEvent {
        let mut event = OrchestrationEvent::new_with_timestamp(
            storage.tenant_id(),
            storage.workspace_id(),
            data,
            ts(10_000 + timestamp_offset_seconds),
        );
        event.event_id = test_event_id(timestamp_offset_seconds, &event.idempotency_key);
        event
    }

    /// Mints a deterministic ULID event id whose embedded timestamp matches
    /// the event's `ts(10_000 + offset)` producer timestamp. Retention derives
    /// its reference from event-id ULID timestamps, so fixture ids must agree
    /// with the times their events intend; the discriminator hash keeps ids
    /// unique while preserving offset ordering.
    fn test_event_id(timestamp_offset_seconds: i64, discriminator: &str) -> String {
        let suffix = discriminator.bytes().fold(0_u64, |acc, byte| {
            acc.wrapping_mul(131).wrapping_add(u64::from(byte))
        });
        let ms = u64::try_from(ts(10_000 + timestamp_offset_seconds).timestamp_millis())
            .unwrap_or_default();
        ulid::Ulid::from_parts(ms, u128::from(suffix)).to_string()
    }

    fn task_def(key: &str, depends_on: Vec<&str>) -> TaskDef {
        TaskDef {
            key: key.to_string(),
            depends_on: depends_on.into_iter().map(ToString::to_string).collect(),
            asset_key: Some(format!("asset.{key}")),
            partition_key: None,
            max_attempts: 3,
            heartbeat_timeout_sec: 300,
            requires_visible_output: false,
        }
    }

    fn required_output_task_def(key: &str, depends_on: Vec<&str>) -> TaskDef {
        TaskDef {
            requires_visible_output: true,
            ..task_def(key, depends_on)
        }
    }

    fn attempt_id(run_id: &str, task_key: &str, attempt: u32) -> String {
        format!("attempt-{run_id}-{task_key}-{attempt}")
    }
}
