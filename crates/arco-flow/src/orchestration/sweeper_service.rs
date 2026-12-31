//! Operator-hosted Flow anti-entropy sweeper routes.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::Serialize;
use sha2::{Digest, Sha256};
#[cfg(test)]
use ulid::Ulid;

use crate::dispatch::{EnqueueResult, HttpTaskEnqueuer, enqueue_worker_dispatch};
use crate::error::Error;
use crate::orchestration::LedgerWriter;
use crate::orchestration::callbacks::{
    ScopedStoragePublicationVerifier, mint_after, publication_verdict, task_output_path,
};
use crate::orchestration::compactor::fold::DispatchOutboxRow;
use crate::orchestration::compactor::{
    FoldState, MicroCompactor, OrchestrationManifest, RunRow, TaskRow, TaskState,
};
use crate::orchestration::controllers::{AntiEntropySweeper, LedgerFreshness, Repair};
use crate::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, OutputVisibilityState, TaskOutcome,
};
use crate::orchestration::flow_service::{
    append_checked_events_and_compact, append_events_and_compact, load_repaired_cut,
    orchestration_ledger_freshness, publish_unless_hiding, refresh_lease_expiry_support,
};
use crate::orchestration::ids::{cloud_task_id, deterministic_attempt_id};
use crate::orchestration::worker_contract::{DispatchEnvelopeSpec, dispatch_envelope_for_attempt};
use crate::orchestration_compaction_lock_path;
use arco_core::{Redacted, ScopedStorage, TaskTokenConfig, mint_task_token_for_attempt};
use arco_worker_contract::{PublicationDescriptor, callback_task_id};

/// Operator-selected Flow sweeper endpoints and authentication settings.
#[derive(Clone)]
pub struct SweeperServiceConfig {
    /// Optional remote Flow compactor URL.
    pub orch_compactor_url: Option<Redacted<String>>,
    /// Headers delivered to the worker.
    pub worker_dispatch_headers: Redacted<HashMap<String, String>>,
    /// Worker dispatch endpoint.
    pub dispatch_target_url: String,
    /// Authentication audience for worker delivery.
    pub dispatch_target_audience: String,
    /// API callback base URL placed in worker envelopes.
    pub callback_base_url: String,
    /// Configuration for scoped task tokens.
    pub task_token_config: TaskTokenConfig,
    /// Maximum worker task duration used to validate token lifetime.
    pub task_timeout_secs: u64,
}

/// A sweeper bound to one workspace authority root and one queue.
#[derive(Clone)]
pub struct SweeperServiceState {
    tenant_id: String,
    workspace_id: String,
    storage: ScopedStorage,
    compactor: MicroCompactor,
    ledger: LedgerWriter,
    orch_compactor_url: Option<Redacted<String>>,
    task_queue: Arc<dyn HttpTaskEnqueuer>,
    worker_dispatch_headers: Redacted<HashMap<String, String>>,
    dispatch_target_url: String,
    dispatch_target_audience: String,
    callback_base_url: String,
    task_token_config: TaskTokenConfig,
    max_reaps: usize,
    clock: SweeperClock,
}

impl SweeperServiceState {
    /// Binds the sweeper and queue to one workspace root before I/O.
    ///
    /// # Errors
    ///
    /// Rejects another root kind or an invalid task-token lifetime.
    pub fn new(
        storage: ScopedStorage,
        task_queue: Arc<dyn HttpTaskEnqueuer>,
        config: SweeperServiceConfig,
    ) -> Result<Self, Error> {
        let workspace_id = storage.scope().workspace_id().ok_or_else(|| {
            Error::configuration("Flow sweeper requires a workspace authority root")
        })?;
        config
            .task_token_config
            .validate_for_dispatch(config.task_timeout_secs, true)
            .map_err(|error| Error::configuration(error.to_string()))?;
        let max_reaps = match std::env::var("ARCO_FLOW_MAX_REAPS_PER_ACTIVATION") {
            Ok(value) => value
                .parse::<usize>()
                .ok()
                .filter(|cap| *cap > 0)
                .ok_or_else(|| {
                    Error::configuration("invalid ARCO_FLOW_MAX_REAPS_PER_ACTIVATION")
                })?,
            Err(std::env::VarError::NotPresent) => 100,
            Err(_) => {
                return Err(Error::configuration(
                    "invalid ARCO_FLOW_MAX_REAPS_PER_ACTIVATION",
                ));
            }
        };
        Ok(Self {
            tenant_id: storage.tenant_id().to_string(),
            workspace_id: workspace_id.to_string(),
            compactor: MicroCompactor::new(storage.clone()),
            ledger: LedgerWriter::new(storage.clone()),
            storage,
            orch_compactor_url: config.orch_compactor_url,
            task_queue,
            worker_dispatch_headers: config.worker_dispatch_headers,
            dispatch_target_url: config.dispatch_target_url,
            dispatch_target_audience: config.dispatch_target_audience,
            callback_base_url: config.callback_base_url,
            task_token_config: config.task_token_config,
            max_reaps,
            clock: SweeperClock::system(),
        })
    }
}

/// Time source for sweeper decisions.
///
/// Production reads the system clock. Tests pin it so a durable retry deadline
/// can be crossed without sleeping, which is what lets the wiring test drive
/// the real `/run` route rather than the pure controller.
#[derive(Clone, Copy)]
struct SweeperClock {
    fixed: Option<chrono::DateTime<Utc>>,
}

impl SweeperClock {
    const fn system() -> Self {
        Self { fixed: None }
    }

    fn now(self) -> chrono::DateTime<Utc> {
        self.fixed.unwrap_or_else(Utc::now)
    }
}

#[derive(Debug, Serialize)]
struct RunError {
    kind: String,
    id: String,
    message: String,
}

#[derive(Debug, Serialize)]
struct RunSummary {
    publication_verdicts_recorded: usize,
    publication_verification_unavailable: usize,
    repairs_created: usize,
    redispatch_attempted: usize,
    redispatch_enqueued: usize,
    redispatch_deduplicated: usize,
    redispatch_failed: usize,
    skipped_due_to_lag: usize,
    errors: Vec<RunError>,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
    summary: Option<RunSummary>,
}

impl ApiError {
    fn from_summary(summary: RunSummary) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "sweeper run completed with errors".to_string(),
            summary: Some(summary),
        }
    }
}

impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        let message = error.missing_manifest_pointer_message();
        Self {
            status: if message.is_some() {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            },
            message: message.unwrap_or_else(|| error.to_string()),
            summary: None,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if self.status == StatusCode::CONFLICT {
            return crate::service::flow_conflict_response(&self.message);
        }
        let status = self.status;
        if let Some(summary) = self.summary {
            return (status, Json(summary)).into_response();
        }

        (
            status,
            Json(ErrorResponse {
                error: self.message,
            }),
        )
            .into_response()
    }
}

async fn health_handler() -> StatusCode {
    StatusCode::OK
}

/// Builds the sweeper HTTP routes with an operator-supplied queue.
///
/// The caller owns listener placement, authentication, scheduling, and queue delivery.
pub fn router(state: SweeperServiceState) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route("/run", post(run_handler))
        .with_state(state)
}

#[allow(clippy::too_many_lines)]
async fn run_handler(
    State(state): State<SweeperServiceState>,
) -> Result<Json<RunSummary>, ApiError> {
    let (mut manifest, mut fold_state) = state.compactor.load_state_for_legacy_effects().await?;
    if manifest.uses_worker_pull() {
        return Err(Error::configuration("use the worker-pull host for this workspace").into());
    }
    if let Some(updated) = refresh_lease_expiry_support(
        &state.storage,
        &state.compactor,
        state.orch_compactor_url.as_ref().map(Redacted::expose_str),
        &manifest,
    )
    .await
    {
        (manifest, fold_state) = updated;
    }
    let sweeper = AntiEntropySweeper::with_defaults().with_max_reaps(state.max_reaps);
    let mut errors = Vec::new();

    let now = state.clock.now();
    // Freshness lets an idle workspace, with no event flow to keep the
    // wall-clock watermark fresh, still run non-destructive repairs such as a
    // due retry (issues #337 and #338). The witness reads the orchestration
    // compaction lock after `load_state`, so an acquisition that starts
    // between the two reads shows as a newer sequence and reports Stale.
    let ledger_freshness = orchestration_ledger_freshness(&state.storage, &manifest).await;
    let lease_expiry_supported = crate::orchestration::compactor::manifest_supports(
        &manifest,
        crate::orchestration::compactor::LEASE_EXPIRY_V1,
    );
    // Only a cancellation settlement may rely on the epoch being closed here.
    // Everything else in this pass keeps the freshness seen before that.
    let mut settlement_freshness = ledger_freshness;
    let mut settlement_failed = false;
    if ledger_freshness == LedgerFreshness::Stale
        && can_settle_on_stale_ledger(&fold_state, lease_expiry_supported)
    {
        match close_unpublished_epoch(&state, lease_expiry_supported).await {
            Ok(current) => (manifest, fold_state, settlement_freshness) = current,
            Err(error) => {
                settlement_failed = true;
                errors.push(error);
            }
        }
    }

    let mut tasks: Vec<_> = fold_state.tasks.values().cloned().collect();
    tasks.sort_by(|left, right| {
        (&left.run_id, &left.task_key).cmp(&(&right.run_id, &right.task_key))
    });
    // A cancelled run gets no new attempt: its waiting tasks are settled below.
    let (unsettled, tasks): (Vec<_>, Vec<_>) = tasks
        .into_iter()
        .partition(|task| awaits_cancellation(&fold_state, task));
    let outbox: Vec<_> = fold_state.dispatch_outbox.values().cloned().collect();
    let outbox_by_id: HashMap<String, DispatchOutboxRow> = outbox
        .iter()
        .cloned()
        .map(|row| (row.dispatch_id.clone(), row))
        .collect();

    let repairs = sweeper.scan_with_lease_expiry(
        &manifest.watermarks,
        ledger_freshness,
        &tasks,
        &outbox,
        now,
        lease_expiry_supported,
    );

    let mut events = Vec::new();
    let mut repairs_created = 0;
    let mut redispatch_attempted = 0;
    let mut redispatch_enqueued = 0;
    let mut redispatch_deduplicated = 0;
    let mut redispatch_failed = 0;
    let mut skipped_due_to_lag = 0;
    let mut settlements: BTreeMap<String, CancelSettlement> = BTreeMap::new();
    // The settlement publishes too, so it needs the same condition as the repair.
    // Its append checks again under the lock.
    if sweeper.withholds_for_lag(&manifest.watermarks, settlement_freshness, now)
        || (settlement_freshness != LedgerFreshness::Current
            && !can_settle_on_stale_ledger(&fold_state, lease_expiry_supported))
    {
        skipped_due_to_lag += unsettled.len();
    } else if !settlement_failed {
        for task in unsettled {
            settlements
                .entry(task.run_id)
                .or_default()
                .observe(&task.task_key, task.row_version);
        }
    }

    for repair in repairs {
        match repair {
            Repair::CreateDispatchOutbox {
                run_id,
                task_key,
                attempt,
                ..
            } => {
                let dispatch_id = DispatchOutboxRow::dispatch_id(&run_id, &task_key, attempt);
                let attempt_id = deterministic_attempt_id(&dispatch_id);

                events.push(OrchestrationEvent::new(
                    state.tenant_id.clone(),
                    state.workspace_id.clone(),
                    OrchestrationEventData::DispatchRequested {
                        run_id,
                        task_key,
                        attempt,
                        attempt_id,
                        worker_queue: "default-queue".to_string(),
                        dispatch_id,
                    },
                ));

                repairs_created += 1;
            }
            Repair::RedispatchStuckTask {
                run_id,
                task_key,
                attempt,
                original_dispatch_id,
                ..
            } => {
                redispatch_attempted += 1;

                let attempt_id = outbox_by_id
                    .get(&original_dispatch_id)
                    .map(|row| row.attempt_id.clone())
                    .filter(|id| !id.is_empty())
                    .unwrap_or_else(|| deterministic_attempt_id(&original_dispatch_id));

                // Preparation only mints a token and reads frozen state, so its errors
                // belong to this row. Loading, appending and folding stay outside.
                let prepared = async {
                    let callback_task_id = callback_task_id(&run_id, &task_key);
                    let minted = mint_task_token_for_attempt(
                        &state.task_token_config,
                        callback_task_id,
                        state.tenant_id.clone(),
                        state.workspace_id.clone(),
                        run_id.clone(),
                        attempt,
                        attempt_id.clone(),
                        Utc::now(),
                    )
                    .map_err(|e| Error::configuration(format!("task token minting failed: {e}")))?;

                    let task_row = fold_state
                        .tasks
                        .get(&(run_id.clone(), task_key.clone()))
                        .ok_or_else(|| {
                            Error::dispatch("refusing unscoped redispatch for missing task row")
                        })?;
                    let mut envelope = dispatch_envelope_for_attempt(
                        DispatchEnvelopeSpec {
                            tenant_id: state.tenant_id.clone(),
                            workspace_id: state.workspace_id.clone(),
                            run_id: run_id.clone(),
                            task_key: task_key.clone(),
                            attempt,
                            attempt_id: attempt_id.clone(),
                            dispatch_id: original_dispatch_id.clone(),
                            worker_queue: "default-queue".to_string(),
                            callback_base_url: state.callback_base_url.clone(),
                            task_token: minted.token.into_inner(),
                            token_expires_at: minted.expires_at,
                        },
                        Some(task_row),
                    );
                    let run = fold_state
                        .runs
                        .get(&run_id)
                        .ok_or_else(|| Error::dispatch("dispatch run is missing"))?;
                    crate::orchestration::accepted_plan::populate_accepted_payload(
                        &state.ledger.storage(),
                        run,
                        &mut envelope,
                    )
                    .await?;
                    Ok::<_, Error>(envelope)
                }
                .await;
                let envelope = match prepared {
                    Ok(envelope) => envelope,
                    Err(err) => {
                        redispatch_failed += 1;
                        tracing::warn!(
                            dispatch_id = %original_dispatch_id,
                            %run_id,
                            %task_key,
                            attempt,
                            error = %err,
                            "redispatch preparation failed"
                        );
                        metrics::counter!(crate::metrics::names::DISPATCH_PREPARATION_FAILED_TOTAL)
                            .increment(1);
                        errors.push(RunError {
                            kind: "redispatch_prepare_failed".to_string(),
                            id: original_dispatch_id,
                            message: format!("run={run_id} task={task_key}: {err}"),
                        });
                        continue;
                    }
                };

                let repair_epoch = outbox_by_id
                    .get(&original_dispatch_id)
                    .map_or("missing_dispatch_outbox", |row| row.row_version.as_str());
                let cloud_id = redispatch_cloud_task_id(&original_dispatch_id, repair_epoch);
                let result = enqueue_worker_dispatch(
                    state.task_queue.as_ref(),
                    &cloud_id,
                    &state.dispatch_target_url,
                    &state.dispatch_target_audience,
                    state.worker_dispatch_headers.expose(),
                    &envelope,
                )
                .await;

                match result {
                    Ok(EnqueueResult::Enqueued { .. }) => {
                        redispatch_enqueued += 1;
                        events.push(OrchestrationEvent::new(
                            state.tenant_id.clone(),
                            state.workspace_id.clone(),
                            OrchestrationEventData::DispatchEnqueued {
                                dispatch_id: original_dispatch_id.clone(),
                                run_id: Some(run_id),
                                task_key: Some(task_key),
                                attempt: Some(attempt),
                                cloud_task_id: cloud_id,
                            },
                        ));
                    }
                    Ok(EnqueueResult::Deduplicated { .. }) => {
                        redispatch_deduplicated += 1;
                        events.push(OrchestrationEvent::new(
                            state.tenant_id.clone(),
                            state.workspace_id.clone(),
                            OrchestrationEventData::DispatchEnqueued {
                                dispatch_id: original_dispatch_id.clone(),
                                run_id: Some(run_id),
                                task_key: Some(task_key),
                                attempt: Some(attempt),
                                cloud_task_id: cloud_id,
                            },
                        ));
                    }
                    Ok(EnqueueResult::QueueFull) => {
                        redispatch_failed += 1;
                        errors.push(RunError {
                            kind: "redispatch_queue_full".to_string(),
                            id: original_dispatch_id,
                            message: "queue full".to_string(),
                        });
                    }
                    Err(err) => {
                        redispatch_failed += 1;
                        errors.push(RunError {
                            kind: "redispatch_enqueue_failed".to_string(),
                            id: original_dispatch_id,
                            message: err.to_string(),
                        });
                    }
                }
            }
            Repair::FailStaleRunningTask {
                run_id,
                task_key,
                attempt,
                attempt_id,
                observed_row_version,
                observed_last_heartbeat_at,
                heartbeat_timeout_sec,
                reason,
            } => {
                // The expiry can leave the task waiting for a retry that a
                // cancelled run must not start. While an append may be
                // unpublished, leave that to the next sweep.
                if settlement_freshness == LedgerFreshness::Current
                    && cancel_requested(&fold_state, &run_id)
                {
                    settlements
                        .entry(run_id.clone())
                        .or_default()
                        .observe(&task_key, observed_row_version.clone());
                }
                events.push(OrchestrationEvent::new(
                    state.tenant_id.clone(),
                    state.workspace_id.clone(),
                    if lease_expiry_supported {
                        OrchestrationEventData::TaskLeaseExpired {
                            run_id,
                            task_key,
                            attempt,
                            attempt_id,
                            observed_row_version,
                            observed_last_heartbeat_at,
                            heartbeat_timeout_sec,
                        }
                    } else {
                        OrchestrationEventData::TaskFinished {
                            run_id,
                            task_key,
                            attempt,
                            attempt_id,
                            worker_id: "anti-entropy".to_string(),
                            outcome: TaskOutcome::Failed,
                            materialization_id: None,
                            error_message: Some(reason),
                            output: None,
                            error: None,
                            metrics: None,
                            cancelled_during_phase: None,
                            partial_progress_json: None,
                            asset_key: None,
                            partition_key: None,
                            code_version: None,
                        }
                    },
                ));

                repairs_created += 1;
            }
            Repair::SkippedDueToLag { .. } => {
                skipped_due_to_lag += 1;
            }
        }
    }

    // Minted last, so the fold applies each one after this pass's expiries.
    let mut requests = Vec::new();
    let mut requested_tasks = 0;
    for (run_id, settlement) in settlements {
        let observed = settlement.observed.len();
        if let Some(event) = settlement.into_event(&state, &fold_state, &run_id) {
            tracing::info!(%run_id, "finishing a requested run cancellation");
            requests.push(event);
            requested_tasks += observed;
        }
    }

    let compactor_url = state.orch_compactor_url.as_ref().map(Redacted::expose_str);
    if requests.is_empty() {
        append_events_and_compact(&state.ledger, compactor_url, events).await?;
    } else {
        // The other repairs are recorded even if the cancellations must wait.
        let requested = requests.len();
        let admitted = publish_unless_hiding(
            &state.ledger,
            &state.compactor,
            compactor_url,
            events,
            requests,
            |fold| can_settle_on_stale_ledger(fold, lease_expiry_supported),
        )
        .await?;
        if admitted {
            repairs_created += requested;
        } else {
            skipped_due_to_lag += requested_tasks;
        }
    }

    let mut summary = RunSummary {
        publication_verdicts_recorded: 0,
        publication_verification_unavailable: 0,
        repairs_created,
        redispatch_attempted,
        redispatch_enqueued,
        redispatch_deduplicated,
        redispatch_failed,
        skipped_due_to_lag,
        errors,
    };
    retry_pending_publications(&state, &manifest, &fold_state, &mut summary).await?;

    if summary.errors.is_empty() {
        Ok(Json(summary))
    } else {
        Err(ApiError::from_summary(summary))
    }
}

fn cancel_requested(fold: &FoldState, run_id: &str) -> bool {
    fold.runs
        .get(run_id)
        .is_some_and(|run| run.cancel_requested && !run.state.is_terminal())
}

/// Whether the task's run was cancelled but the task neither finished nor
/// still holds a lease. A start callback for it would be refused, so nothing
/// else can move it on.
fn awaits_cancellation(fold: &FoldState, task: &TaskRow) -> bool {
    task.state != TaskState::Running
        && !task.state.is_terminal()
        && cancel_requested(fold, &task.run_id)
}

/// Whether a cancellation waits that may be settled while an append could be
/// unpublished.
///
/// That append may hold the start, heartbeat or completion of an attempt that
/// is out with a worker. Any publish hides it: the epoch then matches and the
/// watermark is recent, so this sweep or a later one could act on the attempt.
/// Wait while a task may have such an attempt, until something else publishes:
///
/// - DISPATCHED: its start may be hidden, and it could be delivered again. A
///   cancelled run's own task does not count. It is not redispatched, and
///   cancelling it is the point of the settlement.
/// - RUNNING without checked expiry: its completion may be hidden, and an
///   unconditional expiry could fail it for good. A lease that has not expired
///   yet counts too, because it can expire before the lost append is retried.
///   Checked expiry acts on a stale projection anyway, so a publish exposes
///   nothing more.
fn can_settle_on_stale_ledger(fold: &FoldState, lease_expiry_supported: bool) -> bool {
    let mut waits = false;
    for task in fold.tasks.values() {
        if awaits_cancellation(fold, task) {
            waits = true;
        } else if task.state == TaskState::Dispatched
            || (task.state == TaskState::Running && !lease_expiry_supported)
        {
            return false;
        }
    }
    waits
}

/// Closes an append epoch that never published, so a waiting cancellation can
/// be settled on a current projection.
///
/// A lost settlement leaves its own append unpublished. In an idle workspace
/// nothing else publishes, so the run would wait forever. This appends nothing:
/// while compaction keeps failing, sweeps add no further requests to the
/// ledger.
async fn close_unpublished_epoch(
    state: &SweeperServiceState,
    lease_expiry_supported: bool,
) -> Result<(OrchestrationManifest, FoldState, LedgerFreshness), RunError> {
    match load_repaired_cut(
        &state.ledger,
        &state.compactor,
        state.orch_compactor_url.as_ref().map(Redacted::expose_str),
        |fold| can_settle_on_stale_ledger(fold, lease_expiry_supported),
    )
    .await
    {
        Ok((manifest, fold, freshness, _)) => Ok((manifest, fold, freshness)),
        Err(error) => {
            tracing::warn!(%error, "could not close the unpublished append epoch");
            Err(RunError {
                kind: "cancel_settlement_blocked".to_string(),
                id: orchestration_compaction_lock_path().to_string(),
                message: error.to_string(),
            })
        }
    }
}

/// The tasks of a cancelled run that this pass found unfinished, each at the
/// row version it was seen in.
#[derive(Default)]
struct CancelSettlement {
    observed: BTreeSet<(String, String)>,
}

impl CancelSettlement {
    fn observe(&mut self, task_key: &str, row_version: String) {
        self.observed.insert((task_key.to_string(), row_version));
    }

    /// Requests the run's cancellation again, so the fold cancels every task
    /// that is neither running nor finished when it accepts the event.
    ///
    /// A `TaskFinished` cannot do this. The fold drops one for an attempt whose
    /// lease expired, or whose failure already used the attempt's idempotency
    /// key.
    ///
    /// The original request used the run's default key, so this one is keyed by
    /// the rows it was decided on. Once that key has folded, another request
    /// waits for one of those rows to change. A run that cannot settle yet
    /// therefore gets at most one request per task fact, not one per sweep.
    fn into_event(
        self,
        state: &SweeperServiceState,
        fold: &FoldState,
        run_id: &str,
    ) -> Option<OrchestrationEvent> {
        let run = fold.runs.get(run_id)?;
        let mut hasher = Sha256::new();
        for (task_key, row_version) in &self.observed {
            hasher.update(format!("{task_key}\0{row_version}\0"));
        }
        let key = format!("cancel_settle:{run_id}:{}", hex::encode(hasher.finalize()));
        if fold.idempotency_keys.contains_key(&key) {
            return None;
        }
        let mut event = OrchestrationEvent::new_with_idempotency_key(
            &state.tenant_id,
            &state.workspace_id,
            OrchestrationEventData::RunCancelRequested {
                run_id: run_id.to_string(),
                reason: Some("finish_requested_cancellation".to_string()),
                requested_by: "anti-entropy".to_string(),
            },
            key,
        );
        let mut after: Vec<String> = self
            .observed
            .into_iter()
            .map(|(_, version)| version)
            .collect();
        after.push(run.row_version.clone());
        mint_after(&mut event, &after);
        Some(event)
    }
}

/// Only the winner's own upload key delegates an autonomous owner read.
fn pending_output<'a>(
    run: &RunRow,
    task: &'a TaskRow,
) -> Option<(&'a str, &'a PublicationDescriptor)> {
    if task.state != TaskState::Succeeded
        || task.output_visibility_state != Some(OutputVisibilityState::Pending)
        || run.state.is_terminal()
    {
        return None;
    }
    let attempt_id = task.attempt_id.as_deref()?;
    let claim = task.publication.as_ref()?;
    (claim.object_path == task_output_path(&task.run_id, &task.task_key, task.attempt, attempt_id))
        .then_some((attempt_id, claim))
}

async fn retry_pending_publications(
    state: &SweeperServiceState,
    manifest: &OrchestrationManifest,
    fold: &FoldState,
    summary: &mut RunSummary,
) -> Result<(), Error> {
    const MAX_VERIFICATIONS: usize = 4;
    let verifier = ScopedStoragePublicationVerifier::new(state.storage.clone());
    // The projection's freshly seeded map avoids always taking the same unavailable prefix.
    let pending = fold
        .tasks
        .iter()
        .filter_map(|(key, task)| {
            let (id, claim) = pending_output(fold.runs.get(&task.run_id)?, task)?;
            let verifier = &verifier;
            Some(async move {
                let result = publication_verdict(
                    Some(verifier),
                    &task.run_id,
                    &task.task_key,
                    task.attempt,
                    id,
                    claim.clone(),
                )
                .await;
                (key, task, result)
            })
        })
        .take(MAX_VERIFICATIONS);
    let mut verdicts = Vec::new();
    for (key, task, result) in futures::future::join_all(pending).await {
        match result {
            Ok(data) => verdicts.push((key, task, data)),
            Err(reason) => {
                summary.publication_verification_unavailable += 1;
                tracing::debug!(
                    run_id = %task.run_id,
                    task_key = %task.task_key,
                    attempt = task.attempt,
                    %reason,
                    "publication verification deferred"
                );
            }
        }
    }
    if verdicts.is_empty() {
        return Ok(());
    }
    // Owner I/O runs outside the lock. Recheck the winner under the append fence.
    summary.publication_verdicts_recorded = append_checked_events_and_compact(
        &state.ledger,
        state.orch_compactor_url.as_ref().map(Redacted::expose_str),
        async |_| {
            let selected = state
                .compactor
                .load_current_manifest_for_legacy_effects()
                .await?;
            if selected.uses_worker_pull() {
                return Err(Error::configuration(
                    "use the worker-pull host for this workspace",
                ));
            }
            let current = if selected.revision_ulid == manifest.revision_ulid {
                fold
            } else {
                &state.compactor.load_manifest_projection(&selected).await?
            };
            Ok(verdicts
                .into_iter()
                .filter_map(|(key, observed, data)| {
                    let task = current.tasks.get(key)?;
                    let run = current.runs.get(&task.run_id)?;
                    let (id, bound) = pending_output(run, task)?;
                    if task.attempt != observed.attempt
                        || observed.attempt_id.as_deref() != Some(id)
                        || !observed.publication.as_ref()?.same_immutable_claim(bound)
                    {
                        return None;
                    }
                    let mut event =
                        OrchestrationEvent::new(&state.tenant_id, &state.workspace_id, data);
                    mint_after(
                        &mut event,
                        std::slice::from_ref((&task.row_version).max(&run.row_version)),
                    );
                    Some(event)
                })
                .collect())
        },
    )
    .await?;
    Ok(())
}

fn redispatch_cloud_task_id(original_dispatch_id: &str, repair_epoch: &str) -> String {
    cloud_task_id(
        "d",
        &format!("{original_dispatch_id}:repair:{repair_epoch}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch::EnqueueOptions;
    use crate::error::Result as FlowResult;

    use crate::orchestration::OrchestrationLedgerWriter;
    use crate::orchestration::accepted_plan::{AcceptedRunPlan, plan_path};
    use crate::orchestration::callbacks::{
        CallbackContext, CallbackResult, TaskCompletedRequest, TaskCompletedResponse,
        TaskState as CallbackTaskState, TaskStateLookup, TaskTokenValidator, WorkerOutcome,
        handle_task_completed,
    };
    use crate::orchestration::compactor::fold::{
        DispatchStatus, FoldState, RunState, TaskRow, TaskState,
    };
    use crate::orchestration::compactor::manifest::Watermarks;
    use crate::orchestration::controllers::{ReadyDispatchAction, ReadyDispatchController};
    use crate::orchestration::events::{OutputVisibilityUpdate, TaskDef, TriggerInfo};
    use crate::orchestration::flow_service::test_support::ListDeniedBackend;
    use arco_core::lock::{DEFAULT_LOCK_TTL, DistributedLock};
    use arco_core::{FlowPaths, MemoryBackend, StorageBackend, WritePrecondition};
    use arco_worker_contract::WorkerDispatchEnvelope;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use std::future::Future;
    use std::sync::Mutex;
    use tower::ServiceExt;

    const TENANT: &str = "tenant-wiring";
    const WORKSPACE: &str = "workspace-wiring";
    const RUN_ID: &str = "run_wiring";
    const TASK_KEY: &str = "extract";
    /// A second task of the same run, used where one task must stay RUNNING.
    const PEER_TASK_KEY: &str = "publish";

    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    #[tokio::test]
    async fn refresh_error_does_not_fail_activation() {
        const CHILD: &str = "ARCO_TEST_REFRESH_ERROR_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "orchestration::sweeper_service::tests::refresh_error_does_not_fail_activation",
                ])
                .env(CHILD, "1")
                .env("ARCO_FLOW_LEASE_EXPIRY_FOLD_READY", "true")
                .output()
                .expect("run isolated test");
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new()).await.unwrap();
        });
        let mut state = test_state(memory_storage(), SweeperClock::system());
        state.orch_compactor_url = Some(format!("http://{address}").into());
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let (status, summary) = post_run_summary(state).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert!(
            handle
                .render()
                .lines()
                .any(|line| line == "arco_flow_lease_expiry_refresh_failed_total 1"),
            "one failed refresh should increment the counter once: {}",
            handle.render()
        );
        server.abort();
    }

    /// Resolves callback task state from a folded projection, mirroring what
    /// the API's Parquet-backed lookup does for the real callback route.
    struct FoldStateLookup {
        state: FoldState,
    }

    impl TaskStateLookup for FoldStateLookup {
        fn get_task_state(
            &self,
            _task_id: &str,
        ) -> impl Future<Output = Result<Option<CallbackTaskState>, String>> + Send {
            let row = self
                .state
                .tasks
                .get(&(RUN_ID.to_string(), TASK_KEY.to_string()))
                .cloned();
            let cancel_requested = self
                .state
                .runs
                .get(RUN_ID)
                .is_some_and(|run| run.cancel_requested);
            async move {
                Ok(row.map(|row| CallbackTaskState {
                    state: match row.state {
                        TaskState::Planned => "PLANNED",
                        TaskState::Blocked => "BLOCKED",
                        TaskState::Ready => "READY",
                        TaskState::Dispatched => "DISPATCHED",
                        TaskState::Running => "RUNNING",
                        TaskState::Succeeded => "SUCCEEDED",
                        TaskState::Failed => "FAILED",
                        TaskState::Skipped => "SKIPPED",
                        TaskState::Cancelled => "CANCELLED",
                        TaskState::RetryWait => "RETRY_WAIT",
                    }
                    .to_string(),
                    attempt: row.attempt,
                    attempt_id: row.attempt_id.clone().unwrap_or_default(),
                    run_id: row.run_id.clone(),
                    task_key: row.task_key.clone(),
                    asset_key: row.asset_key.clone(),
                    partition_key: row.partition_key,
                    code_version: None,
                    cancel_requested,
                    requires_visible_output: row.requires_visible_output,
                }))
            }
        }
    }

    struct AllowAllTokens;

    impl TaskTokenValidator for AllowAllTokens {
        async fn validate_task_token(
            &self,
            _task_id: &str,
            _run_id: &str,
            _attempt: u32,
            _attempt_id: &str,
            _token: &str,
        ) -> Result<(), String> {
            Ok(())
        }
    }

    struct EnqueueAllTasks;

    #[async_trait::async_trait]
    impl HttpTaskEnqueuer for EnqueueAllTasks {
        async fn enqueue_http(
            &self,
            task_id: &str,
            _target_url: &str,
            _body: &[u8],
            _options: EnqueueOptions,
            _audience: Option<&str>,
            _extra_headers: Option<HashMap<String, String>>,
        ) -> FlowResult<EnqueueResult> {
            Ok(EnqueueResult::Enqueued {
                message_id: task_id.to_string(),
            })
        }
    }

    fn test_state(storage: ScopedStorage, clock: SweeperClock) -> SweeperServiceState {
        SweeperServiceState {
            tenant_id: TENANT.to_string(),
            workspace_id: WORKSPACE.to_string(),
            storage: storage.clone(),
            compactor: MicroCompactor::new(storage.clone()),
            ledger: LedgerWriter::new(storage),
            orch_compactor_url: None,
            task_queue: Arc::new(EnqueueAllTasks),
            worker_dispatch_headers: Redacted::default(),
            dispatch_target_url: "https://worker.invalid/dispatch".to_string(),
            dispatch_target_audience: "https://worker.invalid".to_string(),
            callback_base_url: "https://api.invalid".to_string(),
            task_token_config: TaskTokenConfig {
                hs256_secret: "test-task-token-secret-32-bytes!!".into(),
                issuer: Some("issuer".to_string()),
                audience: Some("audience".to_string()),
                ttl_seconds: 3_600,
            },
            max_reaps: 100,
            clock,
        }
    }

    fn memory_storage() -> ScopedStorage {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).expect("scoped storage");
        futures::executor::block_on(MicroCompactor::provision_workspace(&storage)).unwrap();
        storage
    }

    /// Appends events through the real ledger and folds them with the real
    /// compactor, exactly as every deployed writer does.
    async fn append_and_compact(state: &SweeperServiceState, events: Vec<OrchestrationEvent>) {
        append_events_and_compact(&state.ledger, None, events)
            .await
            .expect("append and compact");
    }

    fn run_triggered() -> OrchestrationEvent {
        OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::RunTriggered {
                run_id: RUN_ID.to_string(),
                plan_id: "plan_wiring".to_string(),
                trigger: TriggerInfo::Manual {
                    user_id: "tester".to_string(),
                },
                root_assets: vec![TASK_KEY.to_string()],
                run_key: None,
                labels: HashMap::new(),
                code_version: None,
            },
        )
    }

    fn plan_created(heartbeat_timeout_sec: u32) -> OrchestrationEvent {
        plan_created_for(&[TASK_KEY], heartbeat_timeout_sec)
    }

    /// A plan of independent root tasks, each with three attempts.
    fn plan_created_for(task_keys: &[&str], heartbeat_timeout_sec: u32) -> OrchestrationEvent {
        OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::PlanCreated {
                run_id: RUN_ID.to_string(),
                plan_id: "plan_wiring".to_string(),
                tasks: task_keys
                    .iter()
                    .map(|task_key| TaskDef {
                        key: (*task_key).to_string(),
                        depends_on: Vec::new(),
                        asset_key: Some(format!("analytics.{task_key}")),
                        partition_key: None,
                        max_attempts: 3,
                        heartbeat_timeout_sec,
                        requires_visible_output: false,
                    })
                    .collect(),
            },
        )
    }

    /// Drives the real ready-dispatch controller and folds its decision, which
    /// is how attempt 1 reaches DISPATCHED in the deployed loop.
    async fn dispatch_first_attempt(state: &SweeperServiceState) -> (u32, String) {
        let (manifest, fold_state) = state.compactor.load_state().await.expect("load state");
        let actions = ReadyDispatchController::with_defaults().reconcile(&manifest, &fold_state);
        let ReadyDispatchAction::EmitDispatchRequested {
            attempt,
            attempt_id,
            worker_queue,
            dispatch_id,
            ..
        } = actions
            .into_iter()
            .find(|action| matches!(action, ReadyDispatchAction::EmitDispatchRequested { .. }))
            .expect("the ready-dispatch controller must emit attempt 1")
        else {
            unreachable!("filtered to EmitDispatchRequested");
        };

        append_and_compact(
            state,
            vec![OrchestrationEvent::new(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::DispatchRequested {
                    run_id: RUN_ID.to_string(),
                    task_key: TASK_KEY.to_string(),
                    attempt,
                    attempt_id: attempt_id.clone(),
                    worker_queue,
                    dispatch_id,
                },
            )],
        )
        .await;
        (attempt, attempt_id)
    }

    async fn post_run(state: SweeperServiceState) -> StatusCode {
        let response = router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/run")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("router response");
        response.status()
    }

    /// #337, at the wiring level: fold, real callback route, real ledger, real
    /// compactor and the real sweeper `/run` route must converge a first
    /// failure onto a dispatched second attempt. Without the fold-scheduled
    /// deadline the sweeper emits no retry dispatch at all, so this test fails
    /// on the unfixed code rather than on a hand-built event.
    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "the wiring regression keeps the full failure-to-retry sequence visible"
    )]
    async fn sweeper_route_converges_a_failed_first_attempt_onto_a_dispatched_retry() {
        let storage = memory_storage();
        let state = test_state(storage.clone(), SweeperClock::system());

        append_and_compact(&state, vec![run_triggered()]).await;
        append_and_compact(&state, vec![plan_created(300)]).await;
        let (attempt, attempt_id) = dispatch_first_attempt(&state).await;
        assert_eq!(attempt, 1);

        append_and_compact(
            &state,
            vec![OrchestrationEvent::new(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::TaskStarted {
                    run_id: RUN_ID.to_string(),
                    task_key: TASK_KEY.to_string(),
                    attempt,
                    attempt_id: attempt_id.clone(),
                    worker_id: "worker-1".to_string(),
                },
            )],
        )
        .await;

        // The actual worker callback route records the failure.
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let lookup = FoldStateLookup { state: fold_state };
        let ctx = CallbackContext::new(
            Arc::new(state.ledger.clone()),
            Arc::new(AllowAllTokens),
            TENANT,
            WORKSPACE,
        );
        let callback_id = callback_task_id(RUN_ID, TASK_KEY);
        let result = handle_task_completed(
            &ctx,
            &callback_id,
            "token",
            TaskCompletedRequest {
                attempt,
                attempt_id: attempt_id.clone(),
                worker_id: "worker-1".to_string(),
                traceparent: None,
                outcome: WorkerOutcome::Failed,
                completed_at: None,
                output: None,
                error: None,
                metrics: None,
                cancelled_during_phase: None,
                partial_progress: None,
            },
            &lookup,
        )
        .await;
        assert!(
            matches!(result, CallbackResult::Ok(_)),
            "the failure callback must be accepted: {result:?}"
        );

        // Compact the callback's durable event, as the compactor would.
        compact_all_ledger_events(&state).await;

        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let task = fold_state
            .tasks
            .get(&(RUN_ID.to_string(), TASK_KEY.to_string()))
            .expect("task row");
        assert_eq!(task.state, TaskState::RetryWait);
        let deadline = task
            .retry_not_before
            .expect("the fold must durably schedule the first retry deadline (#337)");

        // Advance the sweeper's clock past the durable deadline and invoke the
        // real route.
        let state_after_deadline = SweeperServiceState {
            clock: SweeperClock {
                fixed: Some(deadline + chrono::Duration::seconds(1)),
            },
            ..state.clone()
        };
        assert_eq!(post_run(state_after_deadline).await, StatusCode::OK);

        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let task = fold_state
            .tasks
            .get(&(RUN_ID.to_string(), TASK_KEY.to_string()))
            .expect("task row");
        assert_eq!(
            task.state,
            TaskState::Dispatched,
            "the sweeper route must dispatch the retry attempt"
        );
        assert_eq!(task.attempt, 2);
        assert_eq!(
            task.retry_not_before, None,
            "dispatching the retry clears the durable deadline"
        );

        let retry_dispatch_id = DispatchOutboxRow::dispatch_id(RUN_ID, TASK_KEY, 2);
        let outbox_row = fold_state
            .dispatch_outbox
            .get(&retry_dispatch_id)
            .expect("the retry must have a pending outbox record");
        assert_eq!(outbox_row.attempt, 2);
        assert_eq!(outbox_row.status, DispatchStatus::Pending);

        // The retry dispatch is a real ledger fact, not a test fixture.
        let ledger_events = read_ledger_events(&storage).await;
        assert!(
            ledger_events.iter().any(|event| matches!(
                &event.data,
                OrchestrationEventData::DispatchRequested { attempt: 2, .. }
            )),
            "the ledger must contain the sweeper's retry DispatchRequested"
        );
    }

    /// #338 at the wiring level, under the H4 remedy: `/run` derives ledger
    /// freshness from the orchestration compaction lock. A fully folded ledger
    /// with a current watermark reaps the zombie; an append epoch that never
    /// published does not; and neither does a durable-but-unfolded straggler
    /// appended outside the lock protocol, which the witness cannot see.
    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "the wiring regression compares all three freshness cases in one test"
    )]
    async fn sweeper_route_reaps_zombie_only_on_evidence_it_can_actually_prove() {
        // (a) Fully folded ledger, stale RUNNING task: the reap happens.
        let storage = memory_storage();
        let state = test_state(storage.clone(), SweeperClock::system());
        seed_stale_running_task(&state).await;
        // Compaction is current by wall clock: the heartbeat was folded now,
        // and it reports liveness from outside the staleness window.
        assert_eq!(post_run(state.clone()).await, StatusCode::OK);

        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let task = fold_state
            .tasks
            .get(&(RUN_ID.to_string(), TASK_KEY.to_string()))
            .expect("task row");
        assert_ne!(
            task.state,
            TaskState::Running,
            "a stale RUNNING task on a fully folded ledger must be reaped"
        );
        let ledger_events = read_ledger_events(&storage).await;
        assert!(
            ledger_events.iter().any(|event| matches!(
                &event.data,
                OrchestrationEventData::TaskFinished {
                    outcome: TaskOutcome::Failed,
                    worker_id,
                    ..
                } if worker_id == "anti-entropy"
            )),
            "the reap must be a real appended TaskFinished(Failed) event"
        );

        // (b) An event appended under the lock whose acquisition released
        // without compacting: the append epoch never published, freshness is
        // Stale, no reap.
        let storage = memory_storage();
        let state = test_state(storage.clone(), SweeperClock::system());
        seed_stale_running_task(&state).await;
        let guard = DistributedLock::new(
            storage.backend().clone(),
            orchestration_compaction_lock_path(),
        )
        .acquire(DEFAULT_LOCK_TTL, 10)
        .await
        .expect("acquire lock");
        state
            .ledger
            .append(OrchestrationEvent::new(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::RunCancelRequested {
                    run_id: "run_other".to_string(),
                    requested_by: "tester".to_string(),
                    reason: None,
                },
            ))
            .await
            .expect("append unprocessed event");
        guard.release().await.expect("release without compacting");

        assert_eq!(post_run(state.clone()).await, StatusCode::OK);

        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let task = fold_state
            .tasks
            .get(&(RUN_ID.to_string(), TASK_KEY.to_string()))
            .expect("task row");
        assert_eq!(
            task.state,
            TaskState::Running,
            "an unpublished append epoch must block the reap"
        );

        // (c) H4: a durable-but-unfolded straggler appended outside the lock
        // protocol, here with an id *below* the watermark. The witness cannot
        // see it, so freshness still reports Current while the projection is
        // missing that event. The reap must not proceed on evidence that
        // cannot exclude it.
        let storage = memory_storage();
        let state = test_state(storage.clone(), SweeperClock::system());
        let stale_heartbeat = seed_stale_running_task(&state).await;

        let (manifest, fold_state) = state.compactor.load_state().await.expect("load state");
        let watermark = manifest
            .watermarks
            .events_processed_through
            .clone()
            .expect("a watermark after folding");
        let watermark_ulid = Ulid::from_string(&watermark).expect("watermark is a ULID");

        // Mint the straggler one millisecond *below* the watermark and append
        // it without the lock and without folding.
        let mut straggler = OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::RunCancelRequested {
                run_id: RUN_ID.to_string(),
                requested_by: "tester".to_string(),
                reason: None,
            },
        );
        straggler.event_id = Ulid::from_parts(watermark_ulid.timestamp_ms() - 1, 0).to_string();
        assert!(
            straggler.event_id.as_str() < watermark.as_str(),
            "the straggler must sort below the fold watermark"
        );
        state
            .ledger
            .append(straggler)
            .await
            .expect("append straggler");

        let freshness = orchestration_ledger_freshness(&storage, &manifest).await;
        assert_eq!(
            freshness,
            LedgerFreshness::Current,
            "the epoch witness cannot see an append made outside the lock protocol"
        );

        let tasks: Vec<_> = fold_state.tasks.values().cloned().collect();

        // With a stale wall clock, freshness is the only thing that could
        // authorise the reap — and it must not.
        let stale_watermarks = Watermarks {
            last_processed_at: stale_heartbeat - chrono::Duration::hours(2),
            ..manifest.watermarks.clone()
        };
        let repairs = AntiEntropySweeper::with_defaults().scan_with_ledger_freshness(
            &stale_watermarks,
            freshness,
            &tasks,
            &[],
            Utc::now(),
        );
        assert!(
            !repairs.iter().any(Repair::is_destructive),
            "ledger freshness alone must not authorise the destructive reap: {repairs:?}"
        );
        assert!(
            repairs
                .iter()
                .any(|repair| matches!(repair, Repair::SkippedDueToLag { .. })),
            "the suppressed reap must be reported: {repairs:?}"
        );
    }

    /// Seeds a run whose single task is RUNNING with a stale heartbeat, folded
    /// through the real ledger and compactor. Returns the heartbeat time.
    async fn seed_stale_running_task(state: &SweeperServiceState) -> chrono::DateTime<Utc> {
        append_and_compact(state, vec![run_triggered()]).await;
        append_and_compact(state, vec![plan_created(300)]).await;
        let (attempt, attempt_id) = dispatch_first_attempt(state).await;
        append_and_compact(
            state,
            vec![OrchestrationEvent::new_with_timestamp(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::TaskStarted {
                    run_id: RUN_ID.to_string(),
                    task_key: TASK_KEY.to_string(),
                    attempt,
                    attempt_id: attempt_id.clone(),
                    worker_id: "worker-1".to_string(),
                },
                Utc::now() - chrono::Duration::seconds(400),
            )],
        )
        .await;

        // The heartbeat is folded *now* (so the compaction watermark is fresh)
        // but reports liveness from well outside the staleness window, which is
        // the shape of a worker that died mid-attempt in a busy workspace.
        let heartbeat_at = Utc::now() - chrono::Duration::seconds(400);
        let heartbeat = OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::TaskHeartbeat {
                run_id: RUN_ID.to_string(),
                task_key: TASK_KEY.to_string(),
                attempt,
                attempt_id,
                worker_id: "worker-1".to_string(),
                heartbeat_at: Some(heartbeat_at),
                progress_pct: None,
                message: None,
            },
        );
        append_and_compact(state, vec![heartbeat]).await;
        heartbeat_at
    }

    #[tokio::test]
    async fn sweeper_reaps_crashed_worker_after_one_hour_idle() {
        let storage = memory_storage();
        let state = test_state(storage, SweeperClock::system());
        append_and_compact(&state, vec![run_triggered()]).await;
        append_and_compact(&state, vec![plan_created(300)]).await;
        let (attempt, attempt_id) = dispatch_first_attempt(&state).await;
        append_and_compact(
            &state,
            vec![OrchestrationEvent::new(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::TaskStarted {
                    run_id: RUN_ID.to_string(),
                    task_key: TASK_KEY.to_string(),
                    attempt,
                    attempt_id,
                    worker_id: "worker-1".to_string(),
                },
            )],
        )
        .await;
        state
            .compactor
            .clone()
            .with_lease_expiry_fold_support(true)
            .compact_events(vec![])
            .await
            .expect("publish reader marker");
        let (manifest, running) = state.compactor.load_state().await.expect("load state");
        assert!(crate::orchestration::compactor::manifest_supports(
            &manifest,
            crate::orchestration::compactor::LEASE_EXPIRY_V1
        ));
        assert!(task_row(&running, TASK_KEY).last_heartbeat_at.is_none());
        let now = manifest.watermarks.last_processed_at + chrono::Duration::hours(1);
        let (status, summary) = post_run_summary(at(&state, now)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["repairs_created"], 1, "{summary}");
        let (_, folded) = state.compactor.load_state().await.expect("load state");
        let row = task_row(&folded, TASK_KEY);
        assert_eq!(row.state, TaskState::RetryWait);
        assert_eq!(row.error_message.as_deref(), Some("lease_expired"));
        let retry_at =
            now.max(row.retry_not_before.expect("retry deadline") + chrono::Duration::seconds(1));
        let (status, summary) = post_run_summary(at(&state, retry_at)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        let (_, retried) = state.compactor.load_state().await.expect("load retry");
        assert!(
            retried
                .dispatch_outbox
                .values()
                .any(|row| row.run_id == RUN_ID && row.task_key == TASK_KEY && row.attempt == 2)
        );
    }

    #[tokio::test]
    async fn heartbeat_accepted_after_sweeper_load_wins_over_expiry() {
        let (backend, storage, inspection) = list_denied_storage();
        let state = test_state(storage, SweeperClock::system());
        seed_stale_running_task(&state).await;
        state
            .compactor
            .clone()
            .with_lease_expiry_fold_support(true)
            .compact_events(vec![])
            .await
            .expect("publish reader marker");
        let (manifest, folded) = state.compactor.load_state().await.expect("load state");
        assert!(crate::orchestration::compactor::manifest_supports(
            &manifest,
            crate::orchestration::compactor::LEASE_EXPIRY_V1
        ));
        let task = task_row(&folded, TASK_KEY);
        let now = manifest.watermarks.last_processed_at + chrono::Duration::hours(1);
        let (reached, release) = backend.pause_next_lock_read();
        let running = tokio::spawn(post_run_summary(at(&state, now)));
        tokio::time::timeout(std::time::Duration::from_secs(10), reached.notified())
            .await
            .expect("sweeper reached the lock read");
        let observed_id = Ulid::from_string(&task.row_version).expect("observed ULID");
        let mut heartbeat = OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::TaskHeartbeat {
                run_id: RUN_ID.to_string(),
                task_key: TASK_KEY.to_string(),
                attempt: task.attempt,
                attempt_id: task.attempt_id.expect("attempt id"),
                worker_id: "worker-1".into(),
                heartbeat_at: Some(Utc::now()),
                progress_pct: None,
                message: None,
            },
        );
        heartbeat.event_id =
            Ulid(observed_id.0.checked_sub(1_000_000).expect("older ULID")).to_string();
        let heartbeat_id = heartbeat.event_id.clone();
        append_events_and_compact(
            &LedgerWriter::new(inspection.clone()),
            None,
            vec![heartbeat],
        )
        .await
        .expect("accept heartbeat");
        let (_, renewed) = state
            .compactor
            .load_state()
            .await
            .expect("load renewed task");
        assert_eq!(task_row(&renewed, TASK_KEY).row_version, heartbeat_id);
        release.notify_one();
        let (status, _) = running.await.expect("sweeper task");
        assert_eq!(status, StatusCode::OK);
        let (_, folded) = state.compactor.load_state().await.expect("load state");
        assert_eq!(task_row(&folded, TASK_KEY).state, TaskState::Running);
        assert!(
            read_ledger_events(&inspection)
                .await
                .iter()
                .any(|event| matches!(event.data, OrchestrationEventData::TaskLeaseExpired { .. }))
        );
    }

    /// Compacts every ledger event, mirroring a compactor catching up.
    async fn compact_all_ledger_events(state: &SweeperServiceState) {
        let paths: Vec<String> = state
            .storage
            .list(FlowPaths::ORCHESTRATION_LEDGER_PREFIX)
            .await
            .expect("list ledger")
            .into_iter()
            .map(|path| path.as_str().to_string())
            .collect();
        state
            .compactor
            .compact_events(paths)
            .await
            .expect("compact ledger");
    }

    /// Reads every appended ledger event.
    async fn read_ledger_events(storage: &ScopedStorage) -> Vec<OrchestrationEvent> {
        let mut paths: Vec<String> = storage
            .list(FlowPaths::ORCHESTRATION_LEDGER_PREFIX)
            .await
            .expect("list ledger")
            .into_iter()
            .map(|path| path.as_str().to_string())
            .collect();
        paths.sort();
        let mut events = Vec::new();
        for path in paths {
            let bytes = storage.get_raw(&path).await.expect("read event");
            events.push(serde_json::from_slice(&bytes).expect("parse event"));
        }
        events
    }

    /// Storage that refuses every listing, as the flow controller identity is
    /// granted, plus a list-capable handle on the same objects for seeding and
    /// inspection. Returns `(backend, sweeper storage, inspection storage)`.
    fn list_denied_storage() -> (Arc<ListDeniedBackend>, ScopedStorage, ScopedStorage) {
        let backend = Arc::new(ListDeniedBackend::default());
        let storage =
            ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scoped storage");
        let inspection =
            ScopedStorage::new(backend.full_access(), TENANT, WORKSPACE).expect("scoped storage");
        futures::executor::block_on(MicroCompactor::provision_workspace(&inspection)).unwrap();
        (backend, storage, inspection)
    }

    /// Appends callback events the way the API's compacting ledger writer
    /// does: inside one acquisition of the orchestration compaction lock,
    /// folded under its fencing token before the callback returns.
    struct LockedCompactingLedger {
        ledger: LedgerWriter,
    }

    impl OrchestrationLedgerWriter for LockedCompactingLedger {
        async fn write_event(&self, event: &OrchestrationEvent) -> Result<(), String> {
            self.write_events(vec![event.clone()]).await
        }

        async fn write_events(&self, events: Vec<OrchestrationEvent>) -> Result<(), String> {
            append_events_and_compact(&self.ledger, None, events)
                .await
                .map_err(|error| error.to_string())
        }
    }

    /// Invokes the real `/run` route and returns its status and summary body.
    async fn post_run_summary(state: SweeperServiceState) -> (StatusCode, serde_json::Value) {
        let response = router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/run")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("router response");
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body");
        let summary = serde_json::from_slice(&body).expect("run summary JSON");
        (status, summary)
    }

    /// Drives the real ready-dispatch controller and folds every first attempt
    /// it emits. Returns `(task_key, attempt, attempt_id)` per dispatched task.
    async fn dispatch_ready_attempts(state: &SweeperServiceState) -> Vec<(String, u32, String)> {
        let (manifest, fold_state) = state.compactor.load_state().await.expect("load state");
        let mut attempts = Vec::new();
        let mut events = Vec::new();
        for action in ReadyDispatchController::with_defaults().reconcile(&manifest, &fold_state) {
            if let ReadyDispatchAction::EmitDispatchRequested {
                run_id,
                task_key,
                attempt,
                attempt_id,
                worker_queue,
                dispatch_id,
            } = action
            {
                attempts.push((task_key.clone(), attempt, attempt_id.clone()));
                events.push(OrchestrationEvent::new(
                    TENANT,
                    WORKSPACE,
                    OrchestrationEventData::DispatchRequested {
                        run_id,
                        task_key,
                        attempt,
                        attempt_id,
                        worker_queue,
                        dispatch_id,
                    },
                ));
            }
        }
        append_and_compact(state, events).await;
        attempts
    }

    /// Records a failed attempt of `extract` through the real callback route,
    /// whose ledger appends and folds under the orchestration compaction lock.
    async fn fail_attempt_through_callback(
        state: &SweeperServiceState,
        attempt: u32,
        attempt_id: &str,
    ) {
        let result =
            complete_attempt_through_callback(state, attempt, attempt_id, WorkerOutcome::Failed)
                .await;
        assert!(
            matches!(result, CallbackResult::Ok(_)),
            "the failure callback must be accepted: {result:?}"
        );
    }

    /// Reports `outcome` for an attempt of `extract` through the real callback
    /// route and returns the route's answer.
    async fn complete_attempt_through_callback(
        state: &SweeperServiceState,
        attempt: u32,
        attempt_id: &str,
        outcome: WorkerOutcome,
    ) -> CallbackResult<TaskCompletedResponse> {
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let lookup = FoldStateLookup { state: fold_state };
        let ctx = CallbackContext::new(
            Arc::new(LockedCompactingLedger {
                ledger: state.ledger.clone(),
            }),
            Arc::new(AllowAllTokens),
            TENANT,
            WORKSPACE,
        );
        // The locked, compacting ledger makes this future large; box it.
        Box::pin(handle_task_completed(
            &ctx,
            &callback_task_id(RUN_ID, TASK_KEY),
            "token",
            TaskCompletedRequest {
                attempt,
                attempt_id: attempt_id.to_string(),
                worker_id: "worker-1".to_string(),
                traceparent: None,
                outcome,
                completed_at: None,
                output: None,
                error: None,
                metrics: None,
                cancelled_during_phase: None,
                partial_progress: None,
            },
            &lookup,
        ))
        .await
    }

    /// Seeds an idle workspace in which `extract` failed its first attempt
    /// through the real callback route and now waits in RETRY_WAIT. Every
    /// write is appended and folded inside one acquisition of the
    /// orchestration compaction lock, as the deployed writers do.
    ///
    /// With `stale_running_peer`, a second task of the same run is RUNNING
    /// with a heartbeat from outside its 330 s staleness window, folded before
    /// the failure.
    ///
    /// Returns a sweeper clock past the retry deadline and more than the
    /// five-minute compaction-lag guard after the last fold: the idle shape
    /// in which the wall clock alone cannot tell idle from lagging.
    async fn seed_idle_retry_wait(
        state: &SweeperServiceState,
        stale_running_peer: bool,
    ) -> chrono::DateTime<Utc> {
        let task_keys: &[&str] = if stale_running_peer {
            &[TASK_KEY, PEER_TASK_KEY]
        } else {
            &[TASK_KEY]
        };
        append_and_compact(state, vec![run_triggered()]).await;
        append_and_compact(state, vec![plan_created_for(task_keys, 300)]).await;
        let attempts = dispatch_ready_attempts(state).await;
        assert_eq!(
            attempts.len(),
            task_keys.len(),
            "every root task must be dispatched: {attempts:?}"
        );
        let started = attempts
            .iter()
            .map(|(task_key, attempt, attempt_id)| {
                OrchestrationEvent::new(
                    TENANT,
                    WORKSPACE,
                    OrchestrationEventData::TaskStarted {
                        run_id: RUN_ID.to_string(),
                        task_key: task_key.clone(),
                        attempt: *attempt,
                        attempt_id: attempt_id.clone(),
                        worker_id: "worker-1".to_string(),
                    },
                )
            })
            .collect();
        append_and_compact(state, started).await;

        let attempt_of = |key: &str| {
            attempts
                .iter()
                .find(|(task_key, ..)| task_key == key)
                .map(|(_, attempt, attempt_id)| (*attempt, attempt_id.clone()))
                .expect("dispatched attempt")
        };
        if stale_running_peer {
            let (attempt, attempt_id) = attempt_of(PEER_TASK_KEY);
            append_and_compact(
                state,
                vec![OrchestrationEvent::new(
                    TENANT,
                    WORKSPACE,
                    OrchestrationEventData::TaskHeartbeat {
                        run_id: RUN_ID.to_string(),
                        task_key: PEER_TASK_KEY.to_string(),
                        attempt,
                        attempt_id,
                        worker_id: "worker-1".to_string(),
                        heartbeat_at: Some(Utc::now() - chrono::Duration::seconds(400)),
                        progress_pct: None,
                        message: None,
                    },
                )],
            )
            .await;
        }
        let (attempt, attempt_id) = attempt_of(TASK_KEY);
        fail_attempt_through_callback(state, attempt, &attempt_id).await;

        let (manifest, fold_state) = state.compactor.load_state().await.expect("load state");
        let task = fold_state
            .tasks
            .get(&(RUN_ID.to_string(), TASK_KEY.to_string()))
            .expect("task row");
        assert_eq!(task.state, TaskState::RetryWait);
        assert_eq!(task.attempt, 1);
        let deadline = task
            .retry_not_before
            .expect("the fold schedules the first retry deadline");
        (manifest.watermarks.last_processed_at + chrono::Duration::minutes(6))
            .max(deadline + chrono::Duration::seconds(1))
    }

    fn at(state: &SweeperServiceState, now: chrono::DateTime<Utc>) -> SweeperServiceState {
        SweeperServiceState {
            clock: SweeperClock { fixed: Some(now) },
            ..state.clone()
        }
    }

    fn task_row(fold_state: &FoldState, task_key: &str) -> TaskRow {
        fold_state
            .tasks
            .get(&(RUN_ID.to_string(), task_key.to_string()))
            .cloned()
            .expect("task row")
    }

    /// #337 under least privilege: the flow controller identity may read and
    /// create objects but not list them. In an idle workspace, whose
    /// wall-clock compaction watermark went stale only because nothing
    /// happened, a due RETRY_WAIT task must still be re-dispatched. A freshness
    /// check that lists the ledger is denied there, reports the ledger stale,
    /// and leaves the retry skipped until unrelated activity arrives.
    #[tokio::test]
    async fn sweeper_route_bootstraps_due_retry_in_idle_workspace_without_list_permission() {
        let (backend, storage, inspection) = list_denied_storage();
        let state = test_state(storage, SweeperClock::system());
        let clock = seed_idle_retry_wait(&state, false).await;

        // Precondition: by wall clock alone the workspace looks lagging.
        let (manifest, fold_state) = state.compactor.load_state().await.expect("load state");
        #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
        {
            // An older remote compactor has no capability-refresh endpoint.
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                axum::serve(listener, Router::new()).await.unwrap();
            });
            assert!(
                crate::compaction_client::refresh_remote_capability(
                    &format!("http://{address}"),
                    "refresh-fold-capability"
                )
                .await
                .is_err()
            );
            assert!(matches!(
                orchestration_ledger_freshness(&state.storage, &manifest).await,
                LedgerFreshness::Current
            ));
            server.abort();
        }
        let tasks: Vec<_> = fold_state.tasks.values().cloned().collect();
        let outbox: Vec<_> = fold_state.dispatch_outbox.values().cloned().collect();
        let unproven =
            AntiEntropySweeper::with_defaults().scan(&manifest.watermarks, &tasks, &outbox, clock);
        assert!(
            matches!(
                unproven.as_slice(),
                [Repair::SkippedDueToLag { task_key, .. }] if task_key == TASK_KEY
            ),
            "the wall-clock guard alone must skip the idle retry: {unproven:?}"
        );

        backend.take_operations();
        let (status, summary) = post_run_summary(at(&state, clock)).await;

        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["repairs_created"], 1, "{summary}");
        assert_eq!(summary["skipped_due_to_lag"], 0, "{summary}");
        let listings: Vec<String> = backend
            .take_operations()
            .into_iter()
            .filter(|operation| operation.starts_with("list "))
            .collect();
        assert!(
            listings.is_empty(),
            "the sweeper must not need list permission: {listings:?}"
        );

        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let task = task_row(&fold_state, TASK_KEY);
        assert_eq!(
            task.state,
            TaskState::Dispatched,
            "the retry must be dispatched"
        );
        assert_eq!(task.attempt, 2);
        assert_eq!(task.retry_not_before, None);
        let retry = fold_state
            .dispatch_outbox
            .get(&DispatchOutboxRow::dispatch_id(RUN_ID, TASK_KEY, 2))
            .expect("the retry must have an outbox record");
        assert_eq!(retry.status, DispatchStatus::Pending);
        assert!(
            read_ledger_events(&inspection)
                .await
                .iter()
                .any(|event| matches!(
                    &event.data,
                    OrchestrationEventData::DispatchRequested { attempt: 2, .. }
                )),
            "the ledger must contain the sweeper's retry DispatchRequested"
        );
    }

    /// The bootstrap that freshness allows is non-destructive only. In the
    /// same idle, list-denied workspace, a peer task RUNNING past its
    /// heartbeat window would be force-failed if compaction were current by
    /// wall clock. With only the freshness witness it must stay RUNNING and be
    /// reported as skipped, while the due retry is still re-dispatched.
    #[tokio::test]
    async fn sweeper_route_withholds_force_fail_while_bootstrapping_retry_in_idle_workspace() {
        let (_backend, storage, inspection) = list_denied_storage();
        let state = test_state(storage, SweeperClock::system());
        let clock = seed_idle_retry_wait(&state, true).await;

        // Precondition: with a current wall clock the same rows reap the peer.
        let (manifest, fold_state) = state.compactor.load_state().await.expect("load state");
        let tasks: Vec<_> = fold_state.tasks.values().cloned().collect();
        let outbox: Vec<_> = fold_state.dispatch_outbox.values().cloned().collect();
        let fresh = Watermarks {
            last_processed_at: clock,
            ..manifest.watermarks.clone()
        };
        let reaped = AntiEntropySweeper::with_defaults().scan_with_ledger_freshness(
            &fresh,
            LedgerFreshness::Current,
            &tasks,
            &outbox,
            clock,
        );
        assert!(
            reaped.iter().any(|repair| matches!(
                repair,
                Repair::FailStaleRunningTask { task_key, .. } if task_key == PEER_TASK_KEY
            )),
            "the peer must be stale enough to reap on a current wall clock: {reaped:?}"
        );

        let (status, summary) = post_run_summary(at(&state, clock)).await;

        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["repairs_created"], 1, "{summary}");
        assert_eq!(summary["skipped_due_to_lag"], 1, "{summary}");
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let retried = task_row(&fold_state, TASK_KEY);
        assert_eq!(
            (retried.state, retried.attempt),
            (TaskState::Dispatched, 2),
            "the retry bootstrap shows the witness was current"
        );
        assert_eq!(
            task_row(&fold_state, PEER_TASK_KEY).state,
            TaskState::Running
        );
        assert!(
            !read_ledger_events(&inspection).await.iter().any(|event| matches!(
                &event.data,
                OrchestrationEventData::TaskFinished { worker_id, .. } if worker_id == "anti-entropy"
            )),
            "freshness alone must never authorise the force-fail"
        );
    }

    /// A writer that appended under the lock and released without publishing
    /// leaves an append epoch open. The witness must report Stale, so the
    /// idle workspace keeps the compaction-lag guard and the retry stays
    /// skipped: the unpublished event here cancels this very run.
    #[tokio::test]
    async fn sweeper_route_keeps_retry_skipped_when_an_append_epoch_never_published() {
        let (_backend, storage, inspection) = list_denied_storage();
        let state = test_state(storage.clone(), SweeperClock::system());
        let clock = seed_idle_retry_wait(&state, false).await;

        let lock = DistributedLock::new(
            storage.backend().clone(),
            orchestration_compaction_lock_path(),
        );
        let guard = lock
            .acquire(DEFAULT_LOCK_TTL, 10)
            .await
            .expect("acquire lock");
        state
            .ledger
            .append(OrchestrationEvent::new(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::RunCancelRequested {
                    run_id: RUN_ID.to_string(),
                    requested_by: "tester".to_string(),
                    reason: None,
                },
            ))
            .await
            .expect("append the unpublished cancel");
        guard.release().await.expect("release lock");

        let (status, summary) = post_run_summary(at(&state, clock)).await;

        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["repairs_created"], 0, "{summary}");
        assert_eq!(summary["skipped_due_to_lag"], 1, "{summary}");
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let task = task_row(&fold_state, TASK_KEY);
        assert_eq!((task.state, task.attempt), (TaskState::RetryWait, 1));
        assert!(
            !read_ledger_events(&inspection)
                .await
                .iter()
                .any(|event| matches!(
                    &event.data,
                    OrchestrationEventData::DispatchRequested { attempt: 2, .. }
                )),
            "no retry may be dispatched while an append epoch is unpublished"
        );
    }

    /// Where the deployment has not granted the sweeper read access to the
    /// lock object, the witness is unreadable and the sweeper keeps the
    /// compaction-lag guard, exactly as it behaved before the witness existed.
    #[tokio::test]
    async fn sweeper_route_keeps_retry_skipped_when_the_lock_record_is_unreadable() {
        let (backend, storage, inspection) = list_denied_storage();
        let seeding = test_state(inspection, SweeperClock::system());
        let clock = seed_idle_retry_wait(&seeding, false).await;
        backend.deny_reads_of(orchestration_compaction_lock_path());

        let sweeper = test_state(storage, SweeperClock { fixed: Some(clock) });
        let (status, summary) = post_run_summary(sweeper).await;

        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["repairs_created"], 0, "{summary}");
        assert_eq!(summary["skipped_due_to_lag"], 1, "{summary}");
        let (_, fold_state) = seeding.compactor.load_state().await.expect("load state");
        let task = task_row(&fold_state, TASK_KEY);
        assert_eq!((task.state, task.attempt), (TaskState::RetryWait, 1));
    }

    /// Runs whose only task is stuck in DISPATCHED. The unreadable ones sort
    /// first, so the sweep meets them before any healthy repair.
    const MISSING_PLAN_RUN: &str = "run_a_missing";
    const CORRUPT_PLAN_RUN: &str = "run_b_corrupt";
    const HEALTHY_RUN: &str = "run_c_healthy";

    /// Accepts every task and keeps the envelopes it was given.
    #[derive(Default)]
    struct RecordingQueue {
        envelopes: Mutex<Vec<WorkerDispatchEnvelope>>,
    }

    #[async_trait::async_trait]
    impl HttpTaskEnqueuer for RecordingQueue {
        async fn enqueue_http(
            &self,
            task_id: &str,
            _target_url: &str,
            body: &[u8],
            _options: EnqueueOptions,
            _audience: Option<&str>,
            _extra_headers: Option<HashMap<String, String>>,
        ) -> FlowResult<EnqueueResult> {
            let envelope = serde_json::from_slice(body).expect("dispatch envelope");
            self.envelopes.lock().expect("queue lock").push(envelope);
            Ok(EnqueueResult::Enqueued {
                message_id: task_id.to_string(),
            })
        }
    }

    fn plan_id_of(run_id: &str) -> String {
        format!("plan_{run_id}")
    }

    /// A one-task accepted plan whose payload names its run.
    fn accepted_plan(run_id: &str) -> AcceptedRunPlan {
        let event = |data| OrchestrationEvent::new(TENANT, WORKSPACE, data);
        AcceptedRunPlan {
            version: 1,
            manifest: None,
            native_delta: None,
            events: vec![
                event(OrchestrationEventData::RunTriggered {
                    run_id: run_id.to_string(),
                    plan_id: plan_id_of(run_id),
                    trigger: TriggerInfo::Manual {
                        user_id: "tester".to_string(),
                    },
                    root_assets: vec![TASK_KEY.to_string()],
                    run_key: None,
                    labels: HashMap::new(),
                    code_version: None,
                }),
                event(OrchestrationEventData::PlanCreated {
                    run_id: run_id.to_string(),
                    plan_id: plan_id_of(run_id),
                    tasks: vec![TaskDef {
                        key: TASK_KEY.to_string(),
                        depends_on: Vec::new(),
                        asset_key: None,
                        partition_key: None,
                        max_attempts: 3,
                        heartbeat_timeout_sec: 300,
                        requires_visible_output: false,
                    }],
                }),
            ],
            task_payloads: [(TASK_KEY.to_string(), serde_json::json!({"frozen": run_id}))].into(),
        }
    }

    /// Completes the RUNNING peer task with an output claim that still awaits
    /// verification. The claimed object is absent, so verification can reach a
    /// definite verdict.
    async fn complete_peer_with_pending_output(state: &SweeperServiceState) {
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let peer = task_row(&fold_state, PEER_TASK_KEY);
        let attempt_id = peer.attempt_id.expect("peer attempt id");
        let object_path = task_output_path(RUN_ID, PEER_TASK_KEY, peer.attempt, &attempt_id);
        append_and_compact(
            state,
            vec![OrchestrationEvent::new(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::TaskCompletionRecorded {
                    run_id: RUN_ID.to_string(),
                    task_key: PEER_TASK_KEY.to_string(),
                    attempt: peer.attempt,
                    attempt_id,
                    worker_id: "worker-1".to_string(),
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
                    output_visibility: Some(OutputVisibilityUpdate {
                        visibility_state: OutputVisibilityState::Pending,
                        published_at: None,
                        publish_error: None,
                        publication: Some(PublicationDescriptor::parquet_v1(
                            object_path,
                            "1",
                            "a".repeat(64),
                            4,
                        )),
                    }),
                },
            )],
        )
        .await;
    }

    /// Seeds a due retry, an output awaiting verification, and three stuck
    /// dispatches: one whose accepted plan is gone, one whose accepted plan was
    /// changed after acceptance, and one whose accepted plan is intact.
    ///
    /// Returns a sweeper clock past the retry deadline and the stuck-dispatch
    /// timeout.
    async fn seed_unreadable_plans_beside_healthy_work(
        state: &SweeperServiceState,
    ) -> chrono::DateTime<Utc> {
        let retry_due = Box::pin(seed_idle_retry_wait(state, true)).await;
        complete_peer_with_pending_output(state).await;

        for run_id in [MISSING_PLAN_RUN, CORRUPT_PLAN_RUN, HEALTHY_RUN] {
            let plan = accepted_plan(run_id);
            let sha256 = plan
                .persist(&state.storage, run_id, &plan_id_of(run_id))
                .await
                .expect("persist accepted plan");
            append_and_compact(state, plan.publication_events(&sha256)).await;
        }
        let dispatched = dispatch_ready_attempts(state).await;
        assert_eq!(dispatched.len(), 3, "{dispatched:?}");

        let missing = plan_path(&plan_id_of(MISSING_PLAN_RUN)).expect("plan path");
        state.storage.delete(&missing).await.expect("delete plan");
        // Still a valid plan for the run, so only its checksum gives it away.
        let mut changed = accepted_plan(CORRUPT_PLAN_RUN);
        changed.task_payloads.insert(
            TASK_KEY.to_string(),
            serde_json::json!({"frozen": "changed"}),
        );
        let bytes = serde_json::to_vec(&changed).expect("encode changed plan");
        state
            .storage
            .put_raw(
                &plan_path(&plan_id_of(CORRUPT_PLAN_RUN)).expect("plan path"),
                bytes.into(),
                WritePrecondition::None,
            )
            .await
            .expect("overwrite plan");

        retry_due.max(Utc::now() + chrono::Duration::hours(1))
    }

    /// #930: a stuck dispatch whose accepted plan cannot be read fails alone.
    /// The healthy redispatch, the due retry and the output verification of the
    /// same pass must all still reach the fold.
    #[tokio::test]
    async fn unreadable_accepted_plans_do_not_discard_the_other_repairs_of_a_pass() {
        let state = test_state(memory_storage(), SweeperClock::system());
        let clock = Box::pin(seed_unreadable_plans_beside_healthy_work(&state)).await;
        let queue = Arc::new(RecordingQueue::default());
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);

        let (status, summary) = post_run_summary(SweeperServiceState {
            task_queue: queue.clone(),
            ..at(&state, clock)
        })
        .await;

        // Partial failure is reported the way the dispatcher reports it.
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{summary}");
        assert_eq!(summary["redispatch_attempted"], 3, "{summary}");
        assert_eq!(summary["redispatch_enqueued"], 1, "{summary}");
        assert_eq!(summary["redispatch_failed"], 2, "{summary}");
        assert_eq!(summary["repairs_created"], 1, "{summary}");
        assert_eq!(summary["publication_verdicts_recorded"], 1, "{summary}");
        let errors = summary["errors"].as_array().expect("errors");
        assert_eq!(errors.len(), 2, "{summary}");
        for (error, run_id, reason) in [
            (&errors[0], MISSING_PLAN_RUN, "reference is missing"),
            (&errors[1], CORRUPT_PLAN_RUN, "checksum mismatch"),
        ] {
            assert_eq!(error["kind"], "redispatch_prepare_failed", "{summary}");
            assert_eq!(
                error["id"],
                DispatchOutboxRow::dispatch_id(run_id, TASK_KEY, 1),
                "{summary}"
            );
            let message = error["message"].as_str().expect("message");
            assert!(message.contains(run_id), "{summary}");
            assert!(message.contains(reason), "{summary}");
        }
        assert!(
            handle
                .render()
                .lines()
                .any(|line| line == "arco_flow_dispatch_preparation_failed_total 2"),
            "{}",
            handle.render()
        );

        // Only the run with an intact plan is sent, with its frozen payload.
        let envelopes = std::mem::take(&mut *queue.envelopes.lock().expect("queue lock"));
        assert_eq!(envelopes.len(), 1, "{envelopes:?}");
        assert_eq!(envelopes[0].run_id, HEALTHY_RUN);
        assert_eq!(
            envelopes[0].payload,
            serde_json::json!({"frozen": HEALTHY_RUN})
        );

        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        for (run_id, repaired) in [
            (MISSING_PLAN_RUN, false),
            (CORRUPT_PLAN_RUN, false),
            (HEALTHY_RUN, true),
        ] {
            let dispatch_id = DispatchOutboxRow::dispatch_id(run_id, TASK_KEY, 1);
            let row = &fold_state.dispatch_outbox[&dispatch_id];
            assert_eq!(row.cloud_task_id.is_some(), repaired, "{run_id}");
        }
        let retried = task_row(&fold_state, TASK_KEY);
        assert_eq!(retried.state, TaskState::Dispatched);
        assert_eq!(retried.attempt, 2);
        assert_eq!(
            task_row(&fold_state, PEER_TASK_KEY).output_visibility_state,
            Some(OutputVisibilityState::Failed),
            "the claimed object is absent, so verification must reject it"
        );
    }

    /// Only the preparation of one redispatch is isolated. If the collected
    /// repairs cannot be appended and folded, the pass still aborts with that
    /// error and does not report a partial summary.
    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    #[tokio::test]
    async fn append_failure_still_aborts_a_pass_with_unreadable_plans() {
        let mut state = test_state(memory_storage(), SweeperClock::system());
        let clock = Box::pin(seed_unreadable_plans_beside_healthy_work(&state)).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let refusal = post(|| async { (StatusCode::FORBIDDEN, "compaction refused") });
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().route("/compact", refusal))
                .await
                .unwrap();
        });
        state.orch_compactor_url = Some(format!("http://{address}").into());

        let (status, body) = post_run_summary(at(&state, clock)).await;
        server.abort();

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert!(body.get("redispatch_failed").is_none(), "{body}");
        assert!(
            body["error"]
                .as_str()
                .expect("error message")
                .contains("compaction authorization failed"),
            "{body}"
        );
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(
            task_row(&fold_state, PEER_TASK_KEY).output_visibility_state,
            Some(OutputVisibilityState::Pending),
            "no later step may run after a failed append"
        );
    }

    #[test]
    fn redispatch_cloud_task_id_is_repair_scoped() {
        let original_dispatch_id = "dispatch:run1:extract:1";
        let original_cloud_id = cloud_task_id("d", original_dispatch_id);

        let repair_cloud_id = redispatch_cloud_task_id(original_dispatch_id, "outbox-v1");
        let retry_repair_cloud_id = redispatch_cloud_task_id(original_dispatch_id, "outbox-v1");
        let later_repair_cloud_id = redispatch_cloud_task_id(original_dispatch_id, "outbox-v2");

        assert_ne!(repair_cloud_id, original_cloud_id);
        assert_eq!(retry_repair_cloud_id, repair_cloud_id);
        assert_ne!(later_repair_cloud_id, original_cloud_id);
        assert_ne!(later_repair_cloud_id, repair_cloud_id);
    }

    #[test]
    fn sweeper_keeps_a_lost_publish_race_retryable() {
        assert_eq!(
            ApiError::from(Error::ConcurrentPublish).status,
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn sweeper_maps_missing_pointer_to_conflict() {
        let response = ApiError::from(Error::MissingManifestPointer {
            reason: crate::error::MissingPointerReason::CanonicalSnapshots(Vec::new()),
        })
        .into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }

    /// Cancels the run through the event the cancel API records.
    async fn cancel_run(state: &SweeperServiceState) {
        append_and_compact(
            state,
            vec![OrchestrationEvent::new(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::RunCancelRequested {
                    run_id: RUN_ID.to_string(),
                    requested_by: "tester".to_string(),
                    reason: None,
                },
            )],
        )
        .await;
    }

    async fn enable_lease_expiry(state: &SweeperServiceState) {
        state
            .compactor
            .clone()
            .with_lease_expiry_fold_support(true)
            .compact_events(vec![])
            .await
            .expect("publish reader marker");
    }

    /// Seeds a run cancelled while its tasks were RUNNING, whose `extract`
    /// task then reported a retryable failure. Returns the failed attempt's
    /// identity and a sweeper clock past its retry deadline.
    async fn seed_failure_after_cancel(
        state: &SweeperServiceState,
        task_keys: &[&str],
    ) -> (u32, String, chrono::DateTime<Utc>) {
        append_and_compact(state, vec![run_triggered()]).await;
        append_and_compact(state, vec![plan_created_for(task_keys, 300)]).await;
        let attempts = dispatch_ready_attempts(state).await;
        let started = attempts
            .iter()
            .map(|(task_key, attempt, attempt_id)| {
                OrchestrationEvent::new(
                    TENANT,
                    WORKSPACE,
                    OrchestrationEventData::TaskStarted {
                        run_id: RUN_ID.to_string(),
                        task_key: task_key.clone(),
                        attempt: *attempt,
                        attempt_id: attempt_id.clone(),
                        worker_id: "worker-1".to_string(),
                    },
                )
            })
            .collect();
        append_and_compact(state, started).await;
        cancel_run(state).await;

        let (_, attempt, attempt_id) = attempts
            .into_iter()
            .find(|(task_key, ..)| task_key == TASK_KEY)
            .expect("dispatched attempt");
        fail_attempt_through_callback(state, attempt, &attempt_id).await;

        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let task = task_row(&fold_state, TASK_KEY);
        assert_eq!(task.state, TaskState::RetryWait);
        assert!(!run_row(&fold_state).state.is_terminal());
        let clock = task.retry_not_before.expect("retry deadline") + chrono::Duration::seconds(1);
        (attempt, attempt_id, clock)
    }

    fn run_row(fold_state: &FoldState) -> &RunRow {
        fold_state.runs.get(RUN_ID).expect("run row")
    }

    /// Asserts that the run and its `extract` task are CANCELLED, that only
    /// `dispatches` dispatches were ever requested, and that another sweep an
    /// hour later appends nothing.
    async fn assert_cancelled_for_good(state: &SweeperServiceState, dispatches: usize) {
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(
            task_row(&fold_state, TASK_KEY).state,
            TaskState::Cancelled,
            "the sweep must settle the task instead of dispatching it"
        );
        let run = run_row(&fold_state);
        assert_eq!(run.state, RunState::Cancelled);
        assert_eq!(run.tasks_completed, run.tasks_total);
        assert!(run.completed_at.is_some());

        let events = read_ledger_events(&state.storage).await;
        let requested = events
            .iter()
            .filter(|event| matches!(event.data, OrchestrationEventData::DispatchRequested { .. }))
            .count();
        assert_eq!(requested, dispatches, "no new attempt may be dispatched");

        let later = Utc::now() + chrono::Duration::hours(1);
        let (status, summary) = post_run_summary(at(state, later)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["repairs_created"], 0, "{summary}");
        assert_eq!(
            read_ledger_events(&state.storage).await.len(),
            events.len(),
            "a settled run needs no further events"
        );
    }

    /// #900: a retryable failure reported after the cancel leaves RETRY_WAIT.
    /// The next sweep finishes the cancel without waiting for the retry
    /// deadline, and a late success stays refused.
    #[tokio::test]
    async fn sweeper_route_settles_a_cancelled_run_after_a_retryable_failure() {
        let state = test_state(memory_storage(), SweeperClock::system());
        let (attempt, attempt_id, clock) = seed_failure_after_cancel(&state, &[TASK_KEY]).await;

        let before_deadline = clock - chrono::Duration::seconds(2);
        let (status, summary) = post_run_summary(at(&state, before_deadline)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_cancelled_for_good(&state, 1).await;

        let late = complete_attempt_through_callback(
            &state,
            attempt,
            &attempt_id,
            WorkerOutcome::Succeeded,
        )
        .await;
        assert!(matches!(late, CallbackResult::Conflict(_)), "{late:?}");
        assert_cancelled_for_good(&state, 1).await;
    }

    /// #900: the bundled worker goes silent once it sees the cancel. The sweep
    /// that expires its lease also finishes the cancel, with and without
    /// checked lease expiry.
    #[tokio::test]
    async fn sweeper_route_settles_a_cancelled_run_in_the_sweep_that_expires_its_lease() {
        for checked_expiry in [false, true] {
            let state = test_state(memory_storage(), SweeperClock::system());
            seed_stale_running_task(&state).await;
            cancel_run(&state).await;
            if checked_expiry {
                enable_lease_expiry(&state).await;
            }

            let (status, summary) = post_run_summary(state.clone()).await;
            assert_eq!(status, StatusCode::OK, "{summary}");
            assert_cancelled_for_good(&state, 1).await;
        }
    }

    /// #900: checked expiry can also be folded before this sweep, by an older
    /// sweeper. The expired attempt accepts no completion, so the settlement
    /// must not depend on one.
    #[tokio::test]
    async fn sweeper_route_settles_a_cancelled_run_whose_lease_already_expired() {
        let state = test_state(memory_storage(), SweeperClock::system());
        let heartbeat_at = seed_stale_running_task(&state).await;
        cancel_run(&state).await;
        enable_lease_expiry(&state).await;
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let task = task_row(&fold_state, TASK_KEY);
        append_and_compact(
            &state,
            vec![OrchestrationEvent::new(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::TaskLeaseExpired {
                    run_id: RUN_ID.to_string(),
                    task_key: TASK_KEY.to_string(),
                    attempt: task.attempt,
                    attempt_id: task.attempt_id.expect("attempt id"),
                    observed_row_version: task.row_version,
                    observed_last_heartbeat_at: Some(heartbeat_at),
                    heartbeat_timeout_sec: 300,
                },
            )],
        )
        .await;
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(task_row(&fold_state, TASK_KEY).state, TaskState::RetryWait);

        let clock = Utc::now() + chrono::Duration::minutes(10);
        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_cancelled_for_good(&state, 1).await;
    }

    /// Dispatches the retry of a cancelled run, as the sweeper once did.
    async fn dispatch_retry_after_cancel(state: &SweeperServiceState) {
        dispatch_retry(state, RUN_ID).await;
    }

    async fn dispatch_retry(state: &SweeperServiceState, run_id: &str) {
        let dispatch_id = DispatchOutboxRow::dispatch_id(run_id, TASK_KEY, 2);
        append_and_compact(
            state,
            vec![OrchestrationEvent::new(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::DispatchRequested {
                    run_id: run_id.to_string(),
                    task_key: TASK_KEY.to_string(),
                    attempt: 2,
                    attempt_id: deterministic_attempt_id(&dispatch_id),
                    worker_queue: "default-queue".to_string(),
                    dispatch_id: dispatch_id.clone(),
                },
            )],
        )
        .await;
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let retried = task_in(&fold_state, run_id);
        assert_eq!((retried.state, retried.attempt), (TaskState::Dispatched, 2));
    }

    /// #900: before the fix the sweeper dispatched attempt 2, whose start was
    /// refused without a fact. Such a run settles on its next sweep, and the
    /// stuck dispatch is not sent again.
    #[tokio::test]
    async fn sweeper_route_settles_a_run_already_stuck_cancelling() {
        let queue = Arc::new(RecordingQueue::default());
        let state = SweeperServiceState {
            task_queue: queue.clone(),
            ..test_state(memory_storage(), SweeperClock::system())
        };
        seed_failure_after_cancel(&state, &[TASK_KEY]).await;
        dispatch_retry_after_cancel(&state).await;

        let clock = Utc::now() + chrono::Duration::minutes(11);
        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(summary["redispatch_attempted"], 0, "{summary}");
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_cancelled_for_good(&state, 2).await;
        assert!(queue.envelopes.lock().expect("queue lock").is_empty());
    }

    /// A plan folded after the cancel leaves READY tasks in a cancelled run.
    /// They are settled, not dispatched.
    #[tokio::test]
    async fn sweeper_route_settles_a_run_planned_after_its_cancel() {
        let state = test_state(memory_storage(), SweeperClock::system());
        append_and_compact(&state, vec![run_triggered()]).await;
        cancel_run(&state).await;
        append_and_compact(&state, vec![plan_created(300)]).await;

        let clock = Utc::now() + chrono::Duration::minutes(6);
        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_cancelled_for_good(&state, 0).await;
    }

    /// A task that still holds its lease is left to finish, and its genuine
    /// result stands. The run ends when it does.
    #[tokio::test]
    async fn sweeper_route_leaves_a_live_task_of_a_cancelled_run_running() {
        let state = test_state(memory_storage(), SweeperClock::system());
        let (_, _, clock) = seed_failure_after_cancel(&state, &[TASK_KEY, PEER_TASK_KEY]).await;

        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(task_row(&fold_state, TASK_KEY).state, TaskState::Cancelled);
        let peer = task_row(&fold_state, PEER_TASK_KEY);
        assert_eq!(peer.state, TaskState::Running);
        assert!(!run_row(&fold_state).state.is_terminal());

        let settled = read_ledger_events(&state.storage).await.len();
        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(read_ledger_events(&state.storage).await.len(), settled);

        append_and_compact(
            &state,
            vec![completed(
                PEER_TASK_KEY,
                peer.attempt,
                peer.attempt_id.expect("attempt id"),
            )],
        )
        .await;
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(
            task_row(&fold_state, PEER_TASK_KEY).state,
            TaskState::Succeeded
        );
        assert_cancelled_for_good(&state, 2).await;
    }

    /// A worker's success for one attempt.
    fn completed(task_key: &str, attempt: u32, attempt_id: String) -> OrchestrationEvent {
        OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::TaskFinished {
                run_id: RUN_ID.to_string(),
                task_key: task_key.to_string(),
                attempt,
                attempt_id,
                worker_id: "worker-1".to_string(),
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
            },
        )
    }

    /// With checked lease expiry, a heartbeat or a success accepted after the
    /// sweep's freshness check, but before its append, beats both the expiry
    /// and the settlement. The unconditional expiry gives no such guarantee.
    #[tokio::test]
    async fn worker_facts_accepted_after_sweeper_load_win_over_cancel_settlement() {
        for finishes in [false, true] {
            let (backend, storage, inspection) = list_denied_storage();
            let state = test_state(storage, SweeperClock::system());
            seed_stale_running_task(&state).await;
            cancel_run(&state).await;
            enable_lease_expiry(&state).await;
            let (_, folded) = state.compactor.load_state().await.expect("load state");
            let task = task_row(&folded, TASK_KEY);
            let attempt_id = task.attempt_id.expect("attempt id");

            let (reached, release) = backend.pause_next_lock_read();
            let running = tokio::spawn(post_run_summary(state.clone()));
            let limit = std::time::Duration::from_secs(10);
            tokio::time::timeout(limit, reached.notified())
                .await
                .expect("sweeper reached the freshness check");
            // Let that check pass and stop at the lock read of the append.
            let (appending, append) = backend.pause_next_lock_read();
            release.notify_one();
            tokio::time::timeout(limit, appending.notified())
                .await
                .expect("sweeper reached the append");
            let fact = if finishes {
                completed(TASK_KEY, task.attempt, attempt_id)
            } else {
                OrchestrationEvent::new(
                    TENANT,
                    WORKSPACE,
                    OrchestrationEventData::TaskHeartbeat {
                        run_id: RUN_ID.to_string(),
                        task_key: TASK_KEY.to_string(),
                        attempt: task.attempt,
                        attempt_id,
                        worker_id: "worker-1".to_string(),
                        heartbeat_at: Some(Utc::now()),
                        progress_pct: None,
                        message: None,
                    },
                )
            };
            append_events_and_compact(&LedgerWriter::new(inspection.clone()), None, vec![fact])
                .await
                .expect("accept the worker's fact");
            append.notify_one();
            let (status, summary) = running.await.expect("sweeper task");
            assert_eq!(status, StatusCode::OK, "{summary}");
            assert_eq!(summary["repairs_created"], 2, "{summary}");

            let (_, folded) = state.compactor.load_state().await.expect("load state");
            let (task_state, run_state) = if finishes {
                (TaskState::Succeeded, RunState::Succeeded)
            } else {
                (TaskState::Running, RunState::Running)
            };
            assert_eq!(task_row(&folded, TASK_KEY).state, task_state);
            assert_eq!(run_row(&folded).state, run_state);
        }
    }

    /// Counts the cancellations the sweeper requested itself.
    async fn settlement_count(state: &SweeperServiceState) -> usize {
        read_ledger_events(&state.storage)
            .await
            .iter()
            .filter(|event| {
                matches!(
                    &event.data,
                    OrchestrationEventData::RunCancelRequested { requested_by, .. }
                        if requested_by == "anti-entropy"
                )
            })
            .count()
    }

    /// While its tasks do not change, repeated sweeps of a run that cannot
    /// settle request its cancellation once. A change to another task, or a new
    /// attempt of the same one, allows one more.
    ///
    /// The run cannot settle here because a failure folded before its attempt's
    /// start, which then reopened the attempt. Without checked expiry the fold
    /// drops every reap as a duplicate of that failure. The sweeper still
    /// appends those reaps, which this test does not bound.
    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "each task change must be observed in one continuous run"
    )]
    async fn repeated_sweeps_request_cancellation_once_per_task_change() {
        let state = test_state(memory_storage(), SweeperClock::system());
        append_and_compact(&state, vec![run_triggered()]).await;
        append_and_compact(
            &state,
            vec![plan_created_for(&[TASK_KEY, PEER_TASK_KEY], 300)],
        )
        .await;
        let attempts = dispatch_ready_attempts(&state).await;
        let attempt_of = |key: &str| {
            attempts
                .iter()
                .find(|(task_key, ..)| task_key == key)
                .map(|(_, attempt, attempt_id)| (*attempt, attempt_id.clone()))
                .expect("dispatched attempt")
        };
        let started = |key: &str, attempt, attempt_id, at| {
            OrchestrationEvent::new_with_timestamp(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::TaskStarted {
                    run_id: RUN_ID.to_string(),
                    task_key: key.to_string(),
                    attempt,
                    attempt_id,
                    worker_id: "worker-1".to_string(),
                },
                at,
            )
        };
        let (attempt, attempt_id) = attempt_of(TASK_KEY);
        fail_attempt_through_callback(&state, attempt, &attempt_id).await;
        let long_ago = Utc::now() - chrono::Duration::seconds(400);
        let (peer_attempt, peer_attempt_id) = attempt_of(PEER_TASK_KEY);
        append_and_compact(
            &state,
            vec![
                started(TASK_KEY, attempt, attempt_id, long_ago),
                started(
                    PEER_TASK_KEY,
                    peer_attempt,
                    peer_attempt_id.clone(),
                    Utc::now(),
                ),
            ],
        )
        .await;
        cancel_run(&state).await;

        for _ in 0..5 {
            let (status, summary) = post_run_summary(state.clone()).await;
            assert_eq!(status, StatusCode::OK, "{summary}");
        }
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(task_row(&fold_state, TASK_KEY).state, TaskState::Running);
        assert_eq!(settlement_count(&state).await, 1);

        let mut failed = completed(PEER_TASK_KEY, peer_attempt, peer_attempt_id);
        if let OrchestrationEventData::TaskFinished { outcome, .. } = &mut failed.data {
            *outcome = TaskOutcome::Failed;
        }
        append_and_compact(&state, vec![failed]).await;
        for _ in 0..5 {
            let (status, summary) = post_run_summary(state.clone()).await;
            assert_eq!(status, StatusCode::OK, "{summary}");
        }
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(
            task_row(&fold_state, PEER_TASK_KEY).state,
            TaskState::Cancelled
        );
        assert_eq!(settlement_count(&state).await, 2);

        let next = attempt + 1;
        let next_id =
            deterministic_attempt_id(&DispatchOutboxRow::dispatch_id(RUN_ID, TASK_KEY, next));
        append_and_compact(&state, vec![started(TASK_KEY, next, next_id, long_ago)]).await;
        for _ in 0..5 {
            let (status, summary) = post_run_summary(state.clone()).await;
            assert_eq!(status, StatusCode::OK, "{summary}");
        }
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let settled = task_row(&fold_state, TASK_KEY);
        assert_eq!((settled.state, settled.attempt), (TaskState::Cancelled, 2));
        assert_eq!(run_row(&fold_state).state, RunState::Cancelled);
        assert_eq!(settlement_count(&state).await, 3);
    }

    /// A clock at which the idle workspace looks lagging by wall clock.
    async fn lagging_clock(state: &SweeperServiceState) -> chrono::DateTime<Utc> {
        let (manifest, _) = state.compactor.load_state().await.expect("load state");
        manifest.watermarks.last_processed_at + chrono::Duration::minutes(6)
    }

    /// A settlement whose compaction fails leaves its append unpublished, and
    /// nothing else publishes in an idle workspace. Sweeps append no further
    /// request while compaction keeps failing. The first one after it recovers
    /// settles the run, and folding the lost request later changes nothing.
    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    #[tokio::test]
    async fn sweeper_route_recovers_a_cancel_settlement_that_was_never_published() {
        let state = test_state(memory_storage(), SweeperClock::system());
        seed_failure_after_cancel(&state, &[TASK_KEY]).await;
        let clock = lagging_clock(&state).await;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let refusal = post(|| async { (StatusCode::FORBIDDEN, "compaction refused") });
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().route("/compact", refusal))
                .await
                .unwrap();
        });
        let failing = SweeperServiceState {
            orch_compactor_url: Some(format!("http://{address}").into()),
            ..at(&state, clock)
        };
        let (status, body) = post_run_summary(failing.clone()).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert_eq!(settlement_count(&state).await, 1);
        // Both before and after the workspace looks lagging by wall clock.
        for now in [Utc::now(), Utc::now(), clock, clock] {
            let (status, body) = post_run_summary(at(&failing, now)).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
            assert_eq!(body["errors"][0]["kind"], "cancel_settlement_blocked");
        }
        server.abort();
        assert_eq!(settlement_count(&state).await, 1);
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(task_row(&fold_state, TASK_KEY).state, TaskState::RetryWait);

        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_cancelled_for_good(&state, 1).await;
        assert_eq!(settlement_count(&state).await, 2);

        compact_all_ledger_events(&state).await;
        assert_cancelled_for_good(&state, 1).await;
    }

    /// Every workspace in a bucket shares the compaction lock, so a publish in
    /// another one also makes this one look behind. The run still settles.
    #[tokio::test]
    async fn sweeper_route_settles_a_cancelled_run_after_another_workspace_published() {
        let state = test_state(memory_storage(), SweeperClock::system());
        seed_failure_after_cancel(&state, &[TASK_KEY]).await;
        let clock = lagging_clock(&state).await;
        let other = ScopedStorage::new(state.storage.backend().clone(), TENANT, "other-workspace")
            .expect("scoped storage");
        MicroCompactor::provision_workspace(&other).await.unwrap();
        let event = OrchestrationEvent::new(TENANT, "other-workspace", run_triggered().data);
        append_events_and_compact(&LedgerWriter::new(other), None, vec![event])
            .await
            .expect("publish in the other workspace");

        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_cancelled_for_good(&state, 1).await;
    }

    /// While a writer holds the lock its append may be in flight, so a lagging
    /// workspace waits for it instead of settling.
    #[tokio::test]
    async fn sweeper_route_withholds_cancel_settlement_while_the_lock_is_held() {
        let state = test_state(memory_storage(), SweeperClock::system());
        seed_failure_after_cancel(&state, &[TASK_KEY]).await;
        let clock = lagging_clock(&state).await;
        let guard = DistributedLock::new(
            state.storage.backend().clone(),
            orchestration_compaction_lock_path(),
        )
        .acquire(DEFAULT_LOCK_TTL, 10)
        .await
        .expect("acquire lock");

        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["skipped_due_to_lag"], 1, "{summary}");
        assert_eq!(settlement_count(&state).await, 0);
        guard.release().await.expect("release lock");
    }

    const OTHER_RUN_ID: &str = "run_unrelated";

    fn in_other_run(event: OrchestrationEvent) -> OrchestrationEvent {
        in_run(OTHER_RUN_ID, event)
    }

    fn in_run(target: &str, mut event: OrchestrationEvent) -> OrchestrationEvent {
        match &mut event.data {
            OrchestrationEventData::RunTriggered { run_id, .. }
            | OrchestrationEventData::PlanCreated { run_id, .. }
            | OrchestrationEventData::TaskFinished { run_id, .. } => {
                *run_id = target.to_string();
            }
            other => panic!("unexpected event: {other:?}"),
        }
        OrchestrationEvent::new(TENANT, WORKSPACE, event.data)
    }

    fn other_task(fold_state: &FoldState) -> TaskRow {
        task_in(fold_state, OTHER_RUN_ID)
    }

    fn task_in(fold_state: &FoldState, run_id: &str) -> TaskRow {
        fold_state
            .tasks
            .get(&(run_id.to_string(), TASK_KEY.to_string()))
            .cloned()
            .expect("task row of the run")
    }

    async fn plan_other_run(state: &SweeperServiceState, heartbeat_timeout_sec: u32) {
        let mut plan = plan_created(heartbeat_timeout_sec);
        if let OrchestrationEventData::PlanCreated { tasks, .. } = &mut plan.data {
            tasks[0].max_attempts = 1;
        }
        append_and_compact(state, vec![in_other_run(run_triggered())]).await;
        append_and_compact(state, vec![in_other_run(plan)]).await;
    }

    /// Runs the last attempt of a task in an unrelated run, started 400 seconds
    /// ago. Returns the completion its worker has yet to report.
    async fn start_other_run(
        state: &SweeperServiceState,
        heartbeat_timeout_sec: u32,
    ) -> OrchestrationEvent {
        plan_other_run(state, heartbeat_timeout_sec).await;
        run_other_task(state).await
    }

    async fn run_other_task(state: &SweeperServiceState) -> OrchestrationEvent {
        let (_, attempt, attempt_id) = dispatch_ready_attempts(state)
            .await
            .pop()
            .expect("dispatched attempt");
        let started = OrchestrationEvent::new_with_timestamp(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::TaskStarted {
                run_id: OTHER_RUN_ID.to_string(),
                task_key: TASK_KEY.to_string(),
                attempt,
                attempt_id: attempt_id.clone(),
                worker_id: "worker-1".to_string(),
            },
            Utc::now() - chrono::Duration::seconds(400),
        );
        append_and_compact(state, vec![started]).await;
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(other_task(&fold_state).state, TaskState::Running);
        in_other_run(completed(TASK_KEY, attempt, attempt_id))
    }

    /// Takes the compaction lock, appends, and releases it without publishing.
    async fn append_unpublished(state: &SweeperServiceState, events: Vec<OrchestrationEvent>) {
        let guard = DistributedLock::new(
            state.storage.backend().clone(),
            orchestration_compaction_lock_path(),
        )
        .acquire(DEFAULT_LOCK_TTL, 10)
        .await
        .expect("acquire lock");
        state.ledger.append_all(events).await.expect("append");
        guard.release().await.expect("release lock");
    }

    /// The unpublished append may be the completion of a task that still looks
    /// RUNNING. Without checked expiry, publishing anything would let this sweep
    /// or a later one fail that task for good. The settlement waits until the
    /// completion is retried or folded, and then both runs end correctly.
    #[tokio::test]
    async fn cancel_settlement_never_exposes_an_unpublished_completion_to_lease_expiry() {
        for retried in [true, false] {
            let state = test_state(memory_storage(), SweeperClock::system());
            seed_failure_after_cancel(&state, &[TASK_KEY]).await;
            let completion = start_other_run(&state, 300).await;
            append_unpublished(&state, vec![completion.clone()]).await;
            let lagging = lagging_clock(&state).await;

            // Two sweeps with a recent watermark, then two with an old one.
            let recent = Utc::now() + chrono::Duration::seconds(30);
            for now in [recent, recent, lagging, lagging] {
                let (status, summary) = post_run_summary(at(&state, now)).await;
                assert_eq!(status, StatusCode::OK, "{summary}");
                let (_, fold_state) = state.compactor.load_state().await.expect("load state");
                assert_eq!(
                    other_task(&fold_state).state,
                    TaskState::Running,
                    "the unrelated task may already have finished: {summary}"
                );
                assert_eq!(summary["skipped_due_to_lag"], 2, "{summary}");
                assert_eq!(settlement_count(&state).await, 0);
            }

            if retried {
                let retry = OrchestrationEvent::new(TENANT, WORKSPACE, completion.data);
                append_and_compact(&state, vec![retry]).await;
            } else {
                compact_all_ledger_events(&state).await;
            }
            for _ in 0..2 {
                let (status, summary) = post_run_summary(at(&state, lagging)).await;
                assert_eq!(status, StatusCode::OK, "{summary}");
            }
            compact_all_ledger_events(&state).await;
            assert_cancelled_for_good(&state, 2).await;
            let (_, fold_state) = state.compactor.load_state().await.expect("load state");
            assert_eq!(other_task(&fold_state).state, TaskState::Succeeded);
            assert_eq!(fold_state.runs[OTHER_RUN_ID].state, RunState::Succeeded);
        }
    }

    /// Checked expiry already acts on a stale projection, so closing the epoch
    /// exposes nothing new and a running task does not hold up the settlement.
    #[tokio::test]
    async fn sweeper_route_settles_beside_a_running_task_with_checked_expiry() {
        let state = test_state(memory_storage(), SweeperClock::system());
        seed_failure_after_cancel(&state, &[TASK_KEY]).await;
        start_other_run(&state, 3_600).await;
        enable_lease_expiry(&state).await;
        append_unpublished(&state, Vec::new()).await;

        let clock = lagging_clock(&state).await;
        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(run_row(&fold_state).state, RunState::Cancelled);
        assert_eq!(other_task(&fold_state).state, TaskState::Running);
    }

    /// Closing the epoch enables the settlement only. Other runs keep the
    /// freshness seen before it and resume on the next sweep.
    #[tokio::test]
    async fn closing_an_epoch_for_a_settlement_repairs_no_other_run_in_that_sweep() {
        let state = test_state(memory_storage(), SweeperClock::system());
        seed_failure_after_cancel(&state, &[TASK_KEY]).await;
        plan_other_run(&state, 300).await;
        append_unpublished(&state, Vec::new()).await;

        let clock = lagging_clock(&state).await;
        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["repairs_created"], 1, "{summary}");
        assert_eq!(summary["skipped_due_to_lag"], 1, "{summary}");
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(run_row(&fold_state).state, RunState::Cancelled);
        assert_eq!(other_task(&fold_state).state, TaskState::Ready);

        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(other_task(&fold_state).state, TaskState::Dispatched);
    }

    /// Starts a sweep and holds it at its `nth` read of the compaction lock.
    async fn hold_sweep_at_lock_read(
        backend: &ListDeniedBackend,
        state: SweeperServiceState,
        nth: usize,
    ) -> (
        tokio::task::JoinHandle<(StatusCode, serde_json::Value)>,
        Arc<tokio::sync::Notify>,
    ) {
        let limit = std::time::Duration::from_secs(10);
        let (mut reached, mut release) = backend.pause_next_lock_read();
        let sweep = tokio::spawn(post_run_summary(state));
        for _ in 1..nth {
            tokio::time::timeout(limit, reached.notified())
                .await
                .expect("sweeper read the lock");
            let next = backend.pause_next_lock_read();
            release.notify_one();
            (reached, release) = next;
        }
        tokio::time::timeout(limit, reached.notified())
            .await
            .expect("sweeper reached the lock read to hold");
        (sweep, release)
    }

    /// The freshness check, the two checks of the repair, then its acquisition.
    const REPAIR_ACQUISITION: usize = 4;
    /// The freshness check, then the acquisition for the settlement.
    const SETTLEMENT_ACQUISITION: usize = 2;

    /// Holds a sweep just before it takes the lock to publish. Meanwhile an
    /// unrelated task is dispatched, starts, and loses the publication of its
    /// success. Neither this sweep nor the next may hide that success.
    async fn assert_racing_completion_survives(nth_lock_read: usize) {
        let (backend, storage, inspection) = list_denied_storage();
        let state = test_state(storage, SweeperClock::system());
        let worker = test_state(inspection, SweeperClock::system());
        seed_failure_after_cancel(&worker, &[TASK_KEY]).await;
        plan_other_run(&worker, 300).await;
        if nth_lock_read == REPAIR_ACQUISITION {
            append_unpublished(&worker, Vec::new()).await;
        }

        let (sweep, release) =
            hold_sweep_at_lock_read(&backend, state.clone(), nth_lock_read).await;
        let completion = run_other_task(&worker).await;
        append_unpublished(&worker, vec![completion.clone()]).await;
        release.notify_one();
        let (status, summary) = sweep.await.expect("sweeper task");
        assert_eq!(status, StatusCode::OK, "{summary}");

        let recent = Utc::now() + chrono::Duration::seconds(30);
        let (status, second) = post_run_summary(at(&state, recent)).await;
        assert_eq!(status, StatusCode::OK, "{second}");
        let (_, fold_state) = worker.compactor.load_state().await.expect("load state");
        assert_eq!(
            other_task(&fold_state).state,
            TaskState::Running,
            "the unrelated task has already finished: {summary} {second}"
        );
        assert_eq!(settlement_count(&worker).await, 0);

        let retry = OrchestrationEvent::new(TENANT, WORKSPACE, completion.data);
        append_and_compact(&worker, vec![retry]).await;
        let (status, summary) = post_run_summary(at(&state, recent)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        let (_, fold_state) = worker.compactor.load_state().await.expect("load state");
        assert_eq!(other_task(&fold_state).state, TaskState::Succeeded);
        assert_eq!(run_row(&fold_state).state, RunState::Cancelled);
    }

    #[tokio::test]
    async fn a_completion_lost_while_the_repair_waits_for_the_lock_survives() {
        assert_racing_completion_survives(REPAIR_ACQUISITION).await;
    }

    #[tokio::test]
    async fn a_completion_lost_while_the_settlement_waits_for_the_lock_survives() {
        assert_racing_completion_survives(SETTLEMENT_ACQUISITION).await;
    }

    const RETRYING_RUN_ID: &str = "run_retrying";

    /// Seeds a third run whose first attempt failed. Returns a sweeper clock at
    /// which its retry is due.
    async fn seed_due_retry(state: &SweeperServiceState) -> chrono::DateTime<Utc> {
        append_and_compact(state, vec![in_run(RETRYING_RUN_ID, run_triggered())]).await;
        append_and_compact(state, vec![in_run(RETRYING_RUN_ID, plan_created(300))]).await;
        let (_, attempt, attempt_id) = dispatch_ready_attempts(state)
            .await
            .pop()
            .expect("dispatched attempt");
        let mut failed = completed(TASK_KEY, attempt, attempt_id);
        if let OrchestrationEventData::TaskFinished { outcome, .. } = &mut failed.data {
            *outcome = TaskOutcome::Failed;
        }
        append_and_compact(state, vec![in_run(RETRYING_RUN_ID, failed)]).await;
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        let task = task_in(&fold_state, RETRYING_RUN_ID);
        assert_eq!(task.state, TaskState::RetryWait);
        task.retry_not_before.expect("retry deadline") + chrono::Duration::seconds(1)
    }

    /// One sweep records a due retry and a settlement in the same batch, and is
    /// held just before it takes the lock. Meanwhile an unrelated task loses the
    /// publication of its success. The retry is recorded either way, but the
    /// settlement must wait.
    async fn assert_mixed_batch_defers_the_settlement(retry_already_dispatched: bool) {
        let (backend, storage, inspection) = list_denied_storage();
        let state = test_state(storage, SweeperClock::system());
        let worker = test_state(inspection, SweeperClock::system());
        seed_failure_after_cancel(&worker, &[TASK_KEY]).await;
        let retry_due = seed_due_retry(&worker).await;
        plan_other_run(&worker, 300).await;

        let (sweep, release) =
            hold_sweep_at_lock_read(&backend, at(&state, retry_due), SETTLEMENT_ACQUISITION).await;
        if retry_already_dispatched {
            // The sweep's own request then folds to nothing and publishes nothing.
            dispatch_retry(&worker, RETRYING_RUN_ID).await;
        }
        let completion = run_other_task(&worker).await;
        append_unpublished(&worker, vec![completion.clone()]).await;
        release.notify_one();
        let (status, first) = sweep.await.expect("sweeper task");
        assert_eq!(status, StatusCode::OK, "{first}");
        let (_, fold_state) = worker.compactor.load_state().await.expect("load state");
        let retried = task_in(&fold_state, RETRYING_RUN_ID);
        assert_eq!((retried.state, retried.attempt), (TaskState::Dispatched, 2));

        let recent = Utc::now() + chrono::Duration::seconds(30);
        if retry_already_dispatched {
            let (status, second) = post_run_summary(at(&state, recent)).await;
            assert_eq!(status, StatusCode::OK, "{second}");
            let (_, fold_state) = worker.compactor.load_state().await.expect("load state");
            assert_eq!(
                other_task(&fold_state).state,
                TaskState::Running,
                "the unrelated task has already finished: {first} {second}"
            );
        }
        assert_eq!(settlement_count(&worker).await, 0);
        assert_eq!(first["repairs_created"], 1, "{first}");
        assert_eq!(first["skipped_due_to_lag"], 1, "{first}");
        let retries = read_ledger_events(&worker.storage)
            .await
            .iter()
            .filter(|event| {
                matches!(
                    &event.data,
                    OrchestrationEventData::DispatchRequested { run_id, attempt: 2, .. }
                        if run_id == RETRYING_RUN_ID
                )
            })
            .count();
        assert_eq!(retries, 1 + usize::from(retry_already_dispatched));

        let retry = OrchestrationEvent::new(TENANT, WORKSPACE, completion.data);
        append_and_compact(&worker, vec![retry]).await;
        let (status, summary) = post_run_summary(at(&state, recent)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        let (_, fold_state) = worker.compactor.load_state().await.expect("load state");
        assert_eq!(other_task(&fold_state).state, TaskState::Succeeded);
        assert_eq!(run_row(&fold_state).state, RunState::Cancelled);
    }

    #[tokio::test]
    async fn a_settlement_beside_a_repair_that_publishes_nothing_hides_no_completion() {
        assert_mixed_batch_defers_the_settlement(true).await;
    }

    #[tokio::test]
    async fn a_declined_settlement_does_not_hold_back_the_repairs_beside_it() {
        assert_mixed_batch_defers_the_settlement(false).await;
    }

    /// The sweep's copy of a dispatch can also be minted after the one that won,
    /// so its event ID is above the watermark. It still changes nothing, and it
    /// must not close the epoch that holds the unrelated task's success.
    #[tokio::test]
    async fn a_newer_duplicate_beside_a_declined_settlement_hides_no_completion() {
        let state = test_state(memory_storage(), SweeperClock::system());
        seed_failure_after_cancel(&state, &[TASK_KEY]).await;
        seed_due_retry(&state).await;
        plan_other_run(&state, 300).await;
        dispatch_retry(&state, RETRYING_RUN_ID).await;
        let completion = run_other_task(&state).await;
        append_unpublished(&state, vec![completion.clone()]).await;
        let (before, fold_state) = state.compactor.load_state().await.expect("load state");

        let dispatch_id = DispatchOutboxRow::dispatch_id(RETRYING_RUN_ID, TASK_KEY, 2);
        let mut duplicate = OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::DispatchRequested {
                run_id: RETRYING_RUN_ID.to_string(),
                task_key: TASK_KEY.to_string(),
                attempt: 2,
                attempt_id: deterministic_attempt_id(&dispatch_id),
                worker_queue: "default-queue".to_string(),
                dispatch_id,
            },
        );
        let committed = before
            .watermarks
            .last_committed_event_id
            .clone()
            .expect("committed watermark");
        mint_after(&mut duplicate, std::slice::from_ref(&committed));
        assert!(duplicate.event_id > committed);
        let mut settlement = CancelSettlement::default();
        settlement.observe(TASK_KEY, task_row(&fold_state, TASK_KEY).row_version);
        let settlement = settlement
            .into_event(&state, &fold_state, RUN_ID)
            .expect("settlement");

        let admitted = publish_unless_hiding(
            &state.ledger,
            &state.compactor,
            None,
            vec![duplicate],
            vec![settlement],
            |fold| can_settle_on_stale_ledger(fold, false),
        )
        .await
        .expect("decline the settlement");
        assert!(!admitted);
        assert_eq!(settlement_count(&state).await, 0);

        let recent = Utc::now() + chrono::Duration::seconds(30);
        let (status, summary) = post_run_summary(at(&state, recent)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        let (after, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(
            other_task(&fold_state).state,
            TaskState::Running,
            "the unrelated task has already finished: {summary}"
        );
        assert_eq!(after.revision_ulid, before.revision_ulid);

        let retry = OrchestrationEvent::new(TENANT, WORKSPACE, completion.data);
        append_and_compact(&state, vec![retry]).await;
        let (status, summary) = post_run_summary(at(&state, recent)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(other_task(&fold_state).state, TaskState::Succeeded);
        assert_eq!(run_row(&fold_state).state, RunState::Cancelled);
    }

    /// An expiry and the cancellation that follows it share a batch. If an append
    /// goes missing before that batch takes the lock, only the expiry is
    /// recorded, and the next sweep finishes the cancellation.
    #[tokio::test]
    async fn an_expiry_is_recorded_without_the_cancellation_that_must_wait() {
        for checked_expiry in [false, true] {
            let (backend, storage, inspection) = list_denied_storage();
            let state = test_state(storage, SweeperClock::system());
            let worker = test_state(inspection, SweeperClock::system());
            seed_stale_running_task(&worker).await;
            cancel_run(&worker).await;
            if checked_expiry {
                enable_lease_expiry(&worker).await;
            }

            let (sweep, release) =
                hold_sweep_at_lock_read(&backend, state.clone(), SETTLEMENT_ACQUISITION).await;
            append_unpublished(&worker, Vec::new()).await;
            release.notify_one();
            let (status, summary) = sweep.await.expect("sweeper task");
            assert_eq!(status, StatusCode::OK, "{summary}");
            let (_, fold_state) = worker.compactor.load_state().await.expect("load state");
            assert_eq!(task_row(&fold_state, TASK_KEY).state, TaskState::RetryWait);
            assert_eq!(settlement_count(&worker).await, 0);

            let (status, summary) = post_run_summary(state).await;
            assert_eq!(status, StatusCode::OK, "{summary}");
            assert_cancelled_for_good(&worker, 1).await;
        }
    }

    /// A racing publish can close the epoch first. The repair has then taken the
    /// lock for nothing, but must not leave an unpublished acquisition behind.
    #[tokio::test]
    async fn a_repair_that_loses_to_a_publish_leaves_the_ledger_current() {
        let (backend, storage, inspection) = list_denied_storage();
        let state = test_state(storage, SweeperClock::system());
        let worker = test_state(inspection, SweeperClock::system());
        seed_failure_after_cancel(&worker, &[TASK_KEY]).await;
        plan_other_run(&worker, 300).await;
        append_unpublished(&worker, Vec::new()).await;

        let (sweep, release) =
            hold_sweep_at_lock_read(&backend, state.clone(), REPAIR_ACQUISITION).await;
        run_other_task(&worker).await;
        release.notify_one();
        let (status, summary) = sweep.await.expect("sweeper task");
        assert_eq!(status, StatusCode::OK, "{summary}");

        let (manifest, fold_state) = worker.compactor.load_state().await.expect("load state");
        assert_eq!(
            orchestration_ledger_freshness(&worker.storage, &manifest).await,
            LedgerFreshness::Current
        );
        assert_eq!(run_row(&fold_state).state, RunState::Cancelled);
        assert_eq!(other_task(&fold_state).state, TaskState::Running);
    }

    /// The unpublished append may be the start of a task that still looks
    /// DISPATCHED. Closing the epoch would let the next sweep deliver that
    /// attempt again while it runs, or after it finished. The settlement waits
    /// until the worker's events are published.
    #[tokio::test]
    async fn cancel_settlement_never_exposes_an_unpublished_start_to_redispatch() {
        for (checked_expiry, finishes) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let queue = Arc::new(RecordingQueue::default());
            let state = SweeperServiceState {
                task_queue: queue.clone(),
                ..test_state(memory_storage(), SweeperClock::system())
            };
            seed_failure_after_cancel(&state, &[TASK_KEY]).await;
            plan_other_run(&state, 3_600).await;
            let (_, attempt, attempt_id) = dispatch_ready_attempts(&state)
                .await
                .pop()
                .expect("dispatched attempt");
            if checked_expiry {
                enable_lease_expiry(&state).await;
            }
            let mut lost = vec![OrchestrationEvent::new(
                TENANT,
                WORKSPACE,
                OrchestrationEventData::TaskStarted {
                    run_id: OTHER_RUN_ID.to_string(),
                    task_key: TASK_KEY.to_string(),
                    attempt,
                    attempt_id: attempt_id.clone(),
                    worker_id: "worker-1".to_string(),
                },
            )];
            if finishes {
                lost.push(in_other_run(completed(TASK_KEY, attempt, attempt_id)));
            }
            append_unpublished(&state, lost.clone()).await;

            // The ledger lags, but the dispatch is inside its ten-minute timeout.
            let clock = Utc::now() + chrono::Duration::minutes(9);
            let mut skipped = Vec::new();
            for _ in 0..2 {
                let (status, summary) = post_run_summary(at(&state, clock)).await;
                assert_eq!(status, StatusCode::OK, "{summary}");
                assert_eq!(
                    summary["redispatch_attempted"], 0,
                    "the unrelated attempt already started: {summary}"
                );
                skipped.push(summary["skipped_due_to_lag"].clone());
            }
            assert_eq!(skipped, [2, 2]);
            assert_eq!(settlement_count(&state).await, 0);

            for event in lost {
                let retry = OrchestrationEvent::new(TENANT, WORKSPACE, event.data);
                append_and_compact(&state, vec![retry]).await;
            }
            let (status, summary) = post_run_summary(at(&state, clock)).await;
            assert_eq!(status, StatusCode::OK, "{summary}");
            let (_, fold_state) = state.compactor.load_state().await.expect("load state");
            assert_eq!(run_row(&fold_state).state, RunState::Cancelled);
            let expected = if finishes {
                TaskState::Succeeded
            } else {
                TaskState::Running
            };
            assert_eq!(other_task(&fold_state).state, expected);
            assert!(queue.envelopes.lock().expect("queue lock").is_empty());
        }
    }

    /// The delivery of an unrelated task was lost, and only another workspace
    /// advances the shared lock. Every sweep then finds this workspace stale and
    /// lagging, so it cannot redispatch that task. Once the dispatch times out it
    /// no longer holds up the cancellation, and that lets both runs move on.
    #[tokio::test]
    async fn a_lost_delivery_does_not_hold_up_a_cancellation_for_good() {
        for checked_expiry in [false, true] {
            let queue = Arc::new(RecordingQueue::default());
            let state = SweeperServiceState {
                task_queue: queue.clone(),
                ..test_state(memory_storage(), SweeperClock::system())
            };
            seed_failure_after_cancel(&state, &[TASK_KEY]).await;
            plan_other_run(&state, 3_600).await;
            dispatch_ready_attempts(&state).await;
            if checked_expiry {
                enable_lease_expiry(&state).await;
            }
            let other =
                ScopedStorage::new(state.storage.backend().clone(), TENANT, "other-workspace")
                    .expect("scoped storage");
            MicroCompactor::provision_workspace(&other).await.unwrap();
            let other = LedgerWriter::new(other);
            let start = Utc::now();
            let sweep_at = |minute| at(&state, start + chrono::Duration::minutes(minute));

            for minute in [6, 8, 9, 11, 12] {
                let publish = in_run(&format!("run_{minute}"), run_triggered());
                let publish = OrchestrationEvent::new(TENANT, "other-workspace", publish.data);
                append_events_and_compact(&other, None, vec![publish])
                    .await
                    .expect("publish in the other workspace");
                let (status, summary) = post_run_summary(sweep_at(minute)).await;
                assert_eq!(status, StatusCode::OK, "{summary}");
                let expected = usize::from(minute > 10);
                assert_eq!(settlement_count(&state).await, expected, "minute {minute}");
            }
            let (_, fold_state) = state.compactor.load_state().await.expect("load state");
            assert_eq!(run_row(&fold_state).state, RunState::Cancelled);
            assert_eq!(other_task(&fold_state).state, TaskState::Dispatched);
            assert!(queue.envelopes.lock().expect("queue lock").is_empty());

            // The settlement closed the epoch, and once the ledger
            // is current again the delivery is repeated.
            append_and_compact(&state, vec![in_run("run_later", run_triggered())]).await;
            let (status, summary) = post_run_summary(sweep_at(13)).await;
            assert_eq!(status, StatusCode::OK, "{summary}");
            assert_eq!(queue.envelopes.lock().expect("queue lock").len(), 1);
        }
    }

    /// Past the timeout a settlement can hide a start and a success. The attempt
    /// may then be delivered again, with the same identity. The worker's retried
    /// success still counts, and the extra delivery cannot undo it.
    #[tokio::test]
    async fn a_success_hidden_past_the_dispatch_timeout_costs_one_extra_delivery() {
        let queue = Arc::new(RecordingQueue::default());
        let state = SweeperServiceState {
            task_queue: queue.clone(),
            ..test_state(memory_storage(), SweeperClock::system())
        };
        seed_failure_after_cancel(&state, &[TASK_KEY]).await;
        plan_other_run(&state, 3_600).await;
        let (_, attempt, attempt_id) = dispatch_ready_attempts(&state)
            .await
            .pop()
            .expect("dispatched attempt");
        let started = OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::TaskStarted {
                run_id: OTHER_RUN_ID.to_string(),
                task_key: TASK_KEY.to_string(),
                attempt,
                attempt_id: attempt_id.clone(),
                worker_id: "worker-1".to_string(),
            },
        );
        let success = in_other_run(completed(TASK_KEY, attempt, attempt_id.clone()));
        append_unpublished(&state, vec![started, success.clone()]).await;

        let clock = Utc::now() + chrono::Duration::minutes(11);
        for _ in 0..2 {
            let (status, summary) = post_run_summary(at(&state, clock)).await;
            assert_eq!(status, StatusCode::OK, "{summary}");
        }
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(run_row(&fold_state).state, RunState::Cancelled);
        {
            let envelopes = queue.envelopes.lock().expect("queue lock");
            assert_eq!(envelopes.len(), 1);
            assert_eq!(envelopes[0].attempt_id, attempt_id);
        }

        let retry = OrchestrationEvent::new(TENANT, WORKSPACE, success.data.clone());
        append_and_compact(&state, vec![retry]).await;
        let mut failure = success;
        if let OrchestrationEventData::TaskFinished { outcome, .. } = &mut failure.data {
            *outcome = TaskOutcome::Failed;
        }
        let failure = OrchestrationEvent::new(TENANT, WORKSPACE, failure.data);
        append_and_compact(&state, vec![failure]).await;
        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        let (_, fold_state) = state.compactor.load_state().await.expect("load state");
        assert_eq!(other_task(&fold_state).state, TaskState::Succeeded);
        assert_eq!(queue.envelopes.lock().expect("queue lock").len(), 1);
    }

    /// A sweep that finds the ledger current records a due retry even in an idle
    /// workspace. If the settlement beside it is declined, dropping the retry too
    /// would strand it: the ledger is now stale and lagging, so no later sweep
    /// would plan it, and a silent RUNNING task keeps the settlement waiting.
    #[tokio::test]
    async fn a_declined_settlement_does_not_strand_the_repairs_beside_it() {
        let (backend, storage, inspection) = list_denied_storage();
        let state = test_state(storage, SweeperClock::system());
        let worker = test_state(inspection, SweeperClock::system());
        seed_failure_after_cancel(&worker, &[TASK_KEY]).await;
        seed_due_retry(&worker).await;
        start_other_run(&worker, 3_600).await;

        let clock = lagging_clock(&worker).await;
        let (sweep, release) =
            hold_sweep_at_lock_read(&backend, at(&state, clock), SETTLEMENT_ACQUISITION).await;
        append_unpublished(&worker, Vec::new()).await;
        release.notify_one();
        let (status, first) = sweep.await.expect("sweeper task");
        assert_eq!(status, StatusCode::OK, "{first}");
        assert_eq!(first["skipped_due_to_lag"], 1, "{first}");
        assert_eq!(settlement_count(&worker).await, 0);

        for minutes in 1..=3 {
            let later = clock + chrono::Duration::minutes(minutes);
            let (status, summary) = post_run_summary(at(&state, later)).await;
            assert_eq!(status, StatusCode::OK, "{summary}");
        }
        let (_, fold_state) = worker.compactor.load_state().await.expect("load state");
        let retried = task_in(&fold_state, RETRYING_RUN_ID);
        assert_eq!((retried.state, retried.attempt), (TaskState::Dispatched, 2));
        assert_eq!(run_row(&fold_state).state, RunState::Cancelled);
        assert_eq!(other_task(&fold_state).state, TaskState::Running);
    }

    /// A cancelled run's own DISPATCHED task is what the settlement cancels, so
    /// it never holds the settlement up, even in an idle workspace that lost an
    /// append (#900).
    #[tokio::test]
    async fn a_cancelled_runs_own_dispatched_task_settles_after_a_lost_append() {
        let state = test_state(memory_storage(), SweeperClock::system());
        seed_failure_after_cancel(&state, &[TASK_KEY]).await;
        dispatch_retry_after_cancel(&state).await;
        append_unpublished(&state, Vec::new()).await;

        let clock = Utc::now() + chrono::Duration::minutes(11);
        let (status, summary) = post_run_summary(at(&state, clock)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["redispatch_attempted"], 0, "{summary}");
        assert_cancelled_for_good(&state, 2).await;
    }
}
