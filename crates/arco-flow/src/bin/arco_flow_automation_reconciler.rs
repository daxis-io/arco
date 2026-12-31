//! Arco Flow automation reconciler service.
//!
//! Drains on `SIGTERM`/`SIGINT`, serves `/ready`, and can expose `/metrics`
//! on the internal `ARCO_METRICS_ADDR` listener (see [`arco_flow::service`]).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;

use arco_core::ScopedStorage;
use arco_core::observability::{LogFormat, init_logging};
use arco_flow::error::{Error, Result};
use arco_flow::orchestration::LedgerWriter;
use arco_flow::orchestration::compactor::FoldState;
use arco_flow::orchestration::compactor::MicroCompactor;
use arco_flow::orchestration::compactor::fold::{
    DispatchOutboxRow, TimerRow, TimerState, TimerType,
};
use arco_flow::orchestration::compactor::manifest::Watermarks;
use arco_flow::orchestration::controllers::{
    BackfillController, HeartbeatAction, HeartbeatHandler, LedgerFreshness, PollSensorController,
    RetryAction, RetryHandler, RunRequestProcessor, ScheduleController,
    admit_prepared_backfill_runs,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, TaskOutcome, TimerType as EventTimerType,
};
use arco_flow::orchestration::flow_service::{
    append_events_and_compact, append_events_and_compact_from_snapshot, append_events_at_epoch,
    load_backfill_cut, refresh_lease_expiry_support,
};
use arco_flow::orchestration::interim_manifest_planning::{
    DependencyRelease, PartitionResolutionError, ProjectionPartitionResolver, freeze_rejection,
    legacy_backfill_shape, load_backfill_manifest, load_deployed_manifest,
    record_published_rejections,
};
#[cfg(feature = "http-client")]
use arco_flow::orchestration::usage_completion::{UsageCompletion, UsageCompletionConfig};
use arco_flow::service::{FlowService, arm_process_exit, lifecycle_from_env, serve_after_startup};
use arco_storage::from_bucket;

const DEFAULT_WORKER_QUEUE: &str = "default-queue";

#[derive(Clone)]
struct AppState {
    tenant_id: String,
    workspace_id: String,
    compactor: MicroCompactor,
    ledger: LedgerWriter,
    orch_compactor_url: Option<arco_core::Redacted<String>>,
    max_reaps: usize,
    backfill_cas_retries: u8,
    partition_time_string_cutoff: Option<DateTime<Utc>>,
    orphan_request_grace: TimeDelta,
    #[cfg(feature = "http-client")]
    usage_completion: Option<UsageCompletion>,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
}

impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        let message = error.missing_manifest_pointer_message();
        Self {
            status: if message.is_some() {
                StatusCode::CONFLICT
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            },
            message: message.unwrap_or_else(|| error.to_string()),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if self.status == StatusCode::CONFLICT {
            return arco_flow::service::flow_conflict_response(&self.message);
        }
        (
            self.status,
            Json(ErrorResponse {
                error: self.message,
            }),
        )
            .into_response()
    }
}

#[allow(clippy::struct_field_names)]
#[derive(Debug, Serialize, Default)]
struct RunSummary {
    schedule_events: usize,
    sensor_events: usize,
    backfill_events: usize,
    timer_events: usize,
    run_request_events: usize,
    total_events: usize,
    #[cfg(feature = "http-client")]
    #[serde(skip_serializing_if = "Option::is_none")]
    usage_publications: Option<usize>,
    #[cfg(feature = "http-client")]
    #[serde(skip_serializing_if = "Option::is_none")]
    usage_rejections: Option<usize>,
}

#[derive(Debug)]
struct PendingTimerEvents {
    events: Vec<OrchestrationEvent>,
    emitted: usize,
}

async fn health_handler() -> StatusCode {
    StatusCode::OK
}

#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
async fn run_handler(
    State(state): State<AppState>,
) -> std::result::Result<Json<RunSummary>, ApiError> {
    let url = state
        .orch_compactor_url
        .as_ref()
        .map(arco_core::Redacted::expose_str);
    let storage = state.ledger.storage();
    let release = DependencyRelease::preflight(&storage, &state.compactor, url).await?;
    let (mut manifest, mut fold_state) = state.compactor.load_state_for_legacy_effects().await?;
    if let Some(updated) =
        refresh_lease_expiry_support(&storage, &state.compactor, url, &manifest).await
    {
        (manifest, fold_state) = updated;
    }
    let now = Utc::now();

    let mut summary = RunSummary::default();
    let mut pending = Vec::<OrchestrationEvent>::new();

    let schedule_controller = ScheduleController::new();
    let definitions: Vec<_> = fold_state.schedule_definitions.values().cloned().collect();
    let schedule_state: Vec<_> = fold_state.schedule_state.values().cloned().collect();
    let schedule_events = schedule_controller.reconcile(&definitions, &schedule_state, now);
    summary.schedule_events = schedule_events.len();
    pending.extend(schedule_events);

    let sensor_controller = PollSensorController::new();
    let mut sensor_events = Vec::new();
    let poll_epoch = manifest.watermarks.last_processed_at.timestamp();
    for row in fold_state.sensor_state.values() {
        if !sensor_controller.should_evaluate(row, now) {
            continue;
        }
        sensor_events.extend(sensor_controller.evaluate(
            &row.sensor_id,
            &row.tenant_id,
            &row.workspace_id,
            row,
            poll_epoch,
        ));
    }
    summary.sensor_events = sensor_events.len();
    pending.extend(sensor_events);

    let timer_events = process_fired_timers(
        &fold_state,
        &manifest.watermarks,
        arco_flow::orchestration::compactor::manifest_supports(
            &manifest,
            arco_flow::orchestration::compactor::LEASE_EXPIRY_V1,
        ),
        state.max_reaps,
        &state.tenant_id,
        &state.workspace_id,
        now,
    );
    summary.timer_events = timer_events.emitted;
    let mut published = timer_events.events.len();
    if !timer_events.events.is_empty() {
        append_events_and_compact(&state.ledger, url, timer_events.events).await?;
    }
    published += pending.len();
    if !pending.is_empty() {
        append_events_and_compact(&state.ledger, url, std::mem::take(&mut pending)).await?;
    }

    let mut backfill_events = Vec::new();
    let mut global_error = None;
    if fold_state
        .backfills
        .values()
        .any(|row| row.state == arco_flow::orchestration::events::BackfillState::Cancelled)
    {
        let mut service =
            arco_flow::orchestration::state::OrchestrationStateService::new(storage.clone());
        if let Some(url) = &state.orch_compactor_url {
            service = service.with_orchestration_compactor_url(url.clone());
        }
        match service
            .cancel_backfill_children(&fold_state, None, "automation")
            .await
        {
            Ok(count) => {
                summary.backfill_events += count;
                published += count;
            }
            Err(error) => {
                global_error = Some(Error::dispatch(format!(
                    "retry backfill child cancellation: {error}"
                )));
            }
        }
    }
    if published > 0 {
        (_, fold_state) = state.compactor.load_state_for_legacy_effects().await?;
    }
    let deployed = tokio::sync::OnceCell::new();
    let mut admissible = HashMap::new();
    let mut controllers = Vec::new();
    let mut legacy = Vec::new();
    for (id, backfill) in &fold_state.backfills {
        if backfill.state != arco_flow::orchestration::events::BackfillState::Running {
            continue;
        }
        let pin = match &backfill.partition_selector {
            arco_flow::orchestration::events::PartitionSelector::Range { .. }
            | arco_flow::orchestration::events::PartitionSelector::Filter { .. } => {
                match load_backfill_manifest(&storage, id).await {
                    Ok(snapshot) => snapshot,
                    Err(Error::Configuration { message } | Error::Serialization { message }) => {
                        let failure = OrchestrationEvent::new(
                            &backfill.tenant_id,
                            &backfill.workspace_id,
                            OrchestrationEventData::BackfillPlanningFailed {
                                backfill_id: id.clone(),
                                reason: format!("integrity/backfill_manifest_corrupt: {message}"),
                            },
                        );
                        match freeze_rejection(&storage, &failure).await {
                            Ok(event) => backfill_events.push(event),
                            Err(error) => {
                                global_error.get_or_insert(error);
                            }
                        }
                        continue;
                    }
                    Err(error) => {
                        global_error.get_or_insert(error);
                        continue;
                    }
                }
            }
            arco_flow::orchestration::events::PartitionSelector::Explicit { .. } => None,
        };
        if let Some(reason) = legacy_backfill_shape(backfill, &fold_state, pin.is_some()) {
            if !legacy_run_is_active(&fold_state, id) {
                let rejection = OrchestrationEvent::new(
                    &backfill.tenant_id,
                    &backfill.workspace_id,
                    OrchestrationEventData::BackfillLegacyRejected {
                        backfill_id: id.clone(),
                        reason: format!("legacy_shape_unsupported/{reason}"),
                    },
                );
                match freeze_rejection(&storage, &rejection).await {
                    Ok(event) => legacy.push((id, event)),
                    Err(error) => {
                        global_error.get_or_insert(error);
                    }
                }
            }
            continue;
        }
        let resolver = match ProjectionPartitionResolver::for_backfill(backfill, pin.as_ref()) {
            Ok(resolver) => resolver,
            Err(PartitionResolutionError::Global(error)) => {
                global_error.get_or_insert(error);
                continue;
            }
            Err(PartitionResolutionError::Rejected { reason, message }) => {
                let rejection = OrchestrationEvent::new(
                    &backfill.tenant_id,
                    &backfill.workspace_id,
                    OrchestrationEventData::BackfillPlanningFailed {
                        backfill_id: id.clone(),
                        reason: format!("invalid_partition_selector/{reason}: {message}"),
                    },
                );
                match freeze_rejection(&storage, &rejection).await {
                    Ok(event) => backfill_events.push(event),
                    Err(error) => {
                        global_error.get_or_insert(error);
                    }
                }
                continue;
            }
        };
        let recovered =
            match BackfillController::recover_missing_requests_for_backfill(&fold_state, id) {
                Ok(recovered) => recovered,
                Err(arco_flow::orchestration::controllers::BackfillError::InvalidRequest(
                    message,
                )) => {
                    let rejection = OrchestrationEvent::new(
                        &backfill.tenant_id,
                        &backfill.workspace_id,
                        OrchestrationEventData::BackfillPlanningFailed {
                            backfill_id: id.clone(),
                            reason: format!("integrity/backfill_request_conflict: {message}"),
                        },
                    );
                    match freeze_rejection(&storage, &rejection).await {
                        Ok(event) => backfill_events.push(event),
                        Err(error) => {
                            global_error.get_or_insert(error);
                        }
                    }
                    continue;
                }
                Err(error) => {
                    global_error.get_or_insert_with(|| {
                        Error::configuration(format!("backfill request recovery failed: {error}"))
                    });
                    continue;
                }
            };
        let controller = BackfillController::new(Arc::new(resolver));
        let can_plan_chunk = controller.can_plan_chunk(backfill, &fold_state);
        let mut partition_pin = match pin
            .as_ref()
            .map(|pin| pin.backfill_partition_pin(backfill))
            .transpose()
        {
            Ok(pin) => pin,
            Err(error) => {
                global_error.get_or_insert_with(|| Error::configuration(error.message));
                continue;
            }
        };
        if can_plan_chunk && let Some(pin) = partition_pin.take() {
            let current = match deployed
                .get_or_try_init(|| load_deployed_manifest(&storage))
                .await
            {
                Ok(current) => current,
                Err(error) => {
                    global_error.get_or_insert(error);
                    continue;
                }
            };
            if let Err(error) = pin.check(current) {
                match error.freeze_backfill_rejection(&storage, backfill).await {
                    Ok(event) => backfill_events.push(event),
                    Err(error) => {
                        global_error.get_or_insert(error);
                    }
                }
                continue;
            }
        }
        admissible.insert(id.as_str(), partition_pin);
        // When no new chunk was eligible, a pinned resolver has not been checked
        // against the deployment. It may still complete an already finished backfill.
        if can_plan_chunk
            || backfill.planned_chunks > 0
                && backfill
                    .completed_chunks
                    .saturating_add(backfill.failed_chunks)
                    == backfill.planned_chunks
        {
            controllers.push((id, controller, can_plan_chunk));
        }
        backfill_events.extend(recovered);
    }
    // Recovered RunRequested events for planned chunks deliberately skip the under-lock recheck.
    // Folding records the request and links its run ID. The processor checks admits_child before admission.
    published += backfill_events.len();
    summary.backfill_events += backfill_events.len();
    if !backfill_events.is_empty() {
        append_events_and_compact(&state.ledger, url, backfill_events).await?;
    }
    let mut defer_backfill_error = |error| {
        global_error.get_or_insert(error);
        0
    };
    if !controllers.is_empty() || !legacy.is_empty() {
        let count = publish_at_fresh_cut(&state, |fresh| {
            let mut events = Vec::new();
            for (id, controller, checked) in &controllers {
                let Some(row) = fresh.backfills.get(*id) else {
                    continue;
                };
                if !checked && controller.can_plan_chunk(row, fresh) {
                    continue;
                }
                events.extend(controller.reconcile(
                    LedgerFreshness::Current,
                    &HashMap::from([((*id).clone(), row.clone())]),
                    &fresh.backfill_chunks,
                    &fresh.runs,
                ));
            }
            for (id, event) in &legacy {
                if fresh.backfills.get(*id).is_some_and(|row| {
                    row.state == arco_flow::orchestration::events::BackfillState::Running
                }) && !legacy_run_is_active(fresh, id)
                {
                    events.push(event.clone());
                }
            }
            events
        })
        .await
        .unwrap_or_else(&mut defer_backfill_error);
        summary.backfill_events += count;
        published += count;
    }

    let (run_manifest, refreshed) = state.compactor.load_state_for_legacy_effects().await?;
    let prepared = RunRequestProcessor::new()
        .with_partition_time_string_cutoff(state.partition_time_string_cutoff)
        .with_orphan_request_grace(state.orphan_request_grace)
        .reconcile_checked(&storage, &refreshed, &deployed, Some(&admissible), release)
        .await?;
    let backfill_runs: HashSet<String> = prepared
        .iter()
        .filter_map(|event| match &event.data {
            OrchestrationEventData::RunTriggered { run_id, labels, .. }
                if labels.contains_key("arco.backfill_id") =>
            {
                Some(run_id.clone())
            }
            _ => None,
        })
        .collect();
    let (backfill_plans, independent): (Vec<_>, Vec<_>) = prepared.into_iter().partition(|event| {
        event
            .data
            .run_id()
            .is_some_and(|id| backfill_runs.contains(id))
    });
    let (recoveries, admissions): (Vec<_>, Vec<_>) =
        backfill_plans.into_iter().partition(|event| {
            event
                .data
                .run_id()
                .is_some_and(|id| refreshed.runs.contains_key(id))
        });
    summary.run_request_events = independent.len();
    if !independent.is_empty() {
        // Only rejections need to survive the move into the ledger writer.
        let rejections: Vec<_> = independent
            .iter()
            .filter(|event| {
                matches!(
                    event.data,
                    OrchestrationEventData::RunRequestRejected { .. }
                )
            })
            .cloned()
            .collect();
        append_events_and_compact(&state.ledger, url, independent).await?;
        record_published_rejections(&rejections);
    }
    if !admissions.is_empty() {
        summary.run_request_events += publish_at_fresh_cut(&state, |fresh| {
            admit_prepared_backfill_runs(fresh, &admissions)
        })
        .await
        .unwrap_or_else(&mut defer_backfill_error);
    }
    if !recoveries.is_empty() {
        // A pause permits a started child to finish receiving its plan, but cancellation stops it.
        let count = recoveries.len();
        summary.run_request_events += append_events_and_compact_from_snapshot(
            &state.ledger,
            url,
            recoveries,
            Some(&run_manifest),
        )
        .await
        .map_or_else(defer_backfill_error, |()| count);
    }
    published += summary.run_request_events;
    summary.total_events = published;

    if let Some(error) = global_error {
        return Err(error.into());
    }
    #[cfg(feature = "http-client")]
    if let Some(completion) = &state.usage_completion {
        let (usage_manifest, usage_fold) = state.compactor.load_state_for_legacy_effects().await?;
        let report = completion
            .reconcile(&usage_manifest.watermarks, &usage_fold)
            .await;
        for rejection in &report.rejected {
            tracing::warn!(
                run_id = %rejection.run_id,
                reason = %rejection.reason,
                "Usage completion candidate rejected; later candidates still reconciled"
            );
        }
        summary.usage_publications = Some(report.newly_checkpointed);
        summary.usage_rejections = Some(report.rejected.len());
        if let Some(error) = report.halt {
            tracing::error!(
                newly_checkpointed = report.newly_checkpointed,
                rejected = report.rejected.len(),
                error = %error,
                "Usage completion tick halted; committed progress is preserved"
            );
            return Err(error.into());
        }
    }

    Ok(Json(summary))
}

fn legacy_run_is_active(fold_state: &FoldState, id: &str) -> bool {
    fold_state.runs.values().any(|run| {
        let belongs = run
            .labels
            .get("arco.backfill_id")
            .is_some_and(|parent| parent == id)
            || fold_state.backfill_chunks.values().any(|chunk| {
                chunk.backfill_id == id
                    && (chunk.run_id.as_deref() == Some(run.run_id.as_str())
                        || chunk.run_keys().iter().any(|key| {
                            fold_state
                                .run_key_index
                                .get(key)
                                .is_some_and(|index| index.run_id == run.run_id)
                        }))
            });
        belongs
            && fold_state
                .effective_run_state(&run.run_id)
                .is_some_and(|state| !state.is_terminal())
    })
}

async fn publish_at_fresh_cut(
    state: &AppState,
    propose: impl Fn(&FoldState) -> Vec<OrchestrationEvent>,
) -> Result<usize> {
    let url = state
        .orch_compactor_url
        .as_ref()
        .map(arco_core::Redacted::expose_str);
    for attempt in 0..=state.backfill_cas_retries {
        if attempt > 0 {
            // Independent jitter even when activations started at the same cut.
            let random = ulid::Ulid::new().to_bytes()[15];
            let millis = 1 + u64::from(random) % (10 * u64::from(attempt));
            tokio::time::sleep(std::time::Duration::from_millis(millis)).await;
        }
        let (cut, fold, freshness) =
            load_backfill_cut(&state.ledger, &state.compactor, url).await?;
        if !freshness.allows_planning() {
            metrics::counter!(arco_flow::metrics::names::BACKFILL_CAS_TOTAL, "outcome" => "stale_unrepaired")
                .increment(1);
            continue;
        }
        let events = propose(&fold);
        let count = events.len();
        if count == 0 {
            return Ok(0);
        }
        if append_events_at_epoch(&state.ledger, url, events, &cut, &fold).await? {
            metrics::counter!(arco_flow::metrics::names::BACKFILL_CAS_TOTAL, "outcome" => "won")
                .increment(1);
            return Ok(count);
        }
        metrics::counter!(arco_flow::metrics::names::BACKFILL_CAS_TOTAL, "outcome" => "lost")
            .increment(1);
    }
    metrics::counter!(arco_flow::metrics::names::BACKFILL_CAS_TOTAL, "outcome" => "exhausted")
        .increment(1);
    tracing::warn!(
        tenant_id = %state.tenant_id,
        workspace_id = %state.workspace_id,
        retries = state.backfill_cas_retries,
        "backfill publication exhausted its freshness and CAS retry budget"
    );
    Ok(0)
}

#[allow(clippy::too_many_lines)]
fn process_fired_timers(
    fold_state: &FoldState,
    watermarks: &Watermarks,
    lease_expiry_supported: bool,
    max_reaps: usize,
    tenant_id: &str,
    workspace_id: &str,
    now: DateTime<Utc>,
) -> PendingTimerEvents {
    let heartbeat_handler = HeartbeatHandler::with_defaults();
    let retry_handler = RetryHandler::with_defaults();
    let mut emitted = 0usize;
    let mut events = Vec::new();
    let mut reaps = 0;
    let mut reaped_tasks = HashSet::new();

    let mut timers: Vec<_> = fold_state
        .timers
        .values()
        .filter(|timer| timer.state == TimerState::Fired)
        .collect();
    timers.sort_by(|left, right| left.timer_id.cmp(&right.timer_id));
    for timer in timers {
        match timer.timer_type {
            TimerType::HeartbeatCheck => {
                let (Some(run_id), Some(task_key)) =
                    (timer.run_id.as_ref(), timer.task_key.as_ref())
                else {
                    continue;
                };
                let Some(task) = fold_state.tasks.get(&(run_id.clone(), task_key.clone())) else {
                    continue;
                };

                match heartbeat_handler.check_with_lease_expiry(
                    watermarks,
                    task,
                    now,
                    lease_expiry_supported,
                ) {
                    HeartbeatAction::Reschedule { delay, .. } => {
                        if let Some(event) = reschedule_timer_event(
                            tenant_id,
                            workspace_id,
                            timer,
                            now + delay,
                            "heartbeat_reschedule",
                        ) {
                            emitted += 1;
                            events.push(event);
                        }
                    }
                    HeartbeatAction::FailTask {
                        run_id,
                        task_key,
                        attempt,
                        attempt_id,
                        reason,
                    } => {
                        if !reaped_tasks.insert((run_id.clone(), task_key.clone())) {
                            continue;
                        }
                        if reaps >= max_reaps {
                            metrics::counter!(arco_flow::metrics::names::LEASE_EXPIRY_LIMIT_TOTAL)
                                .increment(1);
                            continue;
                        }
                        reaps += 1;
                        let task_row = fold_state.tasks.get(&(run_id.clone(), task_key.clone()));
                        let code_version = fold_state
                            .runs
                            .get(run_id.as_str())
                            .and_then(|run| run.code_version.clone());

                        let task_finished = OrchestrationEvent::new(
                            tenant_id,
                            workspace_id,
                            if lease_expiry_supported {
                                OrchestrationEventData::TaskLeaseExpired {
                                    run_id,
                                    task_key,
                                    attempt,
                                    attempt_id,
                                    observed_row_version: task.row_version.clone(),
                                    observed_last_heartbeat_at: task.last_heartbeat_at,
                                    heartbeat_timeout_sec: task.heartbeat_timeout_sec,
                                }
                            } else {
                                OrchestrationEventData::TaskFinished {
                                    run_id,
                                    task_key,
                                    attempt,
                                    attempt_id,
                                    worker_id: "arco_flow_automation_reconciler".to_string(),
                                    outcome: TaskOutcome::Failed,
                                    materialization_id: None,
                                    error_message: Some(reason),
                                    output: None,
                                    error: None,
                                    metrics: None,
                                    cancelled_during_phase: None,
                                    partial_progress_json: None,
                                    asset_key: task_row.and_then(|row| row.asset_key.clone()),
                                    partition_key: task_row
                                        .and_then(|row| row.partition_key.clone()),
                                    code_version,
                                }
                            },
                        );
                        emitted += 1;
                        events.push(task_finished);
                    }
                    HeartbeatAction::NoOp { .. } => {}
                }
            }
            TimerType::Retry => {
                let (Some(run_id), Some(task_key)) =
                    (timer.run_id.as_ref(), timer.task_key.as_ref())
                else {
                    continue;
                };
                let Some(task) = fold_state.tasks.get(&(run_id.clone(), task_key.clone())) else {
                    continue;
                };

                match retry_handler.fire(watermarks, task, now) {
                    RetryAction::Reschedule { delay, .. } => {
                        if let Some(event) = reschedule_timer_event(
                            tenant_id,
                            workspace_id,
                            timer,
                            now + delay,
                            "retry_reschedule",
                        ) {
                            emitted += 1;
                            events.push(event);
                        }
                    }
                    RetryAction::IncrementAttempt {
                        run_id,
                        task_key,
                        new_attempt,
                        new_attempt_id,
                    } => {
                        let dispatch_id =
                            DispatchOutboxRow::dispatch_id(&run_id, &task_key, new_attempt);
                        let dispatch_requested = OrchestrationEvent::new(
                            tenant_id,
                            workspace_id,
                            OrchestrationEventData::DispatchRequested {
                                run_id,
                                task_key,
                                attempt: new_attempt,
                                attempt_id: new_attempt_id,
                                worker_queue: DEFAULT_WORKER_QUEUE.to_string(),
                                dispatch_id,
                            },
                        );
                        emitted += 1;
                        events.push(dispatch_requested);
                    }
                    RetryAction::NoOp { .. } => {}
                }
            }
            TimerType::Cron | TimerType::SlaCheck => {}
        }
    }

    PendingTimerEvents { events, emitted }
}

#[allow(clippy::unnecessary_wraps)]
fn reschedule_timer_event(
    tenant_id: &str,
    workspace_id: &str,
    timer: &TimerRow,
    fire_at: DateTime<Utc>,
    suffix: &str,
) -> Option<OrchestrationEvent> {
    let timer_type = match timer.timer_type {
        TimerType::Retry => EventTimerType::Retry,
        TimerType::HeartbeatCheck => EventTimerType::HeartbeatCheck,
        TimerType::Cron => EventTimerType::Cron,
        TimerType::SlaCheck => EventTimerType::SlaCheck,
    };

    Some(OrchestrationEvent::new(
        tenant_id,
        workspace_id,
        OrchestrationEventData::TimerRequested {
            timer_id: format!("{}:{suffix}", timer.timer_id),
            timer_type,
            run_id: timer.run_id.clone(),
            task_key: timer.task_key.clone(),
            attempt: timer.attempt,
            fire_at,
        },
    ))
}

fn required_env(key: &str) -> Result<String> {
    std::env::var(key).map_err(|_| Error::configuration(format!("missing {key}")))
}

fn optional_env(key: &str) -> Option<String> {
    std::env::var(key).ok()
}

fn resolve_port() -> Result<u16> {
    if let Ok(port) = std::env::var("PORT") {
        return port
            .parse::<u16>()
            .map_err(|_| Error::configuration("invalid PORT"));
    }

    if let Ok(port) = std::env::var("ARCO_FLOW_PORT") {
        return port
            .parse::<u16>()
            .map_err(|_| Error::configuration("invalid ARCO_FLOW_PORT"));
    }

    Ok(8080)
}

fn log_format_from_env() -> LogFormat {
    match std::env::var("ARCO_LOG_FORMAT") {
        Ok(value) if value.eq_ignore_ascii_case("json") => LogFormat::Json,
        _ => LogFormat::Pretty,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    init_logging(log_format_from_env());
    let lifecycle = lifecycle_from_env()?;
    let exit = arm_process_exit(&lifecycle)?;
    exit.finish(serve_after_startup(&lifecycle, async { start() }).await)
}

const ORPHAN_GRACE_ENV: &str = "ARCO_FLOW_ORPHAN_REQUEST_GRACE_SECONDS";

fn orphan_request_grace_from_env(
    value: std::result::Result<String, std::env::VarError>,
) -> Result<TimeDelta> {
    match value {
        Ok(value) => value
            .parse::<i64>()
            .ok()
            .filter(|seconds| *seconds >= 0)
            .and_then(TimeDelta::try_seconds)
            .ok_or_else(|| Error::configuration(format!("invalid {ORPHAN_GRACE_ENV}"))),
        Err(std::env::VarError::NotPresent) => {
            Ok(RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE)
        }
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(Error::configuration(format!("invalid {ORPHAN_GRACE_ENV}")))
        }
    }
}

/// Builds the service from the environment; `serve_after_startup` abandons
/// it if a shutdown signal arrives first.
fn start() -> Result<FlowService> {
    let tenant_id = required_env("ARCO_TENANT_ID")?;
    let workspace_id = required_env("ARCO_WORKSPACE_ID")?;
    let bucket = required_env("ARCO_STORAGE_BUCKET")?;
    let port = resolve_port()?;
    let orch_compactor_url = optional_env("ARCO_FLOW_COMPACTOR_URL").map(arco_core::Redacted::new);
    let max_reaps = match std::env::var("ARCO_FLOW_MAX_REAPS_PER_ACTIVATION") {
        Ok(value) => value
            .parse::<usize>()
            .ok()
            .filter(|cap| *cap > 0)
            .ok_or_else(|| Error::configuration("invalid ARCO_FLOW_MAX_REAPS_PER_ACTIVATION"))?,
        Err(std::env::VarError::NotPresent) => 100,
        Err(_) => {
            return Err(Error::configuration(
                "invalid ARCO_FLOW_MAX_REAPS_PER_ACTIVATION",
            ));
        }
    };
    let partition_time_string_cutoff =
        arco_flow::orchestration::interim_manifest_planning::parse_partition_time_string_cutoff()?;

    let backend = from_bucket(&bucket)?;
    let storage = ScopedStorage::new(backend, tenant_id.clone(), workspace_id.clone())?;

    // Opt-in only: unset means no Usage publication or checkpointing runs.
    #[cfg(feature = "http-client")]
    let usage_completion = optional_env("ARCO_FLOW_USAGE_COMPLETION")
        .map(|value| {
            let config: UsageCompletionConfig = serde_json::from_str(&value)
                .map_err(|_| Error::configuration("invalid ARCO_FLOW_USAGE_COMPLETION"))?;
            UsageCompletion::new(storage.clone(), config)
        })
        .transpose()?;
    #[cfg(not(feature = "http-client"))]
    if optional_env("ARCO_FLOW_USAGE_COMPLETION").is_some() {
        return Err(Error::configuration(
            "Usage completion requires the http-client feature",
        ));
    }

    let state = AppState {
        tenant_id,
        workspace_id,
        compactor: MicroCompactor::new(storage.clone()),
        ledger: LedgerWriter::new(storage),
        orch_compactor_url,
        max_reaps,
        backfill_cas_retries: match std::env::var("ARCO_FLOW_BACKFILL_CAS_RETRIES") {
            Ok(value) => value
                .parse::<u8>()
                .ok()
                .filter(|n| *n <= 16)
                .ok_or_else(|| {
                    Error::configuration("ARCO_FLOW_BACKFILL_CAS_RETRIES must be 0 through 16")
                })?,
            Err(std::env::VarError::NotPresent) => 3,
            Err(_) => {
                return Err(Error::configuration(
                    "invalid ARCO_FLOW_BACKFILL_CAS_RETRIES",
                ));
            }
        },
        partition_time_string_cutoff,
        orphan_request_grace: orphan_request_grace_from_env(std::env::var(ORPHAN_GRACE_ENV))?,
        #[cfg(feature = "http-client")]
        usage_completion,
    };

    Ok(FlowService {
        name: "arco-flow-automation-reconciler",
        port,
        app: router(state),
        metrics: None,
    })
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route("/run", post(run_handler))
        .with_state(state)
}

#[cfg(test)]
#[allow(clippy::indexing_slicing, clippy::unwrap_used)]
mod tests {
    use super::*;
    use arco_core::{
        WritePrecondition,
        lock::{DEFAULT_LOCK_TTL, DistributedLock},
        storage::MemoryBackend,
    };
    use arco_flow::orchestration::compactor::fold::BackfillRow;
    use arco_flow::orchestration::controllers::PartitionResolver;
    use arco_flow::orchestration::events::{BackfillState, PartitionSelector};
    use arco_flow::orchestration::interim_manifest_planning::{
        partition_resolver, pin_backfill_manifest,
    };
    use bytes::Bytes;

    #[tokio::test]
    async fn run_returns_typed_conflict_when_pointer_is_missing() {
        use axum::body::{Body, to_bytes};
        use axum::http::Request;
        use tower::ServiceExt as _;

        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let app = router(AppState {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            compactor: MicroCompactor::new(storage.clone()),
            ledger: LedgerWriter::new(storage),
            orch_compactor_url: None,
            max_reaps: 100,
            backfill_cas_retries: 3,
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
            #[cfg(feature = "http-client")]
            usage_completion: None,
        });
        let response = app
            .oneshot(Request::post("/run").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["code"], "CONFLICT");
        assert_eq!(
            body["message"],
            "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [])"
        );
    }

    #[test]
    fn orphan_request_grace_defaults_and_rejects_invalid_values() {
        assert_eq!(
            orphan_request_grace_from_env(Err(std::env::VarError::NotPresent)).unwrap(),
            RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE
        );
        assert_eq!(
            orphan_request_grace_from_env(Ok("0".into())).unwrap(),
            TimeDelta::zero()
        );
        for value in ["-1", "later"] {
            assert!(orphan_request_grace_from_env(Ok(value.into())).is_err());
        }
    }

    #[derive(Default)]
    struct AutomationTestBackend {
        inner: MemoryBackend,
        fail: std::sync::atomic::AtomicBool,
        fail_compaction_publish: std::sync::atomic::AtomicBool,
        fail_lock_release: std::sync::atomic::AtomicBool,
        ledger_puts: std::sync::atomic::AtomicUsize,
        admission_readers: Option<(tokio::sync::Barrier, std::sync::atomic::AtomicUsize)>,
        cas_pause: tokio::sync::Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
        skip_lock_writes_before_pause: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl arco_core::storage::StorageBackend for AutomationTestBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.inner.get(path).await
        }
        async fn get_range(
            &self,
            path: &str,
            range: std::ops::Range<u64>,
        ) -> arco_core::Result<Bytes> {
            if path.ends_with(arco_core::ApiPaths::manifest_latest_index_path())
                && let Some((barrier, readers)) = &self.admission_readers
                && readers.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2
            {
                barrier.wait().await;
            }
            self.inner.get_range(path, range).await
        }
        async fn put(
            &self,
            path: &str,
            bytes: Bytes,
            condition: WritePrecondition,
        ) -> arco_core::Result<arco_core::storage::WriteResult> {
            use std::sync::atomic::Ordering::SeqCst;

            if path.contains("/ledger/orchestration/") {
                self.ledger_puts.fetch_add(1, SeqCst);
            }
            if self.fail_lock_release.load(SeqCst)
                && path.ends_with(arco_flow::orchestration_compaction_lock_path())
                && serde_json::from_slice::<arco_core::lock::LockInfo>(&bytes)
                    .unwrap()
                    .is_expired()
                && self.fail_lock_release.swap(false, SeqCst)
            {
                return Err(arco_core::Error::storage("injected lock release failure"));
            }
            if path.ends_with(arco_flow::orchestration_manifest_pointer_path())
                && self.fail_compaction_publish.swap(false, SeqCst)
            {
                return Err(arco_core::Error::storage(
                    "injected compactor publish failure",
                ));
            }
            let skipped = path.ends_with(arco_flow::orchestration_compaction_lock_path())
                && matches!(&condition, WritePrecondition::MatchesVersion(_))
                && self
                    .skip_lock_writes_before_pause
                    .fetch_update(SeqCst, SeqCst, |remaining| remaining.checked_sub(1))
                    .is_ok();
            let pause = if path.ends_with(arco_flow::orchestration_compaction_lock_path())
                && matches!(&condition, WritePrecondition::MatchesVersion(_))
                && !skipped
            {
                self.cas_pause.lock().await.take()
            } else {
                None
            };
            if let Some((entered, released)) = pause {
                entered.notify_one();
                released.notified().await;
            }
            self.inner.put(path, bytes, condition).await
        }
        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }
        async fn list(&self, path: &str) -> arco_core::Result<Vec<arco_core::storage::ObjectMeta>> {
            self.inner.list(path).await
        }
        async fn head(
            &self,
            path: &str,
        ) -> arco_core::Result<Option<arco_core::storage::ObjectMeta>> {
            if path.contains("backfill_planning/")
                && self.fail.swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(arco_core::Error::storage("injected pin outage"));
            }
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

    async fn deploy_test_manifest(storage: &ScopedStorage, id: &str, assets: &serde_json::Value) {
        let manifest = serde_json::json!({
            "manifestId": id, "tenantId": "tenant", "workspaceId": "workspace",
            "codeVersionId": "v1", "manifestVersion": "1.0", "fingerprint": "fp",
            "git": {}, "schedules": [], "deployedAt": "2025-01-01T00:00:00Z",
            "deployedBy": "test", "metadata": null, "assets": assets
        });
        let index = serde_json::json!({
            "latestManifestId": id, "deployedAt": "2025-01-01T00:00:00Z"
        });
        for (path, value) in [
            (arco_core::ApiPaths::manifest_path(id), manifest),
            (
                arco_core::ApiPaths::manifest_latest_index_path().to_string(),
                index,
            ),
        ] {
            storage
                .put_raw(
                    &path,
                    Bytes::from(value.to_string()),
                    WritePrecondition::None,
                )
                .await
                .unwrap();
        }
    }

    async fn ledger_events(storage: &ScopedStorage) -> Vec<OrchestrationEvent> {
        let mut events = Vec::new();
        for path in storage.list("ledger/orchestration").await.unwrap() {
            let bytes = storage.get_raw(path.as_str()).await.unwrap();
            events.push(serde_json::from_slice(&bytes).unwrap());
        }
        events
    }

    /// Judges `manifest` with the tasks of the latest projection.
    async fn orchestration_ledger_freshness(
        storage: &ScopedStorage,
        manifest: &arco_flow::orchestration::compactor::manifest::OrchestrationManifest,
    ) -> LedgerFreshness {
        let compactor = MicroCompactor::new(storage.clone());
        let (_, fold) = compactor.load_state().await.unwrap();
        arco_flow::orchestration::flow_service::orchestration_ledger_freshness(
            storage, manifest, &fold,
        )
        .await
    }

    fn backfill_test_state(storage: &ScopedStorage, backfill_cas_retries: u8) -> AppState {
        AppState {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            compactor: MicroCompactor::new(storage.clone()),
            ledger: LedgerWriter::new(storage.clone()),
            orch_compactor_url: None,
            max_reaps: 100,
            backfill_cas_retries,
            partition_time_string_cutoff: None,
            orphan_request_grace: TimeDelta::zero(),
            #[cfg(feature = "http-client")]
            usage_completion: None,
        }
    }

    fn backfill_created(id: &str) -> OrchestrationEvent {
        OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::BackfillCreated {
                backfill_id: id.into(),
                client_request_id: id.into(),
                asset_selection: vec!["a.x".into()],
                code_version: None,
                partition_selector: PartitionSelector::Explicit {
                    partition_keys: vec!["region=s:YQ".into()],
                },
                total_partitions: 1,
                chunk_size: 1,
                max_concurrent_runs: 1,
                parent_backfill_id: None,
            },
        )
    }

    fn pending_schedule_request(key: &str) -> Vec<OrchestrationEvent> {
        let tick = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::ScheduleTicked {
                schedule_id: "schedule".into(),
                scheduled_for: Utc::now(),
                tick_id: "tick".into(),
                definition_version: "v1".into(),
                asset_selection: vec!["a.x".into()],
                partition_selection: None,
                status: arco_flow::orchestration::events::TickStatus::Triggered,
                run_key: Some(key.into()),
                request_fingerprint: Some("fp".into()),
            },
        );
        let request = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::RunRequested {
                run_key: key.into(),
                request_fingerprint: "fp".into(),
                asset_selection: vec!["a.x".into()],
                partition_selection: None,
                trigger_source_ref: arco_flow::orchestration::events::SourceRef::Schedule {
                    schedule_id: "schedule".into(),
                    tick_id: "tick".into(),
                },
                labels: HashMap::new(),
                code_version: None,
            },
        );
        vec![tick, request]
    }

    fn heartbeat() -> OrchestrationEvent {
        OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskHeartbeat {
                run_id: "unrelated".into(),
                task_key: "task".into(),
                attempt: 1,
                attempt_id: "attempt".into(),
                worker_id: "worker".into(),
                heartbeat_at: Some(Utc::now()),
                progress_pct: None,
                message: None,
            },
        )
    }

    async fn seed_two_backfill_requests(
        state: &AppState,
        storage: &ScopedStorage,
        max_concurrent_runs: u32,
    ) {
        deploy_test_manifest(
            storage,
            "m1",
            &serde_json::json!([{"key":{"namespace":"a","name":"x"},"id":"x",
                "partitioning":{"dimensions":[{"name":"region","kind":"static","values":["a","b"]}]}}]),
        )
        .await;
        append_events_and_compact(
            &state.ledger,
            None,
            vec![OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::BackfillCreated {
                    backfill_id: "bf".into(),
                    client_request_id: "request".into(),
                    asset_selection: vec!["a.x".into()],
                    code_version: None,
                    partition_selector: PartitionSelector::Explicit {
                        partition_keys: vec!["region=s:YQ".into(), "region=s:Yg".into()],
                    },
                    total_partitions: 2,
                    chunk_size: 2,
                    max_concurrent_runs,
                    parent_backfill_id: None,
                },
            )],
        )
        .await
        .unwrap();
        let (manifest, folded) = state.compactor.load_state().await.unwrap();
        let resolver = partition_resolver(storage, &folded.backfills)
            .await
            .unwrap();
        let chunks = BackfillController::new(Arc::new(resolver)).reconcile(
            orchestration_ledger_freshness(storage, &manifest).await,
            &folded.backfills,
            &folded.backfill_chunks,
            &folded.runs,
        );
        append_events_and_compact(&state.ledger, None, chunks)
            .await
            .unwrap();
    }

    async fn establish_test_barrier(state: &AppState) {
        assert!(matches!(
            DependencyRelease::preflight(&state.ledger.storage(), &state.compactor, None)
                .await
                .unwrap(),
            DependencyRelease::Preflight(true)
        ));
    }

    #[tokio::test]
    async fn activation_preflights_before_the_cut_and_carries_the_result_through_cas() {
        use arco_core::orchestration_compaction::{
            OrchestrationCompactRequest, OrchestrationCompactionResponse,
        };
        use arco_flow::orchestration::fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1 as CAPABILITY;
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

        for capable in [false, true] {
            let storage =
                ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
            MicroCompactor::provision_workspace(&storage).await.unwrap();
            let mut state = backfill_test_state(&storage, 0);
            let probes = Arc::new(AtomicUsize::new(0));
            let refresh = {
                let probes = probes.clone();
                let state = state.clone();
                move || {
                    let state = state.clone();
                    assert_eq!(probes.fetch_add(1, SeqCst), 0);
                    async move {
                        // Both requests arrive during the probe. An activation that already
                        // read the parent set would defer them until its next pass.
                        let storage = state.ledger.storage();
                        let lock = DistributedLock::new(
                            storage.backend().clone(),
                            arco_flow::orchestration_compaction_lock_path(),
                        );
                        assert!(lock.read_lock_info().await.unwrap().is_none());
                        seed_two_backfill_requests(&state, &storage, 2).await;
                        if capable {
                            establish_test_barrier(&state).await;
                            StatusCode::NO_CONTENT
                        } else {
                            StatusCode::NOT_FOUND
                        }
                    }
                }
            };
            let compact = {
                let compactor = state.compactor.clone();
                move |Json(req): Json<OrchestrationCompactRequest>| {
                    let compactor = compactor.clone();
                    async move {
                        // Two seed writes, optionally one marker, then just the admission CAS.
                        assert_eq!(req.fencing_token, 3 + u64::from(capable));
                        assert_eq!(req.event_paths.len(), 4);
                        assert_eq!(
                            req.required_fold_capabilities,
                            if capable { vec![CAPABILITY] } else { vec![] }
                        );
                        let result = Box::pin(compactor.compact_events_fenced_requiring(
                            req.event_paths,
                            &req.required_fold_capabilities.into_iter().collect(),
                            req.fencing_token,
                            &req.lock_path,
                        ))
                        .await
                        .unwrap();
                        Json(OrchestrationCompactionResponse {
                            events_processed: result.events_processed,
                            delta_id: result.delta_id,
                            manifest_id: result.manifest_id,
                            manifest_revision: result.manifest_revision,
                            pointer_version: result.pointer_version,
                            visibility_status: result.visibility_status.into(),
                            repair_pending: result.repair_pending,
                            published: true,
                        })
                    }
                }
            };
            let app = Router::new()
                .route("/internal/refresh-verified-output", post(refresh))
                .route("/compact", post(compact));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            state.orch_compactor_url =
                Some(format!("http://{}", listener.local_addr().unwrap()).into());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let summary = Box::pin(run_handler(State(state.clone()))).await.unwrap().0;
            assert_eq!(probes.load(SeqCst), 1);
            assert_eq!(summary.run_request_events, 4);
            let (manifest, fold) = state.compactor.load_state().await.unwrap();
            assert_eq!(
                orchestration_ledger_freshness(&storage, &manifest).await,
                LedgerFreshness::Current
            );
            assert_eq!(fold.runs.len(), 2);
            assert!(
                fold.runs
                    .values()
                    .all(|row| row.fold_capabilities.contains(CAPABILITY) == capable)
            );
            server.abort();
        }
    }

    #[tokio::test]
    async fn released_unpublished_acquisition_is_repaired_before_backfill_planning() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let state = backfill_test_state(&storage, 3);
        deploy_test_manifest(
            &storage,
            "m1",
            &serde_json::json!([{"key":{"namespace":"a","name":"x"},"id":"x",
                "partitioning":{"dimensions":[{"name":"region","kind":"static","values":["a"]}]}}]),
        )
        .await;
        append_events_and_compact(&state.ledger, None, vec![backfill_created("bf")])
            .await
            .unwrap();
        establish_test_barrier(&state).await;
        let before = state
            .compactor
            .load_current_manifest_only()
            .await
            .unwrap()
            .epoch;
        let lock = DistributedLock::new(
            storage.backend().clone(),
            arco_flow::orchestration_compaction_lock_path(),
        );
        let guard = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
        let admitted = publish_at_fresh_cut(&state, |_| panic!("a held lock must defer planning"))
            .await
            .unwrap();
        assert_eq!(admitted, 0);
        let counters = handle.render();
        assert!(counters.contains(r#"arco_flow_backfill_cas_total{outcome="stale_unrepaired"} 4"#));
        assert!(!counters.contains(r#"outcome="lost""#));
        guard.release().await.unwrap();
        assert_eq!(
            orchestration_ledger_freshness(
                &storage,
                &state.compactor.load_current_manifest_only().await.unwrap()
            )
            .await,
            LedgerFreshness::Stale
        );
        let summary = Box::pin(run_handler(State(state.clone()))).await.unwrap().0;
        assert!(summary.backfill_events > 0);
        let manifest = state.compactor.load_current_manifest_only().await.unwrap();
        assert!(manifest.epoch > before);
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Current
        );
        let (_, folded) = state.compactor.load_state().await.unwrap();
        assert_eq!(folded.backfill_chunks.len(), 1);
        assert!(
            handle
                .render()
                .contains(r#"arco_flow_backfill_cas_total{outcome="stale_repaired"} 1"#)
        );
    }

    #[tokio::test]
    async fn failed_conditional_publish_is_repaired_by_the_next_activation() {
        let backend = Arc::new(AutomationTestBackend::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let state = backfill_test_state(&storage, 0);
        deploy_test_manifest(
            &storage,
            "m1",
            &serde_json::json!([{"key":{"namespace":"a","name":"x"},"id":"x",
                "partitioning":{"dimensions":[{"name":"region","kind":"static","values":["a"]}]}}]),
        )
        .await;
        append_events_and_compact(&state.ledger, None, vec![backfill_created("bf")])
            .await
            .unwrap();
        establish_test_barrier(&state).await;
        backend
            .fail_compaction_publish
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(Box::pin(run_handler(State(state.clone()))).await.is_err());
        assert!(ledger_events(&storage).await.iter().any(|event| matches!(
            event.data,
            OrchestrationEventData::BackfillChunkPlanned { .. }
        )));
        assert!(
            state
                .compactor
                .load_state()
                .await
                .unwrap()
                .1
                .backfill_chunks
                .is_empty()
        );
        assert_eq!(
            orchestration_ledger_freshness(
                &storage,
                &state.compactor.load_current_manifest_only().await.unwrap()
            )
            .await,
            LedgerFreshness::Stale
        );
        let summary = Box::pin(run_handler(State(state.clone()))).await.unwrap().0;
        assert!(summary.backfill_events > 0);
        let (_, folded) = state.compactor.load_state().await.unwrap();
        assert_eq!(folded.backfill_chunks.len(), 1);
    }

    #[tokio::test]
    async fn due_schedule_publishes_past_an_abandoned_snapshot_and_plans_backfill() {
        let backend = Arc::new(AutomationTestBackend::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let state = backfill_test_state(&storage, 0);
        deploy_test_manifest(
            &storage,
            "m1",
            &serde_json::json!([
                {"key":{"namespace":"a","name":"x"},"id":"x",
                 "partitioning":{"dimensions":[{"name":"region","kind":"static","values":["a"]}]}},
                {"key":{"namespace":"a","name":"s"},"id":"s"}
            ]),
        )
        .await;
        let schedule = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::ScheduleDefinitionUpserted {
                schedule_id: "busy".into(),
                cron_expression: "* * * * *".into(),
                timezone: "UTC".into(),
                catchup_window_minutes: 2,
                max_catchup_ticks: 1,
                asset_selection: vec!["a.s".into()],
                code_version: None,
                enabled: true,
            },
        );
        append_events_and_compact(&state.ledger, None, vec![backfill_created("bf"), schedule])
            .await
            .unwrap();
        backend
            .fail_compaction_publish
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(
            append_events_and_compact(&state.ledger, None, vec![backfill_created("abandoned")])
                .await
                .is_err()
        );

        let summary = Box::pin(run_handler(State(state.clone()))).await.unwrap().0;
        assert_eq!(summary.schedule_events, 2);
        let (cut, folded) = state.compactor.load_state().await.unwrap();
        assert!(folded.runs.values().any(|run| {
            run.run_key
                .as_deref()
                .is_some_and(|k| k.starts_with("sched:busy:"))
        }));
        assert_eq!(folded.backfill_chunks.len(), 1);
        assert_eq!(folded.runs.len(), 2);
        assert!(!folded.backfills.contains_key("abandoned"));
        assert_eq!(
            orchestration_ledger_freshness(&storage, &cut).await,
            LedgerFreshness::Current
        );
    }

    #[tokio::test]
    async fn backfill_publish_error_still_admits_independent_schedule_request() {
        let backend = Arc::new(AutomationTestBackend::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let state = backfill_test_state(&storage, 0);
        deploy_test_manifest(
            &storage,
            "m1",
            &serde_json::json!([
                {"key":{"namespace":"a","name":"x"},"id":"x"}
            ]),
        )
        .await;
        let key = "schedule:tick";
        let mut seed = pending_schedule_request(key);
        seed.push(backfill_created("bf"));
        append_events_and_compact(&state.ledger, None, seed)
            .await
            .unwrap();
        establish_test_barrier(&state).await;
        backend
            .fail_compaction_publish
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let error = Box::pin(run_handler(State(state.clone())))
            .await
            .unwrap_err();
        assert!(
            error.message.contains("injected compactor publish failure"),
            "{error:?}"
        );
        let (_, folded) = state.compactor.load_state().await.unwrap();
        assert!(folded.backfill_chunks.is_empty());
        assert_eq!(folded.runs.len(), 1);
        assert!(
            folded
                .runs
                .values()
                .any(|run| run.run_key.as_deref() == Some(key))
        );
    }

    #[tokio::test]
    async fn same_workspace_write_between_cut_and_cas_retries_from_a_fresh_cut() {
        let backend = Arc::new(AutomationTestBackend::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let mut state = backfill_test_state(&storage, 0);
        seed_two_backfill_requests(&state, &storage, 1).await;
        append_events_and_compact(
            &state.ledger,
            None,
            vec![OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::RunRequested {
                    run_key: "schedule:orphan".into(),
                    request_fingerprint: "orphan".into(),
                    asset_selection: vec!["a.x".into()],
                    partition_selection: None,
                    trigger_source_ref: arco_flow::orchestration::events::SourceRef::Schedule {
                        schedule_id: "missing".into(),
                        tick_id: "orphan".into(),
                    },
                    labels: HashMap::new(),
                    code_version: None,
                },
            )],
        )
        .await
        .unwrap();
        establish_test_barrier(&state).await;
        backend
            .skip_lock_writes_before_pause
            .store(2, std::sync::atomic::Ordering::SeqCst);
        let entered = Arc::new(tokio::sync::Notify::new());
        let released = Arc::new(tokio::sync::Notify::new());
        *backend.cas_pause.lock().await = Some((entered.clone(), released.clone()));
        let lost = tokio::spawn({
            let state = state.clone();
            async move { Box::pin(run_handler(State(state))).await.unwrap().0 }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        append_events_and_compact(&state.ledger, None, vec![heartbeat()])
            .await
            .unwrap();
        released.notify_one();
        assert_eq!(lost.await.unwrap().run_request_events, 1);
        let (_, folded) = state.compactor.load_state().await.unwrap();
        assert!(folded.runs.is_empty());
        assert!(
            folded
                .idempotency_keys
                .contains_key("run_request_rejected:schedule:orphan")
        );

        state.backfill_cas_retries = 2;
        let entered = Arc::new(tokio::sync::Notify::new());
        let released = Arc::new(tokio::sync::Notify::new());
        *backend.cas_pause.lock().await = Some((entered.clone(), released.clone()));
        let retried = tokio::spawn({
            let state = state.clone();
            async move { Box::pin(run_handler(State(state))).await.unwrap().0 }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        append_events_and_compact(&state.ledger, None, vec![heartbeat()])
            .await
            .unwrap();
        released.notify_one();
        assert_eq!(retried.await.unwrap().run_request_events, 2);
        let (_, folded) = state.compactor.load_state().await.unwrap();
        assert_eq!(folded.runs.len(), 1);
        assert_eq!(
            ledger_events(&storage)
                .await
                .iter()
                .filter(|event| matches!(event.data, OrchestrationEventData::RunTriggered { .. }))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn distinct_backfill_requests_at_one_cut_admit_only_the_cas_winner() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let backend = Arc::new(AutomationTestBackend::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let state = backfill_test_state(&storage, 0);
        seed_two_backfill_requests(&state, &storage, 1).await;
        let (_, folded) = state.compactor.load_state().await.unwrap();
        let mut requests: Vec<_> = folded
            .run_key_index
            .values()
            .filter(|row| row.run_key.starts_with("backfill:bf:"))
            .cloned()
            .collect();
        requests.sort_by(|left, right| left.run_key.cmp(&right.run_key));
        assert_eq!(requests.len(), 2);
        let prepared = |request: &arco_flow::orchestration::compactor::fold::RunKeyIndexRow| {
            let mut proposal = folded.clone();
            proposal
                .run_key_index
                .retain(|key, _| key == &request.run_key);
            proposal
        };
        let first = RunRequestProcessor::new()
            .reconcile_accepted(&storage, &prepared(&requests[0]))
            .await
            .unwrap();
        let second = RunRequestProcessor::new()
            .reconcile_accepted(&storage, &prepared(&requests[1]))
            .await
            .unwrap();
        let stale_first = admit_prepared_backfill_runs(&folded, &first);
        let entered = Arc::new(tokio::sync::Notify::new());
        let released = Arc::new(tokio::sync::Notify::new());
        *backend.cas_pause.lock().await = Some((entered.clone(), released.clone()));
        let first_publish = tokio::spawn({
            let state = state.clone();
            async move {
                publish_at_fresh_cut(&state, |fresh| admit_prepared_backfill_runs(fresh, &first))
                    .await
                    .unwrap()
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        assert_eq!(
            publish_at_fresh_cut(&state, |fresh| {
                admit_prepared_backfill_runs(fresh, &second)
            })
            .await
            .unwrap(),
            2
        );
        released.notify_one();
        let first_count = first_publish.await.unwrap();
        let (_, folded) = state.compactor.load_state().await.unwrap();
        assert_eq!(
            folded.runs.len(),
            1,
            "two distinct requests competed for one slot"
        );
        assert_eq!(first_count, 0);
        assert_eq!(
            folded.runs[&requests[1].run_id].run_key.as_deref(),
            Some(requests[1].run_key.as_str())
        );
        let physical_runs = ledger_events(&storage)
            .await
            .iter()
            .filter(|event| matches!(event.data, OrchestrationEventData::RunTriggered { .. }))
            .count();
        assert_eq!(physical_runs, folded.runs.len());
        assert_eq!(physical_runs, 1);
        let metrics = handle.render();
        for outcome in ["won", "lost", "exhausted"] {
            assert!(
                metrics.contains(&format!(
                    r#"arco_flow_backfill_cas_total{{outcome="{outcome}"}} 1"#
                )),
                "{metrics}"
            );
        }

        // Negative control: ordinary acquisition can still publish the loser's stale proposal.
        append_events_and_compact(&state.ledger, None, stale_first)
            .await
            .unwrap();
        let (_, over_admitted) = state.compactor.load_state().await.unwrap();
        assert_eq!(over_admitted.backfills["bf"].max_concurrent_runs, 1);
        assert_eq!(over_admitted.runs.len(), 2);
    }

    #[tokio::test]
    async fn concurrent_activations_admit_one_run_at_capacity_one() {
        let backend = Arc::new(AutomationTestBackend {
            admission_readers: Some((tokio::sync::Barrier::new(2), 0.into())),
            ..Default::default()
        });
        let storage = ScopedStorage::new(backend, "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let state = backfill_test_state(&storage, 3);
        // Both handlers read the two already-published partition requests before either
        // conditional admission can publish.
        seed_two_backfill_requests(&state, &storage, 1).await;
        establish_test_barrier(&state).await;
        let cut = state.compactor.load_current_manifest_only().await.unwrap();
        let (first, second) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::join!(
                Box::pin(run_handler(State(state.clone()))),
                Box::pin(run_handler(State(state.clone())))
            )
        })
        .await
        .unwrap();
        let mut published = [
            first.unwrap().0.run_request_events,
            second.unwrap().0.run_request_events,
        ];
        published.sort_unstable();
        assert_eq!(published, [0, 2]);
        assert_eq!(
            state
                .compactor
                .load_current_manifest_only()
                .await
                .unwrap()
                .epoch,
            cut.epoch + 1
        );
        assert_eq!(
            Box::pin(run_handler(State(state.clone())))
                .await
                .unwrap()
                .0
                .total_events,
            0
        );
        let (_, fold) = state.compactor.load_state().await.unwrap();
        assert_eq!(fold.backfill_chunks.len(), 1);
        assert_eq!(fold.run_key_index.len(), 2);
        assert_eq!(fold.runs.len(), 1);
        let events = ledger_events(&storage).await;
        let physical_runs = events
            .iter()
            .filter(|event| matches!(event.data, OrchestrationEventData::RunTriggered { .. }))
            .count();
        assert_eq!(physical_runs, fold.runs.len());
        assert_eq!(physical_runs, 1);
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn large_range_fails_once_if_redeploy_drops_or_repartitions_asset() {
        for (assets, expected) in [
            (serde_json::json!([]), "AssetNotInManifest"),
            (
                serde_json::json!([{"key":{"namespace":"a","name":"x"},"id":"x",
                "partitioning":{"dimensions":[{"name":"other","kind":"time","granularity":"day"}]}}]),
                "DimensionMismatch",
            ),
            (
                serde_json::json!([{"key":{"namespace":"a","name":"x"},"id":"x",
                "partitioning":{"dimensions":[{"name":"day","kind":"static","values":["east"]}]}}]),
                "PartitionValueTypeMismatch",
            ),
            (
                serde_json::json!([{"key":{"namespace":"a","name":"x"},"id":"x",
                "partitioning":{"dimensions":[{"name":"day","kind":"time","granularity":"month"}]}}]),
                "GranularityMismatch",
            ),
        ] {
            let storage =
                ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
            MicroCompactor::provision_workspace(&storage).await.unwrap();
            let ledger = LedgerWriter::new(storage.clone());
            let state = AppState {
                tenant_id: "tenant".into(),
                workspace_id: "workspace".into(),
                compactor: MicroCompactor::new(storage.clone()),
                ledger: ledger.clone(),
                orch_compactor_url: None,
                max_reaps: 100,
                backfill_cas_retries: 3,
                partition_time_string_cutoff: None,
                orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
                #[cfg(feature = "http-client")]
                usage_completion: None,
            };
            deploy_test_manifest(&storage, "original", &serde_json::json!([
                {"key":{"namespace":"a","name":"x"},"id":"x",
                 "partitioning":{"dimensions":[{"name":"day","kind":"time","granularity":"day"}]}}
            ])).await;
            let pin = load_deployed_manifest(&storage).await.unwrap();
            let total_partitions = u32::try_from(
                pin.partition_range("a.x", "2000-01-01", "2030-01-01")
                    .unwrap()
                    .len(),
            )
            .unwrap();
            assert!(total_partitions > 10_000);
            pin_backfill_manifest(&storage, "large", &pin.manifest)
                .await
                .unwrap();
            append_events_and_compact(
                &ledger,
                None,
                vec![OrchestrationEvent::new(
                    "tenant",
                    "workspace",
                    OrchestrationEventData::BackfillCreated {
                        backfill_id: "large".into(),
                        client_request_id: "large".into(),
                        asset_selection: vec!["a.x".into()],
                        code_version: None,
                        partition_selector: PartitionSelector::Range {
                            start: "2000-01-01".into(),
                            end: "2030-01-01".into(),
                        },
                        total_partitions,
                        chunk_size: 10,
                        max_concurrent_runs: 1,
                        parent_backfill_id: None,
                    },
                )],
            )
            .await
            .unwrap();

            deploy_test_manifest(&storage, "redeployed", &assets).await;
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let _recorder = metrics::set_default_local_recorder(&recorder);
            let _ = Box::pin(run_handler(State(state.clone()))).await.unwrap();
            assert!(handle.render().contains(
                r#"arco_flow_backfill_planning_failures_total{class="manifest_rejected"}"#
            ));
            let (_, folded) = state.compactor.load_state().await.unwrap();
            assert_eq!(
                folded.backfills["large"].state,
                BackfillState::Failed,
                "{expected}"
            );
            assert!(folded.runs.is_empty());
            assert!(folded.backfill_chunks.is_empty());
            assert_eq!(
                Box::pin(run_handler(State(state)))
                    .await
                    .unwrap()
                    .0
                    .total_events,
                0
            );
            let events = ledger_events(&storage).await;
            assert_eq!(
                events
                    .iter()
                    .filter(|event| matches!(
                        &event.data,
                        OrchestrationEventData::BackfillPlanningFailed { backfill_id, reason }
                            if backfill_id == "large" && reason.contains(expected)
                    ))
                    .count(),
                1
            );
            assert!(!events.iter().any(|event| matches!(
                event.data,
                OrchestrationEventData::RunRequestRejected { .. }
            )));
        }
    }

    #[tokio::test]
    async fn static_to_time_redeploy_rejects_invalid_values_per_key() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let ledger = LedgerWriter::new(storage.clone());
        let state = AppState {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            compactor: MicroCompactor::new(storage.clone()),
            ledger: ledger.clone(),
            orch_compactor_url: None,
            max_reaps: 100,
            backfill_cas_retries: 3,
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
            #[cfg(feature = "http-client")]
            usage_completion: None,
        };
        deploy_test_manifest(&storage, "original", &serde_json::json!([{"key":{"namespace":"a","name":"x"},"id":"x",
            "partitioning":{"dimensions":[{"name":"date","kind":"static","values":["east","west"]}]}}])).await;
        let pin = load_deployed_manifest(&storage).await.unwrap();
        pin_backfill_manifest(&storage, "bf", &pin.manifest)
            .await
            .unwrap();
        append_events_and_compact(
            &ledger,
            None,
            vec![OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::BackfillCreated {
                    backfill_id: "bf".into(),
                    client_request_id: "req".into(),
                    asset_selection: vec!["a.x".into()],
                    code_version: None,
                    partition_selector: PartitionSelector::Range {
                        start: "east".into(),
                        end: "west".into(),
                    },
                    total_partitions: 2,
                    chunk_size: 2,
                    max_concurrent_runs: 1,
                    parent_backfill_id: None,
                },
            )],
        )
        .await
        .unwrap();
        deploy_test_manifest(
            &storage,
            "redeployed",
            &serde_json::json!([{"key":{"namespace":"a","name":"x"},"id":"x",
            "partitioning":{"dimensions":[{"name":"date","kind":"time","granularity":"day"}]}}]),
        )
        .await;
        let _ = Box::pin(run_handler(State(state))).await.unwrap();
        let events = ledger_events(&storage).await;
        assert_eq!(events.iter().filter(|event| matches!(&event.data, OrchestrationEventData::RunRequestRejected { reason, .. } if reason == "InvalidPartitionKey")).count(), 2);
        assert!(!events.iter().any(|event| matches!(
            event.data,
            OrchestrationEventData::BackfillPlanningFailed { .. }
                | OrchestrationEventData::RunTriggered { .. }
        )));
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn transient_pin_outage_does_not_terminally_fail_backfill() {
        let backend = Arc::new(AutomationTestBackend {
            fail: std::sync::atomic::AtomicBool::new(true),
            ..Default::default()
        });
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        storage
            .put_raw(
                arco_core::ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(
                    br#"{"latestManifestId":"m1","deployedAt":"2025-01-01T00:00:00Z"}"#,
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        storage.put_raw(&arco_core::ApiPaths::manifest_path("m1"), Bytes::from_static(br#"{"manifestId":"m1","tenantId":"tenant","workspaceId":"workspace","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"a","name":"x"},"id":"x"}]}"#), WritePrecondition::None).await.unwrap();
        let ledger = LedgerWriter::new(storage.clone());
        let state = AppState {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            compactor: MicroCompactor::new(storage),
            ledger: ledger.clone(),
            orch_compactor_url: None,
            max_reaps: 100,
            backfill_cas_retries: 3,
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
            #[cfg(feature = "http-client")]
            usage_completion: None,
        };
        let make = |id: &str| {
            OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::BackfillCreated {
                    backfill_id: id.into(),
                    client_request_id: id.into(),
                    asset_selection: vec!["a.x".into()],
                    code_version: None,
                    partition_selector: PartitionSelector::Range {
                        start: "2025-01-01".into(),
                        end: "2025-01-02".into(),
                    },
                    total_partitions: 2,
                    chunk_size: 2,
                    max_concurrent_runs: 1,
                    parent_backfill_id: None,
                },
            )
        };
        append_events_and_compact(&ledger, None, vec![make("legacy"), make("other")])
            .await
            .unwrap();
        let key = "schedule:tick";
        append_events_and_compact(&ledger, None, pending_schedule_request(key))
            .await
            .unwrap();
        assert!(Box::pin(run_handler(State(state.clone()))).await.is_err());
        let (_, folded) = state.compactor.load_state().await.unwrap();
        let mut running = 0;
        let mut failed = 0;
        for backfill in folded.backfills.values() {
            match backfill.state {
                BackfillState::Running => running += 1,
                BackfillState::Failed => failed += 1,
                other => panic!("unexpected backfill state: {other:?}"),
            }
        }
        assert_eq!(
            (running, failed),
            (1, 1),
            "the second pin read must still run"
        );
        assert!(
            folded
                .runs
                .values()
                .any(|run| run.run_key.as_deref() == Some(key))
        );
        let _ = Box::pin(run_handler(State(state.clone()))).await.unwrap();
        let (_, folded) = state.compactor.load_state().await.unwrap();
        assert!(
            folded
                .backfills
                .values()
                .all(|backfill| backfill.state == BackfillState::Failed)
        );
    }

    #[tokio::test]
    async fn corrupt_backfill_pin_is_an_integrity_failure() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        storage
            .put_raw(
                "backfill_planning/bf.json",
                Bytes::from_static(br#"{"manifestId":"invalid/id","sha256":"unused"}"#),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let ledger = LedgerWriter::new(storage.clone());
        let state = AppState {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            compactor: MicroCompactor::new(storage.clone()),
            ledger: ledger.clone(),
            orch_compactor_url: None,
            max_reaps: 100,
            backfill_cas_retries: 3,
            partition_time_string_cutoff: None,
            orphan_request_grace: TimeDelta::zero(),
            #[cfg(feature = "http-client")]
            usage_completion: None,
        };
        append_events_and_compact(
            &ledger,
            None,
            vec![
                OrchestrationEvent::new(
                    "tenant",
                    "workspace",
                    OrchestrationEventData::BackfillCreated {
                        backfill_id: "bf".into(),
                        client_request_id: "request".into(),
                        asset_selection: vec!["a.x".into()],
                        code_version: None,
                        partition_selector: PartitionSelector::Range {
                            start: "2025-01-01".into(),
                            end: "2025-01-02".into(),
                        },
                        total_partitions: 2,
                        chunk_size: 2,
                        max_concurrent_runs: 1,
                        parent_backfill_id: None,
                    },
                ),
                OrchestrationEvent::new(
                    "tenant",
                    "workspace",
                    OrchestrationEventData::RunRequested {
                        run_key: "schedule:orphan".into(),
                        request_fingerprint: "orphan".into(),
                        asset_selection: vec!["a.x".into()],
                        partition_selection: None,
                        trigger_source_ref: arco_flow::orchestration::events::SourceRef::Schedule {
                            schedule_id: "missing".into(),
                            tick_id: "orphan".into(),
                        },
                        labels: HashMap::new(),
                        code_version: None,
                    },
                ),
            ],
        )
        .await
        .unwrap();
        establish_test_barrier(&state).await;
        let before = state.compactor.load_current_manifest_only().await.unwrap();
        let guard = DistributedLock::new(
            storage.backend().clone(),
            arco_flow::orchestration_compaction_lock_path(),
        )
        .acquire(DEFAULT_LOCK_TTL, 10)
        .await
        .unwrap();
        guard.release().await.unwrap();
        assert_eq!(
            orchestration_ledger_freshness(&storage, &before).await,
            LedgerFreshness::Stale
        );
        let _ = Box::pin(run_handler(State(state.clone()))).await.unwrap();
        let (after, folded) = state.compactor.load_state().await.unwrap();
        // One unpublished acquisition, then two ordinary rejection publishes. No empty repair.
        assert_eq!(after.epoch, before.epoch + 3);
        assert_eq!(folded.backfills["bf"].state, BackfillState::Failed);
        assert!(
            folded.idempotency_keys["backfill_planning_failed:bf"]
                .event_type
                .eq("BackfillPlanningFailed:integrity/backfill_manifest_corrupt: invalid backfill manifest identifier")
        );
        assert!(
            !folded
                .idempotency_keys
                .contains_key("backfill_legacy_rejected:bf")
        );
        assert!(
            folded
                .idempotency_keys
                .contains_key("run_request_rejected:schedule:orphan")
        );
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn fired_retry_is_published_before_manifest_outage() {
        use arco_flow::orchestration::events::{
            SourceRef, TaskDef, TickStatus, TimerType as EventTimerType, TriggerInfo,
        };
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let event = |data| OrchestrationEvent::new("tenant", "workspace", data);
        let triggered = event(OrchestrationEventData::RunTriggered {
            run_id: "manual".into(),
            plan_id: "plan".into(),
            trigger: TriggerInfo::Manual {
                user_id: "u".into(),
            },
            root_assets: vec![],
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
        });
        let planned = event(OrchestrationEventData::PlanCreated {
            run_id: "manual".into(),
            plan_id: "plan".into(),
            tasks: vec![TaskDef {
                key: "task".into(),
                depends_on: vec![],
                asset_key: Some("task".into()),
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        });
        let dispatched = event(OrchestrationEventData::DispatchRequested {
            run_id: "manual".into(),
            task_key: "task".into(),
            attempt: 1,
            attempt_id: "attempt1".into(),
            worker_queue: "default".into(),
            dispatch_id: "dispatch1".into(),
        });
        let started = event(OrchestrationEventData::TaskStarted {
            run_id: "manual".into(),
            task_key: "task".into(),
            attempt: 1,
            attempt_id: "attempt1".into(),
            worker_id: "worker".into(),
        });
        let failed = event(OrchestrationEventData::TaskFinished {
            run_id: "manual".into(),
            task_key: "task".into(),
            attempt: 1,
            attempt_id: "attempt1".into(),
            worker_id: "worker".into(),
            outcome: TaskOutcome::Failed,
            materialization_id: None,
            error_message: Some("retry".into()),
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: None,
            partition_key: None,
            code_version: None,
        });
        let timer = event(OrchestrationEventData::TimerRequested {
            timer_id: "retry".into(),
            timer_type: EventTimerType::Retry,
            run_id: Some("manual".into()),
            task_key: Some("task".into()),
            attempt: Some(1),
            fire_at: Utc::now(),
        });
        let fired = event(OrchestrationEventData::TimerFired {
            timer_id: "retry".into(),
            timer_type: EventTimerType::Retry,
            run_id: Some("manual".into()),
            task_key: Some("task".into()),
            attempt: Some(1),
        });
        let run_key = "sched:manifest-outage:1";
        let tick = event(OrchestrationEventData::ScheduleTicked {
            schedule_id: "manifest-outage".into(),
            tick_id: "tick".into(),
            scheduled_for: Utc::now(),
            definition_version: "v1".into(),
            asset_selection: vec!["missing".into()],
            partition_selection: None,
            status: TickStatus::Triggered,
            run_key: Some(run_key.into()),
            request_fingerprint: Some("fp".into()),
        });
        let request = event(OrchestrationEventData::RunRequested {
            run_key: run_key.into(),
            request_fingerprint: "fp".into(),
            asset_selection: vec!["missing".into()],
            partition_selection: None,
            trigger_source_ref: SourceRef::Schedule {
                schedule_id: "manifest-outage".into(),
                tick_id: "tick".into(),
            },
            labels: HashMap::new(),
            code_version: None,
        });
        let ledger = LedgerWriter::new(storage.clone());
        append_events_and_compact(
            &ledger,
            None,
            vec![
                triggered, planned, dispatched, started, failed, timer, fired, tick, request,
            ],
        )
        .await
        .unwrap();
        let state = AppState {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            compactor: MicroCompactor::new(storage),
            ledger,
            orch_compactor_url: None,
            max_reaps: 100,
            backfill_cas_retries: 3,
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
            #[cfg(feature = "http-client")]
            usage_completion: None,
        };
        assert!(Box::pin(run_handler(State(state.clone()))).await.is_err());
        let (_, folded) = state.compactor.load_state().await.unwrap();
        assert!(
            folded
                .dispatch_outbox
                .values()
                .any(|row| row.run_id == "manual" && row.attempt == 2)
        );
        assert!(
            !folded
                .idempotency_keys
                .keys()
                .any(|key| key.starts_with("run_request_rejected:"))
        );
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn legacy_backfill_fails_once_and_cancelled_backfill_stays_cancelled() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        deploy_test_manifest(
            &storage,
            "current",
            &serde_json::json!([
                {"key":{"namespace":"a","name":"x"},"id":"x",
                 "partitioning":{"dimensions":[{"name":"day","kind":"time","granularity":"day"}]}}
            ]),
        )
        .await;
        let ledger = LedgerWriter::new(storage.clone());
        let state = AppState {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            compactor: MicroCompactor::new(storage.clone()),
            ledger: ledger.clone(),
            orch_compactor_url: None,
            max_reaps: 100,
            backfill_cas_retries: 3,
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
            #[cfg(feature = "http-client")]
            usage_completion: None,
        };
        let make = |id: &str| {
            OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::BackfillCreated {
                    backfill_id: id.into(),
                    client_request_id: id.into(),
                    asset_selection: vec!["a.x".into()],
                    code_version: None,
                    partition_selector: PartitionSelector::Range {
                        start: "2025-01-01".into(),
                        end: "2025-01-02".into(),
                    },
                    total_partitions: 2,
                    chunk_size: 2,
                    max_concurrent_runs: 2,
                    parent_backfill_id: None,
                },
            )
        };
        let cancelled = make("cancelled");
        let cancel = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::BackfillStateChanged {
                backfill_id: "cancelled".into(),
                from_state: BackfillState::Running,
                to_state: BackfillState::Cancelled,
                state_version: 2,
                changed_by: Some("operator".into()),
            },
        );
        let mut inflight = make("inflight");
        let OrchestrationEventData::BackfillCreated {
            partition_selector, ..
        } = &mut inflight.data
        else {
            unreachable!()
        };
        *partition_selector = PartitionSelector::Explicit {
            partition_keys: vec!["day=d:2025-01-01".into(), "day=d:2025-01-02".into()],
        };
        let chunk = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::BackfillChunkPlanned {
                backfill_id: "inflight".into(),
                chunk_id: "inflight:0".into(),
                chunk_index: 0,
                partition_keys: vec!["day=d:2025-01-01".into()],
                run_key: "backfill:inflight:chunk:0".into(),
                request_fingerprint: "fp".into(),
            },
        );
        let pending_key = "backfill:inflight:chunk:1";
        let pending_chunk = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::BackfillChunkPlanned {
                backfill_id: "inflight".into(),
                chunk_id: "inflight:1".into(),
                chunk_index: 1,
                partition_keys: vec!["day=d:2025-01-02".into()],
                run_key: pending_key.into(),
                request_fingerprint: "pending-fp".into(),
            },
        );
        let pending_request = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::RunRequested {
                run_key: pending_key.into(),
                request_fingerprint: "pending-fp".into(),
                asset_selection: vec!["a.x".into()],
                partition_selection: Some(vec!["day=d:2025-01-02".into()]),
                trigger_source_ref: arco_flow::orchestration::events::SourceRef::Backfill {
                    backfill_id: "inflight".into(),
                    chunk_id: "inflight:1".into(),
                },
                labels: HashMap::new(),
                code_version: None,
            },
        );
        let triggered = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::RunTriggered {
                run_id: "inflight-run".into(),
                plan_id: "plan".into(),
                trigger: arco_flow::orchestration::events::TriggerInfo::Manual {
                    user_id: "u".into(),
                },
                root_assets: vec![],
                run_key: Some("backfill:inflight:chunk:0".into()),
                labels: HashMap::from([("arco.backfill_id".into(), "inflight".into())]),
                code_version: None,
            },
        );
        append_events_and_compact(
            &ledger,
            None,
            vec![
                make("legacy"),
                cancelled,
                cancel,
                inflight,
                chunk,
                triggered,
                pending_chunk,
                pending_request,
            ],
        )
        .await
        .unwrap();
        let _ = Box::pin(run_handler(State(state.clone()))).await.unwrap();
        let (_, before) = state.compactor.load_state().await.unwrap();
        assert_eq!(before.backfills["inflight"].state, BackfillState::Running);
        assert!(
            !before
                .runs
                .values()
                .any(|run| run.run_key.as_deref() == Some(pending_key))
        );
        assert_eq!(
            before.idempotency_keys[&format!("run_request_rejected:{pending_key}")].event_type,
            "RunRequestRejected:legacy_shape_unsupported"
        );
        append_events_and_compact(
            &ledger,
            None,
            vec![OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::RunCancelRequested {
                    run_id: "inflight-run".into(),
                    reason: None,
                    requested_by: "test".into(),
                },
            )],
        )
        .await
        .unwrap();
        let _ = Box::pin(run_handler(State(state.clone()))).await.unwrap();
        assert_eq!(
            Box::pin(run_handler(State(state.clone())))
                .await
                .unwrap()
                .0
                .total_events,
            0
        );
        let (_, folded) = state.compactor.load_state().await.unwrap();
        assert_eq!(folded.backfills["inflight"].state, BackfillState::Failed);
        assert!(
            folded.idempotency_keys["backfill_legacy_rejected:inflight"]
                .event_type
                .starts_with("BackfillLegacyRejected:legacy_shape_unsupported/")
        );
        assert_eq!(folded.backfills["legacy"].state, BackfillState::Failed);
        assert_eq!(
            folded.backfills["cancelled"].state,
            BackfillState::Cancelled
        );
        let events = ledger_events(&storage).await;
        for id in ["legacy", "inflight"] {
            assert_eq!(
                events
                    .iter()
                    .filter(|event| matches!(
                        &event.data,
                        OrchestrationEventData::BackfillLegacyRejected { backfill_id, .. }
                            if backfill_id == id
                    ))
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn paused_child_recovers_its_plan_unless_cancelled_after_the_run_manifest() {
        use arco_flow::orchestration::state::OrchestrationStateService;
        use std::sync::atomic::Ordering::SeqCst;

        for cancel in [false, true] {
            let backend = Arc::new(AutomationTestBackend::default());
            let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
            MicroCompactor::provision_workspace(&storage).await.unwrap();
            let state = backfill_test_state(&storage, 0);
            seed_two_backfill_requests(&state, &storage, 1).await;
            let (_, fold) = state.compactor.load_state().await.unwrap();
            let plan = RunRequestProcessor::new()
                .reconcile_accepted(&storage, &fold)
                .await
                .unwrap();
            let trigger = plan.first().unwrap().clone();
            let run_id = trigger.data.run_id().unwrap().to_owned();
            let change = |from_state, to_state, state_version| {
                OrchestrationEvent::new(
                    "tenant",
                    "workspace",
                    OrchestrationEventData::BackfillStateChanged {
                        backfill_id: "bf".into(),
                        from_state,
                        to_state,
                        state_version,
                        changed_by: None,
                    },
                )
            };
            // Persist the child trigger alone, as after an interrupted frozen-plan publication.
            append_events_and_compact(
                &state.ledger,
                None,
                vec![
                    trigger,
                    change(BackfillState::Running, BackfillState::Paused, 2),
                ],
            )
            .await
            .unwrap();
            let (_, partial) = state.compactor.load_state().await.unwrap();
            assert!(partial.runs.contains_key(&run_id));
            assert!(partial.tasks.is_empty());

            let entered = Arc::new(tokio::sync::Notify::new());
            let released = Arc::new(tokio::sync::Notify::new());
            *backend.cas_pause.lock().await = Some((entered.clone(), released.clone()));
            let activation = tokio::spawn(Box::pin(run_handler(State(state.clone()))));
            tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
                .await
                .unwrap();
            // The activation has loaded run_manifest and is about to acquire the recovery lock.
            if cancel {
                append_events_and_compact(
                    &state.ledger,
                    None,
                    vec![change(BackfillState::Paused, BackfillState::Cancelled, 3)],
                )
                .await
                .unwrap();
                let (_, cancelled) = state.compactor.load_state().await.unwrap();
                assert_eq!(
                    OrchestrationStateService::new(storage.clone())
                        .cancel_backfill_children(&cancelled, Some("bf"), "operator")
                        .await
                        .unwrap(),
                    1
                );
                backend.fail_lock_release.store(true, SeqCst);
            } else {
                append_events_and_compact(&state.ledger, None, vec![heartbeat()])
                    .await
                    .unwrap();
            }

            let before = backend.ledger_puts.load(SeqCst);
            released.notify_one();
            let result = activation.await.unwrap();
            let (_, after) = state.compactor.load_state().await.unwrap();
            if cancel {
                assert_eq!(
                    result.unwrap_err().message,
                    "dispatch error: backfill bf stopped before admission; retry reconciliation"
                );
                assert!(!backend.fail_lock_release.load(SeqCst));
                assert_eq!(backend.ledger_puts.load(SeqCst), before);
                assert!(after.tasks.is_empty());
            } else {
                assert_eq!(result.unwrap().0.run_request_events, plan.len());
                assert!(backend.ledger_puts.load(SeqCst) > before);
                assert!(after.tasks.keys().any(|(id, _)| id == &run_id));
            }
            let settled = backend.ledger_puts.load(SeqCst);
            assert_eq!(
                Box::pin(run_handler(State(state)))
                    .await
                    .unwrap()
                    .0
                    .total_events,
                0
            );
            assert_eq!(backend.ledger_puts.load(SeqCst), settled);
        }
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn controls_gate_admission_and_recover_partial_chunk_and_cancel() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        deploy_test_manifest(
            &storage,
            "current",
            &serde_json::json!([
                {"key":{"namespace":"a","name":"x"},"id":"x",
                 "partitioning":{"dimensions":[{"name":"day","kind":"time","granularity":"day"}]}}
            ]),
        )
        .await;
        let state = backfill_test_state(&storage, 3);
        let event = |data| OrchestrationEvent::new("tenant", "workspace", data);
        let change = |from_state, to_state, state_version| {
            event(OrchestrationEventData::BackfillStateChanged {
                backfill_id: "bf".into(),
                from_state,
                to_state,
                state_version,
                changed_by: Some("operator".into()),
            })
        };
        let chunk = |index| {
            event(OrchestrationEventData::BackfillChunkPlanned {
                backfill_id: "bf".into(),
                chunk_id: format!("bf:{index}"),
                chunk_index: index,
                partition_keys: vec![format!("day=d:2025-01-0{}", index + 1)],
                run_key: format!("backfill:bf:chunk:{index}:v2"),
                request_fingerprint: "fp".into(),
            })
        };
        let created = event(OrchestrationEventData::BackfillCreated {
            backfill_id: "bf".into(),
            client_request_id: "bf".into(),
            asset_selection: vec!["a.x".into()],
            code_version: None,
            partition_selector: PartitionSelector::Explicit {
                partition_keys: (1..=3).map(|i| format!("day=d:2025-01-0{i}")).collect(),
            },
            total_partitions: 3,
            chunk_size: 1,
            max_concurrent_runs: 2,
            parent_backfill_id: None,
        });
        append_events_and_compact(&state.ledger, None, vec![created, chunk(0)])
            .await
            .unwrap();
        let (snapshot, fold) = state.compactor.load_state().await.unwrap();
        append_events_and_compact(
            &state.ledger,
            None,
            vec![change(BackfillState::Running, BackfillState::Paused, 2)],
        )
        .await
        .unwrap();
        assert!(
            !append_events_at_epoch(&state.ledger, None, vec![chunk(1)], &snapshot, &fold)
                .await
                .unwrap()
        );
        assert_eq!(
            orchestration_ledger_freshness(
                &storage,
                &state.compactor.load_current_manifest_only().await.unwrap()
            )
            .await,
            LedgerFreshness::Current
        );
        assert_eq!(
            Box::pin(run_handler(State(state.clone())))
                .await
                .unwrap()
                .0
                .total_events,
            0
        );
        let (_, paused) = state.compactor.load_state().await.unwrap();
        assert_eq!(paused.backfills["bf"].planned_chunks, 1);
        assert!(paused.run_key_index.is_empty());

        append_events_and_compact(
            &state.ledger,
            None,
            vec![change(BackfillState::Paused, BackfillState::Running, 3)],
        )
        .await
        .unwrap();
        let _ = Box::pin(run_handler(State(state.clone()))).await.unwrap();
        let (_, resumed) = state.compactor.load_state().await.unwrap();
        assert_eq!(resumed.backfills["bf"].planned_chunks, 2);
        assert_eq!(resumed.runs.len(), 2);
        assert_eq!(
            resumed.backfill_chunks["bf:0"].run_key,
            paused.backfill_chunks["bf:0"].run_key
        );
        assert_eq!(
            resumed.backfill_chunks["bf:1"].partition_keys,
            vec!["day=d:2025-01-02"]
        );
        // Simulate a caller that committed the parent and disconnected before cancelling children.
        append_events_and_compact(
            &state.ledger,
            None,
            vec![change(BackfillState::Running, BackfillState::Cancelled, 4)],
        )
        .await
        .unwrap();
        let sweep = Box::pin(run_handler(State(state.clone()))).await.unwrap().0;
        assert_eq!(sweep.backfill_events, 2);
        assert_eq!(sweep.total_events, 2);
        assert_eq!(
            Box::pin(run_handler(State(state.clone())))
                .await
                .unwrap()
                .0
                .total_events,
            0
        );
        let (_, cancelled) = state.compactor.load_state().await.unwrap();
        assert_eq!(cancelled.backfills["bf"].state, BackfillState::Cancelled);
        assert_eq!(cancelled.backfills["bf"].planned_chunks, 2);
        assert!(cancelled.runs.values().all(|run| run.cancel_requested));
    }

    /// Another workspace takes the lock after the planner read its cut. Its entry shows
    /// that this workspace appended nothing since, but beside a RUNNING task without
    /// checked expiry only the exact sequence counts. No retry is left.
    #[tokio::test]
    async fn a_planner_out_of_retries_publishes_nothing_beside_a_running_task() {
        use arco_flow::orchestration::events::{TaskDef, TriggerInfo};
        for running in [true, false] {
            let storage =
                ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
            MicroCompactor::provision_workspace(&storage).await.unwrap();
            let state = backfill_test_state(&storage, 0);
            let event = |data| OrchestrationEvent::new("tenant", "workspace", data);
            let mut seed = vec![
                event(OrchestrationEventData::RunTriggered {
                    run_id: "run".into(),
                    plan_id: "plan".into(),
                    trigger: TriggerInfo::Manual {
                        user_id: "u".into(),
                    },
                    root_assets: vec![],
                    run_key: None,
                    labels: HashMap::new(),
                    code_version: None,
                }),
                event(OrchestrationEventData::PlanCreated {
                    run_id: "run".into(),
                    plan_id: "plan".into(),
                    tasks: vec![TaskDef {
                        key: "task".into(),
                        depends_on: vec![],
                        asset_key: None,
                        partition_key: None,
                        max_attempts: 1,
                        heartbeat_timeout_sec: 300,
                        requires_visible_output: false,
                    }],
                }),
                event(OrchestrationEventData::DispatchRequested {
                    run_id: "run".into(),
                    task_key: "task".into(),
                    attempt: 1,
                    attempt_id: "attempt".into(),
                    worker_queue: "default".into(),
                    dispatch_id: "dispatch".into(),
                }),
                backfill_created("bf"),
            ];
            if running {
                seed.push(event(OrchestrationEventData::TaskStarted {
                    run_id: "run".into(),
                    task_key: "task".into(),
                    attempt: 1,
                    attempt_id: "attempt".into(),
                    worker_id: "worker".into(),
                }));
            }
            for event in seed {
                append_events_and_compact(&state.ledger, None, vec![event])
                    .await
                    .unwrap();
            }
            let (before, fold) = state.compactor.load_state().await.unwrap();
            let task = &fold.tasks[&("run".to_string(), "task".to_string())];
            assert_eq!(
                task.state == arco_flow::orchestration::compactor::fold::TaskState::Running,
                running
            );

            let lock_path = arco_flow::orchestration_compaction_lock_path();
            let sibling = DistributedLock::new(storage.backend().clone(), lock_path)
                .with_workspace_appends("tenant", "sibling");
            let finished = publish_at_fresh_cut(&state, |fold| {
                assert_eq!(fold.backfills["bf"].state, BackfillState::Running);
                futures::executor::block_on(async {
                    let guard = sibling.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
                    guard.release().await.unwrap();
                });
                vec![event(OrchestrationEventData::BackfillStateChanged {
                    backfill_id: "bf".into(),
                    from_state: BackfillState::Running,
                    to_state: BackfillState::Succeeded,
                    state_version: 2,
                    changed_by: None,
                })]
            })
            .await
            .unwrap();
            assert_eq!(finished, usize::from(!running));
            let (after, _) = state.compactor.load_state().await.unwrap();
            assert_eq!(after.revision_ulid == before.revision_ulid, running);
        }
    }

    #[tokio::test]
    async fn range_resolver_recovers_its_original_manifest() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        storage
            .put_raw(
                arco_core::ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(
                    br#"{"latestManifestId":"m1","deployedAt":"2025-01-01T00:00:00Z"}"#,
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        storage.put_raw(&arco_core::ApiPaths::manifest_path("m1"), Bytes::from_static(br#"{"manifestId":"m1","tenantId":"tenant","workspaceId":"workspace","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"a","name":"x"},"id":"x","partitioning":{"dimensions":[{"name":"region","kind":"static","values":["a","b","c"]}]}}]}"#), WritePrecondition::None).await.unwrap();
        let state = AppState {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            compactor: MicroCompactor::new(storage.clone()),
            ledger: LedgerWriter::new(storage.clone()),
            orch_compactor_url: None,
            max_reaps: 100,
            backfill_cas_retries: 3,
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
            #[cfg(feature = "http-client")]
            usage_completion: None,
        };
        let row = BackfillRow {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            backfill_id: "bf".into(),
            asset_selection: vec!["a.x".into()],
            code_version: None,
            partition_selector: PartitionSelector::Range {
                start: "a".into(),
                end: "c".into(),
            },
            chunk_size: 2,
            max_concurrent_runs: 1,
            state: BackfillState::Running,
            state_version: 1,
            total_partitions: 3,
            planned_chunks: 0,
            completed_chunks: 0,
            failed_chunks: 0,
            parent_backfill_id: None,
            created_at: Utc::now(),
            row_version: "event".into(),
        };
        let backfills = HashMap::from([("bf".into(), row)]);
        assert!(
            partition_resolver(&state.ledger.storage(), &backfills)
                .await
                .is_err()
        );
        let manifest = load_deployed_manifest(&storage).await.unwrap();
        pin_backfill_manifest(&storage, "bf", &manifest.manifest)
            .await
            .unwrap();
        let resolver = partition_resolver(&state.ledger.storage(), &backfills)
            .await
            .unwrap();
        assert_eq!(resolver.count_range("a.x", "a", "c"), 3);
        assert_eq!(
            resolver.list_range_chunk("a.x", "a", "c", 1, 2),
            vec!["region=s:Yg", "region=s:Yw"]
        );
        storage
            .put_raw(
                arco_core::ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(
                    br#"{"latestManifestId":"missing","deployedAt":"2025-01-01T00:00:00Z"}"#,
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let replay = partition_resolver(&state.ledger.storage(), &backfills)
            .await
            .unwrap();
        assert_eq!(
            replay.list_range_chunk("a.x", "a", "c", 0, 3),
            vec!["region=s:YQ", "region=s:Yg", "region=s:Yw"]
        );
    }

    #[test]
    fn heartbeat_timer_uses_rollout_gate_and_reap_limit() {
        use arco_flow::orchestration::events::{TaskDef, TriggerInfo};

        let now = Utc::now();
        let mut state = FoldState::new();
        let event = |data| OrchestrationEvent::new("tenant", "workspace", data);
        state.fold_event(&event(OrchestrationEventData::RunTriggered {
            run_id: "run".into(),
            plan_id: "plan".into(),
            trigger: TriggerInfo::Manual {
                user_id: "user".into(),
            },
            root_assets: vec![],
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
        }));
        state.fold_event(&event(OrchestrationEventData::PlanCreated {
            run_id: "run".into(),
            plan_id: "plan".into(),
            tasks: vec![TaskDef {
                key: "task".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 60,
                requires_visible_output: false,
            }],
        }));
        state.fold_event(&OrchestrationEvent::new_with_timestamp(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskStarted {
                run_id: "run".into(),
                task_key: "task".into(),
                attempt: 1,
                attempt_id: "attempt".into(),
                worker_id: "worker".into(),
            },
            now - chrono::Duration::minutes(5),
        ));
        for index in 0..3 {
            let timer_id = format!("timer{index}");
            state.timers.insert(
                timer_id.clone(),
                TimerRow {
                    timer_id,
                    cloud_task_id: None,
                    timer_type: TimerType::HeartbeatCheck,
                    run_id: Some("run".into()),
                    task_key: Some("task".into()),
                    attempt: Some(1),
                    fire_at: now,
                    state: TimerState::Fired,
                    payload: None,
                    row_version: "version".into(),
                },
            );
        }
        let mut watermarks = Watermarks {
            last_processed_at: now - chrono::Duration::hours(1),
            ..Watermarks::default()
        };
        let gated = process_fired_timers(&state, &watermarks, false, 2, "tenant", "workspace", now);
        assert!(!gated.events.iter().any(|event| matches!(
            event.data,
            OrchestrationEventData::TaskLeaseExpired { .. }
                | OrchestrationEventData::TaskFinished { .. }
        )));
        let enabled =
            process_fired_timers(&state, &watermarks, true, 2, "tenant", "workspace", now);
        assert_eq!(enabled.events.len(), 1);
        assert!(
            enabled
                .events
                .iter()
                .all(|event| matches!(event.data, OrchestrationEventData::TaskLeaseExpired { .. }))
        );
        watermarks.last_processed_at = now;
        let legacy =
            process_fired_timers(&state, &watermarks, false, 2, "tenant", "workspace", now);
        assert_eq!(legacy.events.len(), 1);
        assert!(
            legacy
                .events
                .iter()
                .all(|event| matches!(event.data, OrchestrationEventData::TaskFinished { .. }))
        );
    }
}
