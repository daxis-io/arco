//! Arco Flow automation reconciler service.
//!
//! Drains on `SIGTERM`/`SIGINT`, serves `/ready`, and can expose `/metrics`
//! on the internal `ARCO_METRICS_ADDR` listener (see [`arco_flow::service`]).

use std::collections::HashMap;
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
    BackfillController, HeartbeatAction, HeartbeatHandler, PollSensorController, RetryAction,
    RetryHandler, RunRequestProcessor, ScheduleController,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, TaskOutcome, TimerType as EventTimerType,
};
use arco_flow::orchestration::flow_service::{
    append_events_and_compact, append_events_and_compact_from_snapshot,
    refresh_lease_expiry_support,
};
use arco_flow::orchestration::interim_manifest_planning::{
    PartitionResolutionError, ProjectionPartitionResolver, freeze_rejection, legacy_backfill_shape,
    load_backfill_manifest,
};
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
    partition_time_string_cutoff: Option<DateTime<Utc>>,
    orphan_request_grace: TimeDelta,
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
    let (mut manifest, mut fold_state) = state.compactor.load_state().await?;
    if let Some(updated) = refresh_lease_expiry_support(
        &state.ledger.storage(),
        &state.compactor,
        state
            .orch_compactor_url
            .as_ref()
            .map(arco_core::Redacted::expose_str),
        &manifest,
    )
    .await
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
        append_events_and_compact(
            &state.ledger,
            state
                .orch_compactor_url
                .as_ref()
                .map(arco_core::Redacted::expose_str),
            timer_events.events,
        )
        .await?;
    }
    published += pending.len();
    if !pending.is_empty() {
        append_events_and_compact(
            &state.ledger,
            state
                .orch_compactor_url
                .as_ref()
                .map(arco_core::Redacted::expose_str),
            std::mem::take(&mut pending),
        )
        .await?;
    }

    let mut backfill_events = Vec::new();
    let mut global_error = None;
    let storage = state.ledger.storage();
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
            let has_active_run = fold_state.runs.values().any(|run| {
                let belongs = run.labels.get("arco.backfill_id") == Some(id)
                    || fold_state.backfill_chunks.values().any(|chunk| {
                        chunk.backfill_id == *id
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
            });
            if !has_active_run {
                let rejection = OrchestrationEvent::new(
                    &backfill.tenant_id,
                    &backfill.workspace_id,
                    OrchestrationEventData::BackfillLegacyRejected {
                        backfill_id: id.clone(),
                        reason: format!("legacy_shape_unsupported/{reason}"),
                    },
                );
                match freeze_rejection(&storage, &rejection).await {
                    Ok(event) => backfill_events.push(event),
                    Err(error) => {
                        global_error.get_or_insert(error);
                    }
                }
            }
            continue;
        }
        let backfills = HashMap::from([(id.clone(), backfill.clone())]);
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
        backfill_events.extend(controller.reconcile(
            &manifest.watermarks,
            &backfills,
            &fold_state.backfill_chunks,
            &fold_state.runs,
        ));
        backfill_events.extend(recovered);
    }
    summary.backfill_events += backfill_events.len();
    pending.extend(backfill_events);
    published += pending.len();
    if !pending.is_empty() {
        append_events_and_compact_from_snapshot(
            &state.ledger,
            state
                .orch_compactor_url
                .as_ref()
                .map(arco_core::Redacted::expose_str),
            std::mem::take(&mut pending),
            Some(&manifest),
        )
        .await?;
    }

    let (run_manifest, refreshed) = state.compactor.load_state().await?;
    let run_request_processor = RunRequestProcessor::new()
        .with_partition_time_string_cutoff(state.partition_time_string_cutoff)
        .with_orphan_request_grace(state.orphan_request_grace)
        .with_orch_compactor_url(
            state
                .orch_compactor_url
                .as_ref()
                .map(|url| url.expose_str().to_string()),
        );
    let run_request_events = run_request_processor
        .reconcile_accepted(&state.ledger.storage(), &refreshed)
        .await?;
    summary.run_request_events = run_request_events.len();
    pending.extend(run_request_events);

    published += pending.len();
    summary.total_events = published;
    if !pending.is_empty() {
        append_events_and_compact_from_snapshot(
            &state.ledger,
            state
                .orch_compactor_url
                .as_ref()
                .map(arco_core::Redacted::expose_str),
            pending,
            Some(&run_manifest),
        )
        .await?;
    }

    if let Some(error) = global_error {
        return Err(error.into());
    }
    Ok(Json(summary))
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
    let mut reaped_tasks = std::collections::HashSet::new();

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

fn orphan_request_grace_from_env() -> Result<TimeDelta> {
    const KEY: &str = "ARCO_FLOW_ORPHAN_REQUEST_GRACE_SECONDS";
    match std::env::var(KEY) {
        Ok(value) => value
            .parse::<i64>()
            .ok()
            .filter(|seconds| *seconds >= 0)
            .and_then(TimeDelta::try_seconds)
            .ok_or_else(|| Error::configuration(format!("invalid {KEY}"))),
        Err(std::env::VarError::NotPresent) => {
            Ok(RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE)
        }
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(Error::configuration(format!("invalid {KEY}")))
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

    let state = AppState {
        tenant_id,
        workspace_id,
        compactor: MicroCompactor::new(storage.clone()),
        ledger: LedgerWriter::new(storage),
        orch_compactor_url,
        max_reaps,
        partition_time_string_cutoff,
        orphan_request_grace: orphan_request_grace_from_env()?,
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
    use arco_core::{WritePrecondition, storage::MemoryBackend};
    use arco_flow::orchestration::compactor::fold::BackfillRow;
    use arco_flow::orchestration::controllers::PartitionResolver;
    use arco_flow::orchestration::events::{BackfillState, PartitionSelector};
    use arco_flow::orchestration::interim_manifest_planning::{
        load_deployed_manifest, partition_resolver, pin_backfill_manifest,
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
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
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

    struct FailBackfillPinReads {
        inner: MemoryBackend,
        fail: std::sync::atomic::AtomicBool,
    }

    #[async_trait::async_trait]
    impl arco_core::storage::StorageBackend for FailBackfillPinReads {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.inner.get(path).await
        }
        async fn get_range(
            &self,
            path: &str,
            range: std::ops::Range<u64>,
        ) -> arco_core::Result<Bytes> {
            self.inner.get_range(path, range).await
        }
        async fn put(
            &self,
            path: &str,
            bytes: Bytes,
            condition: WritePrecondition,
        ) -> arco_core::Result<arco_core::storage::WriteResult> {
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
                partition_time_string_cutoff: None,
                orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
            };
            deploy_test_manifest(&storage, "original", &serde_json::json!([
                {"key":{"namespace":"a","name":"x"},"id":"x",
                 "partitioning":{"dimensions":[{"name":"day","kind":"time","granularity":"day"}]}}
            ])).await;
            let pin = load_deployed_manifest(&storage).await.unwrap();
            let total_partitions = u32::try_from(
                pin.partition_range("a.x", "2000-01-02", "2030-01-01")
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
                            start: "2000-01-02".into(),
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
            let _ = Box::pin(run_handler(State(state.clone()))).await.unwrap();
            let (_, folded) = state.compactor.load_state().await.unwrap();
            assert_eq!(
                folded.backfills["large"].state,
                BackfillState::Failed,
                "{expected}"
            );
            assert!(folded.runs.is_empty());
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
    #[allow(clippy::too_many_lines)]
    async fn transient_pin_outage_does_not_terminally_fail_backfill() {
        let backend = Arc::new(FailBackfillPinReads {
            inner: MemoryBackend::new(),
            fail: std::sync::atomic::AtomicBool::new(true),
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
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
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
        append_events_and_compact(&ledger, None, vec![tick, request])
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
            compactor: MicroCompactor::new(storage),
            ledger: ledger.clone(),
            orch_compactor_url: None,
            max_reaps: 100,
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
        };
        append_events_and_compact(
            &ledger,
            None,
            vec![OrchestrationEvent::new(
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
            )],
        )
        .await
        .unwrap();
        let _ = Box::pin(run_handler(State(state.clone()))).await.unwrap();
        let (_, folded) = state.compactor.load_state().await.unwrap();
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
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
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
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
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
        let state = AppState {
            tenant_id: "tenant".into(),
            workspace_id: "workspace".into(),
            ledger: LedgerWriter::new(storage.clone()),
            compactor: MicroCompactor::new(storage),
            orch_compactor_url: None,
            max_reaps: 100,
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
        };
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
        let (snapshot, _) = state.compactor.load_state().await.unwrap();
        append_events_and_compact(
            &state.ledger,
            None,
            vec![change(BackfillState::Running, BackfillState::Paused, 2)],
        )
        .await
        .unwrap();
        assert!(
            append_events_and_compact_from_snapshot(
                &state.ledger,
                None,
                vec![chunk(1)],
                Some(&snapshot)
            )
            .await
            .is_err()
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
        let _ = Box::pin(run_handler(State(state.clone()))).await.unwrap();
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
            partition_time_string_cutoff: None,
            orphan_request_grace: RunRequestProcessor::DEFAULT_ORPHAN_REQUEST_GRACE,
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
