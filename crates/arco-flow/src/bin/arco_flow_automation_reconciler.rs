//! Arco Flow automation reconciler service.
//!
//! Drains on `SIGTERM`/`SIGINT`, serves `/ready`, and can expose `/metrics`
//! on the internal `ARCO_METRICS_ADDR` listener (see [`arco_flow::service`]).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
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
    BackfillController, HeartbeatAction, HeartbeatHandler, PartitionResolver, PollSensorController,
    RetryAction, RetryHandler, RunRequestProcessor, ScheduleController,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, TaskOutcome, TimerType as EventTimerType,
};
use arco_flow::orchestration::flow_service::{
    append_events_and_compact, refresh_lease_expiry_support,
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
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Debug)]
struct ApiError {
    message: String,
}

impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        Self {
            message: error.to_string(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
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

#[derive(Debug)]
struct ProjectionPartitionResolver;

impl PartitionResolver for ProjectionPartitionResolver {
    fn count_range(&self, _asset_key: &str, _start: &str, _end: &str) -> u32 {
        0
    }

    fn list_range_chunk(
        &self,
        _asset_key: &str,
        _start: &str,
        _end: &str,
        _offset: u32,
        _limit: u32,
    ) -> Vec<String> {
        Vec::new()
    }
}

async fn health_handler() -> StatusCode {
    StatusCode::OK
}

#[allow(clippy::too_many_lines)]
async fn run_handler(
    State(state): State<AppState>,
) -> std::result::Result<Json<RunSummary>, ApiError> {
    let (mut manifest, mut fold_state) = state.compactor.load_state().await?;
    if !manifest.uses_worker_pull()
        && refresh_lease_expiry_support(
            &state.ledger.storage(),
            state
                .orch_compactor_url
                .as_ref()
                .map(arco_core::Redacted::expose_str),
            &manifest,
        )
        .await?
    {
        match state.compactor.load_state().await {
            Ok((updated, state)) => {
                manifest = updated;
                fold_state = state;
                if !arco_flow::orchestration::compactor::manifest_supports(
                    &manifest,
                    arco_flow::orchestration::compactor::LEASE_EXPIRY_V1,
                ) {
                    tracing::warn!(
                        "lease expiry capability is absent; continuing with legacy semantics"
                    );
                    metrics::counter!(arco_flow::metrics::names::LEASE_EXPIRY_REFRESH_FAILED_TOTAL)
                        .increment(1);
                }
            }
            Err(error) => {
                tracing::warn!(%error, "lease expiry refresh reload failed; continuing with legacy semantics");
                metrics::counter!(arco_flow::metrics::names::LEASE_EXPIRY_REFRESH_FAILED_TOTAL)
                    .increment(1);
            }
        }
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

    let backfill_controller = BackfillController::new(Arc::new(ProjectionPartitionResolver));
    let backfill_events = backfill_controller.reconcile(
        &manifest.watermarks,
        &fold_state.backfills,
        &fold_state.backfill_chunks,
        &fold_state.runs,
    );
    summary.backfill_events = backfill_events.len();
    pending.extend(backfill_events);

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
    pending.extend(timer_events.events);

    let run_request_processor = RunRequestProcessor::new();
    let run_request_events = run_request_processor.reconcile(&fold_state);
    summary.run_request_events = run_request_events.len();
    pending.extend(run_request_events);

    summary.total_events = pending.len();
    if !pending.is_empty() {
        append_events_and_compact(
            &state.ledger,
            state
                .orch_compactor_url
                .as_ref()
                .map(arco_core::Redacted::expose_str),
            pending,
        )
        .await?;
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

    let backend = from_bucket(&bucket)?;
    let storage = ScopedStorage::new(backend, tenant_id.clone(), workspace_id.clone())?;

    let state = AppState {
        tenant_id,
        workspace_id,
        compactor: MicroCompactor::new(storage.clone()),
        ledger: LedgerWriter::new(storage),
        orch_compactor_url,
        max_reaps,
    };

    let app = Router::new()
        .route("/health", get(health_handler))
        .route("/run", post(run_handler))
        .with_state(state);

    Ok(FlowService {
        name: "arco-flow-automation-reconciler",
        port,
        app,
        metrics: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arco_flow::orchestration::events::{TaskDef, TriggerInfo};

    #[test]
    fn heartbeat_timer_uses_rollout_gate_and_reap_limit() {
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
            labels: std::collections::HashMap::new(),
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
