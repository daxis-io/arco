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
    BackfillController, HeartbeatAction, HeartbeatHandler, PollSensorController, RetryAction,
    RetryHandler, RunRequestProcessor, ScheduleController,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, TaskOutcome, TimerType as EventTimerType,
};
use arco_flow::orchestration::flow_service::append_events_and_compact;
use arco_flow::orchestration::interim_manifest_planning::partition_resolver;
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
    partition_time_string_cutoff: Option<DateTime<Utc>>,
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
            StatusCode::SERVICE_UNAVAILABLE,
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
    let (manifest, fold_state) = state.compactor.load_state().await?;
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
    for (id, backfill) in &fold_state.backfills {
        if backfill.state != arco_flow::orchestration::events::BackfillState::Running {
            continue;
        }
        let pin = match &backfill.partition_selector {
            arco_flow::orchestration::events::PartitionSelector::Range { .. }
            | arco_flow::orchestration::events::PartitionSelector::Filter { .. } => {
                match arco_flow::orchestration::interim_manifest_planning::load_backfill_manifest(
                    &storage, id,
                )
                .await
                {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        global_error = Some(error);
                        break;
                    }
                }
            }
            arco_flow::orchestration::events::PartitionSelector::Explicit { .. } => None,
        };
        let snapshot = match &backfill.partition_selector {
            arco_flow::orchestration::events::PartitionSelector::Explicit { .. } => {
                match arco_flow::orchestration::interim_manifest_planning::load_deployed_manifest(
                    &storage,
                )
                .await
                {
                    Ok(snapshot) => Some(snapshot),
                    Err(error) => {
                        global_error = Some(error);
                        break;
                    }
                }
            }
            _ => None,
        };
        if let Some(reason) =
            arco_flow::orchestration::interim_manifest_planning::legacy_backfill_shape(
                backfill,
                &fold_state,
                pin.is_some(),
                snapshot.as_ref(),
                state.partition_time_string_cutoff,
                now,
            )
        {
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
                match arco_flow::orchestration::interim_manifest_planning::freeze_rejection(
                    &storage, &rejection,
                )
                .await
                {
                    Ok(event) => backfill_events.push(event),
                    Err(error) => {
                        global_error = Some(error);
                        break;
                    }
                }
            }
            continue;
        }
        let backfills = HashMap::from([(id.clone(), backfill.clone())]);
        let resolver = match partition_resolver(&storage, &backfills).await {
            Ok(resolver) => resolver,
            Err(arco_flow::orchestration::interim_manifest_planning::PartitionResolutionError::Global(error)) => {
                global_error = Some(error);
                break;
            }
            Err(arco_flow::orchestration::interim_manifest_planning::PartitionResolutionError::Rejected { reason, message }) => {
                let rejection = OrchestrationEvent::new(
                    &backfill.tenant_id,
                    &backfill.workspace_id,
                    OrchestrationEventData::BackfillLegacyRejected {
                        backfill_id: id.clone(),
                        reason: format!("invalid_partition_selector/{reason}: {message}"),
                    },
                );
                match arco_flow::orchestration::interim_manifest_planning::freeze_rejection(&storage, &rejection).await {
                    Ok(event) => backfill_events.push(event),
                    Err(error) => { global_error = Some(error); break; }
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
                        OrchestrationEventData::BackfillLegacyRejected {
                            backfill_id: id.clone(),
                            reason: format!("integrity/backfill_request_conflict: {message}"),
                        },
                    );
                    match arco_flow::orchestration::interim_manifest_planning::freeze_rejection(
                        &storage, &rejection,
                    )
                    .await
                    {
                        Ok(event) => backfill_events.push(event),
                        Err(error) => {
                            global_error = Some(error);
                            break;
                        }
                    }
                    continue;
                }
                Err(error) => {
                    global_error = Some(Error::configuration(format!(
                        "backfill request recovery failed: {error}"
                    )));
                    break;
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
    summary.backfill_events = backfill_events.len();
    pending.extend(backfill_events);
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

    if let Some(error) = global_error {
        return Err(error.into());
    }
    let (_, refreshed) = state.compactor.load_state().await?;
    let run_request_processor = RunRequestProcessor::new()
        .with_partition_time_string_cutoff(state.partition_time_string_cutoff);
    let run_request_events = run_request_processor
        .reconcile_accepted(&state.ledger.storage(), &refreshed)
        .await?;
    summary.run_request_events = run_request_events.len();
    pending.extend(run_request_events);

    published += pending.len();
    summary.total_events = published;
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
    tenant_id: &str,
    workspace_id: &str,
    now: DateTime<Utc>,
) -> PendingTimerEvents {
    let heartbeat_handler = HeartbeatHandler::with_defaults();
    let retry_handler = RetryHandler::with_defaults();
    let mut emitted = 0usize;
    let mut events = Vec::new();

    for timer in fold_state
        .timers
        .values()
        .filter(|timer| timer.state == TimerState::Fired)
    {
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

                match heartbeat_handler.check(watermarks, task, now) {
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
                        let task_row = fold_state.tasks.get(&(run_id.clone(), task_key.clone()));
                        let code_version = fold_state
                            .runs
                            .get(run_id.as_str())
                            .and_then(|run| run.code_version.clone());

                        let task_finished = OrchestrationEvent::new(
                            tenant_id,
                            workspace_id,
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
                                partition_key: task_row.and_then(|row| row.partition_key.clone()),
                                code_version,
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
        partition_time_string_cutoff,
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
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use arco_core::{WritePrecondition, storage::MemoryBackend};
    use arco_flow::orchestration::compactor::fold::BackfillRow;
    use arco_flow::orchestration::controllers::PartitionResolver;
    use arco_flow::orchestration::events::{BackfillState, PartitionSelector};
    use arco_flow::orchestration::interim_manifest_planning::{
        load_deployed_manifest, pin_backfill_manifest,
    };
    use bytes::Bytes;

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn fired_retry_is_published_before_manifest_outage() {
        use arco_flow::orchestration::events::{
            SourceRef, TaskDef, TimerType as EventTimerType, TriggerInfo,
        };
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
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
        let orphan = event(OrchestrationEventData::RunRequested {
            run_key: "orphan".into(),
            request_fingerprint: "fp".into(),
            asset_selection: vec!["missing".into()],
            partition_selection: None,
            trigger_source_ref: SourceRef::Manual {
                user_id: "u".into(),
                request_id: "request".into(),
            },
            labels: HashMap::new(),
            code_version: None,
        });
        let ledger = LedgerWriter::new(storage.clone());
        append_events_and_compact(
            &ledger,
            None,
            vec![
                triggered, planned, dispatched, started, failed, timer, fired, orphan,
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
            partition_time_string_cutoff: None,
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
    async fn range_resolver_recovers_its_original_manifest() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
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
            partition_time_string_cutoff: None,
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
}
