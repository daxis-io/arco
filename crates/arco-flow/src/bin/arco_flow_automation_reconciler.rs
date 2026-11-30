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
    BackfillRow, DispatchOutboxRow, TimerRow, TimerState, TimerType,
};
use arco_flow::orchestration::compactor::manifest::Watermarks;
use arco_flow::orchestration::controllers::{
    BackfillController, HeartbeatAction, HeartbeatHandler, PartitionResolver, PollSensorController,
    RetryAction, RetryHandler, RunRequestProcessor, ScheduleController,
};
use arco_flow::orchestration::events::{
    BackfillState, OrchestrationEvent, OrchestrationEventData, PartitionSelector, TaskOutcome,
    TimerType as EventTimerType,
};
use arco_flow::orchestration::flow_service::append_events_and_compact;
use arco_flow::orchestration::interim_manifest_planning::load_backfill_manifest;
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

#[derive(Debug)]
struct ProjectionPartitionResolver {
    ranges: HashMap<(String, String, String), Vec<String>>,
}

impl PartitionResolver for ProjectionPartitionResolver {
    fn count_range(&self, asset_key: &str, start: &str, end: &str) -> u32 {
        self.ranges
            .get(&(asset_key.to_string(), start.to_string(), end.to_string()))
            .and_then(|keys| u32::try_from(keys.len()).ok())
            .unwrap_or(0)
    }

    fn list_range_chunk(
        &self,
        asset_key: &str,
        start: &str,
        end: &str,
        offset: u32,
        limit: u32,
    ) -> Vec<String> {
        self.ranges
            .get(&(asset_key.to_string(), start.to_string(), end.to_string()))
            .map_or_else(Vec::new, |keys| {
                keys.iter()
                    .skip(offset as usize)
                    .take(limit as usize)
                    .cloned()
                    .collect()
            })
    }
}

async fn partition_resolver(
    state: &AppState,
    backfills: &HashMap<String, BackfillRow>,
) -> Result<ProjectionPartitionResolver> {
    let mut pending = Vec::new();
    for backfill in backfills
        .values()
        .filter(|backfill| backfill.state == BackfillState::Running)
    {
        let bounds = match &backfill.partition_selector {
            PartitionSelector::Explicit { .. } => continue,
            PartitionSelector::Range { start, end } => (start, end),
            PartitionSelector::Filter { filters } => {
                if filters.keys().any(|key| {
                    !matches!(
                        key.as_str(),
                        "start" | "end" | "partition_start" | "partition_end"
                    )
                }) {
                    return Err(Error::configuration("unsupported backfill filter selector"));
                }
                let start = filters
                    .get("start")
                    .or_else(|| filters.get("partition_start"))
                    .ok_or_else(|| {
                        Error::configuration("backfill filter requires start and end")
                    })?;
                let end = filters
                    .get("end")
                    .or_else(|| filters.get("partition_end"))
                    .ok_or_else(|| {
                        Error::configuration("backfill filter requires start and end")
                    })?;
                if filters
                    .get("partition_start")
                    .is_some_and(|alias| alias != start)
                    || filters
                        .get("partition_end")
                        .is_some_and(|alias| alias != end)
                {
                    return Err(Error::configuration("conflicting backfill filter bounds"));
                }
                (start, end)
            }
        };
        let [asset] = backfill.asset_selection.as_slice() else {
            return Err(Error::configuration(
                "range backfill requires exactly one asset",
            ));
        };
        pending.push((
            backfill.backfill_id.clone(),
            asset.clone(),
            bounds.0.clone(),
            bounds.1.clone(),
        ));
    }
    let mut ranges = HashMap::new();
    if !pending.is_empty() {
        let storage = state.ledger.storage();
        for (backfill_id, asset, start, end) in pending {
            let snapshot = load_backfill_manifest(&storage, &backfill_id)
                .await?
                .ok_or_else(|| {
                    Error::configuration(
                        "backfill manifest reference is missing; recreate the backfill",
                    )
                })?;
            let keys = snapshot.partition_range(&asset, &start, &end)?;
            if keys.is_empty() {
                return Err(Error::configuration(
                    "backfill range resolves to zero partitions",
                ));
            }
            ranges.insert((asset, start, end), keys);
        }
    }
    Ok(ProjectionPartitionResolver { ranges })
}

async fn health_handler() -> StatusCode {
    StatusCode::OK
}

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

    let mut backfill_events = Vec::new();
    for (id, backfill) in &fold_state.backfills {
        let backfills = HashMap::from([(id.clone(), backfill.clone())]);
        let controller =
            BackfillController::new(Arc::new(partition_resolver(&state, &backfills).await?));
        backfill_events.extend(controller.reconcile(
            &manifest.watermarks,
            &backfills,
            &fold_state.backfill_chunks,
            &fold_state.runs,
        ));
    }
    let recovery = BackfillController::recover_missing_requests(&fold_state).map_err(|error| {
        Error::configuration(format!("backfill request recovery failed: {error}"))
    })?;
    backfill_events.extend(recovery);
    summary.backfill_events = backfill_events.len();
    pending.extend(backfill_events);

    let timer_events = process_fired_timers(
        &fold_state,
        &manifest.watermarks,
        &state.tenant_id,
        &state.workspace_id,
        now,
    );
    summary.timer_events = timer_events.emitted;
    pending.extend(timer_events.events);

    let run_request_processor = RunRequestProcessor::new()
        .with_partition_time_string_cutoff(state.partition_time_string_cutoff);
    let run_request_events = run_request_processor
        .reconcile_accepted(&state.ledger.storage(), &fold_state)
        .await?;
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
    let partition_time_string_cutoff = match std::env::var("ARCO_PARTITION_TIME_STRING_CUTOFF") {
        Ok(value) => Some(
            DateTime::parse_from_rfc3339(&value)
                .map_err(|_| Error::configuration("invalid ARCO_PARTITION_TIME_STRING_CUTOFF"))?
                .with_timezone(&Utc),
        ),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(Error::configuration(
                "invalid ARCO_PARTITION_TIME_STRING_CUTOFF",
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
    use arco_flow::orchestration::interim_manifest_planning::{
        load_deployed_manifest, pin_backfill_manifest,
    };
    use bytes::Bytes;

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
        assert!(partition_resolver(&state, &backfills).await.is_err());
        let manifest = load_deployed_manifest(&storage).await.unwrap();
        pin_backfill_manifest(&storage, "bf", &manifest.manifest)
            .await
            .unwrap();
        let resolver = partition_resolver(&state, &backfills).await.unwrap();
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
        let replay = partition_resolver(&state, &backfills).await.unwrap();
        assert_eq!(
            replay.list_range_chunk("a.x", "a", "c", 0, 3),
            vec!["region=s:YQ", "region=s:Yg", "region=s:Yw"]
        );
    }
}
