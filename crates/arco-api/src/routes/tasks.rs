//! Worker callback API routes per ADR-023.
//!
//! These endpoints are called by workers to report task lifecycle events.
//!
//! ## Routes
//!
//! - `POST /tasks/{task_id}/started` - Worker started execution
//! - `POST /tasks/{task_id}/heartbeat` - Worker heartbeat (progress updates)
//! - `POST /tasks/{task_id}/completed` - Worker finished execution
//! - `POST /tasks/{task_id}/logs` - Worker uploads the active attempt's logs
//! - `PUT /tasks/{task_id}/output` - Worker uploads the attempt's Parquet output
//! - `GET /tasks/{task_id}/inputs/{input_name}` - Worker reads a verified upstream input
//!
//! ## Authentication
//!
//! All endpoints require a task-scoped bearer token in the Authorization header.
//! The token is validated against the task state to prevent stale-worker corruption.

use std::future::Future;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::rejection::QueryRejection;
use axum::extract::{MatchedPath, Path, Query, State};
use axum::http::header::HeaderName;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::routing::{get, post, put};
use axum::{Extension, Json, Router};
use bytes::Buf;
use serde::Serialize;
use utoipa::ToSchema;

use crate::context::{REQUEST_ID_HEADER, RequestContext};
use crate::error::{ApiError, ApiErrorBody};
use crate::orchestration_compaction::{
    CompactingLedgerWriter, callback_storage_error, map_flow_state_load_error,
};
use crate::server::AppState;

use super::orchestration::{MAX_LOG_BYTES, RunLogsResponse, prepare_run_log};

use arco_core::{
    ScopedStorage, TaskTokenClaims, TaskTokenConfig, WritePrecondition, WriteResult,
    decode_task_token,
};
use arco_flow::metrics::{labels as metrics_labels, names as metrics_names};
use arco_flow::orchestration::callbacks::{
    AuthorizedTaskOutput, BoundPublication, CallbackContext, CallbackError, CallbackReceipt,
    CallbackResult, CallbackStorageError, PreparedTaskOutput, ScopedStoragePublicationVerifier,
    SelectedTask, TaskInputError, TaskState as CallbackTaskState, TaskStateLookup,
    TaskTokenValidator, authorize_task_input_read, authorize_task_output_upload, handle_heartbeat,
    handle_task_completed, handle_task_started, prepare_task_output, read_task_input,
    resolve_task_input, store_task_output,
};
use arco_flow::orchestration::compactor::{
    FoldState, MicroCompactor, TaskRow, TaskState as FoldTaskState,
};
use arco_flow::orchestration::completion_record::{ReportMatch, compare_reports};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, OutputVisibilityState, TaskOutcome,
};
use arco_flow::orchestration::ledger::LedgerWriter;
use arco_worker_contract::parse_callback_task_id;
pub use arco_worker_contract::{
    CallbackErrorResponse, ErrorCategory, HeartbeatRequest, HeartbeatResponse,
    PublicationDescriptor, PublicationOwnerEvidence, TaskCompletedRequest, TaskCompletedResponse,
    TaskError, TaskInputReadQuery, TaskMetrics, TaskOutput, TaskOutputUploadQuery,
    TaskOutputUploadResponse, TaskOutputVisibilityState, TaskStartedRequest, TaskStartedResponse,
    WorkerOutcome,
};
use ulid::Ulid;

const TASK_LOG_ROUTE: &str = "/tasks/:task_id/logs";

// ============================================================================
// Callback Wiring
// ============================================================================

#[derive(Clone)]
struct JwtTaskTokenValidator {
    config: TaskTokenConfig,
    tenant: String,
    workspace: String,
    debug: bool,
}

impl JwtTaskTokenValidator {
    fn new(
        config: &TaskTokenConfig,
        tenant: &str,
        workspace: &str,
        debug: bool,
    ) -> Result<Self, ApiError> {
        if debug {
            return Ok(Self {
                config: config.clone(),
                tenant: tenant.to_string(),
                workspace: workspace.to_string(),
                debug: true,
            });
        }

        config
            .validate()
            .map_err(|e| ApiError::internal(e.to_string()))?;

        Ok(Self {
            config: config.clone(),
            tenant: tenant.to_string(),
            workspace: workspace.to_string(),
            debug,
        })
    }
}

impl TaskTokenValidator for JwtTaskTokenValidator {
    fn validate_task_token(
        &self,
        task_id: &str,
        run_id: &str,
        attempt: u32,
        attempt_id: &str,
        token: &str,
    ) -> impl Future<Output = Result<(), String>> + Send {
        let validator = self.clone();
        let task_id = task_id.to_string();
        let run_id = run_id.to_string();
        let attempt_id = attempt_id.to_string();
        let token = token.to_string();

        async move {
            if validator.debug {
                return if token.is_empty() {
                    Err("missing token".to_string())
                } else {
                    Ok(())
                };
            }

            let claims = decode_task_token(&validator.config, &token)
                .map_err(|e| format!("invalid token: {e}"))?;

            if claims.task_id != task_id {
                return Err("task_id_mismatch".to_string());
            }
            if claims.tenant_id != validator.tenant {
                return Err("tenant_mismatch".to_string());
            }
            if claims.workspace_id != validator.workspace {
                return Err("workspace_mismatch".to_string());
            }
            if claims.run_id.is_none() || claims.attempt.is_none() || claims.attempt_id.is_none() {
                return Err("missing_scope_claims".to_string());
            }
            if claims.run_id.as_deref() != Some(run_id.as_str()) {
                return Err("run_id_mismatch".to_string());
            }
            if claims.attempt != Some(attempt) {
                return Err("attempt_mismatch".to_string());
            }
            if claims.attempt_id.as_deref() != Some(attempt_id.as_str()) {
                return Err("attempt_id_mismatch".to_string());
            }

            Ok(())
        }
    }
}

#[derive(Clone)]
struct ParquetTaskStateLookup {
    state: Arc<FoldState>,
    run_id_scope: Option<String>,
    /// Workspace storage to reload the visible projection from; `None` only in
    /// unit tests over a fixed snapshot.
    storage: Option<ScopedStorage>,
    manifest: Option<arco_flow::orchestration::compactor::OrchestrationManifest>,
}

impl ParquetTaskStateLookup {
    async fn load(
        storage: ScopedStorage,
        run_id_scope: Option<String>,
        legacy_effects: bool,
    ) -> Result<Self, ApiError> {
        let compactor = MicroCompactor::new(storage.clone());
        let result = if legacy_effects {
            compactor.load_state_for_legacy_effects().await
        } else {
            compactor.load_state().await
        };
        let (manifest, state) = result.map_err(|error| {
            map_flow_state_load_error(error, |error| {
                ApiError::internal(format!("failed to load orchestration state: {error}"))
            })
        })?;
        Ok(Self {
            state: Arc::new(state),
            run_id_scope,
            storage: Some(storage),
            manifest: Some(manifest),
        })
    }

    fn get_task_row(&self, task_id: &str) -> Result<Option<TaskRow>, String> {
        let parsed = parse_callback_task_id(task_id).ok();
        if let Some(run_id) = &self.run_id_scope {
            let task_key = match &parsed {
                Some(parsed) if &parsed.run_id == run_id => &parsed.task_key,
                Some(_) => return Ok(None),
                None => task_id,
            };
            return Ok(self
                .state
                .tasks
                .get(&(run_id.clone(), task_key.to_string()))
                .cloned());
        }
        let matches: Vec<_> = self
            .state
            .tasks
            .values()
            .filter(|row| {
                parsed.as_ref().map_or_else(
                    || row.task_key == task_id,
                    |parsed| row.run_id == parsed.run_id && row.task_key == parsed.task_key,
                )
            })
            .cloned()
            .collect();
        if parsed.is_none() && matches.len() > 1 {
            return Err(format!("task_id_ambiguous: {task_id}"));
        }
        Ok(matches.into_iter().next())
    }
}

impl TaskStateLookup for ParquetTaskStateLookup {
    fn supports_fold_capability(&self, capability: &str) -> bool {
        self.manifest.as_ref().is_some_and(|manifest| {
            arco_flow::orchestration::compactor::manifest_supports(manifest, capability)
        })
    }

    fn get_task_state(
        &self,
        task_id: &str,
    ) -> impl Future<Output = Result<Option<CallbackTaskState>, String>> + Send {
        let state = Arc::clone(&self.state);
        let run_id_scope = self.run_id_scope.clone();
        let task_id = task_id.to_string();
        async move {
            let parsed_callback_task_id = parse_callback_task_id(&task_id).ok();

            if let Some(run_id) = run_id_scope {
                let task_key = match &parsed_callback_task_id {
                    Some(parsed) if parsed.run_id == run_id => parsed.task_key.clone(),
                    Some(_) => return Ok(None),
                    None => task_id.clone(),
                };
                let Some(row) = state.tasks.get(&(run_id, task_key)) else {
                    return Ok(None);
                };
                return Ok(Some(callback_task_state_from_row(&state, row)));
            }

            // Legacy tokens do not carry run identity, so preserve the old
            // unique-task-key lookup contract for compatibility.
            let matches: Vec<_> = state
                .tasks
                .values()
                .filter(|row| {
                    parsed_callback_task_id.as_ref().map_or_else(
                        || row.task_key == task_id,
                        |parsed| row.run_id == parsed.run_id && row.task_key == parsed.task_key,
                    )
                })
                .collect();

            if matches.is_empty() {
                return Ok(None);
            }
            if parsed_callback_task_id.is_none() && matches.len() > 1 {
                return Err(format!("task_id_ambiguous: {task_id}"));
            }

            let Some(row) = matches.first() else {
                return Ok(None);
            };
            Ok(Some(callback_task_state_from_row(&state, row)))
        }
    }

    async fn callback_receipt(
        &self,
        task_id: &str,
        event: &OrchestrationEvent,
        reload: bool,
    ) -> Result<CallbackReceipt, CallbackStorageError> {
        let Some(storage) = self.storage.as_ref() else {
            return Err("callback projection storage is unavailable".into());
        };
        let current;
        let selected = if reload {
            current = Self::load(storage.clone(), self.run_id_scope.clone(), true)
                .await
                .map_err(|error| {
                    callback_storage_error(error, |error| {
                        format!("failed to reload callback projection: {error:?}")
                    })
                })?;
            &current
        } else {
            self
        };
        let row = selected.get_task_row(task_id)?;
        let row = row.as_ref();
        let (attempt, attempt_id) = callback_attempt(&event.data)?;
        let current_attempt = row
            .filter(|row| row.attempt == attempt && row.attempt_id.as_deref() == Some(attempt_id));
        let receipt =
            unjudged_receipt(selected, storage, row, current_attempt, event, reload).await?;
        Ok(with_verdict(receipt, current_attempt))
    }

    async fn get_task_publication(
        &self,
        task_id: &str,
    ) -> Result<Option<PublicationDescriptor>, String> {
        Ok(self.get_task_row(task_id)?.and_then(|row| row.publication))
    }

    /// The later of the task row's and its run row's versions in the
    /// request's projection: the latest facts this server has observed for the
    /// task when it records a visibility fact.
    async fn causal_floor(&self, task_id: &str) -> Result<Option<String>, String> {
        let Some(row) = self.get_task_row(task_id)? else {
            return Ok(None);
        };
        let run_version = self
            .state
            .runs
            .get(&row.run_id)
            .map(|run| run.row_version.clone());
        let task_version = row.row_version;
        Ok(Some(match run_version {
            Some(run) => run.max(task_version),
            None => task_version,
        }))
    }

    /// Reloads the visible projection: the request's snapshot predates the
    /// binding fact this handler has just made durable.
    async fn current_task_publication(
        &self,
        task_id: &str,
    ) -> Result<BoundPublication, CallbackStorageError> {
        let Some(storage) = self.storage.clone() else {
            return Ok(BoundPublication::Untracked);
        };
        let current = Self::load(storage, self.run_id_scope.clone(), true)
            .await
            .map_err(|error| {
                callback_storage_error(error, |error| {
                    format!("failed to reload orchestration state: {error:?}")
                })
            })?;
        Ok(current
            .get_task_row(task_id)?
            .and_then(|row| row.publication)
            .map_or(BoundPublication::Unbound, |bound| {
                BoundPublication::Bound(Box::new(bound))
            }))
    }

    async fn selected_task(
        &self,
        task_id: &str,
    ) -> Result<Option<SelectedTask>, CallbackStorageError> {
        let Some(storage) = self.storage.clone() else {
            return Ok(None);
        };
        let current = Self::load(storage, self.run_id_scope.clone(), false)
            .await
            .map_err(|error| {
                callback_storage_error(error, |error| {
                    format!("failed to reload orchestration state: {error:?}")
                })
            })?;
        Ok(current.get_task_row(task_id)?.map(|row| SelectedTask {
            state: callback_task_state_from_row(&current.state, &row),
            output_visibility: row.output_visibility_state,
        }))
    }
}

fn callback_attempt(data: &OrchestrationEventData) -> Result<(u32, &str), String> {
    match data {
        OrchestrationEventData::TaskStarted {
            attempt,
            attempt_id,
            ..
        }
        | OrchestrationEventData::TaskHeartbeat {
            attempt,
            attempt_id,
            ..
        }
        | OrchestrationEventData::TaskCompletionRecorded {
            attempt,
            attempt_id,
            ..
        } => Ok((*attempt, attempt_id.as_str())),
        _ => Err("unexpected callback event type".into()),
    }
}

/// What `selected` proves about `event`. Only [`with_verdict`] looks for a verdict
/// on the output, so that no way to accept a report can leave it out.
async fn unjudged_receipt(
    selected: &ParquetTaskStateLookup,
    storage: &ScopedStorage,
    row: Option<&TaskRow>,
    current_attempt: Option<&TaskRow>,
    event: &OrchestrationEvent,
    reload: bool,
) -> Result<CallbackReceipt, CallbackStorageError> {
    let (attempt, attempt_id) = callback_attempt(&event.data)?;
    let claim = match &event.data {
        OrchestrationEventData::TaskCompletionRecorded {
            outcome: TaskOutcome::Succeeded,
            output: Some(output),
            ..
        } => output.publication.as_ref(),
        _ => None,
    };
    if let (Some(row), Some(claim)) = (current_attempt, claim)
        && row.state == FoldTaskState::Succeeded
        && row
            .publication
            .as_ref()
            .is_some_and(|bound| !bound.same_immutable_claim(claim))
    {
        return Ok(CallbackReceipt::ConflictingPublication);
    }
    let unapplied = || CallbackReceipt::Unapplied {
        state: row.map(|row| Box::new(callback_task_state_from_row(&selected.state, row))),
        expired: current_attempt.is_some_and(|row| {
            selected
                .state
                .is_expired_attempt(&row.run_id, &row.task_key, attempt, attempt_id)
        }),
    };
    let Some(receipt) = selected.state.idempotency_keys.get(&event.idempotency_key) else {
        return Ok(unapplied());
    };
    if receipt.tenant_id != event.tenant_id
        || receipt.workspace_id != event.workspace_id
        || receipt.idempotency_key != event.idempotency_key
    {
        return Err("invalid callback receipt scope or key".into());
    }
    let completion = matches!(
        event.data,
        OrchestrationEventData::TaskCompletionRecorded { .. }
    );
    if !completion
        && !current_attempt.is_some_and(|row| {
            matches!(
                row.state,
                FoldTaskState::Running | FoldTaskState::Dispatched
            )
        })
    {
        return Ok(unapplied());
    }
    if receipt.event_type == event.event_type && receipt.event_id == event.event_id {
        return Ok(CallbackReceipt::Applied);
    }
    let legacy = completion && receipt.event_type == "TaskFinished";
    if receipt.event_type != event.event_type && !legacy {
        return Ok(unapplied());
    }
    let path = LedgerWriter::event_path_for_id(&receipt.event_id, receipt.recorded_at);
    let bytes = match storage.get_raw(&path).await {
        Ok(bytes) => bytes,
        Err(arco_core::Error::NotFound(_)) => return Ok(unapplied()),
        Err(error) => return Err(format!("failed to read receipted callback: {error}").into()),
    };
    let stored: OrchestrationEvent =
        serde_json::from_slice(&bytes).map_err(|e| format!("invalid receipted event: {e}"))?;
    if stored.event_id != receipt.event_id
        || stored.tenant_id != event.tenant_id
        || stored.workspace_id != event.workspace_id
        || stored.event_type != receipt.event_type
        || stored.data.event_type() != stored.event_type
        || stored.idempotency_key != receipt.idempotency_key
        || stored.data.idempotency_key() != receipt.idempotency_key
    {
        return Err("receipted event does not match the selected projection".into());
    }

    let receipt = matching_report(&stored, event, current_attempt, claim, !reload)?;
    Ok(receipt.unwrap_or_else(unapplied))
}

/// Notes on an accepted report that its attempt's output already has a verdict.
fn with_verdict(receipt: CallbackReceipt, attempt: Option<&TaskRow>) -> CallbackReceipt {
    let visibility = attempt.and_then(|row| row.output_visibility_state);
    match (receipt, visibility) {
        (
            CallbackReceipt::Applied,
            Some(OutputVisibilityState::Visible | OutputVisibilityState::Failed),
        ) => CallbackReceipt::AppliedWithVerdict,
        (receipt, _) => receipt,
    }
}

fn matching_report(
    stored: &OrchestrationEvent,
    event: &OrchestrationEvent,
    current_attempt: Option<&TaskRow>,
    claim: Option<&PublicationDescriptor>,
    reconcile_publication: bool,
) -> Result<Option<CallbackReceipt>, String> {
    let report = compare_reports(stored, event)?;
    if let (Some(row), Some(claim)) = (current_attempt, claim) {
        if row.state == FoldTaskState::Failed
            && row.output_visibility_state == Some(OutputVisibilityState::Failed)
        {
            return Ok(None);
        }
        if row.state == FoldTaskState::Succeeded
            && reconcile_publication
            && report != ReportMatch::Different
        {
            if row.output_visibility_state == Some(OutputVisibilityState::Visible)
                && row
                    .publication
                    .as_ref()
                    .is_some_and(|bound| bound.same_immutable_claim(claim))
            {
                return Ok(Some(CallbackReceipt::Applied));
            }
            return Ok(Some(CallbackReceipt::PublicationOnly));
        }
    }
    Ok((report == ReportMatch::Same).then_some(CallbackReceipt::Applied))
}

fn callback_task_state_from_row(state: &FoldState, row: &TaskRow) -> CallbackTaskState {
    let run = state.runs.get(&row.run_id);
    let cancel_requested = run.is_some_and(|run| run.cancel_requested);
    let code_version = run.and_then(|run| run.code_version.clone());
    CallbackTaskState {
        state: fold_task_state_label(row.state).to_string(),
        attempt: row.attempt,
        attempt_id: row.attempt_id.clone().unwrap_or_default(),
        run_id: row.run_id.clone(),
        task_key: row.task_key.clone(),
        asset_key: row.asset_key.clone(),
        partition_key: row.partition_key.clone(),
        code_version,
        cancel_requested,
        requires_visible_output: row.requires_visible_output,
    }
}

fn fold_task_state_label(state: FoldTaskState) -> &'static str {
    match state {
        FoldTaskState::Planned => "PLANNED",
        FoldTaskState::Blocked => "BLOCKED",
        FoldTaskState::Ready => "READY",
        FoldTaskState::Dispatched => "DISPATCHED",
        FoldTaskState::Running => "RUNNING",
        FoldTaskState::RetryWait => "RETRY_WAIT",
        FoldTaskState::Skipped => "SKIPPED",
        FoldTaskState::Cancelled => "CANCELLED",
        FoldTaskState::Failed => "FAILED",
        FoldTaskState::Succeeded => "SUCCEEDED",
    }
}

/// The two bodies of a 409 from a callback route.
#[allow(dead_code)] // It only describes them in the specification.
#[derive(Serialize, ToSchema)]
#[serde(untagged)]
enum TaskCallbackConflict {
    /// A conflict of this attempt.
    Attempt(CallbackErrorResponse),
    /// The whole workspace is refused. `code` says why.
    Workspace(ApiErrorBody),
}

fn callback_error_response(error: CallbackError) -> CallbackErrorResponse {
    CallbackErrorResponse {
        error: error.error,
        message: error.message,
        state: error.state,
        expected_attempt: error.expected_attempt,
        received_attempt: error.received_attempt,
        expected_attempt_id: error.expected_attempt_id,
        received_attempt_id: error.received_attempt_id,
        limit_bytes: error.limit_bytes,
        reason: error.reason,
    }
}

fn callback_result_response<T>(
    result: CallbackResult<T>,
) -> Result<axum::response::Response, ApiError>
where
    T: Serialize,
{
    let response = match result {
        CallbackResult::Ok(payload) => (StatusCode::OK, Json(payload)).into_response(),
        CallbackResult::BadRequest(error) => (
            StatusCode::BAD_REQUEST,
            Json(callback_error_response(error)),
        )
            .into_response(),
        CallbackResult::Conflict(error) => {
            (StatusCode::CONFLICT, Json(callback_error_response(error))).into_response()
        }
        CallbackResult::Gone(error) => {
            (StatusCode::GONE, Json(callback_error_response(error))).into_response()
        }
        CallbackResult::Unauthorized(error) => (
            StatusCode::UNAUTHORIZED,
            Json(callback_error_response(error)),
        )
            .into_response(),
        CallbackResult::NotFound(error) => {
            (StatusCode::NOT_FOUND, Json(callback_error_response(error))).into_response()
        }
        CallbackResult::MissingManifestPointer(message) => {
            return Err(ApiError::missing_flow_pointer(message));
        }
        CallbackResult::RefusedWorkspace(refusal, message) => {
            return Err(ApiError::refused_flow_workspace(refusal, message));
        }
        CallbackResult::InternalError(message) => return Err(ApiError::internal(message)),
    };

    Ok(response)
}

/// Drops a callback result's success payload so its error variants can be rendered.
fn without_payload<T>(result: CallbackResult<T>) -> CallbackResult<()> {
    match result {
        CallbackResult::Ok(_) => CallbackResult::Ok(()),
        CallbackResult::BadRequest(error) => CallbackResult::BadRequest(error),
        CallbackResult::Conflict(error) => CallbackResult::Conflict(error),
        CallbackResult::Gone(error) => CallbackResult::Gone(error),
        CallbackResult::Unauthorized(error) => CallbackResult::Unauthorized(error),
        CallbackResult::NotFound(error) => CallbackResult::NotFound(error),
        CallbackResult::MissingManifestPointer(message) => {
            CallbackResult::MissingManifestPointer(message)
        }
        CallbackResult::RefusedWorkspace(refusal, message) => {
            CallbackResult::RefusedWorkspace(refusal, message)
        }
        CallbackResult::InternalError(message) => CallbackResult::InternalError(message),
    }
}

fn upload_capacity_exhausted_response(max_concurrent: usize) -> axum::response::Response {
    retryable_upload_response(CallbackError::output_upload_capacity_exhausted(
        max_concurrent,
    ))
}

fn retryable_upload_response(error: CallbackError) -> axum::response::Response {
    let mut response = (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(callback_error_response(error)),
    )
        .into_response();
    response.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        HeaderValue::from_static("1"),
    );
    response
}

fn output_too_large_response(limit_bytes: u64) -> axum::response::Response {
    (
        StatusCode::PAYLOAD_TOO_LARGE,
        Json(callback_error_response(CallbackError::output_too_large(
            limit_bytes,
        ))),
    )
        .into_response()
}

enum UploadBodyError {
    TooLarge,
    Unreadable(String),
}

/// Buffers an upload body, refusing it as soon as it grows past `limit_bytes`.
async fn read_upload_body(body: Body, limit_bytes: u64) -> Result<Bytes, UploadBodyError> {
    use futures::StreamExt as _;

    let mut stream = body.into_data_stream();
    let mut buffer = bytes::BytesMut::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| UploadBodyError::Unreadable(error.to_string()))?;
        if (buffer.len() as u64).saturating_add(chunk.len() as u64) > limit_bytes {
            return Err(UploadBodyError::TooLarge);
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(buffer.freeze())
}

fn request_id_from_headers(headers: &HeaderMap) -> Option<String> {
    header_string(headers, "X-Request-Id").or_else(|| header_string(headers, "X-Request-ID"))
}

fn header_string(headers: &HeaderMap, name: &str) -> Option<String> {
    let value = headers.get(name)?;
    header_value_to_string(value)
}

fn header_value_to_string(value: &HeaderValue) -> Option<String> {
    value.to_str().ok().map(str::to_string)
}

fn unauthorized_response(request_id: &str, message: &str) -> axum::response::Response {
    let error = CallbackError::invalid_token(message);
    let mut response = (
        StatusCode::UNAUTHORIZED,
        Json(callback_error_response(error)),
    )
        .into_response();

    if let Ok(value) = HeaderValue::from_str(request_id) {
        response
            .headers_mut()
            .insert(HeaderName::from_static(REQUEST_ID_HEADER), value);
    }

    response
}

/// Task callback auth middleware.
///
/// Validates the task token and injects a `RequestContext` derived from the token claims.
pub async fn task_auth_middleware(
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
    next: Next,
) -> axum::response::Response {
    let task_log = req
        .extensions()
        .get::<MatchedPath>()
        .is_some_and(|path| path.as_str().ends_with(TASK_LOG_ROUTE));
    let response = authenticate_task_callback(&state, req, next).await;
    if task_log {
        let status = response.status().as_u16().to_string();
        metrics::counter!(
            metrics_names::ORCH_CALLBACKS_TOTAL,
            metrics_labels::HANDLER => "upload_task_logs",
            metrics_labels::RESULT => status.clone(),
        )
        .increment(1);
        if !response.status().is_success() {
            metrics::counter!(
                metrics_names::ORCH_CALLBACK_ERRORS_TOTAL,
                metrics_labels::HANDLER => "upload_task_logs",
                metrics_labels::RESULT => status,
            )
            .increment(1);
        }
    }
    response
}

async fn authenticate_task_callback(
    state: &AppState,
    req: Request<Body>,
    next: Next,
) -> axum::response::Response {
    let (mut parts, body) = req.into_parts();
    let headers = &parts.headers;
    let resource = parts.uri.path().to_string();

    let request_id = request_id_from_headers(headers).unwrap_or_else(|| Ulid::new().to_string());
    let idempotency_key = header_string(headers, "Idempotency-Key");

    let Some(token) = extract_bearer_token(headers) else {
        crate::audit::emit_auth_deny(
            state,
            &request_id,
            &resource,
            crate::audit::REASON_MISSING_TOKEN,
        );
        return unauthorized_response(&request_id, "missing bearer token");
    };

    let debug_allowed = state.config.debug && state.config.posture.is_dev();

    let (tenant, workspace) = if debug_allowed {
        let tenant = header_string(headers, "X-Tenant-Id").unwrap_or_default();
        let workspace = header_string(headers, "X-Workspace-Id").unwrap_or_default();
        if tenant.is_empty() || workspace.is_empty() {
            crate::audit::emit_auth_deny(
                state,
                &request_id,
                &resource,
                crate::audit::REASON_MISSING_TOKEN,
            );
            return unauthorized_response(&request_id, "missing tenant/workspace headers");
        }
        (tenant, workspace)
    } else {
        let claims = match decode_task_token(&state.config.task_token, &token) {
            Ok(claims) => claims,
            Err(err) => {
                crate::audit::emit_auth_deny(
                    state,
                    &request_id,
                    &resource,
                    crate::audit::REASON_INVALID_TOKEN,
                );
                return unauthorized_response(&request_id, &err.to_string());
            }
        };
        parts.extensions.insert(claims.clone());
        (claims.tenant_id, claims.workspace_id)
    };

    if let Err(error) = crate::worker_pull_pilot::require_legacy_flow_writes(&state.config) {
        return error.with_request_id(request_id).into_response();
    }

    let ctx = RequestContext {
        tenant,
        workspace,
        user_id: None,
        groups: vec![],
        request_id: request_id.clone(),
        idempotency_key,
    };

    crate::audit::emit_auth_allow(state, &ctx, &resource);

    parts.extensions.insert(ctx.clone());
    let mut req = Request::from_parts(parts, body);
    req.extensions_mut().insert(ctx);

    let mut response = next.run(req).await;
    if let Ok(value) = HeaderValue::from_str(&request_id) {
        response
            .headers_mut()
            .insert(HeaderName::from_static(REQUEST_ID_HEADER), value);
    }

    response
}

async fn build_callback_dependencies(
    ctx: &RequestContext,
    state: &AppState,
    run_id_scope: Option<String>,
) -> Result<
    (
        CallbackContext<CompactingLedgerWriter, JwtTaskTokenValidator>,
        ParquetTaskStateLookup,
    ),
    ApiError,
> {
    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    let lookup = ParquetTaskStateLookup::load(storage.clone(), run_id_scope, true).await?;
    let verifier = Arc::new(ScopedStoragePublicationVerifier::new(storage.clone()));
    let ledger = Arc::new(CompactingLedgerWriter::new(storage, state.config.clone()));
    let debug_allowed = state.config.debug && state.config.posture.is_dev();
    let validator = Arc::new(JwtTaskTokenValidator::new(
        &state.config.task_token,
        &ctx.tenant,
        &ctx.workspace,
        debug_allowed,
    )?);
    let callback_ctx =
        CallbackContext::new(ledger, validator, ctx.tenant.clone(), ctx.workspace.clone())
            .with_publication_verifier(verifier);

    Ok((callback_ctx, lookup))
}

fn scoped_run_id_from_claims(
    claims: Option<&Extension<TaskTokenClaims>>,
    task_id: &str,
) -> Result<Option<String>, Box<CallbackError>> {
    let Some(Extension(claims)) = claims else {
        return Ok(None);
    };
    if claims.task_id != task_id {
        return Err(Box::new(CallbackError::invalid_token("task_id_mismatch")));
    }
    Ok(claims.run_id.clone())
}
// ============================================================================
// Route Handlers
// ============================================================================

/// Extract bearer token from Authorization header.
fn extract_bearer_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::to_string)
}

/// Worker started execution callback.
///
/// Called when a worker begins executing a task.
#[utoipa::path(
    post,
    path = "/api/v1/tasks/{task_id}/started",
    params(
        ("task_id" = String, Path, description = "Task ID")
    ),
    request_body = TaskStartedRequest,
    responses(
        (status = 200, description = "Callback acknowledged", body = TaskStartedResponse),
        (status = 400, description = "Invalid request", body = CallbackErrorResponse),
        (status = 401, description = "Invalid or missing token", body = CallbackErrorResponse),
        (status = 404, description = "Task not found", body = CallbackErrorResponse),
        (status = 409, description = "Conflict (terminal state or attempt mismatch), or a refused workspace. A refused workspace answers with ApiErrorBody and the code PROTECTED_WORKSPACE, WORKSPACE_REQUIRES_RECREATION or PROTECTED_WORKSPACE_DAMAGED. Only a protected workspace, or a deployment that serves only protected workspaces, can return these codes. Do not retry them.", body = inline(TaskCallbackConflict)),
        (status = 410, description = "Task attempt no longer exists", body = CallbackErrorResponse),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    tag = "Worker Callbacks",
    security(
        ("taskAuth" = [])
    )
)]
pub(crate) async fn task_started(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    claims: Option<Extension<TaskTokenClaims>>,
    headers: HeaderMap,
    Path(task_id): Path<String>,
    Json(request): Json<TaskStartedRequest>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        task_id = %task_id,
        attempt = request.attempt,
        worker_id = %request.worker_id,
        "Task started callback"
    );

    let Some(token) = extract_bearer_token(&headers) else {
        let error = CallbackError::invalid_token("missing bearer token");
        return callback_result_response(CallbackResult::<TaskStartedResponse>::Unauthorized(
            error,
        ));
    };

    let run_id_scope = match scoped_run_id_from_claims(claims.as_ref(), &task_id) {
        Ok(run_id_scope) => run_id_scope,
        Err(error) => {
            return callback_result_response(CallbackResult::<TaskStartedResponse>::Unauthorized(
                *error,
            ));
        }
    };
    let (callback_ctx, lookup) = build_callback_dependencies(&ctx, &state, run_id_scope).await?;
    let result = Box::pin(handle_task_started(
        &callback_ctx,
        &task_id,
        &token,
        request,
        &lookup,
    ))
    .await;

    callback_result_response(result)
}

/// Worker heartbeat callback.
///
/// Called periodically by workers to indicate they're still alive and report progress.
#[utoipa::path(
    post,
    path = "/api/v1/tasks/{task_id}/heartbeat",
    params(
        ("task_id" = String, Path, description = "Task ID")
    ),
    request_body = HeartbeatRequest,
    responses(
        (status = 200, description = "Heartbeat acknowledged", body = HeartbeatResponse),
        (status = 400, description = "Invalid request", body = CallbackErrorResponse),
        (status = 401, description = "Invalid or missing token", body = CallbackErrorResponse),
        (status = 404, description = "Task not found", body = CallbackErrorResponse),
        (status = 409, description = "Conflict (attempt mismatch), or a refused workspace. A refused workspace answers with ApiErrorBody and the code PROTECTED_WORKSPACE, WORKSPACE_REQUIRES_RECREATION or PROTECTED_WORKSPACE_DAMAGED. Only a protected workspace, or a deployment that serves only protected workspaces, can return these codes. Do not retry them.", body = inline(TaskCallbackConflict)),
        (status = 410, description = "Task no longer active", body = CallbackErrorResponse),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    tag = "Worker Callbacks",
    security(
        ("taskAuth" = [])
    )
)]
pub(crate) async fn task_heartbeat(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    claims: Option<Extension<TaskTokenClaims>>,
    headers: HeaderMap,
    Path(task_id): Path<String>,
    Json(request): Json<HeartbeatRequest>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        task_id = %task_id,
        attempt = request.attempt,
        progress_pct = ?request.progress_pct,
        "Task heartbeat callback"
    );

    let Some(token) = extract_bearer_token(&headers) else {
        let error = CallbackError::invalid_token("missing bearer token");
        return callback_result_response(CallbackResult::<HeartbeatResponse>::Unauthorized(error));
    };

    let run_id_scope = match scoped_run_id_from_claims(claims.as_ref(), &task_id) {
        Ok(run_id_scope) => run_id_scope,
        Err(error) => {
            return callback_result_response(CallbackResult::<HeartbeatResponse>::Unauthorized(
                *error,
            ));
        }
    };
    let (callback_ctx, lookup) = build_callback_dependencies(&ctx, &state, run_id_scope).await?;
    let result = Box::pin(handle_heartbeat(
        &callback_ctx,
        &task_id,
        &token,
        request,
        &lookup,
    ))
    .await;

    callback_result_response(result)
}

/// Worker task completed callback.
///
/// Called when a worker finishes executing a task (success, failure, or cancellation).
#[utoipa::path(
    post,
    path = "/api/v1/tasks/{task_id}/completed",
    params(
        ("task_id" = String, Path, description = "Task ID")
    ),
    request_body = TaskCompletedRequest,
    responses(
        (status = 200, description = "Completion acknowledged", body = TaskCompletedResponse),
        (status = 400, description = "Invalid request", body = CallbackErrorResponse),
        (status = 401, description = "Invalid or missing token", body = CallbackErrorResponse),
        (status = 404, description = "Task not found", body = CallbackErrorResponse),
        (status = 409, description = "Conflict (terminal state or attempt mismatch), or a refused workspace. A refused workspace answers with ApiErrorBody and the code PROTECTED_WORKSPACE, WORKSPACE_REQUIRES_RECREATION or PROTECTED_WORKSPACE_DAMAGED. Only a protected workspace, or a deployment that serves only protected workspaces, can return these codes. Do not retry them.", body = inline(TaskCallbackConflict)),
        (status = 410, description = "Task attempt no longer exists", body = CallbackErrorResponse),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    tag = "Worker Callbacks",
    security(
        ("taskAuth" = [])
    )
)]
pub(crate) async fn task_completed(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    claims: Option<Extension<TaskTokenClaims>>,
    headers: HeaderMap,
    Path(task_id): Path<String>,
    Json(request): Json<TaskCompletedRequest>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        task_id = %task_id,
        attempt = request.attempt,
        outcome = ?request.outcome,
        "Task completed callback"
    );

    let Some(token) = extract_bearer_token(&headers) else {
        let error = CallbackError::invalid_token("missing bearer token");
        return callback_result_response(CallbackResult::<TaskCompletedResponse>::Unauthorized(
            error,
        ));
    };

    let run_id_scope = match scoped_run_id_from_claims(claims.as_ref(), &task_id) {
        Ok(run_id_scope) => run_id_scope,
        Err(error) => {
            return callback_result_response(
                CallbackResult::<TaskCompletedResponse>::Unauthorized(*error),
            );
        }
    };
    let (callback_ctx, lookup) = build_callback_dependencies(&ctx, &state, run_id_scope).await?;
    let result = Box::pin(handle_task_completed(
        &callback_ctx,
        &task_id,
        &token,
        request,
        &lookup,
    ))
    .await;

    callback_result_response(result)
}

/// Reads an upload body within `limit_bytes` and validates it as Parquet.
///
/// `Err` carries the response to send: 413 over the cap, 400 for an
/// unreadable or non-Parquet body.
async fn read_prepared_output(
    body: Body,
    limit_bytes: u64,
) -> Result<PreparedTaskOutput, Result<axum::response::Response, ApiError>> {
    let bytes = match read_upload_body(body, limit_bytes).await {
        Ok(bytes) => bytes,
        Err(UploadBodyError::TooLarge) => return Err(Ok(output_too_large_response(limit_bytes))),
        Err(UploadBodyError::Unreadable(reason)) => {
            return Err(callback_result_response(CallbackResult::<()>::BadRequest(
                CallbackError::invalid_argument(
                    "body",
                    &format!("the upload body could not be read: {reason}"),
                ),
            )));
        }
    };
    match prepare_task_output(bytes) {
        CallbackResult::Ok(prepared) => Ok(prepared),
        rejected => Err(callback_result_response(without_payload(rejected))),
    }
}

/// The request scope an upload is checked against.
struct UploadScope<'a> {
    ctx: &'a RequestContext,
    state: &'a AppState,
    run_id_scope: Option<String>,
    task_id: &'a str,
    token: &'a str,
    query: &'a TaskOutputUploadQuery,
}

impl UploadScope<'_> {
    /// Loads current orchestration state and applies the publication rule,
    /// with `candidate` the stored object's descriptor once it exists.
    async fn authorize(
        &self,
        candidate: Option<&PublicationDescriptor>,
    ) -> Result<CallbackResult<AuthorizedTaskOutput>, ApiError> {
        let (callback_ctx, lookup) =
            build_callback_dependencies(self.ctx, self.state, self.run_id_scope.clone()).await?;
        Ok(authorize_task_output_upload(
            callback_ctx.token_validator.as_ref(),
            self.task_id,
            self.token,
            self.query,
            &lookup,
            candidate,
        )
        .await)
    }
}

const LOG_UPLOAD_HEADER_BYTES: usize = size_of::<u32>();
const LOG_UPLOAD_MAX_BYTES: u64 = (MAX_LOG_BYTES + LOG_UPLOAD_HEADER_BYTES) as u64;

struct TaskLogScope<'a> {
    storage: &'a ScopedStorage,
    run_id_scope: Option<String>,
    task_id: &'a str,
    token: &'a str,
    query: &'a TaskOutputUploadQuery,
    validator: JwtTaskTokenValidator,
}

impl TaskLogScope<'_> {
    async fn authorize(&self) -> Result<CallbackResult<TaskRow>, ApiError> {
        let lookup =
            ParquetTaskStateLookup::load(self.storage.clone(), self.run_id_scope.clone(), true)
                .await?;
        let row = match lookup.get_task_row(self.task_id) {
            Ok(Some(row)) => row,
            Ok(None) => {
                return Ok(CallbackResult::NotFound(CallbackError::task_not_found(
                    self.task_id,
                )));
            }
            Err(_) => {
                return Ok(CallbackResult::BadRequest(
                    CallbackError::task_id_ambiguous(self.task_id),
                ));
            }
        };
        let attempt_id = row.attempt_id.as_deref().unwrap_or_default();
        // The token must still match current state, even if the query matches an old attempt.
        if let Err(reason) = self
            .validator
            .validate_task_token(
                self.task_id,
                &row.run_id,
                row.attempt,
                attempt_id,
                self.token,
            )
            .await
        {
            return Ok(CallbackResult::Unauthorized(CallbackError::invalid_token(
                &reason,
            )));
        }
        let state = fold_task_state_label(row.state);
        if row.state.is_terminal() {
            let mut expired = CallbackError::task_expired();
            expired.state = Some(state.to_string());
            return Ok(CallbackResult::Gone(expired));
        }
        if self.query.attempt != row.attempt {
            return Ok(CallbackResult::Conflict(CallbackError::attempt_mismatch(
                row.attempt,
                self.query.attempt,
            )));
        }
        if self.query.attempt_id != attempt_id {
            return Ok(CallbackResult::Conflict(
                CallbackError::attempt_id_mismatch(attempt_id, &self.query.attempt_id),
            ));
        }
        if row.state == FoldTaskState::RetryWait {
            return Ok(CallbackResult::Conflict(
                CallbackError::attempt_already_completed(state, row.attempt),
            ));
        }
        if !matches!(
            row.state,
            FoldTaskState::Running | FoldTaskState::Dispatched
        ) {
            return Ok(CallbackResult::Conflict(CallbackError::attempt_not_active(
                state,
            )));
        }
        Ok(CallbackResult::Ok(row))
    }
}

fn log_upload_error(code: &str, message: String, limit_bytes: Option<u64>) -> CallbackError {
    CallbackError {
        error: code.to_string(),
        message,
        state: None,
        expected_attempt: None,
        received_attempt: None,
        expected_attempt_id: None,
        received_attempt_id: None,
        limit_bytes,
        reason: None,
    }
}

async fn read_task_log_body(body: Body) -> Result<Bytes, axum::response::Response> {
    let (status, error) = match read_upload_body(body, LOG_UPLOAD_MAX_BYTES).await {
        Ok(bytes) => return Ok(bytes),
        Err(UploadBodyError::TooLarge) => (
            StatusCode::PAYLOAD_TOO_LARGE,
            log_upload_error(
                "payload_too_large",
                format!(
                    "The body for task logs exceeds {LOG_UPLOAD_MAX_BYTES} bytes (2 MiB plus framing)"
                ),
                Some(LOG_UPLOAD_MAX_BYTES),
            ),
        ),
        Err(UploadBodyError::Unreadable(_)) => (
            StatusCode::BAD_REQUEST,
            CallbackError::invalid_argument("body", "failed to read task logs"),
        ),
    };
    Err((status, Json(callback_error_response(error))).into_response())
}

fn split_task_log_body(bytes: &mut Bytes) -> Option<(&str, &str)> {
    let stdout_len = bytes.try_get_u32().ok()? as usize;
    let (stdout, stderr) = bytes.split_at_checked(stdout_len)?;
    Some((
        std::str::from_utf8(stdout).ok()?,
        std::str::from_utf8(stderr).ok()?,
    ))
}

/// Framed UTF-8 stdout and stderr for one attempt.
#[derive(Debug, ToSchema)]
#[schema(value_type = String, format = Binary)]
pub struct TaskLogUploadBody(pub Vec<u8>);

/// Stores captured logs for the task token's active attempt. The write is create-only.
#[utoipa::path(
    post,
    path = "/api/v1/tasks/{task_id}/logs",
    params(
        ("task_id" = String, Path, description = "Task ID from dispatch"),
        ("attempt" = u32, Query, minimum = 1, description = "Current one-indexed attempt number"),
        ("attemptId" = String, Query, description = "Current attempt identifier"),
    ),
    request_body(
        content = inline(TaskLogUploadBody),
        content_type = "application/octet-stream",
        description = "Four-byte unsigned big-endian stdout length, followed by UTF-8 stdout and stderr (at most 2 MiB combined)"
    ),
    responses(
        (status = 200, description = "Logs stored", body = RunLogsResponse),
        (status = 400, description = "Invalid attempt query or log framing", body = CallbackErrorResponse),
        (status = 401, description = "Invalid, missing or superseded task token", body = CallbackErrorResponse),
        (status = 404, description = "Task not found in this scope", body = CallbackErrorResponse),
        (status = 409, description = "Attempt mismatch or not executing, or logs already exist (even if identical)", body = CallbackErrorResponse),
        (status = 410, description = "Task is terminal", body = CallbackErrorResponse),
        (status = 413, description = "Log body exceeds 2 MiB plus four framing bytes", body = CallbackErrorResponse),
        (status = 500, description = "Failed to read orchestration state or store logs", body = ApiErrorBody),
        (status = 503, description = "Concurrent log upload limit reached; retry after Retry-After seconds", body = CallbackErrorResponse,
            headers(("Retry-After" = String, description = "Seconds to wait before trying again"))),
    ),
    tag = "Worker Callbacks",
    security(("taskAuth" = []))
)]
pub(crate) async fn upload_task_logs(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    claims: Option<Extension<TaskTokenClaims>>,
    headers: HeaderMap,
    Path(task_id): Path<String>,
    query: Result<Query<TaskOutputUploadQuery>, QueryRejection>,
    body: Body,
) -> Result<axum::response::Response, ApiError> {
    let Some(token) = extract_bearer_token(&headers) else {
        return callback_result_response(CallbackResult::<()>::Unauthorized(
            CallbackError::invalid_token("missing bearer token"),
        ));
    };
    let run_id_scope = match scoped_run_id_from_claims(claims.as_ref(), &task_id) {
        Ok(scope) => scope,
        Err(error) => return callback_result_response(CallbackResult::<()>::Unauthorized(*error)),
    };
    let Ok(Query(query)) = query else {
        return callback_result_response(CallbackResult::<()>::BadRequest(
            CallbackError::invalid_argument("query", "attempt and attemptId are required"),
        ));
    };
    if query.attempt == 0 {
        return callback_result_response(CallbackResult::<()>::BadRequest(
            CallbackError::invalid_argument("attempt", "must be >= 1"),
        ));
    }
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let scope = TaskLogScope {
        storage: &storage,
        run_id_scope,
        task_id: &task_id,
        token: &token,
        query: &query,
        validator: JwtTaskTokenValidator::new(
            &state.config.task_token,
            &ctx.tenant,
            &ctx.workspace,
            state.config.debug && state.config.posture.is_dev(),
        )?,
    };
    match scope.authorize().await? {
        CallbackResult::Ok(_) => {}
        refused => return callback_result_response(without_payload(refused)),
    }
    let Ok(_permit) = state.task_log_upload_permits().try_acquire() else {
        return Ok(retryable_upload_response(log_upload_error(
            "log_upload_capacity_exhausted",
            format!(
                "The API is already handling {} concurrent task log uploads; retry after the Retry-After interval",
                state.config.task_log_max_concurrent_uploads()
            ),
            None,
        )));
    };
    let mut bytes = match read_task_log_body(body).await {
        Ok(bytes) => bytes,
        Err(response) => return Ok(response),
    };
    let Some((stdout, stderr)) = split_task_log_body(&mut bytes) else {
        return callback_result_response(CallbackResult::<()>::BadRequest(
            CallbackError::invalid_argument(
                "body",
                "expected a four-byte stdout length followed by UTF-8 stdout and stderr",
            ),
        ));
    };
    // The attempt can lose authority while a client streams its body.
    let task = match scope.authorize().await? {
        CallbackResult::Ok(task) => task,
        refused => return callback_result_response(without_payload(refused)),
    };
    let (response, body) =
        prepare_run_log(&task.run_id, &task.task_key, task.attempt, stdout, stderr);
    let result = storage
        .put_raw(&response.path, body, WritePrecondition::DoesNotExist)
        .await
        .map_err(|error| ApiError::internal(format!("failed to store logs: {error}")))?;
    match result {
        WriteResult::Success { .. } => callback_result_response(CallbackResult::Ok(response)),
        WriteResult::PreconditionFailed { .. } => {
            callback_result_response(CallbackResult::<()>::Conflict(log_upload_error(
                "logs_already_exist",
                "Logs already exist for this task attempt".to_string(),
                None,
            )))
        }
    }
}

/// Raw bytes of the one Parquet file a task attempt uploads.
#[derive(Debug, ToSchema)]
#[schema(value_type = String, format = Binary)]
pub struct TaskOutputParquetBody(pub Vec<u8>);

/// Uploads the single Parquet output of the task's current attempt.
///
/// Authenticated only by the task token. An upload is allowed when the
/// completion callback would accept the resulting descriptor for the attempt:
/// the attempt is dispatched or running, it already succeeded with no
/// publication bound, or it succeeded with this same publication bound (an
/// identical re-upload). An attempt awaiting retry or not yet executing is
/// refused, a deliberate subset. The rule is checked before the body is read, again on
/// fresh state immediately before the write, and a third time after the write
/// before the descriptor is returned. Arco chooses the object key from the
/// attempt scope, writes it create-only through workspace storage, and returns
/// the unverified version-1 publication descriptor with the storage adapter's
/// own object version. The worker sends the descriptor in its completion
/// callback, where the owner verifier checks it unchanged. Each API process
/// serves a bounded number of uploads at once.
#[utoipa::path(
    put,
    path = "/api/v1/tasks/{task_id}/output",
    params(
        ("task_id" = String, Path, description = "Opaque task ID from the dispatch envelope"),
        ("attempt" = u32, Query, minimum = 1, description = "Current one-indexed attempt number"),
        ("attemptId" = String, Query, description = "Current attempt identifier"),
    ),
    request_body(
        content = inline(TaskOutputParquetBody),
        content_type = "application/vnd.apache.parquet",
        description = "One Parquet file, no larger than ARCO_FLOW_TASK_OUTPUT_MAX_BYTES"
    ),
    responses(
        (status = 201, description = "Output stored for this attempt", body = TaskOutputUploadResponse),
        (status = 200, description = "Identical output was already stored for this attempt", body = TaskOutputUploadResponse),
        (status = 400, description = "Missing attempt identity or not a Parquet file", body = CallbackErrorResponse),
        (status = 401, description = "Invalid or missing task token", body = CallbackErrorResponse),
        (status = 404, description = "Task not found", body = CallbackErrorResponse),
        (status = 409, description = "The attempt can no longer publish (mismatch, terminal without a bindable success, awaiting retry, not executing, or publication already bound), or different bytes are already stored for it", body = CallbackErrorResponse),
        (status = 413, description = "Output exceeds the upload limit", body = CallbackErrorResponse),
        (status = 500, description = "Internal error", body = ApiErrorBody),
        (status = 503, description = "Concurrent upload limit reached; retry after Retry-After seconds", body = CallbackErrorResponse),
    ),
    tag = "Worker Callbacks",
    security(("taskAuth" = []))
)]
pub(crate) async fn upload_task_output(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    claims: Option<Extension<TaskTokenClaims>>,
    headers: HeaderMap,
    Path(task_id): Path<String>,
    query: Result<Query<TaskOutputUploadQuery>, QueryRejection>,
    body: Body,
) -> Result<axum::response::Response, ApiError> {
    let Some(token) = extract_bearer_token(&headers) else {
        return callback_result_response(CallbackResult::<()>::Unauthorized(
            CallbackError::invalid_token("missing bearer token"),
        ));
    };
    let Query(query) = match query {
        Ok(query) => query,
        Err(rejection) => {
            return callback_result_response(CallbackResult::<()>::BadRequest(
                CallbackError::invalid_argument(
                    "query",
                    &format!("attempt and attemptId are required: {rejection}"),
                ),
            ));
        }
    };
    tracing::info!(
        task_id = %task_id,
        attempt = query.attempt,
        "Task output upload"
    );

    let run_id_scope = match scoped_run_id_from_claims(claims.as_ref(), &task_id) {
        Ok(run_id_scope) => run_id_scope,
        Err(error) => {
            return callback_result_response(CallbackResult::<()>::Unauthorized(*error));
        }
    };

    let limit_bytes = state.config.task_output_max_bytes();
    let declared_length = headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    if declared_length.is_some_and(|length| length > limit_bytes) {
        return Ok(output_too_large_response(limit_bytes));
    }

    let scope = UploadScope {
        ctx: &ctx,
        state: &state,
        run_id_scope,
        task_id: &task_id,
        token: &token,
        query: &query,
    };

    // Fence the attempt before reading any bytes: a stale worker never uploads.
    let authorized = match scope.authorize(None).await? {
        CallbackResult::Ok(authorized) => authorized,
        rejected => return callback_result_response(without_payload(rejected)),
    };

    // Bound the memory held by buffered bodies: at most `limit_bytes` per
    // permit. The permit is released when this request finishes.
    let Ok(_permit) = state.task_transfer_permits().try_acquire_owned() else {
        return Ok(upload_capacity_exhausted_response(
            state.config.task_output_max_concurrent_uploads(),
        ));
    };

    let prepared = match read_prepared_output(body, limit_bytes).await {
        Ok(prepared) => prepared,
        Err(rejection) => return rejection,
    };

    // Second check, on freshly loaded state immediately before the write. A
    // body can stream for a long time; an attempt that lost its publication
    // authority meanwhile is rejected as the first check would reject it, and
    // nothing is written.
    let current = match scope.authorize(None).await? {
        CallbackResult::Ok(current) => current,
        rejected => return callback_result_response(without_payload(rejected)),
    };
    if current.object_path != authorized.object_path {
        return callback_result_response(CallbackResult::<()>::Conflict(
            CallbackError::attempt_id_mismatch(&current.attempt_id, &authorized.attempt_id),
        ));
    }

    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let response = match store_task_output(&storage, &current, prepared).await {
        CallbackResult::Ok(response) => response,
        rejected => return callback_result_response(without_payload(rejected)),
    };

    // Third check, after the write and metadata read and before the
    // descriptor leaves the API, with the stored object's descriptor as the
    // candidate (a succeeded attempt's bound publication may only be replayed
    // identically). If the attempt lost its publication authority while the
    // object was being stored, the descriptor is withheld and the caller gets
    // the same refusal. The stored object is then an orphan: no descriptor for
    // it was handed out, completion binds a key of this family only for the
    // attempt that owns it, and that attempt can no longer publish. Orphan
    // collection of `outputs/` is tracked in issue #532.
    match scope.authorize(Some(&response.publication)).await? {
        CallbackResult::Ok(still) if still.object_path == current.object_path => {}
        CallbackResult::Ok(still) => {
            return callback_result_response(CallbackResult::<()>::Conflict(
                CallbackError::attempt_id_mismatch(&still.attempt_id, &current.attempt_id),
            ));
        }
        rejected => return callback_result_response(without_payload(rejected)),
    }

    let status = if response.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(response)).into_response())
}

/// Response header carrying the lowercase hex SHA-256 of a served task input,
/// so a worker can check the bytes it received end to end.
pub const TASK_INPUT_CHECKSUM_HEADER: &str = "x-arco-input-checksum-sha256";

/// Media type of a served task input and of an uploaded task output.
const PARQUET_MEDIA_TYPE: &str = "application/vnd.apache.parquet";

struct PermittedInput {
    bytes: Bytes,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl AsRef<[u8]> for PermittedInput {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct TaskInputRouteError {
    #[serde(flatten)]
    callback: CallbackErrorResponse,
    /// Upstream task state when its output is not visible yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    upstream_state: Option<&'static str>,
}

fn task_input_error_response(error: TaskInputError) -> axum::response::Response {
    let status =
        StatusCode::from_u16(error.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let (body, upstream_state) = error.into_response_parts();
    let mut response = (
        status,
        Json(TaskInputRouteError {
            callback: callback_error_response(body),
            upstream_state,
        }),
    )
        .into_response();
    let retryable = matches!(
        status,
        StatusCode::CONFLICT | StatusCode::SERVICE_UNAVAILABLE
    );
    if retryable {
        response.headers_mut().insert(
            axum::http::header::RETRY_AFTER,
            HeaderValue::from_static("1"),
        );
    }
    response
}

/// Raw bytes of one verified upstream Parquet output.
#[derive(Debug, ToSchema)]
#[schema(value_type = String, format = Binary)]
pub struct TaskInputParquetBody(pub Vec<u8>);

/// Reads one upstream input of the task's current attempt.
///
/// Authenticated only by the task token and fenced to the current attempt like
/// the callbacks: the task must exist in the token's tenant and workspace
/// (404), the token must be for the current attempt (401), and that attempt
/// must be dispatched or running (409 otherwise). The run's accepted plan
/// binds `inputName`, the upstream asset's canonical key, to an upstream task
/// in the same run. Arco serves only owner-verified publications at the
/// upstream attempt's server-minted upload key,
/// after checking the stored object's version, size and SHA-256 against the
/// bound descriptor; the whole object is read and checked before the response
/// starts, so a storage error or mismatch never yields partial bytes. Each
/// API process serves a bounded number of reads and uploads at once. The
/// worker-pull pilot blocks this route with the legacy task callbacks.
#[utoipa::path(
    get,
    path = "/api/v1/tasks/{task_id}/inputs/{input_name}",
    params(
        ("task_id" = String, Path, description = "Opaque task ID from the dispatch envelope"),
        ("input_name" = String, Path, description = "Input name from the dispatch envelope's inputs: the upstream asset's canonical key"),
        ("attempt" = u32, Query, description = "Current one-indexed attempt number"),
        ("attemptId" = String, Query, description = "Current attempt identifier"),
    ),
    responses(
        (status = 200, description = "The upstream's verified Parquet output; the x-arco-input-checksum-sha256 header carries its SHA-256", body = inline(TaskInputParquetBody), content_type = "application/vnd.apache.parquet"),
        (status = 400, description = "Missing attempt identity", body = CallbackErrorResponse),
        (status = 401, description = "Invalid or missing task token", body = CallbackErrorResponse),
        (status = 404, description = "Task not found, or no input of this name is bound to it", body = CallbackErrorResponse),
        (status = 409, description = "Attempt conflict, or input_not_visible with upstreamState and Retry-After", body = inline(TaskInputRouteError)),
        (status = 413, description = "The upstream output exceeds the input read limit", body = CallbackErrorResponse),
        (status = 422, description = "Input not in this run, not published, or not at the server-minted upload key", body = CallbackErrorResponse),
        (status = 500, description = "input_integrity_mismatch: the verified publication did not match storage; non-retryable", body = CallbackErrorResponse),
        (status = 503, description = "input_capacity_exhausted or input_storage_unavailable; retry after Retry-After", body = CallbackErrorResponse),
    ),
    tag = "Worker Callbacks",
    security(("taskAuth" = []))
)]
pub(crate) async fn read_task_input_route(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    claims: Option<Extension<TaskTokenClaims>>,
    headers: HeaderMap,
    Path((task_id, input_name)): Path<(String, String)>,
    query: Result<Query<TaskInputReadQuery>, QueryRejection>,
) -> Result<axum::response::Response, ApiError> {
    let Some(token) = extract_bearer_token(&headers) else {
        return callback_result_response(CallbackResult::<()>::Unauthorized(
            CallbackError::invalid_token("missing bearer token"),
        ));
    };
    let Query(query) = match query {
        Ok(query) => query,
        Err(rejection) => {
            return callback_result_response(CallbackResult::<()>::BadRequest(
                CallbackError::invalid_argument(
                    "query",
                    &format!("attempt and attemptId are required: {rejection}"),
                ),
            ));
        }
    };
    tracing::info!(
        task_id = %task_id,
        input_name = %input_name,
        attempt = query.attempt,
        "Task input read"
    );

    let run_id_scope = match scoped_run_id_from_claims(claims.as_ref(), &task_id) {
        Ok(run_id_scope) => run_id_scope,
        Err(error) => {
            return callback_result_response(CallbackResult::<()>::Unauthorized(*error));
        }
    };

    let (callback_ctx, lookup) = match build_callback_dependencies(&ctx, &state, run_id_scope).await
    {
        Ok(dependencies) => dependencies,
        Err(error) if error.status().is_server_error() => {
            tracing::warn!("failed to load task input context");
            let refusal = TaskInputError::StorageUnavailable;
            refusal.record_refusal();
            return Ok(task_input_error_response(refusal));
        }
        Err(error) => return Err(error),
    };
    let authorized = match authorize_task_input_read(
        callback_ctx.token_validator.as_ref(),
        &task_id,
        &token,
        &query,
        &lookup,
    )
    .await
    {
        CallbackResult::Ok(authorized) => authorized,
        rejected => return callback_result_response(without_payload(rejected)),
    };

    // The binding and the upstream's verified descriptor come from the same
    // state the attempt was authorized on. A verified publication is
    // immutable, and the read below re-checks the object against it, so no
    // second state load is needed: a read leaves nothing behind for an
    // attempt that is superseded meanwhile.
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let resolved = match resolve_task_input(
        &storage,
        &lookup.state,
        &authorized,
        &input_name,
        state.config.task_input_max_bytes(),
    )
    .await
    {
        Ok(resolved) => resolved,
        Err(error) => return Ok(task_input_error_response(error)),
    };

    let Ok(permit) = state.task_transfer_permits().try_acquire_owned() else {
        let refusal =
            TaskInputError::CapacityExhausted(CallbackError::input_read_capacity_exhausted(
                state.config.task_output_max_concurrent_uploads(),
            ));
        refusal.record_refusal();
        return Ok(task_input_error_response(refusal));
    };

    let bytes = match read_task_input(&storage, &resolved).await {
        Ok(bytes) => bytes,
        Err(error) => return Ok(task_input_error_response(error)),
    };

    // Keep the permit while the HTTP transport still owns the buffered bytes.
    let body = Body::from(Bytes::from_owner(PermittedInput {
        bytes,
        _permit: permit,
    }));
    let mut response = (StatusCode::OK, body).into_response();
    let response_headers = response.headers_mut();
    response_headers.insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static(PARQUET_MEDIA_TYPE),
    );
    response_headers.insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    if let Ok(checksum) = HeaderValue::from_str(&resolved.publication.checksum_sha256) {
        response_headers.insert(
            HeaderName::from_static(TASK_INPUT_CHECKSUM_HEADER),
            checksum,
        );
    }
    Ok(response)
}

/// Owner-verified publication descriptor for one completed task attempt.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PublicationInspectionResponse {
    /// Run identifier.
    pub run_id: String,
    /// Semantic task key.
    pub task_key: String,
    /// Verified attempt number.
    pub attempt: u32,
    /// Verified attempt identifier.
    pub attempt_id: String,
    /// Immutable descriptor carrying owner verification evidence.
    pub publication: PublicationDescriptor,
}

fn publication_inspection_from_row(
    row: TaskRow,
) -> Result<PublicationInspectionResponse, ApiError> {
    if row.output_visibility_state != Some(OutputVisibilityState::Visible) {
        return Err(ApiError::conflict("publication is not owner verified"));
    }
    let publication = row
        .publication
        .filter(|publication| publication.owner_evidence.is_some())
        .ok_or_else(|| ApiError::conflict("publication owner evidence is unavailable"))?;
    let attempt_id = row
        .attempt_id
        .ok_or_else(|| ApiError::conflict("publication attempt identity is unavailable"))?;
    Ok(PublicationInspectionResponse {
        run_id: row.run_id,
        task_key: row.task_key,
        attempt: row.attempt,
        attempt_id,
        publication,
    })
}

/// Returns a publication only after owner verification for the authenticated task scope.
#[utoipa::path(
    get,
    path = "/api/v1/tasks/{task_id}/publication",
    params(("task_id" = String, Path, description = "Task ID")),
    responses(
        (status = 200, description = "Owner-verified publication", body = PublicationInspectionResponse),
        (status = 401, description = "Invalid or missing task token", body = ApiErrorBody),
        (status = 404, description = "Task or verified publication not found", body = ApiErrorBody),
        (status = 409, description = "Publication remains unverified or orchestration manifest pointer is missing", body = ApiErrorBody),
    ),
    tag = "Worker Callbacks",
    security(("taskAuth" = []))
)]
pub(crate) async fn inspect_publication(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    claims: Option<Extension<TaskTokenClaims>>,
    Path(task_id): Path<String>,
) -> Result<Json<PublicationInspectionResponse>, ApiError> {
    let run_id_scope = scoped_run_id_from_claims(claims.as_ref(), &task_id)
        .map_err(|error| ApiError::unauthorized(error.message))?;
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let lookup = ParquetTaskStateLookup::load(storage, run_id_scope, false).await?;
    let row = lookup
        .get_task_row(&task_id)
        .map_err(ApiError::bad_request)?
        .ok_or_else(|| ApiError::not_found("task not found"))?;

    if let Some(Extension(claims)) = claims
        && (claims.attempt != Some(row.attempt)
            || claims.attempt_id.as_deref() != row.attempt_id.as_deref())
    {
        return Err(ApiError::unauthorized("task attempt scope mismatch"));
    }
    Ok(Json(publication_inspection_from_row(row)?))
}

// ============================================================================
// Router
// ============================================================================

/// Creates the task callback routes.
pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/tasks/:task_id/started", post(task_started))
        .route("/tasks/:task_id/heartbeat", post(task_heartbeat))
        .route("/tasks/:task_id/completed", post(task_completed))
        .route("/tasks/:task_id/publication", get(inspect_publication))
        .route("/tasks/:task_id/output", put(upload_task_output))
        .route(
            "/tasks/:task_id/inputs/:input_name",
            get(read_task_input_route),
        )
        .route(TASK_LOG_ROUTE, post(upload_task_logs))
}

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::needless_pass_by_value,
    clippy::unreadable_literal
)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    use crate::config::Posture;
    use anyhow::Result;
    use arco_core::TaskTokenClaims;
    use arco_flow::orchestration::compactor::{RunRow, RunState as FoldRunState};
    use axum::body::Body as AxumBody;
    use axum::http::Request as AxumRequest;
    use axum::routing::get;
    use chrono::Utc;
    use jsonwebtoken::{Algorithm, EncodingKey, Header};
    use serde_json::Value;
    use tower::ServiceExt;

    const TEST_TASK_TOKEN_SECRET: &str = "test-task-token-secret-at-least-32-bytes";

    fn task_row(run_id: &str, task_key: &str) -> TaskRow {
        TaskRow {
            fold_capabilities: std::collections::BTreeSet::default(),
            materialization_code_version: None,
            materialization_event_id: None,
            held_output_visibility: Vec::new(),
            run_id: run_id.to_string(),
            task_key: task_key.to_string(),
            state: FoldTaskState::Running,
            attempt: 1,
            attempt_id: Some("att-1".to_string()),
            started_at: None,
            completed_at: None,
            error_message: None,
            deps_total: 0,
            deps_satisfied_count: 0,
            max_attempts: 3,
            heartbeat_timeout_sec: 300,
            last_heartbeat_at: None,
            ready_at: None,
            asset_key: Some("analytics.daily".to_string()),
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
            row_version: "01JTEST".to_string(),
        }
    }

    fn lookup_with_rows(rows: Vec<TaskRow>) -> ParquetTaskStateLookup {
        let mut state = FoldState::default();
        for row in rows {
            state
                .tasks
                .insert((row.run_id.clone(), row.task_key.clone()), row);
        }
        ParquetTaskStateLookup {
            state: Arc::new(state),
            run_id_scope: None,
            storage: None,
            manifest: None,
        }
    }

    #[tokio::test]
    async fn callback_receipt_requires_authoritative_projection_storage() {
        let lookup = lookup_with_rows(vec![]);
        let event = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskStarted {
                run_id: "run".into(),
                task_key: "task".into(),
                attempt: 1,
                attempt_id: "attempt".into(),
                worker_id: "worker".into(),
            },
        );
        assert!(lookup.callback_receipt("task", &event, true).await.is_err());

        let storage = ScopedStorage::new(
            Arc::new(arco_core::MemoryBackend::new()),
            "tenant",
            "workspace",
        )
        .expect("scope");
        MicroCompactor::provision_workspace(&storage)
            .await
            .expect("provision");
        let lookup = ParquetTaskStateLookup::load(storage.clone(), Some("run".into()), true)
            .await
            .expect("callback precheck");
        storage
            .delete(arco_flow::orchestration_manifest_pointer_path())
            .await
            .expect("remove pointer before receipt reload");
        assert!(matches!(
            lookup.callback_receipt("task", &event, true).await,
            Err(CallbackStorageError::MissingManifestPointer(message))
                if message == "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [])"
        ));
    }

    /// The selected receipt is this very event. Its attempt can still have a verdict
    /// that another callback published in the meantime.
    #[tokio::test]
    async fn receipt_of_the_same_event_reports_a_verdict_on_its_output() {
        use OutputVisibilityState::{Failed, Pending, Visible};
        use arco_flow::orchestration::compactor::fold::IdempotencyKeyRow;

        let event = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskCompletionRecorded {
                run_id: "run".into(),
                task_key: "task".into(),
                attempt: 1,
                attempt_id: "att-1".into(),
                worker_id: "worker".into(),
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
                output_visibility: None,
            },
        );
        for (visibility, judged) in [
            (None, false),
            (Some(Pending), false),
            (Some(Visible), true),
            (Some(Failed), true),
        ] {
            let mut row = task_row("run", "task");
            row.state = FoldTaskState::Succeeded;
            row.output_visibility_state = visibility;
            let mut state = FoldState::default();
            state.tasks.insert(("run".into(), "task".into()), row);
            state.idempotency_keys.insert(
                event.idempotency_key.clone(),
                IdempotencyKeyRow {
                    tenant_id: event.tenant_id.clone(),
                    workspace_id: event.workspace_id.clone(),
                    idempotency_key: event.idempotency_key.clone(),
                    event_id: event.event_id.clone(),
                    event_type: event.event_type.clone(),
                    recorded_at: event.timestamp,
                    row_version: event.event_id.clone(),
                },
            );
            let storage = ScopedStorage::new(
                Arc::new(arco_core::MemoryBackend::new()),
                "tenant",
                "workspace",
            )
            .expect("scope");
            let lookup = ParquetTaskStateLookup {
                state: Arc::new(state),
                run_id_scope: None,
                storage: Some(storage),
                manifest: None,
            };
            let receipt = lookup
                .callback_receipt("task", &event, false)
                .await
                .expect("receipt");
            assert_eq!(
                matches!(receipt, CallbackReceipt::AppliedWithVerdict),
                judged,
                "{visibility:?}"
            );
            assert_eq!(
                matches!(receipt, CallbackReceipt::Applied),
                !judged,
                "{visibility:?}"
            );
        }
    }

    #[test]
    fn heartbeat_capability_requires_the_selected_manifest_barrier() {
        use arco_flow::orchestration::compactor::{
            LEASE_EXPIRY_V1, MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES,
            MANIFEST_SCHEMA_VERSION_LEGACY, OrchestrationManifest,
        };
        let mut lookup = lookup_with_rows(vec![]);
        assert!(!lookup.supports_fold_capability(LEASE_EXPIRY_V1));
        let mut manifest = OrchestrationManifest::new("revision");
        manifest
            .fold_capabilities
            .insert(LEASE_EXPIRY_V1.to_string());
        lookup.manifest = Some(manifest.clone());
        assert!(!lookup.supports_fold_capability(LEASE_EXPIRY_V1));
        manifest.schema_version = MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES;
        manifest.fold_capability_base_schema_version = Some(MANIFEST_SCHEMA_VERSION_LEGACY);
        lookup.manifest = Some(manifest);
        assert!(lookup.supports_fold_capability(LEASE_EXPIRY_V1));
    }

    #[test]
    fn test_started_request_deserialization() {
        let json = r#"{
            "attempt": 1,
            "attemptId": "att-123",
            "workerId": "worker-abc",
            "traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            "startedAt": "2024-01-15T10:00:00Z"
        }"#;

        let request: TaskStartedRequest = serde_json::from_str(json).expect("deserialize");
        assert_eq!(request.attempt, 1);
        assert_eq!(request.attempt_id, "att-123");
        assert_eq!(request.worker_id, "worker-abc");
        assert_eq!(
            request.traceparent.as_deref(),
            Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
        );
        assert!(request.started_at.is_some());
    }

    #[test]
    fn test_heartbeat_request_deserialization() {
        let json = r#"{
            "attempt": 1,
            "attemptId": "att-123",
            "workerId": "worker-abc",
            "progressPct": 50,
            "message": "Processing batch 5 of 10"
        }"#;

        let request: HeartbeatRequest = serde_json::from_str(json).expect("deserialize");
        assert_eq!(request.attempt, 1);
        assert_eq!(request.progress_pct, Some(50));
        assert_eq!(
            request.message,
            Some("Processing batch 5 of 10".to_string())
        );
        assert!(request.traceparent.is_none());
    }

    #[test]
    fn test_completed_request_success() {
        let json = r#"{
            "attempt": 1,
            "attemptId": "att-123",
            "workerId": "worker-abc",
            "outcome": "SUCCEEDED",
            "output": {
                "materializationId": "mat-456",
                "rowCount": 1000,
                "byteSize": 52428800,
                "deltaTable": "analytics.daily",
                "deltaVersion": 17,
                "deltaPartition": "date=2025-01-15"
            }
        }"#;

        let request: TaskCompletedRequest = serde_json::from_str(json).expect("deserialize");
        assert_eq!(request.attempt, 1);
        assert!(matches!(request.outcome, WorkerOutcome::Succeeded));
        let output = request.output.expect("expected output");
        assert_eq!(output.delta_table.as_deref(), Some("analytics.daily"));
        assert_eq!(output.delta_version, Some(17));
        assert_eq!(output.delta_partition.as_deref(), Some("date=2025-01-15"));
        assert!(request.error.is_none());
        assert!(request.traceparent.is_none());
    }

    #[test]
    fn test_task_output_preserves_delta_lineage() {
        let output = TaskOutput {
            materialization_id: Some("mat-456".to_string()),
            row_count: Some(1000),
            byte_size: Some(52428800),
            output_path: Some("gs://bucket/path".to_string()),
            delta_table: Some("analytics.daily".to_string()),
            delta_version: Some(17),
            delta_partition: Some("date=2025-01-15".to_string()),
            output_visibility_state: Some(TaskOutputVisibilityState::Visible),
            published_at: Some(Utc::now()),
            publish_error: None,
            publication: None,
        };

        assert_eq!(output.delta_table.as_deref(), Some("analytics.daily"));
        assert_eq!(output.delta_version, Some(17));
        assert_eq!(output.delta_partition.as_deref(), Some("date=2025-01-15"));
        assert_eq!(
            output.output_visibility_state,
            Some(TaskOutputVisibilityState::Visible)
        );
    }

    #[test]
    fn publication_inspection_requires_visible_owner_evidence() {
        let mut row = task_row("run-1", "extract");
        let unverified = publication_inspection_from_row(row.clone()).unwrap_err();
        assert_eq!(unverified.into_response().status(), StatusCode::CONFLICT);

        row.output_visibility_state = Some(OutputVisibilityState::Visible);
        row.publication = Some(PublicationDescriptor {
            version: 1,
            manifest_id: format!("sha256:{}", "a".repeat(64)),
            object_path: "outputs/result.parquet".to_string(),
            object_version: "7".to_string(),
            checksum_sha256: "a".repeat(64),
            byte_size: 4,
            format: "parquet".to_string(),
            schema_ref: format!("sha256:{}#parquet-schema", "a".repeat(64)),
            owner_evidence: Some(PublicationOwnerEvidence {
                verified_at: Utc::now(),
                object_version: "7".to_string(),
                etag: Some("etag-7".to_string()),
            }),
        });

        let inspected = publication_inspection_from_row(row).expect("verified publication");
        assert_eq!(inspected.run_id, "run-1");
        assert_eq!(inspected.publication.object_version, "7");
    }

    #[tokio::test]
    async fn parquet_task_lookup_resolves_opaque_callback_task_id() -> Result<()> {
        let lookup = lookup_with_rows(vec![
            task_row("run-1", "extract"),
            task_row("run-2", "extract"),
        ]);
        let task_id = arco_worker_contract::callback_task_id("run-2", "extract");

        let state = lookup
            .get_task_state(&task_id)
            .await
            .expect("lookup")
            .expect("task state");

        assert_eq!(state.run_id, "run-2");
        assert_eq!(state.task_key, "extract");
        assert_eq!(state.attempt_id, "att-1");
        Ok(())
    }

    #[tokio::test]
    async fn parquet_task_lookup_accepts_unambiguous_legacy_task_key() -> Result<()> {
        let lookup = lookup_with_rows(vec![task_row("run-1", "extract")]);

        let state = lookup
            .get_task_state("extract")
            .await
            .expect("lookup")
            .expect("task state");

        assert_eq!(state.run_id, "run-1");
        assert_eq!(state.task_key, "extract");
        Ok(())
    }

    #[tokio::test]
    async fn parquet_task_lookup_rejects_ambiguous_legacy_task_key() -> Result<()> {
        let lookup = lookup_with_rows(vec![
            task_row("run-1", "extract"),
            task_row("run-2", "extract"),
        ]);

        let err = lookup
            .get_task_state("extract")
            .await
            .expect_err("ambiguous legacy task key");

        assert!(err.contains("task_id_ambiguous"));
        Ok(())
    }

    #[tokio::test]
    async fn task_callback_response_maps_ambiguous_legacy_task_id_to_bad_request() -> Result<()> {
        let response = callback_result_response(CallbackResult::<TaskStartedResponse>::BadRequest(
            CallbackError::task_id_ambiguous("extract"),
        ))
        .expect("callback response");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), 1024).await?;
        let payload: Value = serde_json::from_slice(&body)?;
        assert_eq!(payload["error"], "task_id_ambiguous");
        assert!(
            payload["message"]
                .as_str()
                .is_some_and(|message| message.contains("opaque taskId"))
        );
        Ok(())
    }

    #[test]
    fn test_completed_request_failure() {
        let json = r#"{
            "attempt": 1,
            "attemptId": "att-123",
            "workerId": "worker-abc",
            "outcome": "FAILED",
            "error": {
                "category": "USER_CODE",
                "message": "KeyError: 'missing_column'",
                "stackTrace": "Traceback...",
                "retryable": true
            }
        }"#;

        let request: TaskCompletedRequest = serde_json::from_str(json).expect("deserialize");
        assert!(matches!(request.outcome, WorkerOutcome::Failed));
        assert!(request.error.is_some());
        let error = request.error.unwrap();
        assert!(matches!(error.category, ErrorCategory::UserCode));
        assert_eq!(error.retryable, Some(true));
        assert!(request.traceparent.is_none());
    }

    #[test]
    fn test_extract_bearer_token() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer test-token-123".parse().unwrap());

        let token = extract_bearer_token(&headers);
        assert_eq!(token, Some("test-token-123".to_string()));
    }

    #[test]
    fn test_extract_bearer_token_missing() {
        let headers = HeaderMap::new();
        let token = extract_bearer_token(&headers);
        assert_eq!(token, None);
    }

    #[test]
    fn test_extract_bearer_token_wrong_scheme() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Basic dXNlcjpwYXNz".parse().unwrap());

        let token = extract_bearer_token(&headers);
        assert_eq!(token, None);
    }

    fn test_task_token_config() -> TaskTokenConfig {
        TaskTokenConfig {
            hs256_secret: TEST_TASK_TOKEN_SECRET.into(),
            issuer: None,
            audience: None,
            ttl_seconds: 900,
        }
    }

    fn encode_task_token_claims(claims: Value) -> String {
        jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(TEST_TASK_TOKEN_SECRET.as_bytes()),
        )
        .expect("token")
    }

    fn task_token_claims(task_id: &str, tenant_id: &str, workspace_id: &str) -> Value {
        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp() as usize;
        serde_json::json!({
            "taskId": task_id,
            "tenantId": tenant_id,
            "workspaceId": workspace_id,
            "runId": "run-1",
            "attempt": 1,
            "attemptId": "att-1",
            "exp": exp
        })
    }

    fn unscoped_task_token_claims(task_id: &str, tenant_id: &str, workspace_id: &str) -> Value {
        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp() as usize;
        serde_json::json!({
            "taskId": task_id,
            "tenantId": tenant_id,
            "workspaceId": workspace_id,
            "exp": exp
        })
    }

    #[tokio::test]
    async fn test_parquet_task_lookup_uses_run_id_scope_for_repeated_task_keys() {
        let mut state = FoldState::new();
        state.runs.insert(
            "run-a".to_string(),
            test_run_row("run-a", FoldRunState::Succeeded),
        );
        state.runs.insert(
            "run-b".to_string(),
            test_run_row("run-b", FoldRunState::Running),
        );
        state.tasks.insert(
            ("run-a".to_string(), "extract".to_string()),
            test_task_row("run-a", "extract", FoldTaskState::Succeeded, 1),
        );
        state.tasks.insert(
            ("run-b".to_string(), "extract".to_string()),
            test_task_row("run-b", "extract", FoldTaskState::Running, 2),
        );

        let unscoped_lookup = ParquetTaskStateLookup {
            state: Arc::new(state.clone()),
            run_id_scope: None,
            storage: None,
            manifest: None,
        };
        let ambiguous = unscoped_lookup
            .get_task_state("extract")
            .await
            .expect_err("legacy unscoped repeated task keys remain ambiguous");
        assert_eq!(ambiguous, "task_id_ambiguous: extract");

        let scoped_lookup = ParquetTaskStateLookup {
            state: Arc::new(state),
            run_id_scope: Some("run-b".to_string()),
            storage: None,
            manifest: None,
        };
        let task = scoped_lookup
            .get_task_state("extract")
            .await
            .expect("lookup")
            .expect("scoped task");

        assert_eq!(task.run_id, "run-b");
        assert_eq!(task.state, "RUNNING");
        assert_eq!(task.attempt, 2);
        assert_eq!(task.attempt_id, "attempt-run-b-extract-2");
    }

    #[test]
    fn test_jwt_task_token_validator_accepts_valid_token() {
        let config = TaskTokenConfig {
            hs256_secret: TEST_TASK_TOKEN_SECRET.into(),
            issuer: None,
            audience: None,
            ttl_seconds: 900,
        };

        let validator = JwtTaskTokenValidator::new(&config, "tenant-1", "workspace-1", false)
            .expect("validator");

        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp() as usize;
        let claims = serde_json::json!({
            "taskId": "task-123",
            "tenantId": "tenant-1",
            "workspaceId": "workspace-1",
            "runId": "run-1",
            "attempt": 1,
            "attemptId": "att-1",
            "exp": exp
        });
        let token = jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(TEST_TASK_TOKEN_SECRET.as_bytes()),
        )
        .expect("token");

        let result = tokio_test::block_on(
            validator.validate_task_token("task-123", "run-1", 1, "att-1", &token),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn test_jwt_task_token_validator_rejects_task_id_mismatch() {
        let config = TaskTokenConfig {
            hs256_secret: TEST_TASK_TOKEN_SECRET.into(),
            issuer: None,
            audience: None,
            ttl_seconds: 900,
        };

        let validator = JwtTaskTokenValidator::new(&config, "tenant-1", "workspace-1", false)
            .expect("validator");

        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp() as usize;
        let claims = serde_json::json!({
            "taskId": "task-123",
            "tenantId": "tenant-1",
            "workspaceId": "workspace-1",
            "runId": "run-1",
            "attempt": 1,
            "attemptId": "att-1",
            "exp": exp
        });
        let token = jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(TEST_TASK_TOKEN_SECRET.as_bytes()),
        )
        .expect("token");

        let result = tokio_test::block_on(
            validator.validate_task_token("task-999", "run-1", 1, "att-1", &token),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_jwt_task_token_validator_rejects_run_id_mismatch() {
        let config = test_task_token_config();
        let validator = JwtTaskTokenValidator::new(&config, "tenant-1", "workspace-1", false)
            .expect("validator");

        let mut claims = task_token_claims("task-123", "tenant-1", "workspace-1");
        claims["runId"] = serde_json::json!("run-1");
        claims["attempt"] = serde_json::json!(1);
        claims["attemptId"] = serde_json::json!("att-1");
        let token = encode_task_token_claims(claims);

        let result = tokio_test::block_on(
            validator.validate_task_token("task-123", "run-2", 1, "att-1", &token),
        );

        assert_eq!(result.expect_err("must reject"), "run_id_mismatch");
    }

    #[test]
    fn test_jwt_task_token_validator_rejects_attempt_mismatch() {
        let config = test_task_token_config();
        let validator = JwtTaskTokenValidator::new(&config, "tenant-1", "workspace-1", false)
            .expect("validator");

        let mut claims = task_token_claims("task-123", "tenant-1", "workspace-1");
        claims["runId"] = serde_json::json!("run-1");
        claims["attempt"] = serde_json::json!(2);
        claims["attemptId"] = serde_json::json!("att-1");
        let token = encode_task_token_claims(claims);

        let result = tokio_test::block_on(
            validator.validate_task_token("task-123", "run-1", 1, "att-1", &token),
        );

        assert_eq!(result.expect_err("must reject"), "attempt_mismatch");
    }

    #[test]
    fn test_jwt_task_token_validator_rejects_attempt_id_mismatch() {
        let config = test_task_token_config();
        let validator = JwtTaskTokenValidator::new(&config, "tenant-1", "workspace-1", false)
            .expect("validator");

        let mut claims = task_token_claims("task-123", "tenant-1", "workspace-1");
        claims["attemptId"] = serde_json::json!("att-2");
        let token = encode_task_token_claims(claims);

        let result = tokio_test::block_on(
            validator.validate_task_token("task-123", "run-1", 1, "att-1", &token),
        );

        assert_eq!(result.expect_err("must reject"), "attempt_id_mismatch");
    }

    #[test]
    fn test_jwt_task_token_validator_rejects_tenant_mismatch() {
        let config = test_task_token_config();
        let validator = JwtTaskTokenValidator::new(&config, "tenant-2", "workspace-1", false)
            .expect("validator");
        let token = encode_task_token_claims(unscoped_task_token_claims(
            "task-123",
            "tenant-1",
            "workspace-1",
        ));

        let result = tokio_test::block_on(
            validator.validate_task_token("task-123", "run-1", 1, "att-1", &token),
        );

        assert_eq!(result.expect_err("must reject"), "tenant_mismatch");
    }

    #[test]
    fn test_jwt_task_token_validator_rejects_workspace_mismatch() {
        let config = test_task_token_config();
        let validator = JwtTaskTokenValidator::new(&config, "tenant-1", "workspace-2", false)
            .expect("validator");
        let token =
            encode_task_token_claims(task_token_claims("task-123", "tenant-1", "workspace-1"));

        let result = tokio_test::block_on(
            validator.validate_task_token("task-123", "run-1", 1, "att-1", &token),
        );

        assert_eq!(result.expect_err("must reject"), "workspace_mismatch");
    }

    #[test]
    fn test_jwt_task_token_validator_rejects_legacy_token_without_scope_claims() {
        let config = test_task_token_config();
        let validator = JwtTaskTokenValidator::new(&config, "tenant-1", "workspace-1", false)
            .expect("validator");
        let token = encode_task_token_claims(unscoped_task_token_claims(
            "task-123",
            "tenant-1",
            "workspace-1",
        ));

        let result = tokio_test::block_on(
            validator.validate_task_token("task-123", "run-2", 9, "att-9", &token),
        );

        assert_eq!(result.expect_err("must reject"), "missing_scope_claims");
    }

    #[tokio::test]
    async fn test_task_auth_middleware_rejects_missing_token() -> Result<()> {
        let mut config = crate::config::Config {
            debug: false,
            ..Default::default()
        };
        config.task_token.hs256_secret = TEST_TASK_TOKEN_SECRET.into();
        let state = Arc::new(AppState::with_memory_storage(config));

        let app = Router::new()
            .route(
                "/api/v1/tasks/task-123/started",
                get(|_ctx: RequestContext| async { StatusCode::OK }),
            )
            .layer(axum::middleware::from_fn_with_state(
                Arc::clone(&state),
                task_auth_middleware,
            ))
            .with_state(state);

        let request = AxumRequest::builder()
            .uri("/api/v1/tasks/task-123/started")
            .body(AxumBody::empty())?;
        let response = app.oneshot(request).await?;

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        Ok(())
    }

    #[tokio::test]
    async fn test_task_auth_middleware_accepts_valid_token() -> Result<()> {
        let mut config = crate::config::Config {
            debug: false,
            ..Default::default()
        };
        config.task_token.hs256_secret = TEST_TASK_TOKEN_SECRET.into();
        let state = Arc::new(AppState::with_memory_storage(config));

        let app = Router::new()
            .route(
                "/api/v1/tasks/task-123/started",
                get(|ctx: RequestContext| async move {
                    Json(serde_json::json!({
                        "tenant": ctx.tenant,
                        "workspace": ctx.workspace,
                    }))
                }),
            )
            .layer(axum::middleware::from_fn_with_state(
                Arc::clone(&state),
                task_auth_middleware,
            ))
            .with_state(state);

        let token = jsonwebtoken::encode(
            &Header::default(),
            &TaskTokenClaims {
                task_id: "task-123".to_string(),
                tenant_id: "tenant-1".to_string(),
                workspace_id: "workspace-1".to_string(),
                run_id: None,
                attempt: None,
                attempt_id: None,
                exp: 2_000_000_000,
                nbf: None,
                iat: None,
                iss: None,
                aud: None,
            },
            &EncodingKey::from_secret(TEST_TASK_TOKEN_SECRET.as_bytes()),
        )?;

        let request = AxumRequest::builder()
            .uri("/api/v1/tasks/task-123/started")
            .header("authorization", format!("Bearer {token}"))
            .body(AxumBody::empty())?;
        let response = app.oneshot(request).await?;

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024).await?;
        let payload: Value = serde_json::from_slice(&body)?;
        assert_eq!(payload["tenant"], "tenant-1");
        assert_eq!(payload["workspace"], "workspace-1");
        Ok(())
    }

    #[tokio::test]
    async fn test_task_auth_middleware_accepts_debug_headers_in_dev() -> Result<()> {
        let config = crate::config::Config {
            debug: true,
            posture: Posture::Dev,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));

        let app = Router::new()
            .route(
                "/api/v1/tasks/task-123/started",
                get(|ctx: RequestContext| async move {
                    Json(serde_json::json!({
                        "tenant": ctx.tenant,
                        "workspace": ctx.workspace,
                    }))
                }),
            )
            .layer(axum::middleware::from_fn_with_state(
                Arc::clone(&state),
                task_auth_middleware,
            ))
            .with_state(state);

        let request = AxumRequest::builder()
            .uri("/api/v1/tasks/task-123/started")
            .header("authorization", "Bearer debug-token")
            .header("X-Tenant-Id", "tenant-1")
            .header("X-Workspace-Id", "workspace-1")
            .body(AxumBody::empty())?;
        let response = app.oneshot(request).await?;

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024).await?;
        let payload: Value = serde_json::from_slice(&body)?;
        assert_eq!(payload["tenant"], "tenant-1");
        assert_eq!(payload["workspace"], "workspace-1");
        Ok(())
    }

    #[tokio::test]
    async fn test_task_auth_middleware_rejects_debug_headers_outside_dev() -> Result<()> {
        let mut config = crate::config::Config {
            debug: true,
            posture: Posture::Private,
            ..Default::default()
        };
        config.task_token.hs256_secret = TEST_TASK_TOKEN_SECRET.into();
        let state = Arc::new(AppState::with_memory_storage(config));

        let app = Router::new()
            .route(
                "/api/v1/tasks/task-123/started",
                get(|_ctx: RequestContext| async { StatusCode::OK }),
            )
            .layer(axum::middleware::from_fn_with_state(
                Arc::clone(&state),
                task_auth_middleware,
            ))
            .with_state(state);

        let request = AxumRequest::builder()
            .uri("/api/v1/tasks/task-123/started")
            .header("authorization", "Bearer not-a-jwt")
            .header("X-Tenant-Id", "tenant-1")
            .header("X-Workspace-Id", "workspace-1")
            .body(AxumBody::empty())?;
        let response = app.oneshot(request).await?;

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        Ok(())
    }

    fn test_run_row(run_id: &str, state: FoldRunState) -> RunRow {
        let terminal = state.is_terminal();
        RunRow {
            fold_capabilities: std::collections::BTreeSet::default(),
            run_id: run_id.to_string(),
            plan_id: format!("plan-{run_id}"),
            state,
            run_key: None,
            labels: HashMap::new(),
            code_version: Some("v1".to_string()),
            cancel_requested: false,
            tasks_total: 1,
            tasks_completed: u32::from(terminal),
            tasks_succeeded: u32::from(state == FoldRunState::Succeeded),
            tasks_failed: u32::from(state == FoldRunState::Failed),
            tasks_skipped: 0,
            tasks_cancelled: u32::from(state == FoldRunState::Cancelled),
            triggered_at: Utc::now(),
            completed_at: terminal.then(Utc::now),
            row_version: format!("row-{run_id}"),
        }
    }

    fn test_task_row(run_id: &str, task_key: &str, state: FoldTaskState, attempt: u32) -> TaskRow {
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
            started_at: Some(Utc::now()),
            completed_at: terminal.then(Utc::now),
            error_message: None,
            deps_total: 0,
            deps_satisfied_count: 0,
            max_attempts: 3,
            heartbeat_timeout_sec: 300,
            last_heartbeat_at: Some(Utc::now()),
            ready_at: Some(Utc::now()),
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
            row_version: format!("row-{run_id}-{task_key}"),
        }
    }
}
