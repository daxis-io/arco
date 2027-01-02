//! Arco Flow orchestration micro-compactor service.
//!
//! Drains on `SIGTERM`/`SIGINT` (the repair automation loop finishes its
//! current pass first), serves `/ready`, and can expose `/metrics` on the
//! internal `ARCO_METRICS_ADDR` listener (see [`arco_flow::service`]).

use std::sync::Arc;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use chrono::Utc;
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use arco_core::lifecycle::{Lifecycle, Shutdown};
use arco_core::observability::{LogFormat, init_logging};
use arco_core::orchestration_compaction::{
    OrchestrationCompactRequest, OrchestrationCompactionResponse, OrchestrationRestoreCutRequest,
    OrchestrationSalvageRebuildRequest,
};
use arco_core::repair_backlog::RepairBacklogEntry;
use arco_core::{InternalOidcConfig, InternalOidcError, InternalOidcVerifier, ScopedStorage};
use arco_flow::error::{CONCURRENT_PUBLISH_CODE, Error, Result, WorkspaceRefusal};
use arco_flow::metrics::{
    record_orch_compactor_contract_rejection, record_orch_repair_automation_findings,
    record_orch_repair_automation_run, record_orch_repair_completion_latency,
    record_orch_repair_repeat, set_orch_repair_backlog,
};
use arco_flow::orchestration::compactor::{
    CompactionResult, MicroCompactor, OrchestrationReconciler, OrchestrationReconciliationReport,
    OrchestrationRepairResult, OrchestrationRepairScope,
};
use arco_flow::orchestration::flow_service::{LEASE_EXPIRY_REFRESH_HEADER, LeaseExpiryRefresh};
use arco_flow::service::{FlowService, arm_process_exit, lifecycle_from_env, serve_after_startup};
use arco_storage::from_bucket;

const REBUILD_MANIFEST_PREFIX: &str = "state/orchestration/rebuilds/";
const RETAINED_CUT_PREFIX: &str = "state/orchestration/recovery-cuts/";
const ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE_ENV: &str =
    "ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE";
const ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS_ENV: &str =
    "ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS";
const ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE_ENV: &str =
    "ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum RepairAutomationMode {
    #[default]
    Disabled,
    DryRun,
    Enforce,
}

impl RepairAutomationMode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::DryRun => "dry_run",
            Self::Enforce => "enforce",
        }
    }

    fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disabled" => Ok(Self::Disabled),
            "dry_run" => Ok(Self::DryRun),
            "enforce" => Ok(Self::Enforce),
            other => Err(Error::configuration(format!(
                "invalid {ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE_ENV}: expected disabled|dry_run|enforce, got {other}"
            ))),
        }
    }
}

#[derive(Clone, Debug)]
struct RepairAutomationConfig {
    mode: RepairAutomationMode,
    interval: Duration,
    scope: OrchestrationRepairScope,
    warn_implicit_disabled: bool,
}

impl Default for RepairAutomationConfig {
    fn default() -> Self {
        Self {
            // Zero idle requires explicit opt-in to the resident repair loop.
            mode: RepairAutomationMode::Disabled,
            interval: Duration::from_mins(5),
            scope: OrchestrationRepairScope::Full,
            warn_implicit_disabled: false,
        }
    }
}

impl RepairAutomationConfig {
    const fn should_spawn_loop(&self) -> bool {
        !matches!(self.mode, RepairAutomationMode::Disabled)
    }

    fn from_env() -> Result<Self> {
        let config = Self::from_env_reader(|key| std::env::var(key).ok())?;
        if config.warn_implicit_disabled {
            tracing::warn!(
                "ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS or ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE is set but ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE is unset; the repair loop is disabled"
            );
        }
        Ok(config)
    }

    fn from_env_reader<F>(mut read_env: F) -> Result<Self>
    where
        F: FnMut(&str) -> Option<String>,
    {
        let mut config = Self::default();
        let mode = read_env(ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE_ENV);
        let interval = read_env(ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS_ENV);
        let scope = read_env(ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE_ENV);
        config.warn_implicit_disabled = mode.is_none() && (interval.is_some() || scope.is_some());

        if let Some(raw) = mode {
            config.mode = RepairAutomationMode::parse(&raw)?;
        }
        if let Some(raw) = interval {
            let secs = raw.parse::<u64>().map_err(|_| {
                Error::configuration(format!(
                    "invalid {ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS_ENV}: expected u64 seconds"
                ))
            })?;
            config.interval = Duration::from_secs(secs.max(1));
        }
        if let Some(raw) = scope {
            config.scope = match raw.trim().to_ascii_lowercase().as_str() {
                "current_head_only" => OrchestrationRepairScope::CurrentHeadOnly,
                "full" => OrchestrationRepairScope::Full,
                other => {
                    return Err(Error::configuration(format!(
                        "invalid {ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE_ENV}: expected current_head_only|full, got {other}"
                    )));
                }
            };
        }

        Ok(config)
    }
}

type RepairBacklogState = RepairBacklogEntry;

#[derive(Clone)]
struct AppState {
    compactor: MicroCompactor,
    storage: ScopedStorage,
    repair_automation: RepairAutomationConfig,
    repair_backlog: Arc<Mutex<RepairBacklogState>>,
}

#[derive(Clone)]
struct InternalAuthState {
    verifier: Arc<InternalOidcVerifier>,
    enforce: bool,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

static PROMETHEUS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReconcileRequest {
    #[serde(default)]
    repair: bool,
    #[serde(default, alias = "repair_scope")]
    repair_scope: Option<OrchestrationRepairScope>,
}

impl ReconcileRequest {
    fn effective_repair_scope(&self) -> OrchestrationRepairScope {
        self.repair_scope.unwrap_or(OrchestrationRepairScope::Full)
    }
}

#[derive(Debug, Serialize)]
struct ReconcileResponse {
    report: OrchestrationReconciliationReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    repair_result: Option<OrchestrationRepairResult>,
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
    conflict_code: &'static str,
}

impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        let status = match &error {
            Error::MissingManifestPointer { .. }
            | Error::StaleFencingToken { .. }
            | Error::FencingLockUnavailable { .. }
            | Error::ConcurrentPublish
            | Error::ProtectedWorkspace { .. }
            | Error::WorkspaceRequiresRecreation { .. }
            | Error::ProtectedWorkspaceDamaged { .. }
            | Error::Core(arco_core::Error::PreconditionFailed { .. }) => StatusCode::CONFLICT,
            Error::Core(
                arco_core::Error::InvalidInput(_)
                | arco_core::Error::InvalidId { .. }
                | arco_core::Error::Validation { .. },
            ) => StatusCode::BAD_REQUEST,
            Error::Core(
                arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. },
            ) => StatusCode::NOT_FOUND,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self {
            status,
            message: error.to_string(),
            conflict_code: match error {
                Error::ConcurrentPublish => CONCURRENT_PUBLISH_CODE,
                _ => error
                    .workspace_refusal()
                    .map_or("CONFLICT", WorkspaceRefusal::code),
            },
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if self.status == StatusCode::CONFLICT {
            return arco_flow::service::flow_conflict_response_with_code(
                self.conflict_code,
                &self.message,
            );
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

#[allow(clippy::expect_used)]
fn init_metrics() -> PrometheusHandle {
    PROMETHEUS_HANDLE
        .get_or_init(|| {
            PrometheusBuilder::new()
                .install_recorder()
                .expect("install prometheus recorder for arco-flow-compactor")
        })
        .clone()
}

fn prometheus_handle() -> Option<PrometheusHandle> {
    PROMETHEUS_HANDLE.get().cloned()
}

async fn metrics_handler() -> impl IntoResponse {
    prometheus_handle().map_or_else(
        || {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                [("content-type", "text/plain; charset=utf-8")],
                "Metrics not initialized".to_string(),
            )
        },
        |handle| {
            (
                StatusCode::OK,
                [("content-type", "text/plain; charset=utf-8")],
                handle.render(),
            )
        },
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompactorEndpoint {
    Compact,
    Salvage,
    Restore,
}

impl CompactorEndpoint {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Compact => "compact",
            Self::Salvage => "salvage_rebuild",
            Self::Restore => "restore",
        }
    }

    const fn fenced_contract_message(self) -> &'static str {
        match self {
            Self::Compact => "compact requests must include fencing_token and lock_path",
            Self::Salvage => "salvage rebuild requests must include fencing_token and lock_path",
            Self::Restore => "restore requests must include fencing_token and lock_path",
        }
    }
}

fn parse_request<T>(
    endpoint: CompactorEndpoint,
    raw: serde_json::Value,
) -> std::result::Result<T, ApiError>
where
    T: DeserializeOwned,
{
    let request_id = request_id_from_raw(&raw).unwrap_or("");
    let has_legacy_epoch = raw.get("epoch").is_some();
    let has_fencing_token = raw.get("fencing_token").is_some();
    let has_lock_path = raw.get("lock_path").is_some();

    let rejection_reason = if has_legacy_epoch {
        Some("legacy_epoch_alias")
    } else {
        match (has_fencing_token, has_lock_path) {
            (false, false) => Some("missing_fencing_token_and_lock_path"),
            (false, true) => Some("missing_fencing_token"),
            (true, false) => Some("missing_lock_path"),
            (true, true) => None,
        }
    };

    if let Some(reason) = rejection_reason {
        record_orch_compactor_contract_rejection(endpoint.as_str(), reason);
        tracing::warn!(
            endpoint = endpoint.as_str(),
            request_id,
            reason,
            "rejecting removed orchestration compactor compatibility request shape"
        );
        let message = if reason == "legacy_epoch_alias" {
            format!(
                "{}; the legacy `epoch` alias is no longer accepted",
                endpoint.fenced_contract_message()
            )
        } else {
            endpoint.fenced_contract_message().to_string()
        };
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            message,
            conflict_code: "CONFLICT",
        });
    }

    let request = serde_json::from_value(raw).map_err(|error| ApiError {
        status: StatusCode::BAD_REQUEST,
        message: format!("invalid request body: {error}"),
        conflict_code: "CONFLICT",
    })?;

    Ok(request)
}

fn request_id_from_raw(raw: &serde_json::Value) -> Option<&str> {
    raw.get("request_id").and_then(serde_json::Value::as_str)
}

fn log_compactor_request(endpoint: CompactorEndpoint, request_id: Option<&str>) {
    tracing::info!(
        endpoint = endpoint.as_str(),
        request_id = request_id.unwrap_or(""),
        "received orchestration compactor request"
    );
}

async fn health_handler() -> StatusCode {
    StatusCode::OK
}

/// A failed lease expiry refresh. The response may quote stored state or a
/// provider, as it did before the header. `cause` never does, so it is what the
/// log gets.
struct RefreshFailure {
    code: LeaseExpiryRefresh,
    cause: &'static str,
    response: ApiError,
}

impl RefreshFailure {
    fn new(code: LeaseExpiryRefresh, error: Error) -> Self {
        Self {
            code,
            cause: error.log_safe_cause(),
            response: ApiError::from(error),
        }
    }
}

/// Answers with one bounded code in [`LEASE_EXPIRY_REFRESH_HEADER`]. Statuses and
/// bodies are the ones callers had before the header.
async fn refresh_fold_capability_handler(State(state): State<AppState>) -> Response {
    let (code, mut response) = match refresh_lease_expiry(&state).await {
        Ok(code) => {
            tracing::info!(code = code.as_str(), "lease expiry refresh finished");
            (code, StatusCode::NO_CONTENT.into_response())
        }
        Err(failure) => {
            tracing::warn!(
                code = failure.code.as_str(),
                cause = failure.cause,
                "lease expiry refresh failed"
            );
            (failure.code, failure.response.into_response())
        }
    };
    response.headers_mut().insert(
        LEASE_EXPIRY_REFRESH_HEADER,
        HeaderValue::from_static(code.as_str()),
    );
    response
}

async fn refresh_lease_expiry(
    state: &AppState,
) -> std::result::Result<LeaseExpiryRefresh, RefreshFailure> {
    use arco_flow::orchestration::compactor::{LEASE_EXPIRY_V1, manifest_supports};
    use arco_flow::orchestration::flow_service::publish_lease_expiry_marker;

    if !state.compactor.lease_expiry_fold_enabled() {
        return Ok(LeaseExpiryRefresh::Disabled);
    }

    let manifest = state
        .compactor
        .load_current_manifest_for_legacy_effects()
        .await
        .map_err(|error| RefreshFailure::new(LeaseExpiryRefresh::LoadFailed, error))?;
    if manifest.uses_worker_pull() {
        return Err(RefreshFailure {
            code: LeaseExpiryRefresh::WorkerPull,
            cause: "worker-pull workspace",
            response: ApiError {
                status: StatusCode::CONFLICT,
                message: "fold capability refresh is not supported for worker-pull workspaces"
                    .into(),
                conflict_code: "CONFLICT",
            },
        });
    }
    if manifest_supports(&manifest, LEASE_EXPIRY_V1) {
        return Ok(LeaseExpiryRefresh::AlreadySelected);
    }
    publish_lease_expiry_marker(&state.storage, &state.compactor)
        .await
        .map_err(|(code, error)| RefreshFailure::new(code, error))?;
    Ok(LeaseExpiryRefresh::Published)
}

async fn refresh_verified_output_handler(
    State(state): State<AppState>,
) -> std::result::Result<StatusCode, ApiError> {
    use arco_flow::orchestration::fold_capabilities::{
        DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1 as CAPABILITY, manifest_supports,
    };
    let manifest = state
        .compactor
        .load_current_manifest_for_legacy_effects()
        .await?;
    if manifest.uses_worker_pull() {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            message: "fold capability refresh is not supported for worker-pull workspaces".into(),
            conflict_code: "CONFLICT",
        });
    }
    if !manifest_supports(&manifest, CAPABILITY) {
        arco_flow::orchestration::flow_service::establish_fold_capability_barrier(
            &state.storage,
            &state.compactor,
            None,
            &[CAPABILITY.to_owned()].into(),
        )
        .await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn compact_handler(
    State(state): State<AppState>,
    Json(raw_request): Json<serde_json::Value>,
) -> std::result::Result<Json<OrchestrationCompactionResponse>, ApiError> {
    log_compactor_request(
        CompactorEndpoint::Compact,
        request_id_from_raw(&raw_request),
    );
    let request =
        parse_request::<OrchestrationCompactRequest>(CompactorEndpoint::Compact, raw_request)?;
    if let Some(capability) = arco_flow::orchestration::fold_capabilities::first_unsupported(
        &request.required_fold_capabilities,
    ) {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            message: format!(
                "compaction requires fold capability '{capability}', which this compactor does \
                 not implement"
            ),
            conflict_code: "CONFLICT",
        });
    }

    let CompactionResult {
        events_processed,
        delta_id,
        manifest_id,
        manifest_revision,
        pointer_version,
        visibility_status,
        repair_pending,
        published,
    } = state
        .compactor
        .compact_events_fenced_requiring(
            request.event_paths,
            &request.required_fold_capabilities.into_iter().collect(),
            request.fencing_token,
            &request.lock_path,
        )
        .await?;

    Ok(Json(OrchestrationCompactionResponse {
        events_processed,
        delta_id,
        manifest_id,
        manifest_revision,
        pointer_version,
        visibility_status: visibility_status.into(),
        repair_pending,
        published,
    }))
}

async fn salvage_rebuild_handler(
    State(state): State<AppState>,
    Json(raw_request): Json<serde_json::Value>,
) -> std::result::Result<Json<OrchestrationCompactionResponse>, ApiError> {
    log_compactor_request(
        CompactorEndpoint::Salvage,
        request_id_from_raw(&raw_request),
    );
    let request = parse_request::<OrchestrationSalvageRebuildRequest>(
        CompactorEndpoint::Salvage,
        raw_request,
    )?;
    if !is_valid_rebuild_manifest_path(&request.salvage_manifest_path) {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            message: format!(
                "invalid salvage_manifest_path: expected '{REBUILD_MANIFEST_PREFIX}*.json'"
            ),
            conflict_code: "CONFLICT",
        });
    }

    let CompactionResult {
        events_processed,
        delta_id,
        manifest_id,
        manifest_revision,
        pointer_version,
        visibility_status,
        repair_pending,
        published,
    } = state
        .compactor
        .salvage_from_ledger_manifest_path_fenced(
            &request.salvage_manifest_path,
            request.fencing_token,
            &request.lock_path,
        )
        .await?;

    Ok(Json(OrchestrationCompactionResponse {
        events_processed,
        delta_id,
        manifest_id,
        manifest_revision,
        pointer_version,
        visibility_status: visibility_status.into(),
        repair_pending,
        published,
    }))
}

async fn restore_handler(
    State(state): State<AppState>,
    Json(raw_request): Json<serde_json::Value>,
) -> std::result::Result<Json<OrchestrationCompactionResponse>, ApiError> {
    log_compactor_request(
        CompactorEndpoint::Restore,
        request_id_from_raw(&raw_request),
    );
    let request =
        parse_request::<OrchestrationRestoreCutRequest>(CompactorEndpoint::Restore, raw_request)?;
    if !is_valid_retained_cut_path(&request.retained_cut_path) {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            message: format!("invalid retained_cut_path: expected '{RETAINED_CUT_PREFIX}*.json'"),
            conflict_code: "CONFLICT",
        });
    }
    let cut = state
        .storage
        .get_raw(&request.retained_cut_path)
        .await
        .map_err(Error::from)?;
    let actual_digest = format!("sha256:{}", hex::encode(Sha256::digest(&cut)));
    if actual_digest != request.retained_cut_sha256 {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            message: "retained cut digest does not match the trusted recovery inventory".into(),
            conflict_code: "CONFLICT",
        });
    }
    let CompactionResult {
        events_processed,
        delta_id,
        manifest_id,
        manifest_revision,
        pointer_version,
        visibility_status,
        repair_pending,
        published,
    } = state
        .compactor
        .restore_selected_cut(
            &cut,
            request.expected_destination_pointer_version.as_deref(),
            request.fencing_token,
            &request.lock_path,
        )
        .await?;
    Ok(Json(OrchestrationCompactionResponse {
        events_processed,
        delta_id,
        manifest_id,
        manifest_revision,
        pointer_version,
        visibility_status: visibility_status.into(),
        repair_pending,
        published,
    }))
}

async fn export_handler(State(state): State<AppState>) -> std::result::Result<Response, ApiError> {
    let cut = state.compactor.export_selected_cut().await?;
    let digest = format!("sha256:{}", hex::encode(Sha256::digest(&cut)));
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/octet-stream")
        .header("x-arco-retained-cut-sha256", digest)
        .body(Body::from(cut))
        .map_err(|error| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!("failed to build retained-cut response: {error}"),
            conflict_code: "CONFLICT",
        })
}

async fn reconcile_handler(
    State(state): State<AppState>,
    Json(request): Json<ReconcileRequest>,
) -> std::result::Result<Json<ReconcileResponse>, ApiError> {
    let reconciler = OrchestrationReconciler::new(state.storage.clone());
    let report = reconciler.check().await?;
    let repair_result = if request.repair {
        Some(
            reconciler
                .repair_with_scope(&report, request.effective_repair_scope())
                .await?,
        )
    } else {
        None
    };

    Ok(Json(ReconcileResponse {
        report,
        repair_result,
    }))
}

const fn repair_scope_as_str(scope: OrchestrationRepairScope) -> &'static str {
    match scope {
        OrchestrationRepairScope::CurrentHeadOnly => "current_head_only",
        OrchestrationRepairScope::Full => "full",
    }
}

fn repairable_issue_count(
    report: &OrchestrationReconciliationReport,
    scope: OrchestrationRepairScope,
) -> u64 {
    let current_head = u64::from(report.current_head_legacy_manifest_issue.is_some());
    match scope {
        OrchestrationRepairScope::CurrentHeadOnly => current_head,
        OrchestrationRepairScope::Full => {
            current_head
                + u64::try_from(report.orphan_manifest_snapshots.len()).unwrap_or(u64::MAX)
                + u64::try_from(report.orphan_base_dirs.len()).unwrap_or(u64::MAX)
                + u64::try_from(report.orphan_l0_dirs.len()).unwrap_or(u64::MAX)
        }
    }
}

fn repair_backlog_fingerprint(
    report: &OrchestrationReconciliationReport,
    scope: OrchestrationRepairScope,
) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(issue) = report.current_head_legacy_manifest_issue {
        parts.push(format!("current_head:{issue:?}"));
    }
    if scope == OrchestrationRepairScope::Full {
        parts.extend(
            report
                .orphan_manifest_snapshots
                .iter()
                .map(|path| format!("manifest:{path}")),
        );
        parts.extend(
            report
                .orphan_base_dirs
                .iter()
                .map(|path| format!("base:{path}")),
        );
        parts.extend(
            report
                .orphan_l0_dirs
                .iter()
                .map(|path| format!("l0:{path}")),
        );
    }
    if parts.is_empty() {
        None
    } else {
        parts.sort();
        Some(parts.join("|"))
    }
}

async fn update_repair_backlog_metrics(
    state: &AppState,
    report: &OrchestrationReconciliationReport,
) {
    let findings = repairable_issue_count(report, state.repair_automation.scope);
    let fingerprint = repair_backlog_fingerprint(report, state.repair_automation.scope);
    let mode = state.repair_automation.mode.as_str();
    let scope = repair_scope_as_str(state.repair_automation.scope);

    let snapshot = {
        let mut backlog = state.repair_backlog.lock().await;
        backlog.update(findings, fingerprint, Utc::now())
    };
    if snapshot.repeated_finding {
        record_orch_repair_repeat(
            state.storage.tenant_id(),
            state.storage.workspace_id(),
            mode,
            scope,
        );
    }

    set_orch_repair_backlog(
        state.storage.tenant_id(),
        state.storage.workspace_id(),
        mode,
        scope,
        snapshot.count,
        snapshot.age_seconds,
    );
}

#[allow(clippy::cognitive_complexity)]
async fn run_repair_automation_once(state: &AppState) {
    if state.repair_automation.mode == RepairAutomationMode::Disabled {
        return;
    }

    let mode = state.repair_automation.mode.as_str();
    let scope = repair_scope_as_str(state.repair_automation.scope);
    let start = Instant::now();
    let reconciler = OrchestrationReconciler::new(state.storage.clone());

    let report = match reconciler.check().await {
        Ok(report) => report,
        Err(error) => {
            record_orch_repair_automation_run(mode, scope, "check_failed");
            tracing::error!(error = %error, "orchestration repair automation check failed");
            return;
        }
    };

    let findings = repairable_issue_count(&report, state.repair_automation.scope);
    record_orch_repair_automation_findings(mode, scope, findings);

    let status = match state.repair_automation.mode {
        RepairAutomationMode::DryRun => {
            update_repair_backlog_metrics(state, &report).await;
            if findings > 0 {
                "repair_needed"
            } else {
                "clean"
            }
        }
        RepairAutomationMode::Enforce => {
            if findings == 0 {
                update_repair_backlog_metrics(state, &report).await;
                "clean"
            } else {
                match reconciler
                    .repair_with_scope(&report, state.repair_automation.scope)
                    .await
                {
                    Ok(_) => match reconciler.check().await {
                        Ok(post_report) => {
                            let remaining =
                                repairable_issue_count(&post_report, state.repair_automation.scope);
                            update_repair_backlog_metrics(state, &post_report).await;
                            if remaining > 0 {
                                "repair_needed"
                            } else {
                                "repaired"
                            }
                        }
                        Err(error) => {
                            record_orch_repair_automation_run(mode, scope, "recheck_failed");
                            tracing::error!(
                                error = %error,
                                "orchestration repair automation recheck failed"
                            );
                            return;
                        }
                    },
                    Err(error) => {
                        update_repair_backlog_metrics(state, &report).await;
                        tracing::error!(
                            error = %error,
                            "orchestration repair automation enforcement failed"
                        );
                        "repair_failed"
                    }
                }
            }
        }
        RepairAutomationMode::Disabled => return,
    };

    record_orch_repair_completion_latency(mode, scope, start.elapsed().as_secs_f64());
    record_orch_repair_automation_run(mode, scope, status);
}

async fn run_repair_automation_loop(state: AppState, shutdown: Shutdown) {
    if state.repair_automation.mode == RepairAutomationMode::Disabled {
        return;
    }

    tracing::info!(
        mode = state.repair_automation.mode.as_str(),
        scope = repair_scope_as_str(state.repair_automation.scope),
        interval_secs = state.repair_automation.interval.as_secs(),
        "orchestration repair automation enabled"
    );

    let mut interval_timer = tokio::time::interval(state.repair_automation.interval);
    interval_timer.tick().await;

    loop {
        // Shutdown first: a tick that is ready at the same time must not
        // start another pass.
        tokio::select! {
            biased;
            () = shutdown.wait() => {
                tracing::info!("orchestration repair automation stopped for shutdown");
                return;
            }
            _ = interval_timer.tick() => {}
        }
        run_repair_automation_once(&state).await;
    }
}

fn start_repair_automation(state: &AppState, lifecycle: &Lifecycle) {
    if state.repair_automation.should_spawn_loop() {
        // Tracked by the lifecycle: the drain joins it after its current pass.
        drop(lifecycle.spawn_background(run_repair_automation_loop(
            state.clone(),
            lifecycle.shutdown().clone(),
        )));
    }
}

fn required_env(key: &str) -> Result<String> {
    std::env::var(key).map_err(|_| Error::configuration(format!("missing {key}")))
}

fn is_valid_rebuild_manifest_path(path: &str) -> bool {
    !path.is_empty()
        && path.starts_with(REBUILD_MANIFEST_PREFIX)
        && std::path::Path::new(path)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
}

fn is_valid_retained_cut_path(path: &str) -> bool {
    !path.is_empty()
        && path.starts_with(RETAINED_CUT_PREFIX)
        && std::path::Path::new(path)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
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

fn parse_bool_env(key: &str) -> bool {
    std::env::var(key).ok().is_some_and(|value| {
        value == "1" || value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("yes")
    })
}

fn load_tenant_secret() -> Result<Vec<u8>> {
    let require_secret = parse_bool_env("ARCO_REQUIRE_TENANT_SECRET");
    let raw = std::env::var("ARCO_TENANT_SECRET_B64").ok();
    let secret = raw.map_or_else(Vec::new, |value| {
        STANDARD.decode(value.as_bytes()).unwrap_or_else(|_| {
            tracing::warn!("invalid ARCO_TENANT_SECRET_B64; using empty secret");
            Vec::new()
        })
    });

    if secret.is_empty() {
        if require_secret {
            return Err(Error::configuration(
                "ARCO_TENANT_SECRET_B64 required when ARCO_REQUIRE_TENANT_SECRET=true",
            ));
        }
        if !cfg!(test) {
            tracing::warn!("ARCO_TENANT_SECRET_B64 not set; run_id HMAC uses empty secret");
        }
    }

    Ok(secret)
}

fn build_internal_auth() -> Result<Arc<InternalAuthState>> {
    let config = InternalOidcConfig::from_env().map_err(|e| Error::configuration(e.to_string()))?;
    build_internal_auth_from_config(config)
}

fn build_internal_auth_from_config(
    config: Option<InternalOidcConfig>,
) -> Result<Arc<InternalAuthState>> {
    let config = config.ok_or_else(|| {
        Error::configuration(
            "internal auth is required for /compact, /export, /legacy/salvage-rebuild, /restore, and /internal/reconcile; configure ARCO_INTERNAL_AUTH_ISSUER, ARCO_INTERNAL_AUTH_AUDIENCE, and an allowed principal",
        )
    })?;
    if !config.enforce {
        return Err(Error::configuration(
            "flow compactor internal auth must enforce failures; set ARCO_INTERNAL_AUTH_ENFORCE=true",
        ));
    }

    let enforce = config.enforce;
    let verifier =
        InternalOidcVerifier::new(config).map_err(|e| Error::configuration(e.to_string()))?;
    Ok(Arc::new(InternalAuthState {
        verifier: Arc::new(verifier),
        enforce,
    }))
}

async fn internal_auth_middleware(
    State(state): State<Arc<InternalAuthState>>,
    request: axum::http::Request<Body>,
    next: Next,
) -> Response {
    match state.verifier.verify_headers(request.headers()).await {
        Ok(_) => next.run(request).await,
        Err(err) => {
            if state.enforce {
                let message = match err {
                    InternalOidcError::MissingBearerToken => "missing bearer token".to_string(),
                    InternalOidcError::InvalidToken(reason) => format!("invalid token: {reason}"),
                    InternalOidcError::PrincipalNotAllowlisted => {
                        "principal not allowlisted".to_string()
                    }
                    InternalOidcError::JwksRefresh(reason) => {
                        format!("jwks refresh failed: {reason}")
                    }
                };
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(ErrorResponse { error: message }),
                )
                    .into_response();
            }

            tracing::warn!(error = %err, "internal auth check failed in report-only mode");
            next.run(request).await
        }
    }
}

fn build_router(state: AppState, internal_auth: Arc<InternalAuthState>) -> Router {
    let mutation_routes = Router::new()
        .route("/compact", post(compact_handler))
        .route(
            "/internal/refresh-fold-capability",
            post(refresh_fold_capability_handler),
        )
        .route(
            "/internal/refresh-verified-output",
            post(refresh_verified_output_handler),
        )
        .route("/legacy/salvage-rebuild", post(salvage_rebuild_handler))
        .route("/restore", post(restore_handler))
        .route("/export", post(export_handler))
        .route("/internal/reconcile", post(reconcile_handler))
        .route_layer(middleware::from_fn_with_state(
            internal_auth,
            internal_auth_middleware,
        ));

    Router::new()
        .route("/health", get(health_handler))
        .route("/metrics", get(metrics_handler))
        .merge(mutation_routes)
        .with_state(state)
}

#[tokio::main]
async fn main() -> Result<()> {
    init_logging(log_format_from_env());
    if let Some(action) = std::env::args_os().nth(1) {
        if action != "provision-workspace" || std::env::args_os().nth(3).is_some() {
            return Err(Error::configuration(
                "usage: arco_flow_compactor [provision-workspace [STORAGE_PREFIX]]",
            ));
        }
        let mut storage = configured_storage()?;
        if let Some(prefix) = std::env::args_os().nth(2) {
            storage = storage.with_storage_prefix(
                prefix
                    .to_str()
                    .ok_or_else(|| Error::configuration("invalid storage prefix"))?,
            )?;
        }
        return MicroCompactor::provision_workspace(&storage).await;
    }
    let lifecycle = lifecycle_from_env()?;
    let exit = arm_process_exit(&lifecycle)?;
    exit.finish(serve_after_startup(&lifecycle, async { start(&lifecycle) }).await)
}

fn configured_storage() -> Result<ScopedStorage> {
    Ok(ScopedStorage::new(
        from_bucket(&required_env("ARCO_STORAGE_BUCKET")?)?,
        required_env("ARCO_TENANT_ID")?,
        required_env("ARCO_WORKSPACE_ID")?,
    )?)
}

/// Builds the service from the environment; `serve_after_startup` abandons
/// it if a shutdown signal arrives first.
fn start(lifecycle: &Lifecycle) -> Result<FlowService> {
    let storage = configured_storage()?;
    let port = resolve_port()?;
    let tenant_secret = load_tenant_secret()?;
    let internal_auth = build_internal_auth()?;
    let repair_automation = RepairAutomationConfig::from_env()?;
    let metrics_handle = init_metrics();
    arco_flow::metrics::register_metrics();

    tracing::info!(
        request_contract = "fenced_only",
        repair_automation_mode = repair_automation.mode.as_str(),
        repair_automation_scope = repair_scope_as_str(repair_automation.scope),
        "loaded orchestration compactor production config"
    );

    let mut compactor = MicroCompactor::with_tenant_secret(storage.clone(), tenant_secret);
    if let Some(raw) = std::env::var_os("ARCO_FLOW_REPLAY_KEYS_B64") {
        let keys: Vec<String> =
            serde_json::from_str(raw.to_str().unwrap_or_default()).map_err(|_| {
                Error::configuration(
                    "ARCO_FLOW_REPLAY_KEYS_B64 must be a JSON array of base64 keys",
                )
            })?;
        for encoded in keys {
            let key = STANDARD
                .decode(encoded)
                .map_err(|_| Error::configuration("invalid base64 in ARCO_FLOW_REPLAY_KEYS_B64"))?;
            compactor = compactor.with_historical_replay_key(key);
        }
    }
    let state = AppState {
        compactor,
        storage,
        repair_automation,
        repair_backlog: Arc::new(Mutex::new(RepairBacklogState::default())),
    };

    start_repair_automation(&state, lifecycle);

    Ok(FlowService {
        name: "arco-flow-compactor",
        port,
        app: build_router(state, internal_auth),
        metrics: Some(metrics_handle),
    })
}

#[cfg(test)]
#[path = "arco_flow_compactor/lease_expiry_rollout_tests.rs"]
mod lease_expiry_rollout_tests;

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::iter_on_single_items)]
mod tests {
    use std::collections::BTreeSet;
    use std::io;
    use std::sync::Mutex;

    use super::*;
    use arco_core::Error as CoreError;
    use arco_core::WritePrecondition;
    use arco_core::lifecycle::LifecycleConfig;
    use arco_core::storage::MemoryBackend;
    use arco_flow::orchestration::compactor::manifest::{
        OrchestrationManifest, OrchestrationManifestPointer,
    };
    use axum::body::to_bytes;
    use axum::http::Request;
    use bytes::Bytes;
    use chrono::{Duration, Utc};
    use tower::util::ServiceExt;
    use tracing_subscriber::fmt::MakeWriter;

    #[derive(Clone)]
    struct SharedWriter {
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    impl SharedWriter {
        fn new(buffer: Arc<Mutex<Vec<u8>>>) -> Self {
            Self { buffer }
        }
    }

    struct BufferWriter {
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    impl io::Write for BufferWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.buffer
                .lock()
                .expect("buffer lock")
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for SharedWriter {
        type Writer = BufferWriter;

        fn make_writer(&'a self) -> Self::Writer {
            BufferWriter {
                buffer: Arc::clone(&self.buffer),
            }
        }
    }

    fn init_metrics() -> PrometheusHandle {
        super::init_metrics()
    }

    fn test_state() -> AppState {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");
        futures::executor::block_on(MicroCompactor::provision_workspace(&storage)).unwrap();
        test_state_with(storage)
    }

    pub fn test_state_with(storage: ScopedStorage) -> AppState {
        AppState {
            compactor: MicroCompactor::new(storage.clone()),
            storage,
            repair_automation: RepairAutomationConfig::default(),
            repair_backlog: Arc::new(tokio::sync::Mutex::new(RepairBacklogState::default())),
        }
    }

    pub fn test_internal_auth_state() -> Arc<InternalAuthState> {
        let config = InternalOidcConfig::hs256_for_tests(
            "https://accounts.google.com",
            "https://flow-compactor.internal",
            "test-secret",
            [String::from("svc-flow-compactor")]
                .into_iter()
                .collect::<BTreeSet<_>>(),
            BTreeSet::new(),
            true,
        );
        build_internal_auth_from_config(Some(config)).expect("test verifier")
    }

    fn test_report_only_internal_auth_state() -> Arc<InternalAuthState> {
        let config = InternalOidcConfig::hs256_for_tests(
            "https://accounts.google.com",
            "https://flow-compactor.internal",
            "test-secret",
            BTreeSet::from([String::from("svc-flow-compactor")]),
            BTreeSet::new(),
            false,
        );
        let verifier = InternalOidcVerifier::new(config).expect("test verifier");
        Arc::new(InternalAuthState {
            verifier: Arc::new(verifier),
            enforce: false,
        })
    }

    #[test]
    fn startup_rejects_missing_internal_auth_configuration() {
        let error = build_internal_auth_from_config(None)
            .err()
            .expect("flow compactor must not start without internal auth");
        assert!(error.to_string().contains("ARCO_INTERNAL_AUTH_ISSUER"));
    }

    #[test]
    fn startup_rejects_report_only_internal_auth() {
        let config = InternalOidcConfig::hs256_for_tests(
            "https://accounts.google.com",
            "https://flow-compactor.internal",
            "test-secret",
            BTreeSet::from([String::from("svc-flow-compactor")]),
            BTreeSet::new(),
            false,
        );
        let error = build_internal_auth_from_config(Some(config))
            .err()
            .expect("flow compactor must not start in report-only mode");
        assert!(
            error
                .to_string()
                .contains("ARCO_INTERNAL_AUTH_ENFORCE=true")
        );
    }

    async fn seed_orphaned_orchestration_manifest(state: &AppState) -> String {
        let current_manifest_path = "state/orchestration/manifests/00000000000000000001.json";
        let mut current_manifest = OrchestrationManifest::new("rev-current");
        current_manifest.manifest_id = "00000000000000000001".to_string();
        current_manifest.published_at = Utc::now() - Duration::minutes(30);

        state
            .storage
            .put_raw(
                current_manifest_path,
                Bytes::from(
                    serde_json::to_vec(&current_manifest).expect("serialize current manifest"),
                ),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("write current manifest");
        let pending = state
            .storage
            .head_raw("state/orchestration/manifest.pointer.json")
            .await
            .unwrap()
            .unwrap();
        let selected = state
            .storage
            .put_raw(
                "state/orchestration/manifest.pointer.json",
                Bytes::from(
                    serde_json::to_vec(&OrchestrationManifestPointer {
                        manifest_id: "00000000000000000001".to_string(),
                        manifest_path: current_manifest_path.to_string(),
                        epoch: 1,
                        parent_pointer_hash: None,
                        updated_at: Utc::now() - Duration::minutes(30),
                    })
                    .expect("serialize pointer"),
                ),
                WritePrecondition::MatchesVersion(pending.version),
            )
            .await
            .expect("write pointer");
        assert!(matches!(selected, arco_core::WriteResult::Success { .. }));
        state
            .storage
            .put_raw(
                arco_core::FlowPaths::orchestration_manifest_path(),
                Bytes::from(
                    serde_json::to_vec(&current_manifest).expect("serialize legacy manifest"),
                ),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("write legacy manifest");

        let orphan_manifest_path = "state/orchestration/manifests/00000000000000000002.json";
        state
            .storage
            .put_raw(
                orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("write orphan manifest");

        orphan_manifest_path.to_string()
    }

    #[test]
    fn compact_request_requires_fencing_token() {
        let raw = r#"{"event_paths":["ledger/orchestration/2025-01-15/evt_01.json"]}"#;
        let error =
            serde_json::from_str::<OrchestrationCompactRequest>(raw).expect_err("must reject");
        assert!(
            error.to_string().contains("fencing_token") || error.to_string().contains("lock_path"),
            "expected missing fenced field error, got {error}"
        );
    }

    #[test]
    fn compact_request_rejects_epoch_payload() {
        let raw = r#"{
            "event_paths":["ledger/orchestration/2025-01-15/evt_01.json"],
            "epoch":7
        }"#;
        let error =
            serde_json::from_str::<OrchestrationCompactRequest>(raw).expect_err("must reject");
        assert!(
            error.to_string().contains("epoch"),
            "expected legacy alias error, got {error}"
        );
    }

    #[test]
    fn salvage_request_requires_fencing_token() {
        let raw = r#"{"salvage_manifest_path":"state/orchestration/rebuilds/rebuild-01.json"}"#;
        let error = serde_json::from_str::<OrchestrationSalvageRebuildRequest>(raw)
            .expect_err("must reject");
        assert!(
            error.to_string().contains("fencing_token") || error.to_string().contains("lock_path"),
            "expected missing fenced field error, got {error}"
        );
    }

    #[test]
    fn salvage_request_rejects_epoch_payload() {
        let raw = r#"{
            "salvage_manifest_path":"state/orchestration/rebuilds/rebuild-01.json",
            "epoch":9
        }"#;
        let error = serde_json::from_str::<OrchestrationSalvageRebuildRequest>(raw)
            .expect_err("must reject");
        assert!(
            error.to_string().contains("epoch"),
            "expected legacy alias error, got {error}"
        );
    }

    #[test]
    fn rebuild_manifest_path_validator_accepts_expected_path() {
        assert!(is_valid_rebuild_manifest_path(
            "state/orchestration/rebuilds/rebuild-01.json"
        ));
    }

    #[test]
    fn rebuild_manifest_path_validator_rejects_invalid_paths() {
        assert!(!is_valid_rebuild_manifest_path(""));
        assert!(!is_valid_rebuild_manifest_path(
            "state/orchestration/manifest.pointer.json"
        ));
        assert!(!is_valid_rebuild_manifest_path(
            "state/orchestration/rebuilds/"
        ));
        assert!(!is_valid_rebuild_manifest_path(
            "state/orchestration/rebuilds/rebuild-01"
        ));
    }

    #[test]
    fn repair_automation_config_defaults_to_no_loop() {
        let config =
            RepairAutomationConfig::from_env_reader(|_| None).expect("default repair config");

        assert_eq!(
            config.mode,
            RepairAutomationMode::Disabled,
            "the default must not spawn the repair loop"
        );
        assert_eq!(config.interval, std::time::Duration::from_mins(5));
        assert_eq!(config.scope, OrchestrationRepairScope::Full);
        assert!(!config.should_spawn_loop());
    }

    #[test]
    fn repair_automation_config_parses_enforce_full_scope() {
        let config = RepairAutomationConfig::from_env_reader(|key| match key {
            "ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE" => Some("enforce".to_string()),
            "ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS" => Some("42".to_string()),
            "ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE" => Some("full".to_string()),
            _ => None,
        })
        .expect("parse repair automation config");

        assert_eq!(config.mode, RepairAutomationMode::Enforce);
        assert!(config.should_spawn_loop());
        assert_eq!(config.interval, std::time::Duration::from_secs(42));
        assert_eq!(config.scope, OrchestrationRepairScope::Full);
    }

    #[test]
    fn repair_automation_config_explicit_dry_run_spawns_loop() {
        let config = RepairAutomationConfig::from_env_reader(|key| {
            (key == "ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE").then(|| "dry_run".to_string())
        })
        .expect("parse repair automation config");
        assert_eq!(config.mode, RepairAutomationMode::DryRun);
        assert!(config.should_spawn_loop());
    }

    #[test]
    fn repair_automation_config_explicit_disabled_does_not_spawn_or_warn() {
        let config = RepairAutomationConfig::from_env_reader(|key| match key {
            ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE_ENV => Some("disabled".to_string()),
            ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE_ENV => Some("full".to_string()),
            _ => None,
        })
        .expect("parse repair automation config");
        assert!(!config.should_spawn_loop());
        assert!(!config.warn_implicit_disabled);
    }

    #[test]
    fn repair_automation_config_warns_only_for_implicit_disabled_with_loop_settings() {
        for key in [
            ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS_ENV,
            ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE_ENV,
        ] {
            let value = if key == ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE_ENV {
                "full"
            } else {
                "300"
            };
            let config = RepairAutomationConfig::from_env_reader(|name| {
                (name == key).then(|| value.to_string())
            })
            .expect("parse repair automation config");
            assert!(config.warn_implicit_disabled);
        }
        let config = RepairAutomationConfig::from_env_reader(|_| None).expect("default config");
        assert!(!config.warn_implicit_disabled);
        let config = RepairAutomationConfig::from_env_reader(|key| match key {
            ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE_ENV => Some("dry_run".to_string()),
            ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS_ENV => Some("300".to_string()),
            _ => None,
        })
        .expect("parse opted-in config");
        assert!(!config.warn_implicit_disabled);
    }

    #[test]
    fn api_error_maps_core_precondition_to_conflict() {
        let error = Error::Core(CoreError::PreconditionFailed {
            message: "manifest publish failed - concurrent write".to_string(),
        });
        let api_error = ApiError::from(error);
        assert_eq!(api_error.status, StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn lost_publish_race_is_a_conflict_with_its_own_code() {
        let response = ApiError::from(Error::ConcurrentPublish).into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let bytes = to_bytes(response.into_body(), 4096)
            .await
            .expect("read body");
        let body: serde_json::Value = serde_json::from_slice(&bytes).expect("parse body");
        assert_eq!(body["code"], CONCURRENT_PUBLISH_CODE);

        let storage = ApiError::from(Error::storage("disk unavailable"));
        assert_eq!(storage.status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn every_workspace_refusal_is_a_conflict_with_its_own_code() {
        for refusal in WorkspaceRefusal::ALL {
            let response = ApiError::from(refusal.received("refused".into())).into_response();
            assert_eq!(response.status(), StatusCode::CONFLICT);
            let bytes = to_bytes(response.into_body(), 4096)
                .await
                .expect("read body");
            let body: serde_json::Value = serde_json::from_slice(&bytes).expect("parse body");
            assert_eq!(body["code"], refusal.code());
            assert_eq!(body["message"], "refused");
        }
    }

    #[test]
    fn api_error_maps_core_invalid_input_to_bad_request() {
        let error = Error::Core(CoreError::InvalidInput("invalid lock_path".to_string()));
        let api_error = ApiError::from(error);
        assert_eq!(api_error.status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn api_error_maps_core_not_found_to_not_found() {
        let error = Error::Core(CoreError::NotFound("missing object".to_string()));
        let api_error = ApiError::from(error);
        assert_eq!(api_error.status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn reconcile_request_defaults_to_check_mode() {
        let request: ReconcileRequest = serde_json::from_str("{}").expect("default reconcile");
        assert!(!request.repair);
        assert_eq!(
            request.effective_repair_scope(),
            OrchestrationRepairScope::Full
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reconcile_endpoint_runs_on_authenticated_requests_with_default_config() {
        let state = test_state();
        let orphan = seed_orphaned_orchestration_manifest(&state).await;
        let lifecycle = Lifecycle::new(LifecycleConfig::default());
        start_repair_automation(&state, &lifecycle);
        tokio::task::yield_now().await;
        tokio::time::sleep(state.repair_automation.interval * 2).await;
        assert_eq!(
            *state.repair_backlog.lock().await,
            RepairBacklogState::default()
        );

        let router = build_router(state.clone(), test_internal_auth_state());
        for repair in [false, true] {
            let response = router
                .clone()
                .oneshot(
                    Request::post("/internal/reconcile")
                        .header("authorization", test_internal_authorization())
                        .header("content-type", "application/json")
                        .body(Body::from(
                            serde_json::json!({ "repair": repair }).to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), 8192).await.unwrap();
            let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                payload["report"]["orphan_manifest_snapshots"],
                serde_json::json!([&orphan])
            );
            if repair {
                assert_eq!(payload["repair_result"]["deferred_paths"], 1);
                assert_eq!(payload["repair_result"]["deleted_objects"], 0);
            } else {
                assert!(payload.get("repair_result").is_none());
            }
        }
        assert!(state.storage.head_raw(&orphan).await.unwrap().is_some());
        assert_eq!(
            *state.repair_backlog.lock().await,
            RepairBacklogState::default()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn repair_automation_only_runs_periodically_when_opted_in() {
        for mode in ["disabled", "dry_run", "enforce"] {
            let mut state = test_state();
            state.repair_automation = RepairAutomationConfig::from_env_reader(|key| match key {
                ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE_ENV => Some(mode.to_string()),
                ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS_ENV => Some("1".to_string()),
                _ => None,
            })
            .unwrap();
            let orphan = seed_orphaned_orchestration_manifest(&state).await;
            let lifecycle = Lifecycle::new(LifecycleConfig::default());
            start_repair_automation(&state, &lifecycle);

            tokio::task::yield_now().await;
            assert_eq!(
                *state.repair_backlog.lock().await,
                RepairBacklogState::default()
            );
            tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
            let backlog = state.repair_backlog.lock().await.clone();
            assert_eq!(
                backlog.refresh(Utc::now()).map(|snapshot| snapshot.count),
                (mode != "disabled").then_some(1),
                "{mode}"
            );
            assert!(state.storage.head_raw(&orphan).await.unwrap().is_some());
            state.storage.delete(&orphan).await.unwrap();
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            assert_eq!(
                *state.repair_backlog.lock().await,
                RepairBacklogState::default()
            );
            lifecycle.shutdown().trigger();
        }
    }

    #[tokio::test]
    async fn metrics_endpoint_serves_prometheus_text() {
        init_metrics();
        arco_flow::metrics::register_metrics();
        record_orch_compactor_contract_rejection("compact", "legacy_epoch_alias");
        let router = build_router(test_state(), test_report_only_internal_auth_state());
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read metrics body");
        let rendered = String::from_utf8(body.to_vec()).expect("metrics utf8");
        assert!(
            rendered.contains("arco_flow_orch_compactor_request_contract_rejections_total"),
            "expected prometheus output, got {rendered}"
        );
        assert!(
            rendered.contains(
                "arco_flow_orch_compactor_request_contract_rejections_total{endpoint=\"compact\",reason=\"legacy_epoch_alias\"}"
            ),
            "expected emitted sample in metrics output, got {rendered}"
        );
    }

    #[tokio::test]
    async fn reconcile_endpoint_accepts_camel_case_full_scope() {
        let state = test_state();
        let orphan_manifest_path = seed_orphaned_orchestration_manifest(&state).await;
        let router = build_router(state.clone(), test_report_only_internal_auth_state());

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/internal/reconcile")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"repair":true,"repairScope":"full"}"#.to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read reconcile body");
        let payload: serde_json::Value =
            serde_json::from_slice(&body).expect("deserialize reconcile body");
        assert_eq!(payload["repair_result"]["deferred_paths"], 1);
        assert_eq!(payload["repair_result"]["skipped_paths"], 0);
        assert!(
            state
                .storage
                .head_raw(&orphan_manifest_path)
                .await
                .expect("head orphan manifest")
                .is_some(),
            "fresh full-scope reports should still defer generic cleanup until the delete quarantine expires"
        );
    }

    #[tokio::test]
    async fn reconcile_endpoint_requires_auth_when_internal_auth_enforced() {
        let router = build_router(test_state(), test_internal_auth_state());
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/internal/reconcile")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"repair":false}"#.to_string()))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    pub fn test_internal_authorization() -> String {
        let token = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &serde_json::json!({
                "sub": "svc-flow-compactor",
                "iss": "https://accounts.google.com",
                "aud": "https://flow-compactor.internal",
                "exp": (Utc::now() + Duration::minutes(5)).timestamp(),
            }),
            &jsonwebtoken::EncodingKey::from_secret(b"test-secret"),
        )
        .expect("sign internal token");
        format!("Bearer {token}")
    }

    pub fn refresh_request(authenticated: bool) -> Request<Body> {
        let mut request = Request::post("/internal/refresh-fold-capability");
        if authenticated {
            request = request.header("authorization", test_internal_authorization());
        }
        request.body(Body::empty()).expect("refresh request")
    }

    async fn assert_refresh_lock_absent(state: &AppState) {
        assert!(
            state
                .storage
                .backend()
                .head(arco_flow::orchestration_compaction_lock_path())
                .await
                .expect("read lock metadata")
                .is_none()
        );
    }

    #[tokio::test]
    async fn refresh_route_authenticates_and_honors_compactor_flag() {
        use arco_flow::orchestration::compactor::{LEASE_EXPIRY_V1, manifest_supports};

        let mut off = test_state();
        off.compactor = off.compactor.with_lease_expiry_fold_support(false);
        let _ = off
            .storage
            .put_raw(
                arco_core::FlowPaths::orchestration_manifest_path(),
                Bytes::from_static(b"not a manifest"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("seed unreadable manifest");
        let router = build_router(off.clone(), test_internal_auth_state());
        assert_eq!(
            router
                .clone()
                .oneshot(refresh_request(false))
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            router
                .oneshot(refresh_request(true))
                .await
                .unwrap()
                .status(),
            StatusCode::NO_CONTENT
        );
        assert_refresh_lock_absent(&off).await;

        let mut on = test_state();
        on.compactor = on.compactor.with_lease_expiry_fold_support(true);
        let router = build_router(on.clone(), test_internal_auth_state());
        assert_eq!(
            router
                .oneshot(refresh_request(true))
                .await
                .unwrap()
                .status(),
            StatusCode::NO_CONTENT
        );
        let (manifest, _) = on.compactor.load_state().await.expect("published manifest");
        assert!(manifest_supports(&manifest, LEASE_EXPIRY_V1));
        assert!(manifest.epoch > 0);
    }

    #[tokio::test]
    async fn verified_output_refresh_publishes_once_under_the_compactors_fence() {
        use arco_flow::orchestration::fold_capabilities::{
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1, manifest_supports,
        };
        let state = test_state();
        let router = build_router(state.clone(), test_internal_auth_state());
        for authenticated in [false, true, true] {
            let mut request = refresh_request(authenticated);
            *request.uri_mut() = "/internal/refresh-verified-output".parse().unwrap();
            let status = router.clone().oneshot(request).await.unwrap().status();
            if !authenticated {
                assert_eq!(status, StatusCode::UNAUTHORIZED);
                assert_refresh_lock_absent(&state).await;
                continue;
            }
            assert_eq!(status, StatusCode::NO_CONTENT);
            let manifest = state.compactor.visible_manifest().await.unwrap().unwrap();
            assert!(manifest_supports(
                &manifest,
                DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
            ));
            assert_eq!(manifest.epoch, 1);
        }
    }

    /// B2 (review r4): the generic fenced `/compact` route cannot first enable
    /// `lease_expiry.v1` while `ARCO_FLOW_LEASE_EXPIRY_FOLD_READY` is off, and
    /// it keeps a marker that a ready compactor already published.
    #[tokio::test]
    async fn compact_route_enables_lease_expiry_only_on_a_ready_compactor() {
        use arco_core::lock::{DEFAULT_LOCK_TTL, DistributedLock};
        use arco_flow::orchestration::compactor::{LEASE_EXPIRY_V1, manifest_supports};
        use arco_flow::orchestration_compaction_lock_path;

        let mut off = test_state();
        off.compactor = off.compactor.with_lease_expiry_fold_support(false);
        off.compactor
            .compact_events(Vec::new())
            .await
            .expect("initial manifest");
        let router = build_router(off.clone(), test_report_only_internal_auth_state());
        let lock = DistributedLock::new(
            off.storage.backend().clone(),
            orchestration_compaction_lock_path(),
        );
        let fenced_lease_request = |fence: u64| {
            Request::builder()
                .method("POST")
                .uri("/compact")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "event_paths": [],
                        "fencing_token": fence,
                        "lock_path": orchestration_compaction_lock_path(),
                        "required_fold_capabilities": [LEASE_EXPIRY_V1],
                    })
                    .to_string(),
                ))
                .expect("request build failed")
        };

        let guard = lock.acquire(DEFAULT_LOCK_TTL, 10).await.expect("lock");
        let response = router
            .clone()
            .oneshot(fenced_lease_request(guard.fencing_token().sequence()))
            .await
            .expect("request failed");
        guard.release().await.expect("release");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&body);
        assert!(
            body.contains(LEASE_EXPIRY_V1) && body.contains("not ready"),
            "{body}"
        );
        let (manifest, _) = off.compactor.load_state().await.expect("manifest");
        assert!(!manifest_supports(&manifest, LEASE_EXPIRY_V1));

        // A ready compactor publishes the marker; the readiness-off route keeps it.
        MicroCompactor::new(off.storage.clone())
            .with_lease_expiry_fold_support(true)
            .compact_events(Vec::new())
            .await
            .expect("ready compactor publishes the marker");
        let guard = lock.acquire(DEFAULT_LOCK_TTL, 10).await.expect("lock");
        let response = router
            .oneshot(fenced_lease_request(guard.fencing_token().sequence()))
            .await
            .expect("request failed");
        guard.release().await.expect("release");
        assert_eq!(response.status(), StatusCode::OK);
        let (manifest, _) = off.compactor.load_state().await.expect("manifest");
        assert!(manifest_supports(&manifest, LEASE_EXPIRY_V1));
    }

    #[tokio::test]
    async fn refresh_route_refuses_worker_pull_before_taking_lock() {
        use arco_flow::orchestration::compactor::manifest::{
            MANIFEST_SCHEMA_VERSION_WORKER_PULL, TableArtifact,
        };

        let mut state = test_state();
        state.compactor = state.compactor.with_lease_expiry_fold_support(true);
        let mut manifest = OrchestrationManifest::new("worker-pull");
        manifest.schema_version = MANIFEST_SCHEMA_VERSION_WORKER_PULL;
        manifest.base_snapshot.snapshot_id = Some("missing-snapshot".into());
        manifest.base_snapshot.tables.runs = Some(TableArtifact::legacy(
            "state/orchestration/missing/runs.parquet",
        ));
        let mut fixture = serde_json::to_value(manifest).unwrap();
        fixture["worker_pull"] = serde_json::json!({
            "config_id": "test",
            "permits": [],
            "last_generation": 0,
            "accepted_runs": {},
            "receipts": {},
            "events": [],
        });
        let _ = state
            .storage
            .put_raw(
                arco_core::FlowPaths::orchestration_manifest_path(),
                Bytes::from(serde_json::to_vec(&fixture).unwrap()),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("seed worker-pull manifest");
        let router = build_router(state.clone(), test_internal_auth_state());
        let response = router.oneshot(refresh_request(true)).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        // The retired root manifest cannot select worker pull, so the load fails.
        assert_eq!(
            response.headers()[LEASE_EXPIRY_REFRESH_HEADER],
            LeaseExpiryRefresh::LoadFailed.as_str()
        );
        assert_refresh_lock_absent(&state).await;
    }

    #[tokio::test]
    async fn export_and_destructive_reconcile_expose_the_missing_pointer() {
        let state = test_state();
        let snapshot = "state/orchestration/manifests/00000000000000000001.json";
        state
            .storage
            .put_raw(
                snapshot,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        state
            .storage
            .delete(arco_flow::orchestration_manifest_pointer_path())
            .await
            .unwrap();
        let router = build_router(state, test_internal_auth_state());
        for (path, body, status) in [
            ("/export", "", StatusCode::CONFLICT),
            (
                "/internal/reconcile",
                r#"{"repair":true}"#,
                StatusCode::CONFLICT,
            ),
            ("/internal/reconcile", r#"{"repair":false}"#, StatusCode::OK),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::post(path)
                        .header("authorization", test_internal_authorization())
                        .header("content-type", "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), status, "{path}: {body}");
            let bytes = to_bytes(response.into_body(), 8192).await.unwrap();
            let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            if status == StatusCode::CONFLICT {
                assert_eq!(body["code"], "CONFLICT");
                assert_eq!(
                    body["message"],
                    format!(
                        "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [{snapshot:?}])"
                    ),
                );
            } else {
                assert_eq!(
                    body["report"]["orphan_manifest_snapshots"],
                    serde_json::json!([snapshot])
                );
            }
        }
    }

    #[tokio::test]
    async fn compact_endpoint_requires_auth_when_internal_auth_enforced() {
        let router = build_router(test_state(), test_internal_auth_state());
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/compact")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"event_paths":[],"fencing_token":7,"lock_path":"locks/orchestration.compaction.lock.json"}"#
                            .to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn rebuild_endpoint_requires_auth_when_internal_auth_enforced() {
        let router = build_router(test_state(), test_internal_auth_state());
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/legacy/salvage-rebuild")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"salvage_manifest_path":"state/orchestration/rebuilds/rebuild-01.json","fencing_token":7,"lock_path":"locks/orchestration.compaction.lock.json"}"#
                            .to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn export_endpoint_requires_auth_when_internal_auth_enforced() {
        let router = build_router(test_state(), test_internal_auth_state());
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/export")
                    .body(Body::empty())
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn restore_request_requires_digest_and_fence() {
        let router = build_router(test_state(), test_report_only_internal_auth_state());
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/restore")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"retained_cut_path":"state/orchestration/recovery-cuts/cut.json"}"#
                            .to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn restore_rejects_cut_when_inventory_digest_differs() {
        let state = test_state();
        state
            .storage
            .put_raw(
                "state/orchestration/recovery-cuts/cut.json",
                Bytes::from_static(b"sealed-cut"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("seed retained cut");
        let router = build_router(state, test_report_only_internal_auth_state());
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/restore")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"retained_cut_path":"state/orchestration/recovery-cuts/cut.json","retained_cut_sha256":"sha256:wrong","fencing_token":9,"lock_path":"locks/orchestration.compaction.lock.json"}"#
                            .to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[derive(Default)]
    struct DeletePointerAfterHead(MemoryBackend);

    #[async_trait::async_trait]
    impl arco_core::storage::StorageBackend for DeletePointerAfterHead {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.0.get(path).await
        }

        async fn get_range(
            &self,
            path: &str,
            range: std::ops::Range<u64>,
        ) -> arco_core::Result<Bytes> {
            self.0.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            condition: WritePrecondition,
        ) -> arco_core::Result<arco_core::WriteResult> {
            self.0.put(path, data, condition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.0.delete(path).await
        }

        async fn list(
            &self,
            prefix: &str,
        ) -> arco_core::Result<Vec<arco_core::storage::ObjectMeta>> {
            self.0.list(prefix).await
        }

        async fn head(
            &self,
            path: &str,
        ) -> arco_core::Result<Option<arco_core::storage::ObjectMeta>> {
            let observed = self.0.head(path).await?;
            if observed.is_some()
                && path.ends_with(arco_flow::orchestration_manifest_pointer_path())
            {
                self.0.delete(path).await?;
            }
            Ok(observed)
        }

        async fn signed_url(
            &self,
            path: &str,
            expiry: std::time::Duration,
        ) -> arco_core::Result<String> {
            self.0.signed_url(path, expiry).await
        }
    }

    async fn post_restore_cut(storage: &ScopedStorage) -> (StatusCode, serde_json::Value) {
        post_edited_restore_cut(storage, |_| {}).await
    }

    async fn post_edited_restore_cut(
        storage: &ScopedStorage,
        edit: impl FnOnce(&mut serde_json::Value),
    ) -> (StatusCode, serde_json::Value) {
        use arco_core::lock::{DEFAULT_LOCK_TTL, DistributedLock};
        use arco_flow::orchestration::events::{
            OrchestrationEvent, OrchestrationEventData, TriggerInfo,
        };
        use arco_flow::orchestration::ledger::LedgerWriter;
        use arco_flow::orchestration_compaction_lock_path;

        let source = test_state();
        let event = OrchestrationEvent::new(
            "acme",
            "prod",
            OrchestrationEventData::RunTriggered {
                run_id: "restored-run".into(),
                plan_id: "restored-plan".into(),
                trigger: TriggerInfo::Manual {
                    user_id: "restore-test".into(),
                },
                root_assets: vec![],
                run_key: None,
                labels: std::collections::HashMap::new(),
                code_version: None,
            },
        );
        let ledger = LedgerWriter::new(source.storage);
        let event_path = LedgerWriter::event_path(&event);
        ledger.append(event).await.unwrap();
        source
            .compactor
            .compact_events(vec![event_path])
            .await
            .unwrap();
        let cut = source.compactor.export_selected_cut().await.unwrap();
        let mut cut: serde_json::Value = serde_json::from_slice(&cut).unwrap();
        edit(&mut cut);
        let cut = Bytes::from(serde_json::to_vec(&cut).unwrap());
        let digest = format!("sha256:{}", hex::encode(Sha256::digest(&cut)));
        let cut_path = "state/orchestration/recovery-cuts/fixture.json";
        storage
            .put_raw(cut_path, cut, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        let lock_path = orchestration_compaction_lock_path();
        let lock = DistributedLock::new(storage.backend().clone(), lock_path);
        let guard = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
        let destination = AppState {
            compactor: MicroCompactor::new(storage.clone()),
            storage: storage.clone(),
            repair_automation: RepairAutomationConfig::default(),
            repair_backlog: Arc::new(tokio::sync::Mutex::new(RepairBacklogState::default())),
        };
        let response = build_router(destination, test_report_only_internal_auth_state())
            .oneshot(
                Request::post("/restore")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "retained_cut_path": cut_path,
                            "retained_cut_sha256": digest,
                            "fencing_token": guard.fencing_token().sequence(),
                            "lock_path": lock_path,
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        guard.release().await.unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 8192).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn restore_reports_pointer_loss_between_head_and_read() {
        let storage =
            ScopedStorage::new(Arc::new(DeletePointerAfterHead::default()), "acme", "prod")
                .unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let (status, body) = post_restore_cut(&storage).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "CONFLICT");
        assert_eq!(
            body["message"],
            "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [])"
        );
        assert!(matches!(
            storage
                .get_raw(arco_flow::orchestration_manifest_pointer_path())
                .await,
            Err(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. })
        ));
    }

    fn assert_protected_conflict(status: StatusCode, body: &serde_json::Value) {
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], arco_flow::error::PROTECTED_WORKSPACE_CODE);
        assert_eq!(
            body["message"],
            "this build does not support protected orchestration workspaces: refused its manifest"
        );
    }

    #[tokio::test]
    async fn restore_of_a_cut_with_a_protected_manifest_is_a_conflict() {
        use base64::{Engine as _, engine::general_purpose::STANDARD};

        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "prod").unwrap();
        let (status, body) = post_edited_restore_cut(&storage, |cut| {
            let decode = |text: &serde_json::Value| -> serde_json::Value {
                serde_json::from_slice(&STANDARD.decode(text.as_str().unwrap()).unwrap()).unwrap()
            };
            let pointer = decode(&cut["pointer"]);
            let path = pointer["manifest_path"].as_str().unwrap();
            let mut manifest = decode(&cut["objects"][path]);
            manifest["protected_origin_id"] = "01ARZ3NDEKTSV4RRFFQ69G5FAV".into();
            cut["objects"][path] = STANDARD.encode(manifest.to_string()).into();
        })
        .await;
        assert_protected_conflict(status, &body);
        // Only the uploaded cut is there.
        assert_eq!(storage.list_meta("").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn compact_below_a_protected_manifest_is_a_conflict() {
        use arco_core::lock::{DEFAULT_LOCK_TTL, DistributedLock};
        use arco_flow::orchestration_compaction_lock_path;

        let state = test_state();
        let storage = state.storage.clone();
        state.compactor.compact_events(Vec::new()).await.unwrap();
        let pointer_path = arco_flow::orchestration_manifest_pointer_path();
        let pointer = storage.get_raw(pointer_path).await.unwrap();
        let selected: serde_json::Value = serde_json::from_slice(&pointer).unwrap();
        let path = selected["manifest_path"].as_str().unwrap();
        let stored = storage.get_raw(path).await.unwrap();
        let mut protected: serde_json::Value = serde_json::from_slice(&stored).unwrap();
        protected["protected_origin_id"] = "01ARZ3NDEKTSV4RRFFQ69G5FAV".into();
        let mut damaged = protected.clone();
        damaged
            .as_object_mut()
            .unwrap()
            .remove("protected_origin_id");
        damaged["epoch"] = "nine".into();

        let lock_path = orchestration_compaction_lock_path();
        let lock = DistributedLock::new(storage.backend().clone(), lock_path);
        let router = build_router(state, test_report_only_internal_auth_state());
        for (manifest, is_protected) in [(protected, true), (damaged, false)] {
            storage
                .put_raw(path, manifest.to_string().into(), WritePrecondition::None)
                .await
                .unwrap();
            let guard = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
            let request = serde_json::json!({
                "event_paths": [],
                "fencing_token": guard.fencing_token().sequence(),
                "lock_path": lock_path,
            });
            let response = router
                .clone()
                .oneshot(
                    Request::post("/compact")
                        .header("content-type", "application/json")
                        .body(Body::from(request.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            guard.release().await.unwrap();
            let status = response.status();
            let bytes = to_bytes(response.into_body(), 8192).await.unwrap();
            let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            if is_protected {
                assert_protected_conflict(status, &body);
            } else {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
            }
            assert_eq!(storage.get_raw(pointer_path).await.unwrap(), pointer);
        }
    }

    #[tokio::test]
    async fn restore_installs_sealed_cut_when_destination_pointer_is_absent() {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "prod").unwrap();
        let (status, body) = post_restore_cut(&storage).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (manifest, fold) = MicroCompactor::new(storage).load_state().await.unwrap();
        assert_eq!(body["manifest_id"], manifest.manifest_id);
        assert!(fold.runs.contains_key("restored-run"));
    }

    #[tokio::test]
    async fn default_request_contract_rejects_compact_requests_without_fencing() {
        let router = build_router(test_state(), test_report_only_internal_auth_state());

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/compact")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"event_paths":[]}"#.to_string()))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn default_request_contract_rejects_legacy_epoch_payload_and_records_metric() {
        let handle = init_metrics();
        let router = build_router(test_state(), test_report_only_internal_auth_state());

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/compact")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"event_paths":[],"epoch":7,"request_id":"req-flow-legacy"}"#
                            .to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let rendered = handle.render();
        assert!(
            rendered.contains("reason=\"legacy_epoch_alias\""),
            "expected compatibility rejection metric in rendered output, got {rendered}"
        );
    }

    #[tokio::test]
    async fn request_contract_rejects_lock_path_without_fencing_token_and_records_metric() {
        let handle = init_metrics();
        let router = build_router(test_state(), test_report_only_internal_auth_state());

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/compact")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"event_paths":[],"lock_path":"locks/orchestration.compaction.lock.json","request_id":"req-partial-lock"}"#
                            .to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let rendered = handle.render();
        assert!(
            rendered.contains(
                "arco_flow_orch_compactor_request_contract_rejections_total{endpoint=\"compact\",reason=\"missing_fencing_token\"}"
            ),
            "expected compatibility rejection metric in rendered output, got {rendered}"
        );
    }

    #[tokio::test]
    async fn request_contract_rejects_fencing_token_without_lock_path_and_records_metric() {
        let handle = init_metrics();
        let router = build_router(test_state(), test_report_only_internal_auth_state());

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/legacy/salvage-rebuild")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"salvage_manifest_path":"state/orchestration/rebuilds/rebuild-01.json","fencing_token":9,"request_id":"req-partial-token"}"#
                            .to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let rendered = handle.render();
        assert!(
            rendered.contains(
                "arco_flow_orch_compactor_request_contract_rejections_total{endpoint=\"salvage_rebuild\",reason=\"missing_lock_path\"}"
            ),
            "expected compatibility rejection metric in rendered output, got {rendered}"
        );
    }

    #[tokio::test]
    async fn default_request_contract_rejects_rebuild_epoch_payload() {
        let router = build_router(test_state(), test_report_only_internal_auth_state());

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/legacy/salvage-rebuild")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"salvage_manifest_path":"state/orchestration/rebuilds/rebuild-01.json","epoch":9}"#
                            .to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn log_compactor_request_includes_request_id() {
        let logs = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_target(false)
            .with_writer(SharedWriter::new(Arc::clone(&logs)))
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        log_compactor_request(CompactorEndpoint::Compact, Some("req-flow-trace"));

        let rendered =
            String::from_utf8(logs.lock().expect("logs lock").clone()).expect("utf8 logs");
        assert!(
            rendered.contains("req-flow-trace"),
            "expected request_id in tracing output, got {rendered}"
        );
    }
}
