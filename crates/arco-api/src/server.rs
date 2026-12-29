//! API server implementation.
//!
//! Provides health, ready, and API endpoints for the Arco catalog.

use std::future::{Future, IntoFuture};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Extension, FromRequestParts, State};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Serialize;
use tonic::transport::Server as GrpcServer;
use tower::ServiceBuilder;
use tower_http::cors::{AllowOrigin, Any, CorsLayer};
use tower_http::trace::TraceLayer;

use arco_flow::orchestration::controllers::{NoopSensorEvaluator, SensorEvaluator};
#[cfg(feature = "gcp")]
use arco_iceberg::GcsCredentialProvider;
use arco_iceberg::context::IcebergRequestContext;
use arco_iceberg::{
    CredentialProvider, IcebergError, IcebergState, SharedCompactorFactory, Tier1CompactorFactory,
    iceberg_router,
};
use arco_storage::{StorageProvider, provider_for_bucket};
use arco_uc::context::UnityCatalogRequestContext;
use arco_uc::error::UnityCatalogError;
use arco_uc::{
    CompiledPermissionSource, MetastorePermissionSource, UnityCatalogState, event_stream_router,
    governed_catalog_read_router, unity_catalog_router,
};

use crate::compactor_client::CompactorClient;
use crate::config::{Config, CorsConfig};
use crate::context::RequestContext;
use crate::error::ApiError;
use crate::grpc_transactions;
use crate::rate_limit::{RateLimitResult, RateLimitState};
use arco_catalog::{CatalogAuthorityBindings, SyncCompactor};
use arco_core::audit::{AuditEmitter, DurableAuditSink};
use arco_core::lifecycle::{AbortOnDrop, Lifecycle, Shutdown, incoming_until_shutdown};
use arco_core::{Redacted, Result};

const PUBLIC_PROTOCOL_RATE_LIMIT_TENANT: &str = "__public__";

pub(crate) fn table_read_storage_root(bucket: Option<&str>) -> Option<String> {
    let configured = bucket?.trim();
    let provider = provider_for_bucket(configured).ok()?;
    let without_scheme = match provider {
        StorageProvider::S3 => configured
            .strip_prefix("s3://")
            .or_else(|| configured.strip_prefix("s3a://"))?,
        StorageProvider::Gcs => configured
            .strip_prefix("gs://")
            .or_else(|| configured.strip_prefix("gcs://"))
            .unwrap_or(configured),
        // The configured Azure adapter names only a container. Its governed
        // `abfss://` authority also needs an account, so no safe exact mapping
        // exists without a separate owner configuration.
        StorageProvider::Azure => return None,
    };
    let authority = without_scheme
        .split_once('/')
        .map_or(without_scheme, |(authority, _)| authority)
        .trim();
    if authority.is_empty() || authority.contains('?') || authority.contains('#') {
        return None;
    }

    let scheme = match provider {
        StorageProvider::S3 => "s3",
        StorageProvider::Gcs => "gs",
        StorageProvider::Azure => return None,
    };
    Some(format!("{scheme}://{}", authority.to_ascii_lowercase()))
}

// ============================================================================
// Health and Ready Responses
// ============================================================================

/// Health check response.
#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(serde::Deserialize))]
pub struct HealthResponse {
    /// Service status.
    pub status: String,
}

/// Build and deployment provenance response.
#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(serde::Deserialize))]
pub struct VersionResponse {
    /// API service name.
    pub service: String,
    /// Cargo package version for the running API binary.
    #[serde(rename = "packageVersion")]
    pub package_version: String,
    /// Deployment or source code version configured for run stamping.
    #[serde(rename = "codeVersion")]
    pub code_version: String,
    /// Git SHA supplied by the deployment environment.
    #[serde(rename = "gitSha")]
    pub git_sha: String,
    /// Container image reference supplied by the deployment environment.
    pub image: String,
    /// Cloud Run revision supplied by the deployment environment.
    #[serde(rename = "cloudRunRevision")]
    pub cloud_run_revision: String,
}

/// Readiness check response.
#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(serde::Deserialize))]
pub struct ReadyResponse {
    /// Service readiness status.
    pub ready: bool,
    /// Optional message about readiness state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

// ============================================================================
// Application State
// ============================================================================

/// Shared application state for all request handlers.
#[derive(Clone)]
pub struct AppState {
    /// Server configuration.
    pub config: Config,
    /// Storage backend for tenant data.
    storage: Arc<dyn arco_core::storage::StorageBackend>,
    /// Authoritative catalog permissions shared by the native and UC routers.
    pub(crate) catalog_permissions: Arc<dyn CompiledPermissionSource>,
    pub(crate) managed_delta_storage: Option<arco_catalog::managed_delta::ManagedDeltaStorage>,
    /// Rate limiting state (shared across tenants).
    rate_limit: Arc<RateLimitState>,
    /// Sync compaction client (Tier-1 DDL).
    sync_compactor: Option<Arc<dyn SyncCompactor>>,
    /// Sensor evaluator used by manual sensor evaluate.
    sensor_evaluator: Arc<dyn SensorEvaluator>,
    /// Audit event emitter for security decision logging.
    audit: Arc<AuditEmitter>,
    /// Durable decision-audit sink for future authorization consumers.
    durable_audit: Arc<DurableAuditSink>,
    /// Exact-root catalog authority bindings; unlisted roots remain legacy.
    catalog_authority_bindings: Arc<CatalogAuthorityBindings>,
    #[cfg(feature = "test-utils")]
    pub(crate) inline_catalog_fixture:
        Option<Arc<dyn arco_catalog::catalog_authority::InlineCatalogFixture>>,
    #[cfg(feature = "experimental-indexed-catalog")]
    pub(crate) indexed_catalog: Option<Arc<crate::routes::indexed_catalog::IndexedCatalogBinding>>,
    worker_pull_pilot: Option<Arc<crate::worker_pull_pilot::WorkerPullPilot>>,
    s3_table_read: Option<arco_uc::s3_table_read::S3TableReadVending>,
    /// Permits for concurrent task output uploads and task input reads in
    /// this process, which buffer task data in memory.
    task_transfer_permits: Arc<tokio::sync::Semaphore>,
    task_log_upload_permits: Arc<tokio::sync::Semaphore>,
}

impl std::fmt::Debug for AppState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut state = f.debug_struct("AppState");
        #[cfg(feature = "test-utils")]
        state.field(
            "inline_catalog_fixture",
            &self.inline_catalog_fixture.is_some(),
        );
        #[cfg(feature = "experimental-indexed-catalog")]
        state.field("indexed_catalog", &self.indexed_catalog.is_some());
        state
            .field("config", &self.config)
            .field("storage", &"<StorageBackend>")
            .field("catalog_permissions", &"<CompiledPermissionSource>")
            .field(
                "managed_delta_storage",
                &self.managed_delta_storage.is_some(),
            )
            .field("rate_limit", &"<RateLimitState>")
            .field("sync_compactor", &self.sync_compactor.is_some())
            .field("sensor_evaluator", &"<SensorEvaluator>")
            .field("audit", &self.audit)
            .field("durable_audit", &"<DurableAuditSink>")
            .field("catalog_authority_bindings", &"<exact-root bindings>")
            .field("worker_pull_pilot", &self.worker_pull_pilot.is_some())
            .field("s3_table_read", &self.s3_table_read.is_some())
            .field(
                "task_transfer_permits",
                &self.task_transfer_permits.available_permits(),
            )
            .field(
                "task_log_upload_permits",
                &self.task_log_upload_permits.available_permits(),
            )
            .finish()
    }
}

impl AppState {
    /// Creates new application state with the given storage backend.
    #[must_use]
    pub fn new(config: Config, storage: Arc<dyn arco_core::storage::StorageBackend>) -> Self {
        Self::new_with_evaluator(config, storage, Arc::new(NoopSensorEvaluator))
    }

    /// Creates new application state with an explicit sensor evaluator.
    #[must_use]
    pub fn new_with_evaluator(
        config: Config,
        storage: Arc<dyn arco_core::storage::StorageBackend>,
        sensor_evaluator: Arc<dyn SensorEvaluator>,
    ) -> Self {
        Self::new_with_audit(config, storage, sensor_evaluator, None)
    }

    /// Creates new application state with an explicit sensor evaluator and optional audit emitter.
    ///
    /// If `audit_emitter` is `None`, a default tracing-based emitter is used.
    #[must_use]
    pub fn new_with_audit(
        config: Config,
        storage: Arc<dyn arco_core::storage::StorageBackend>,
        sensor_evaluator: Arc<dyn SensorEvaluator>,
        audit_emitter: Option<Arc<AuditEmitter>>,
    ) -> Self {
        let mut config = config;
        config.audit.prepare();
        if config.audit.actor_hmac_key_invalid() {
            tracing::warn!(
                "ARCO_AUDIT_ACTOR_HMAC_KEY is set but is not valid base64; falling back to SHA-256 pseudonymization"
            );
        }

        let rate_limit = Arc::new(RateLimitState::new(config.rate_limit.clone()));
        let sync_compactor = config.compactor_url.as_ref().map(|url| {
            let client: Arc<dyn SyncCompactor> = Arc::new(CompactorClient::new_with_auth(
                url.clone(),
                config.compactor_auth.clone(),
            ));
            client
        });
        let audit = audit_emitter.unwrap_or_else(|| Arc::new(AuditEmitter::with_tracing()));
        let task_transfer_permits = Arc::new(tokio::sync::Semaphore::new(
            config.task_output_max_concurrent_uploads(),
        ));
        let task_log_upload_permits = Arc::new(tokio::sync::Semaphore::new(
            config.task_log_max_concurrent_uploads(),
        ));
        let durable_audit = Arc::new(DurableAuditSink::new(Arc::clone(&storage)));
        Self {
            config,
            catalog_permissions: Arc::new(MetastorePermissionSource::new(Arc::clone(&storage))),
            managed_delta_storage: None,
            storage,
            rate_limit,
            sync_compactor,
            sensor_evaluator,
            audit,
            durable_audit,
            catalog_authority_bindings: Arc::new(CatalogAuthorityBindings::default()),
            #[cfg(feature = "test-utils")]
            inline_catalog_fixture: None,
            #[cfg(feature = "experimental-indexed-catalog")]
            indexed_catalog: None,
            worker_pull_pilot: None,
            s3_table_read: None,
            task_transfer_permits,
            task_log_upload_permits,
        }
    }

    /// Returns the permits that bound concurrent task output uploads and task
    /// input reads.
    pub(crate) fn task_transfer_permits(&self) -> Arc<tokio::sync::Semaphore> {
        Arc::clone(&self.task_transfer_permits)
    }

    /// Returns the independent per-process task log upload pool.
    pub(crate) fn task_log_upload_permits(&self) -> &tokio::sync::Semaphore {
        &self.task_log_upload_permits
    }

    /// Creates new application state with in-memory storage (for testing).
    #[must_use]
    pub fn with_memory_storage(config: Config) -> Self {
        Self::with_memory_storage_and_evaluator(config, Arc::new(NoopSensorEvaluator))
    }

    /// Creates new application state with in-memory storage and a custom evaluator.
    #[must_use]
    pub fn with_memory_storage_and_evaluator(
        config: Config,
        sensor_evaluator: Arc<dyn SensorEvaluator>,
    ) -> Self {
        Self::new_with_evaluator(
            config,
            Arc::new(arco_core::storage::MemoryBackend::new()),
            sensor_evaluator,
        )
    }

    /// Returns the storage backend.
    ///
    /// # Errors
    ///
    /// Returns an error if the storage backend is not configured (should never happen).
    pub fn storage_backend(&self) -> Result<Arc<dyn arco_core::storage::StorageBackend>> {
        Ok(Arc::clone(&self.storage))
    }

    pub(crate) fn worker_pull_pilot(&self) -> Option<&crate::worker_pull_pilot::WorkerPullPilot> {
        self.worker_pull_pilot.as_deref()
    }

    /// Returns the sync compactor if configured.
    #[must_use]
    pub fn sync_compactor(&self) -> Option<Arc<dyn SyncCompactor>> {
        self.sync_compactor.clone()
    }

    /// Returns the configured sensor evaluator.
    #[must_use]
    pub fn sensor_evaluator(&self) -> Arc<dyn SensorEvaluator> {
        Arc::clone(&self.sensor_evaluator)
    }

    /// Returns the shared rate-limit state.
    #[must_use]
    pub(crate) fn rate_limit(&self) -> Arc<RateLimitState> {
        Arc::clone(&self.rate_limit)
    }

    /// Returns the audit event emitter.
    #[must_use]
    pub fn audit(&self) -> &AuditEmitter {
        &self.audit
    }

    /// Returns the durable decision-audit sink.
    #[must_use]
    pub fn durable_audit(&self) -> &DurableAuditSink {
        &self.durable_audit
    }

    /// Returns the decision sink for the best-effort shadow records of
    /// catalog writes (ADR-045 section 15.3, class D).
    #[must_use]
    pub fn catalog_decision_sink(&self) -> arco_catalog::write_options::DecisionSink {
        arco_catalog::write_options::DecisionSink::new(Arc::clone(&self.durable_audit))
    }

    /// Returns the validated exact-root catalog authority registry.
    #[must_use]
    pub fn catalog_authority_bindings(&self) -> Arc<CatalogAuthorityBindings> {
        Arc::clone(&self.catalog_authority_bindings)
    }

    /// Installs validated exact-root catalog authority bindings.
    #[must_use]
    pub fn with_catalog_authority_bindings(
        mut self,
        bindings: Arc<CatalogAuthorityBindings>,
    ) -> Self {
        self.catalog_authority_bindings = bindings;
        self
    }
}

// ============================================================================
// Route Handlers
// ============================================================================

/// Health check endpoint handler.
///
/// Returns 200 OK if the service is alive. This is a shallow check
/// that doesn't verify dependencies.
async fn health() -> impl IntoResponse {
    Json(HealthResponse {
        status: "ok".to_string(),
    })
}

/// Version endpoint handler.
///
/// Returns safe deployment provenance for live UAT and operator debugging.
async fn version(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    Json(version_response(&state.config))
}

fn version_response(config: &Config) -> VersionResponse {
    VersionResponse {
        service: first_env(["ARCO_SERVICE_NAME", "K_SERVICE"]).unwrap_or_else(|| "arco-api".into()),
        package_version: env!("CARGO_PKG_VERSION").to_string(),
        code_version: config
            .code_version
            .clone()
            .unwrap_or_else(|| "unknown".to_string()),
        git_sha: first_env(["ARCO_GIT_SHA", "GIT_SHA", "COMMIT_SHA"])
            .unwrap_or_else(|| "unknown".to_string()),
        image: first_env(["ARCO_API_IMAGE", "ARCO_IMAGE"]).unwrap_or_else(|| "unknown".to_string()),
        cloud_run_revision: first_env(["K_REVISION", "ARCO_CLOUD_RUN_REVISION"])
            .unwrap_or_else(|| "unknown".to_string()),
    }
}

fn first_env<const N: usize>(names: [&str; N]) -> Option<String> {
    first_nonempty_env_value(names.iter().filter_map(|name| std::env::var(name).ok()))
}

fn first_nonempty_env_value<I, S>(values: I) -> Option<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    values.into_iter().find_map(|value| {
        let value = value.as_ref().trim();
        (!value.is_empty()).then(|| value.to_string())
    })
}

/// Readiness check endpoint handler.
///
/// Returns 200 OK if the service is ready to accept requests.
/// Checks dependencies like storage connectivity.
async fn ready(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    // A backend error can name buckets and paths, so these profiles hide it.
    let describe = |check: &str, error: &arco_core::Error| {
        if state.config.governed_catalog_read.is_some() || state.config.indexed_catalog.is_some() {
            tracing::warn!(
                internal_error = %crate::redaction::redact_diagnostic(&error.to_string()),
                check,
                "readiness check failed"
            );
            check.to_string()
        } else {
            format!("{check}: {error}")
        }
    };
    let backend = match state.storage_backend() {
        Ok(b) => b,
        Err(e) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(ReadyResponse {
                    ready: false,
                    message: Some(describe("storage backend unavailable", &e)),
                }),
            );
        }
    };

    // Shallow connectivity check. We deliberately avoid bucket listing for readiness.
    // A `HEAD` on a missing key is sufficient to validate credentials and network path.
    let check_key = "__arco/ready-check";
    match backend.head(check_key).await {
        Ok(_) => (
            StatusCode::OK,
            Json(ReadyResponse {
                ready: true,
                message: None,
            }),
        ),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ReadyResponse {
                ready: false,
                message: Some(describe("storage check failed", &e)),
            }),
        ),
    }
}

/// Auth middleware for Iceberg REST requests.
///
/// Allows `/v1/config` without auth; all other endpoints require valid auth and
/// inject an [`IcebergRequestContext`] based on the existing `RequestContext`.
async fn iceberg_auth_middleware(
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
    next: Next,
) -> Response {
    if iceberg_public_route(req.method(), req.uri().path()) {
        let resource = req.uri().path().to_string();
        let request_id = crate::context::request_id_from_headers(req.headers())
            .unwrap_or_else(|| ulid::Ulid::new().to_string());
        if let Some(response) = iceberg_rate_limit_response_for_tenant(
            &state,
            PUBLIC_PROTOCOL_RATE_LIMIT_TENANT,
            &resource,
            &request_id,
        )
        .await
        {
            return response;
        }

        return next.run(req).await;
    }

    let (mut parts, body) = req.into_parts();
    let resource = parts.uri.path().to_string();
    let request_id = crate::context::request_id_from_headers(&parts.headers)
        .unwrap_or_else(|| ulid::Ulid::new().to_string());

    let ctx = match RequestContext::from_request_parts(&mut parts, &state).await {
        Ok(ctx) => ctx,
        Err(err) => {
            let reason = if err.code() == "MISSING_AUTH" {
                crate::audit::REASON_MISSING_TOKEN
            } else {
                crate::audit::REASON_INVALID_TOKEN
            };
            let audit_request_id = err.request_id().unwrap_or(&request_id);
            crate::audit::emit_auth_deny(&state, audit_request_id, &resource, reason);
            return api_error_to_iceberg_response(&err);
        }
    };

    crate::audit::emit_auth_allow(&state, &ctx, &resource);

    let iceberg_ctx = IcebergRequestContext {
        tenant: ctx.tenant.clone(),
        workspace: ctx.workspace.clone(),
        request_id: ctx.request_id.clone(),
        idempotency_key: ctx.idempotency_key.clone(),
        user_id: ctx.user_id.clone(),
    };
    parts.extensions.insert(iceberg_ctx);

    if let Some(response) = iceberg_rate_limit_response(&state, &ctx, &resource).await {
        return response;
    }

    next.run(Request::from_parts(parts, body)).await
}

fn iceberg_public_route(method: &Method, path: &str) -> bool {
    matches!(*method, Method::GET | Method::HEAD) && matches!(path, "/v1/config" | "/openapi.json")
}

/// Auth middleware for Unity Catalog facade requests.
///
/// Allows `/openapi.json` without auth; all other endpoints require valid auth and
/// inject a [`UnityCatalogRequestContext`] based on the existing `RequestContext`.
async fn unity_catalog_auth_middleware(
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
    next: Next,
) -> Response {
    if unity_catalog_public_route(req.method(), req.uri().path()) {
        let resource = req.uri().path().to_string();
        let request_id = crate::context::request_id_from_headers(req.headers())
            .unwrap_or_else(|| ulid::Ulid::new().to_string());
        if let Some(response) = unity_catalog_rate_limit_response_for_tenant(
            &state,
            PUBLIC_PROTOCOL_RATE_LIMIT_TENANT,
            &resource,
            &request_id,
        )
        .await
        {
            return response;
        }

        return next.run(req).await;
    }

    let (mut parts, body) = req.into_parts();
    let resource = parts.uri.path().to_string();
    let request_id = crate::context::request_id_from_headers(&parts.headers)
        .unwrap_or_else(|| ulid::Ulid::new().to_string());

    let ctx = match RequestContext::from_request_parts(&mut parts, &state).await {
        Ok(ctx) => ctx,
        Err(err) => {
            let reason = if err.code() == "MISSING_AUTH" {
                crate::audit::REASON_MISSING_TOKEN
            } else {
                crate::audit::REASON_INVALID_TOKEN
            };
            let audit_request_id = err.request_id().unwrap_or(&request_id);
            crate::audit::emit_auth_deny(&state, audit_request_id, &resource, reason);
            return api_error_to_unity_catalog_response(&err, Some(&request_id));
        }
    };

    crate::audit::emit_auth_allow(&state, &ctx, &resource);

    parts.extensions.insert(unity_catalog_context(&ctx));

    if let Some(response) = unity_catalog_rate_limit_response(&state, &ctx, &resource).await {
        return response;
    }

    next.run(Request::from_parts(parts, body)).await
}

fn unity_catalog_public_route(method: &Method, path: &str) -> bool {
    matches!(*method, Method::GET | Method::HEAD) && path == "/openapi.json"
}

pub(crate) fn unity_catalog_context(ctx: &RequestContext) -> UnityCatalogRequestContext {
    UnityCatalogRequestContext {
        tenant: ctx.tenant.clone(),
        workspace: ctx.workspace.clone(),
        request_id: ctx.request_id.clone(),
        user_id: ctx.user_id.clone(),
        idempotency_key: ctx.idempotency_key.clone(),
    }
}

async fn event_stream_context(
    Extension(ctx): Extension<RequestContext>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    request.extensions_mut().insert(unity_catalog_context(&ctx));
    next.run(request).await
}

fn normalize_metrics_secret(secret: Option<&Redacted<String>>) -> Option<&str> {
    secret
        .map(|value| value.expose_str().trim())
        .filter(|secret| !secret.is_empty())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let max_len = left.len().max(right.len());
    let mut diff = left.len() ^ right.len();
    for index in 0..max_len {
        let left_byte = *left.get(index).unwrap_or(&0);
        let right_byte = *right.get(index).unwrap_or(&0);
        diff |= usize::from(left_byte ^ right_byte);
    }
    diff == 0
}

fn metrics_request_authorized(headers: &HeaderMap, secret: &str) -> bool {
    let matches_custom = headers
        .get("X-Metrics-Secret")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| constant_time_eq(value.as_bytes(), secret.as_bytes()));
    let matches_bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, token)| token.trim())
        .filter(|token| !token.is_empty())
        .is_some_and(|token| constant_time_eq(token.as_bytes(), secret.as_bytes()));
    matches_custom || matches_bearer
}

async fn api_metrics(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Some(secret) = normalize_metrics_secret(state.config.metrics_secret.as_ref())
        && !metrics_request_authorized(&headers, secret)
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    crate::metrics::serve_metrics().await.into_response()
}

fn api_error_to_iceberg_response(err: &ApiError) -> Response {
    let status = err.status();
    let message = err.message().to_string();
    let request_id = err.request_id().map(str::to_string);

    let iceberg_error = match status {
        StatusCode::BAD_REQUEST => IcebergError::BadRequest {
            message,
            error_type: "BadRequestException",
        },
        StatusCode::UNAUTHORIZED => IcebergError::Unauthorized { message },
        StatusCode::FORBIDDEN => IcebergError::Forbidden { message },
        StatusCode::NOT_FOUND => IcebergError::NotFound {
            message,
            error_type: "NotFoundException",
        },
        StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED => IcebergError::Conflict {
            message,
            error_type: "CommitFailedException",
        },
        StatusCode::SERVICE_UNAVAILABLE => IcebergError::ServiceUnavailable {
            message,
            retry_after_seconds: None,
        },
        _ => IcebergError::Internal { message },
    };

    let mut response = iceberg_error.into_response();
    if let Some(request_id) = request_id
        && let Ok(value) = HeaderValue::from_str(&request_id)
    {
        response
            .headers_mut()
            .insert(header::HeaderName::from_static("x-request-id"), value);
    }
    response
}

fn api_error_to_unity_catalog_response(
    err: &ApiError,
    request_id_fallback: Option<&str>,
) -> Response {
    let status = err.status();
    let message = err.message().to_string();
    let request_id = err.request_id().or(request_id_fallback).map(str::to_string);

    let uc_error = match status {
        StatusCode::BAD_REQUEST => UnityCatalogError::BadRequest { message },
        StatusCode::PAYLOAD_TOO_LARGE => UnityCatalogError::PayloadTooLarge { message },
        StatusCode::UNAUTHORIZED => UnityCatalogError::Unauthorized { message },
        StatusCode::FORBIDDEN => UnityCatalogError::Forbidden { message },
        StatusCode::NOT_FOUND => UnityCatalogError::NotFound { message },
        StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED => {
            UnityCatalogError::Conflict { message }
        }
        StatusCode::NOT_IMPLEMENTED => UnityCatalogError::NotImplemented { message },
        StatusCode::SERVICE_UNAVAILABLE => UnityCatalogError::ServiceUnavailable { message },
        _ => UnityCatalogError::Internal { message },
    };

    let mut response = uc_error.into_response();
    if let Some(request_id) = request_id
        && let Ok(value) = HeaderValue::from_str(&request_id)
    {
        response
            .headers_mut()
            .insert(header::HeaderName::from_static("x-request-id"), value);
    }
    response
}

async fn iceberg_rate_limit_response(
    state: &AppState,
    ctx: &RequestContext,
    path: &str,
) -> Option<Response> {
    iceberg_rate_limit_response_for_tenant(state, &ctx.tenant, path, &ctx.request_id).await
}

async fn iceberg_rate_limit_response_for_tenant(
    state: &AppState,
    tenant: &str,
    path: &str,
    request_id: &str,
) -> Option<Response> {
    match state.rate_limit().check_default(tenant).await {
        RateLimitResult::Allowed { .. } => None,
        RateLimitResult::Limited {
            limit,
            retry_after_secs,
        } => {
            record_protocol_rate_limit_hit(
                "iceberg",
                tenant,
                path,
                request_id,
                limit,
                retry_after_secs,
            );
            let mut response = IcebergError::TooManyRequests {
                message: rate_limit_message(limit, retry_after_secs),
                retry_after_seconds: Some(retry_after_secs),
            }
            .into_response();
            insert_retry_after(response.headers_mut(), retry_after_secs);
            Some(response)
        }
    }
}

async fn unity_catalog_rate_limit_response(
    state: &AppState,
    ctx: &RequestContext,
    path: &str,
) -> Option<Response> {
    unity_catalog_rate_limit_response_for_tenant(state, &ctx.tenant, path, &ctx.request_id).await
}

async fn unity_catalog_rate_limit_response_for_tenant(
    state: &AppState,
    tenant: &str,
    path: &str,
    request_id: &str,
) -> Option<Response> {
    match state.rate_limit().check_default(tenant).await {
        RateLimitResult::Allowed { .. } => None,
        RateLimitResult::Limited {
            limit,
            retry_after_secs,
        } => {
            record_protocol_rate_limit_hit(
                "unity_catalog",
                tenant,
                path,
                request_id,
                limit,
                retry_after_secs,
            );
            let mut response = UnityCatalogError::TooManyRequests {
                message: rate_limit_message(limit, retry_after_secs),
            }
            .into_response();
            insert_retry_after(response.headers_mut(), retry_after_secs);
            Some(response)
        }
    }
}

fn record_protocol_rate_limit_hit(
    protocol: &str,
    tenant: &str,
    path: &str,
    request_id: &str,
    limit: u32,
    retry_after_secs: u64,
) {
    tracing::warn!(
        protocol = protocol,
        tenant = tenant,
        path = path,
        request_id = request_id,
        limit = limit,
        retry_after_secs = retry_after_secs,
        "Rate limit exceeded"
    );
    crate::metrics::record_rate_limit_hit(protocol);
}

fn rate_limit_message(limit: u32, retry_after_secs: u64) -> String {
    format!(
        "Rate limit exceeded. Limit: {limit} requests per minute. Retry after {retry_after_secs} seconds."
    )
}

fn insert_retry_after(headers: &mut HeaderMap, retry_after_secs: u64) {
    if let Ok(value) = HeaderValue::from_str(&retry_after_secs.to_string()) {
        headers.insert(header::RETRY_AFTER, value);
    }
}

// ============================================================================
// Server
// ============================================================================

/// The Arco API server.
///
/// Serves the HTTP and gRPC API surfaces for catalog, orchestration, and
/// transaction routes.
pub struct Server {
    config: Config,
    storage: Arc<dyn arco_core::storage::StorageBackend>,
    sensor_evaluator: Arc<dyn SensorEvaluator>,
    audit_emitter: Option<Arc<AuditEmitter>>,
    managed_delta_storage: Option<arco_catalog::managed_delta::ManagedDeltaStorage>,
    #[cfg(feature = "experimental-indexed-catalog")]
    indexed_catalog: Option<Arc<crate::routes::indexed_catalog::IndexedCatalogBinding>>,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut server = f.debug_struct("Server");
        #[cfg(feature = "experimental-indexed-catalog")]
        server.field("indexed_catalog", &self.indexed_catalog.is_some());
        server
            .field("config", &self.config)
            .field("storage", &"<StorageBackend>")
            .field("sensor_evaluator", &"<SensorEvaluator>")
            .field("audit_emitter", &self.audit_emitter.is_some())
            .field(
                "managed_delta_storage",
                &self.managed_delta_storage.is_some(),
            )
            .finish()
    }
}

impl Server {
    /// Creates a new server with the given configuration.
    ///
    /// Defaults to in-memory storage; use `with_storage_backend` for production.
    #[must_use]
    pub fn new(config: Config) -> Self {
        Self {
            config,
            storage: Arc::new(arco_core::storage::MemoryBackend::new()),
            sensor_evaluator: Arc::new(NoopSensorEvaluator),
            audit_emitter: None,
            managed_delta_storage: None,
            #[cfg(feature = "experimental-indexed-catalog")]
            indexed_catalog: None,
        }
    }

    /// Creates a new server with an explicit storage backend.
    #[must_use]
    pub fn with_storage_backend(
        config: Config,
        storage: Arc<dyn arco_core::storage::StorageBackend>,
    ) -> Self {
        Self {
            config,
            storage,
            sensor_evaluator: Arc::new(NoopSensorEvaluator),
            audit_emitter: None,
            managed_delta_storage: None,
            #[cfg(feature = "experimental-indexed-catalog")]
            indexed_catalog: None,
        }
    }

    /// Opens the indexed metastore that `ARCO_INDEXED_CATALOG` names.
    ///
    /// `registry` is the independent backend that holds the allocation record.
    /// The server then mounts only the indexed catalog routes and health
    /// checks, and starts no gRPC listener.
    ///
    /// # Errors
    ///
    /// Refuses an unsupported configuration, a build without the feature, and
    /// an allocation that is missing, pending or different.
    #[cfg_attr(
        not(feature = "experimental-indexed-catalog"),
        allow(clippy::unused_async, unused_mut, unused_variables)
    )]
    pub async fn open_indexed_catalog(
        mut self,
        registry: Arc<dyn arco_core::storage::StorageBackend>,
    ) -> Result<Self> {
        self.validate_indexed_catalog()?;
        #[cfg(feature = "experimental-indexed-catalog")]
        {
            self.indexed_catalog = Some(Arc::new(
                crate::routes::indexed_catalog::IndexedCatalogBinding::open(
                    &self.config,
                    registry,
                    Arc::clone(&self.storage),
                )
                .await?,
            ));
        }
        Ok(self)
    }

    /// Checks the indexed binding against the rest of the configuration. A
    /// bound server must not carry a surface that reads or writes legacy state.
    fn validate_indexed_catalog(&self) -> Result<()> {
        let refuse = |message: &str| {
            Err(arco_core::Error::InvalidInput(format!(
                "ARCO_INDEXED_CATALOG {message}"
            )))
        };
        let config = &self.config;
        let Some(binding) = &config.indexed_catalog else {
            return Ok(());
        };
        if !cfg!(feature = "experimental-indexed-catalog") {
            return refuse("requires a build with the experimental-indexed-catalog feature");
        }
        if binding.metastore_id != binding.workspace_id {
            return refuse("requires the metastore ID to equal the workspace ID");
        }
        let bucket = |value: &str| {
            let value = value.trim();
            value
                .split_once("://")
                .map_or(value, |(_, name)| name)
                .trim_end_matches('/')
                .to_string()
        };
        if config
            .storage
            .bucket
            .as_deref()
            .is_none_or(|data| bucket(data) == bucket(&binding.registry_bucket))
        {
            return refuse("requires a storage bucket and a separate registry bucket");
        }
        let configured = |value: Option<&str>| value.is_some_and(|value| !value.trim().is_empty());
        if !configured(config.jwt.issuer.as_deref()) || !configured(config.jwt.audience.as_deref())
        {
            return refuse("requires a JWT issuer and audience");
        }
        // Debug mode takes the caller from plain headers.
        if config.debug {
            return refuse("cannot be used in debug mode");
        }
        if !crate::context::has_usable_jwt_key(&config.jwt) {
            return refuse("requires exactly one usable JWT verification key");
        }
        if config.governed_catalog_read.is_some()
            || config.catalog_control_v1_root.is_some()
            || config.worker_pull_pilot_path.is_some()
            || config.control_store_operator_endpoints
            || config.iceberg.enabled
            || config.unity_catalog.enabled
            || !config.usage_bindings.is_empty()
            || !config.event_stream_bindings()?.is_empty()
        {
            return refuse("cannot be combined with another catalog, operator or worker surface");
        }
        Ok(())
    }

    /// Creates a new `ServerBuilder`.
    #[must_use]
    pub fn builder() -> ServerBuilder {
        ServerBuilder::new()
    }

    /// Returns the server configuration.
    #[must_use]
    pub fn config(&self) -> &Config {
        &self.config
    }

    fn create_state(&self) -> Result<Arc<AppState>> {
        self.require_open_indexed_catalog()?;
        let bindings = self.config.catalog_authority_bindings()?;
        let (storage, worker_pull_pilot) = match self.config.worker_pull_pilot_path.as_deref() {
            Some(path) => {
                crate::worker_pull_pilot::validate_api_config(&self.config)?;
                let (storage, pilot) = crate::worker_pull_pilot::WorkerPullPilot::load(
                    path,
                    Arc::clone(&self.storage),
                    &self.config,
                )?;
                if pilot.snapshot_retention_r2.is_some() && self.managed_delta_storage.is_some() {
                    return Err(arco_core::Error::InvalidInput(
                        "R2 snapshot reader retention requires co-located Delta storage".into(),
                    ));
                }
                (storage, Some(Arc::new(pilot)))
            }
            None => (Arc::clone(&self.storage), None),
        };
        let mut state = AppState::new_with_audit(
            self.config.clone(),
            storage,
            Arc::clone(&self.sensor_evaluator),
            self.audit_emitter.clone(),
        )
        .with_catalog_authority_bindings(Arc::new(bindings));
        state.managed_delta_storage = match self.managed_delta_storage.clone() {
            Some(storage) => Some(storage),
            None => self
                .config
                .storage
                .managed_delta_root
                .as_deref()
                .map(|root| {
                    arco_catalog::managed_delta::ManagedDeltaStorage::open(
                        root,
                        arco_storage::from_bucket,
                    )
                })
                .transpose()?,
        };
        state.worker_pull_pilot = worker_pull_pilot;
        #[cfg(feature = "experimental-indexed-catalog")]
        {
            state.indexed_catalog.clone_from(&self.indexed_catalog);
            if let Some(binding) = &self.indexed_catalog {
                state.catalog_permissions = binding.permissions.clone();
            }
        }
        state.s3_table_read = self.s3_table_read_vending()?;
        Ok(Arc::new(state))
    }

    /// A configured binding must be open, so it can never fall back to the
    /// legacy routes.
    fn require_open_indexed_catalog(&self) -> Result<()> {
        #[cfg(feature = "experimental-indexed-catalog")]
        let open = self.indexed_catalog.is_some();
        #[cfg(not(feature = "experimental-indexed-catalog"))]
        let open = false;
        if self.config.indexed_catalog.is_some() && !open {
            return Err(arco_core::Error::InvalidInput(
                "ARCO_INDEXED_CATALOG is set but its metastore is not open".into(),
            ));
        }
        Ok(())
    }

    /// Creates the router with all routes and middleware.
    fn create_router(
        &self,
        state: Arc<AppState>,
        credential_provider: Option<Arc<dyn CredentialProvider>>,
    ) -> Router {
        let router = Router::new()
            .route("/health", get(health))
            .route("/version", get(version))
            .route("/ready", get(ready));
        let router = if state.config.indexed_catalog.is_some() {
            Self::mount_indexed_catalog(router, &state)
        } else if let Some(profile) = state.config.governed_catalog_read.as_ref() {
            let uc_config = arco_uc::UnityCatalogConfig {
                request_timeout: Some(Duration::from_secs(15)),
                table_reads_enabled: state.config.unity_catalog.table_reads_enabled
                    && state.config.posture == crate::config::Posture::Private
                    && !state.config.debug,
                table_read_storage_root: table_read_storage_root(
                    state.config.storage.bucket.as_deref(),
                ),
                ..arco_uc::UnityCatalogConfig::default()
            };
            let uc_state = Self::unity_catalog_state(&state, uc_config);
            Self::mount_unity_catalog(
                router,
                &state,
                governed_catalog_read_router(uc_state, profile.clone()),
            )
        } else {
            Self::mount_application_routes(router, &state, credential_provider)
        };
        router
            .layer(self.build_cors_layer())
            .layer(TraceLayer::new_for_http())
            .layer(middleware::from_fn(crate::metrics::metrics_middleware))
            .with_state(state)
    }

    /// Builds the state behind every mounted Unity Catalog router: the facade,
    /// event streams, usage and the governed read profile. The state carries
    /// the service audit emitter, so the decision audits that arco-uc emits are
    /// recorded whichever of these routers serves the request.
    pub(crate) fn unity_catalog_state(
        state: &AppState,
        config: arco_uc::UnityCatalogConfig,
    ) -> UnityCatalogState {
        let uc = UnityCatalogState::with_config(Arc::clone(&state.storage), config)
            .with_catalog_authority_bindings(state.catalog_authority_bindings())
            .with_audit_emitter(state.audit().clone())
            .with_durable_audit(Arc::clone(&state.durable_audit))
            .with_decision_sink(state.catalog_decision_sink())
            .with_managed_delta_storage(state.managed_delta_storage.clone())
            .with_s3_table_read(state.s3_table_read.clone())
            .with_permission_source(Arc::clone(&state.catalog_permissions));
        if let Some(pilot) = &state.worker_pull_pilot
            && pilot.native_delta_table_id.is_some()
        {
            uc.with_managed_root_revocation(pilot.clone())
        } else {
            uc
        }
    }

    /// Mounts the indexed catalog routes. Every other path is refused before
    /// any storage access, because no other handler exists on this server.
    fn mount_indexed_catalog(
        router: Router<Arc<AppState>>,
        state: &Arc<AppState>,
    ) -> Router<Arc<AppState>> {
        #[cfg(feature = "experimental-indexed-catalog")]
        let router = router.nest(
            "/api/v1",
            crate::routes::indexed_catalog::routes()
                .route_layer(middleware::from_fn_with_state(
                    Arc::clone(&state.rate_limit),
                    crate::rate_limit::rate_limit_middleware,
                ))
                .layer(middleware::from_fn_with_state(
                    Arc::clone(state),
                    crate::context::auth_middleware,
                )),
        );
        #[cfg(not(feature = "experimental-indexed-catalog"))]
        let _ = state;
        router.fallback(|| async {
            ApiError::not_implemented("this server serves only indexed catalog create and get")
        })
    }

    fn mount_unity_catalog(
        router: Router<Arc<AppState>>,
        state: &Arc<AppState>,
        uc_router: Router,
    ) -> Router<Arc<AppState>> {
        let service = ServiceBuilder::new()
            .layer(middleware::from_fn_with_state(
                Arc::clone(state),
                unity_catalog_auth_middleware,
            ))
            .service(uc_router.into_service::<Body>());
        router.nest_service(state.config.unity_catalog.mount_prefix.as_str(), service)
    }

    #[allow(clippy::cognitive_complexity, clippy::expect_used)]
    fn mount_application_routes(
        router: Router<Arc<AppState>>,
        state: &Arc<AppState>,
        credential_provider: Option<Arc<dyn CredentialProvider>>,
    ) -> Router<Arc<AppState>> {
        let auth_layer =
            middleware::from_fn_with_state(Arc::clone(state), crate::context::auth_middleware);
        let task_auth_layer = middleware::from_fn_with_state(
            Arc::clone(state),
            crate::routes::tasks::task_auth_middleware,
        );
        let rate_limit_layer = middleware::from_fn_with_state(
            Arc::clone(&state.rate_limit),
            crate::rate_limit::rate_limit_middleware,
        );
        let task_rate_limit_layer = middleware::from_fn_with_state(
            Arc::clone(&state.rate_limit),
            crate::rate_limit::rate_limit_middleware,
        );
        let metrics_handler = if state.config.posture.is_public() {
            get(|| async { StatusCode::NOT_FOUND })
        } else {
            get(api_metrics)
        };

        let mut router = router
            .route("/metrics", metrics_handler)
            // API routes (auth via RequestContext extractor)
            .nest(
                "/api/v1",
                crate::routes::api_v1_routes()
                    .route_layer(rate_limit_layer.clone())
                    .layer(auth_layer.clone()),
            )
            .nest(
                "/api/v1",
                crate::routes::api_task_routes()
                    .route_layer(task_rate_limit_layer)
                    .layer(task_auth_layer),
            );

        if let Some(pilot) = state.worker_pull_pilot() {
            let pull =
                if pilot.native_delta_table_id.is_some() {
                    pilot.host.execution_router().merge(
                        crate::worker_pull_pilot::native_delta::routes(state.clone()),
                    )
                } else {
                    pilot.host.router()
                };
            let pull = if pilot.snapshot_workspace.is_some() {
                pull.merge(crate::worker_pull_pilot::snapshot::routes(state.clone()))
            } else {
                pull
            };
            router = router.nest_service(crate::worker_pull_pilot::MOUNT, pull);
        }

        // Operator-only control-store surface (roadmap Phase 4/5: "write APIs
        // behind internal or operator-only access"). Default off: when the
        // flag is clear the routes are never mounted, so they 404 rather than
        // existing and refusing. A public posture never mounts them at all,
        // mirroring how `/metrics` is withheld there. They are hosted here
        // because platform IAM makes this service the sole writer of the
        // `control/` prefix, so no other service account may run them.
        // Authentication is the same middleware every other authenticated
        // route uses, so the tenant/workspace scope they operate on is the
        // verified request scope rather than a caller-supplied one.
        //
        // Authentication is NOT the authorization boundary: each handler
        // additionally requires the verified principal to carry the configured
        // operator group, and refuses every caller when none is configured.
        // See `crate::routes::control_store` for why the authority is a claim
        // inside the tenant token rather than a second `Authorization` header
        // consumer.
        if state.config.control_store_operator_endpoints && !state.config.posture.is_public() {
            if state
                .config
                .control_store_operator_group
                .as_deref()
                .map(str::trim)
                .is_none_or(str::is_empty)
            {
                tracing::warn!(
                    "control-store operator endpoints are enabled but \
                     control_store_operator_group is unset; every request will be refused"
                );
            }
            tracing::info!("control-store operator endpoints enabled (/internal/control-store/*)");
            let internal_auth_layer =
                middleware::from_fn_with_state(Arc::clone(state), crate::context::auth_middleware);
            router = router.nest(
                "/internal",
                crate::routes::internal_operator_routes().layer(internal_auth_layer),
            );
        }

        // Mount Iceberg REST Catalog if enabled
        // Uses nest_service since Iceberg router has its own state type
        if state.config.iceberg.enabled {
            let mut iceberg_state = IcebergState::with_config(
                Arc::clone(&state.storage),
                state.config.iceberg.to_iceberg_config(),
            )
            .with_catalog_authority_bindings(state.catalog_authority_bindings());

            if state.config.iceberg.allow_namespace_crud || state.config.iceberg.allow_table_crud {
                if let Some(compactor) = state.sync_compactor() {
                    iceberg_state = iceberg_state
                        .with_compactor_factory(Arc::new(SharedCompactorFactory::new(compactor)));
                    tracing::info!("Iceberg CRUD enabled with remote sync compaction");
                } else {
                    iceberg_state =
                        iceberg_state.with_compactor_factory(Arc::new(Tier1CompactorFactory));
                    tracing::info!(
                        "Iceberg CRUD enabled without compactor_url; using local Tier1 compaction"
                    );
                }
            }

            if let Some(provider) = credential_provider {
                iceberg_state = iceberg_state.with_credentials(provider);
            }

            // Wire audit emitter for security event logging
            iceberg_state = iceberg_state
                .with_audit_emitter(state.audit().clone())
                .with_decision_sink(state.catalog_decision_sink());

            let iceberg_service = ServiceBuilder::new()
                .layer(middleware::from_fn_with_state(
                    Arc::clone(state),
                    iceberg_auth_middleware,
                ))
                .service(iceberg_router(iceberg_state).into_service::<Body>());

            tracing::info!("Iceberg REST Catalog enabled at /iceberg/v1/*");
            router = router.nest_service("/iceberg", iceberg_service);
        }

        let event_streams = Arc::new(
            state
                .config
                .event_stream_bindings()
                .expect("server configuration must validate before mounting event streams"),
        );
        let events_enabled = !state.config.debug && !event_streams.is_empty();
        let usage_enabled = !state.config.debug && !state.config.usage_bindings.is_empty();
        if state.config.unity_catalog.enabled || events_enabled || usage_enabled {
            // Without an authoritative permission source the UC facade has no
            // compiled permission view to evaluate, so `require_authz` denies
            // every principal (including a METASTORE Manage administrator) and
            // the storage-governance recovery routes are unreachable in a
            // deployed server. Wire the per-scope metastore-backed source; it
            // stays fail-closed when a scope's ledger cannot be read.
            let uc_config = arco_uc::UnityCatalogConfig {
                table_reads_enabled: state.config.unity_catalog.table_reads_enabled,
                table_read_storage_root: table_read_storage_root(
                    state.config.storage.bucket.as_deref(),
                ),
                activity_events_enabled: events_enabled && event_streams.has_logfood(),
                usage_bindings: Arc::new(state.config.usage_bindings.clone()),
                event_streams,
                ..arco_uc::UnityCatalogConfig::default()
            };
            let uc_state = Self::unity_catalog_state(state, uc_config);

            if events_enabled {
                let event_service = ServiceBuilder::new()
                    .layer(auth_layer.clone())
                    .layer(rate_limit_layer.clone())
                    .layer(middleware::from_fn(event_stream_context))
                    .service(event_stream_router(uc_state.clone()).into_service::<Body>());
                router = router.nest_service("/api/v1/event-streams", event_service);
            }
            if usage_enabled {
                let usage = ServiceBuilder::new()
                    .layer(auth_layer)
                    .layer(rate_limit_layer)
                    .layer(middleware::from_fn(event_stream_context))
                    .service(arco_uc::usage_router(uc_state.clone()).into_service::<Body>());
                router = router.nest_service("/api/v1/usage", usage);
            }
            if state.config.unity_catalog.enabled {
                let mount_prefix = &state.config.unity_catalog.mount_prefix;
                tracing::info!("Unity Catalog facade enabled at {mount_prefix}/*");
                router = Self::mount_unity_catalog(router, state, unity_catalog_router(uc_state));
            }
        }

        router
    }

    /// Builds the CORS layer from configuration.
    fn build_cors_layer(&self) -> CorsLayer {
        let cors_config = &self.config.cors;
        let cors = Self::build_cors_base(cors_config);
        Self::apply_cors_allowed_origins(cors, cors_config)
    }

    fn build_cors_base(cors_config: &CorsConfig) -> CorsLayer {
        CorsLayer::new()
            // Allow common methods for REST API + preflight
            .allow_methods([
                Method::GET,
                Method::HEAD,
                Method::POST,
                Method::PUT,
                Method::DELETE,
                Method::OPTIONS,
            ])
            // Allow common headers including auth
            .allow_headers([
                header::AUTHORIZATION,
                header::CONTENT_TYPE,
                header::ACCEPT,
                header::IF_NONE_MATCH,
                // Custom headers for tenant scoping and idempotency
                header::HeaderName::from_static("x-tenant-id"),
                header::HeaderName::from_static("x-workspace-id"),
                header::HeaderName::from_static("idempotency-key"),
                header::HeaderName::from_static("x-request-id"),
                // Iceberg-specific headers
                header::HeaderName::from_static("x-iceberg-access-delegation"),
            ])
            // Expose headers the browser needs to read
            .expose_headers([
                header::CONTENT_TYPE,
                header::CONTENT_LENGTH,
                header::ETAG,
                header::HeaderName::from_static("x-request-id"),
                header::HeaderName::from_static("x-arco-next-cursor"),
                header::HeaderName::from_static("retry-after"),
            ])
            // Set max age for preflight caching
            .max_age(Duration::from_secs(cors_config.max_age_seconds))
    }

    fn cors_allows_any_origin(cors_config: &CorsConfig) -> bool {
        cors_config.allowed_origins.len() == 1
            && cors_config
                .allowed_origins
                .first()
                .is_some_and(|origin| origin == "*")
    }

    fn parse_cors_origins(cors_config: &CorsConfig) -> Vec<HeaderValue> {
        let mut allowed = Vec::new();
        for origin in &cors_config.allowed_origins {
            match HeaderValue::from_str(origin) {
                Ok(value) => allowed.push(value),
                Err(_) => {
                    tracing::error!(
                        origin = %origin,
                        "Invalid CORS origin; expected a valid HeaderValue"
                    );
                }
            }
        }
        allowed
    }

    fn apply_cors_allowed_origins(cors: CorsLayer, cors_config: &CorsConfig) -> CorsLayer {
        if cors_config.allowed_origins.is_empty() {
            return cors;
        }

        if Self::cors_allows_any_origin(cors_config) {
            return cors.allow_origin(Any);
        }

        if cors_config
            .allowed_origins
            .iter()
            .any(|origin| origin == "*")
        {
            tracing::error!(
                origins = ?cors_config.allowed_origins,
                "Invalid CORS config: '*' must be the only allowed origin"
            );
            return cors;
        }

        let allowed = Self::parse_cors_origins(cors_config);

        if allowed.is_empty() {
            tracing::warn!("All configured CORS origins were invalid; disabling CORS");
            cors
        } else {
            tracing::info!(origins = ?cors_config.allowed_origins, "CORS configured");
            cors.allow_origin(AllowOrigin::list(allowed))
        }
    }

    /// Starts the server and blocks until a shutdown signal drains it.
    ///
    /// Reads the lifecycle settings (`ARCO_SHUTDOWN_TIMEOUT_SECONDS`,
    /// `ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS`, `ARCO_METRICS_ADDR`), installs
    /// the `SIGTERM`/`SIGINT` handlers, then [binds](Self::bind) and
    /// [runs](BoundServer::run) the server. A signal during startup aborts
    /// the startup and returns `Ok(())`.
    ///
    /// This library entry point never exits the process: it does not arm
    /// the deadline watchdog ([`Lifecycle::arm_process_exit`]). The
    /// `arco-api` binary arms it itself.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid, the signal handlers
    /// cannot be installed, or a listener cannot bind.
    pub async fn serve(&self) -> Result<()> {
        let lifecycle = Lifecycle::from_env()?;
        lifecycle
            .install_signal_handlers()
            .map_err(|e| arco_core::Error::Internal {
                message: format!("failed to install shutdown signal handlers: {e}"),
            })?;
        match lifecycle
            .unless_shutdown(self.bind(lifecycle.clone()))
            .await
        {
            Some(bound) => bound?.run().await,
            None => Ok(()),
        }
    }

    /// Validates the configuration and binds every listener without serving.
    ///
    /// Binds the HTTP listener, the gRPC listener (unless the governed catalog
    /// read profile is active) and, when `lifecycle` carries a metrics
    /// address, the internal operations listener. Port 0 binds an ephemeral
    /// port; the bound addresses are logged and reported by [`BoundServer`].
    ///
    /// Shutdown is driven by `lifecycle`: triggering
    /// [`Lifecycle::shutdown`] (the signal handlers do) closes the HTTP and
    /// gRPC listeners and drains in-flight requests with `axum` and `tonic`
    /// graceful shutdown. A binary that armed the process exit
    /// ([`Lifecycle::arm_process_exit`]) has the deadline enforced by its
    /// watchdog.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid or a listener cannot bind.
    #[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
    pub async fn bind(&self, lifecycle: Lifecycle) -> Result<BoundServer> {
        self.validate_config()?;
        // Neither restricted profile serves gRPC.
        let governed =
            self.config.governed_catalog_read.is_some() || self.config.indexed_catalog.is_some();
        let iceberg_credentials = !governed
            && self.config.iceberg.enabled
            && self.config.iceberg.enable_credential_vending;

        // Initialize metrics before starting the server
        crate::metrics::init_metrics();
        arco_catalog::metrics::register_metrics();
        arco_iceberg::metrics::register_metrics();

        #[cfg(feature = "gcp")]
        let credential_provider: Option<Arc<dyn CredentialProvider>> = if iceberg_credentials {
            match GcsCredentialProvider::from_environment().await {
                Ok(provider) => {
                    tracing::info!("Iceberg credential vending enabled for GCS");
                    Some(Arc::new(provider))
                }
                Err(e) => {
                    tracing::error!(error = %e, "Failed to initialize GCS credential provider; credential vending disabled");
                    None
                }
            }
        } else {
            None
        };

        #[cfg(not(feature = "gcp"))]
        let credential_provider: Option<Arc<dyn CredentialProvider>> = {
            if iceberg_credentials {
                tracing::warn!(
                    "Credential vending requested but `gcp` feature is not enabled; skipping"
                );
            }
            None
        };

        let state = self.create_state()?;
        let http_addr = SocketAddr::new(self.config.bind_ip, self.config.http_port);
        let router = self.create_router(Arc::clone(&state), credential_provider);

        let http_listener = tokio::net::TcpListener::bind(http_addr)
            .await
            .map_err(|e| arco_core::Error::Internal {
                message: format!("failed to bind HTTP listener to {http_addr}: {e}"),
            })?;
        let http_addr = local_addr(&http_listener)?;

        let ops_listener =
            lifecycle
                .bind_ops_listener()
                .await
                .map_err(|e| arco_core::Error::Internal {
                    message: e.to_string(),
                })?;
        let ops_addr = ops_listener.as_ref().map(local_addr).transpose()?;
        let ops = ops_listener.map(|listener| {
            let router = Self::create_ops_router(Arc::clone(&state), lifecycle.shutdown().clone());
            (listener, router)
        });

        if governed {
            tracing::info!(http_addr = %http_addr, "Starting restricted catalog server");
            return Ok(BoundServer {
                lifecycle,
                http_addr,
                grpc_addr: None,
                ops_addr,
                http: (http_listener, router),
                grpc: None,
                ops,
            });
        }

        let grpc_addr = SocketAddr::new(self.config.bind_ip, self.config.grpc_port);
        let grpc_service = grpc_transactions::service(state);
        let grpc_listener = tokio::net::TcpListener::bind(grpc_addr)
            .await
            .map_err(|e| arco_core::Error::Internal {
                message: format!("failed to bind gRPC listener to {grpc_addr}: {e}"),
            })?;
        let grpc_addr = local_addr(&grpc_listener)?;
        tracing::info!(
            http_addr = %http_addr,
            grpc_addr = %grpc_addr,
            "Starting Arco API server"
        );

        Ok(BoundServer {
            lifecycle,
            http_addr,
            grpc_addr: Some(grpc_addr),
            ops_addr,
            http: (http_listener, router),
            grpc: Some((grpc_listener, grpc_service)),
            ops,
        })
    }

    /// Router for the internal operations listener (`ARCO_METRICS_ADDR`).
    ///
    /// `/metrics` is served in every posture, behind the same
    /// `ARCO_METRICS_SECRET` gate as the API listener; the listener's
    /// reachability is the operator's network boundary. `/ready` reports
    /// `503 shutting down` once a shutdown signal arrived so load balancers
    /// stop routing while the API drains.
    fn create_ops_router(state: Arc<AppState>, shutdown: Shutdown) -> Router {
        Router::new()
            .route("/health", get(health))
            .route(
                "/ready",
                get(move |state: State<Arc<AppState>>| {
                    let shutdown = shutdown.clone();
                    async move {
                        if shutdown.is_triggered() {
                            return (
                                StatusCode::SERVICE_UNAVAILABLE,
                                Json(ReadyResponse {
                                    ready: false,
                                    message: Some("shutting down".to_string()),
                                }),
                            )
                                .into_response();
                        }
                        ready(state).await.into_response()
                    }
                }),
            )
            .route("/metrics", get(api_metrics))
            .with_state(state)
    }
}

fn local_addr(listener: &tokio::net::TcpListener) -> Result<SocketAddr> {
    listener
        .local_addr()
        .map_err(|e| arco_core::Error::Internal {
            message: format!("failed to read bound listener address: {e}"),
        })
}

type GrpcService = arco_proto::arco::controlplane::v1::control_plane_transaction_service_server::ControlPlaneTransactionServiceServer<grpc_transactions::GrpcControlPlaneTransactionService>;

/// An API server whose listeners are bound but not yet serving.
///
/// Created by [`Server::bind`]; [`BoundServer::run`] serves until the
/// lifecycle's shutdown token fires and the drain completes.
pub struct BoundServer {
    lifecycle: Lifecycle,
    http_addr: SocketAddr,
    grpc_addr: Option<SocketAddr>,
    ops_addr: Option<SocketAddr>,
    http: (tokio::net::TcpListener, Router),
    grpc: Option<(tokio::net::TcpListener, GrpcService)>,
    ops: Option<(tokio::net::TcpListener, Router)>,
}

impl std::fmt::Debug for BoundServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoundServer")
            .field("http_addr", &self.http_addr)
            .field("grpc_addr", &self.grpc_addr)
            .field("ops_addr", &self.ops_addr)
            .field("lifecycle", &self.lifecycle)
            .finish_non_exhaustive()
    }
}

impl BoundServer {
    /// Address of the HTTP listener.
    #[must_use]
    pub const fn http_addr(&self) -> SocketAddr {
        self.http_addr
    }

    /// Address of the gRPC listener; `None` for the governed catalog read profile.
    #[must_use]
    pub const fn grpc_addr(&self) -> Option<SocketAddr> {
        self.grpc_addr
    }

    /// Address of the internal operations listener, when enabled.
    #[must_use]
    pub const fn ops_addr(&self) -> Option<SocketAddr> {
        self.ops_addr
    }

    /// The lifecycle driving this server's shutdown.
    #[must_use]
    pub const fn lifecycle(&self) -> &Lifecycle {
        &self.lifecycle
    }

    /// Serves until shutdown, drains in-flight requests, and returns.
    ///
    /// HTTP uses `axum` graceful shutdown. gRPC keeps `tonic`'s server with
    /// its default transport settings (HTTP/2 only, no stream limit, no
    /// `TCP_NODELAY` on accepted sockets) and drains through
    /// `serve_with_incoming_shutdown`, over an accept stream that closes the
    /// socket on shutdown so new connections are refused. The operations
    /// listener keeps answering, with `/ready` at 503, until this returns or
    /// is dropped.
    ///
    /// In the `arco-api` binary, which arms the process exit, the deadline
    /// watchdog bounds the drain.
    /// An embedder that cancels this future on a runtime it keeps should
    /// expect `axum`/`tonic` connection tasks to finish on their own.
    ///
    /// # Errors
    ///
    /// Returns an error if a listener fails before shutdown.
    pub async fn run(self) -> Result<()> {
        let Self {
            lifecycle,
            http,
            grpc,
            ops,
            ..
        } = self;
        let _ops = ops.map(|(listener, router)| {
            AbortOnDrop::new(tokio::spawn(async move {
                if let Err(error) = axum::serve(listener, router).await {
                    tracing::warn!(error = %error, "operations listener failed");
                }
            }))
        });

        let shutdown = lifecycle.shutdown().clone();
        let (http_listener, router) = http;
        let serve_http = axum::serve(http_listener, router.layer(lifecycle.in_flight("http")))
            .with_graceful_shutdown(shutdown.wait())
            .into_future();
        let serve_http = async move {
            serve_http.await.map_err(|e| arco_core::Error::Internal {
                message: format!("http server error: {e}"),
            })
        };
        let work: Pin<Box<dyn Future<Output = Result<()>> + Send>> = match grpc {
            None => Box::pin(serve_http),
            Some((listener, service)) => {
                // Once its own shutdown signal fires, tonic stops polling its
                // incoming stream but keeps it alive, so the socket would stay
                // bound for the whole drain. Instead the stream ends on
                // shutdown and closes the socket, and tonic, seeing the end,
                // drains its open connections. tonic's own signal never
                // fires; passing one only enables that graceful drain.
                let incoming = incoming_until_shutdown(listener, shutdown);
                let in_flight = lifecycle.in_flight("grpc");
                let serve_grpc = async move {
                    GrpcServer::builder()
                        .layer(in_flight)
                        .add_service(service)
                        .serve_with_incoming_shutdown(incoming, std::future::pending::<()>())
                        .await
                        .map_err(|e| arco_core::Error::Internal {
                            message: format!("gRPC server error: {e}"),
                        })
                };
                Box::pin(async move {
                    tokio::try_join!(serve_http, serve_grpc)?;
                    Ok(())
                })
            }
        };
        lifecycle.run("arco-api", work).await
    }
}

impl Server {
    /// Creates a test router for the server.
    ///
    /// This is useful for integration tests where you want to test
    /// the routes without actually binding to a port.
    ///
    /// # Note
    ///
    /// This method is intended for testing only. It creates a router
    /// using this server's configured storage backend (default: in-memory).
    /// Credential vending is disabled in test mode.
    #[doc(hidden)]
    #[allow(
        clippy::expect_used,
        reason = "invalid fixture configuration is a test bug"
    )]
    pub fn test_router(&self) -> Router {
        let state = self
            .create_state()
            .expect("valid server fixture configuration");
        self.create_router(state, None)
    }

    /// Creates the shared test router with an inline fixture for native creates
    /// on the configured exact control root.
    #[doc(hidden)]
    #[cfg(feature = "test-utils")]
    #[allow(
        clippy::expect_used,
        reason = "invalid fixture configuration is a test bug"
    )]
    pub fn test_router_with_inline_catalog_fixture(
        &self,
        fixture: Arc<dyn arco_catalog::catalog_authority::InlineCatalogFixture>,
    ) -> Router {
        let mut state = self
            .create_state()
            .expect("valid server fixture configuration");
        Arc::get_mut(&mut state)
            .expect("new fixture state is uniquely owned")
            .inline_catalog_fixture = Some(fixture);
        self.create_router(state, None)
    }

    /// Creates a signed request test router with a supplied catalog permission source.
    #[doc(hidden)]
    #[cfg(feature = "test-utils")]
    #[allow(
        clippy::expect_used,
        reason = "invalid fixture configuration or state ownership is a test bug"
    )]
    pub fn test_router_with_catalog_permissions(
        &self,
        permissions: Arc<dyn CompiledPermissionSource>,
    ) -> Router {
        let mut state = self
            .create_state()
            .expect("valid server fixture configuration");
        Arc::get_mut(&mut state)
            .expect("new fixture state is uniquely owned")
            .catalog_permissions = permissions;
        self.create_router(state, None)
    }

    /// Creates the mounted API test router with a fixture S3 table READ issuer.
    #[doc(hidden)]
    #[cfg(feature = "test-utils")]
    #[allow(
        clippy::expect_used,
        reason = "invalid fixture configuration or state ownership is a test bug"
    )]
    pub fn test_router_with_s3_table_read(
        &self,
        vending: arco_uc::s3_table_read::S3TableReadVending,
    ) -> Router {
        let mut state = self
            .create_state()
            .expect("valid server fixture configuration");
        Arc::get_mut(&mut state)
            .expect("new fixture state is uniquely owned")
            .s3_table_read = Some(vending);
        self.create_router(state, None)
    }

    fn s3_table_read_vending(&self) -> Result<Option<arco_uc::s3_table_read::S3TableReadVending>> {
        use arco_core::Error::InvalidInput;
        use arco_uc::s3_table_read::{R2TableReadIssuer, S3TableReadProvider, S3TableReadVending};

        let uc = &self.config.unity_catalog;
        let r2_configured = uc.r2_table_read_enabled
            || uc.r2_table_read_parent_access_key_id.is_some()
            || uc.r2_table_read_parent_secret_access_key.is_some();
        let authenticated =
            uc.enabled && !self.config.debug && self.config.governed_catalog_read.is_none();
        match uc
            .s3_table_read
            .as_ref()
            .map(|binding| (&binding.provider, binding))
        {
            Some((S3TableReadProvider::R2(target), binding)) => {
                if !uc.r2_table_read_enabled || !self.config.posture.is_dev() {
                    return Err(InvalidInput(
                        "UC R2 table READ requires ARCO_UC_R2_TABLE_READ_ENABLED=true and dev posture while R2 ListObjectsV2 prefix isolation is unqualified".into(),
                    ));
                }
                if !authenticated {
                    return Err(InvalidInput(
                        "UC R2 table READ requires the authenticated UC facade".into(),
                    ));
                }
                let (Some(access_key_id), Some(secret_access_key)) = (
                    &uc.r2_table_read_parent_access_key_id,
                    &uc.r2_table_read_parent_secret_access_key,
                ) else {
                    return Err(InvalidInput(
                        "UC R2 table READ requires ARCO_UC_R2_TABLE_READ_PARENT_ACCESS_KEY_ID and ARCO_UC_R2_TABLE_READ_PARENT_SECRET_ACCESS_KEY".into(),
                    ));
                };
                let issuer = R2TableReadIssuer::new(
                    target.clone(),
                    access_key_id.clone(),
                    secret_access_key.clone(),
                )?;
                S3TableReadVending::new(binding.clone(), Arc::new(issuer)).map(Some)
            }
            _ if r2_configured => Err(InvalidInput(
                "UC R2 table READ settings require an R2 binding".into(),
            )),
            #[cfg(feature = "aws")]
            Some((S3TableReadProvider::Aws { region, .. }, binding)) if authenticated => {
                let issuer = arco_uc::s3_table_read::AwsStsTableReadIssuer::new(region.clone());
                S3TableReadVending::new(binding.clone(), Arc::new(issuer)).map(Some)
            }
            Some((S3TableReadProvider::Aws { .. }, _)) => Err(InvalidInput(
                "UC S3 table READ sessions require the aws feature and authenticated UC facade"
                    .into(),
            )),
            None => Ok(None),
        }
    }

    #[allow(clippy::too_many_lines)]
    fn validate_config(&self) -> Result<()> {
        self.validate_indexed_catalog()?;
        self.config.catalog_authority_bindings()?;
        self.config.event_stream_bindings()?;
        let governed = self.config.governed_catalog_read.as_ref();
        self.s3_table_read_vending()?;
        if let Some(profile) = governed {
            profile.validate()?;
            if !profile.delta_preview_table_ids.is_empty()
                && self.config.posture != crate::config::Posture::Private
            {
                return Err(arco_core::Error::InvalidInput(
                    "Delta preview requires private posture".into(),
                ));
            }
            if self.config.debug
                || self.config.catalog_control_v1_root.is_some()
                || !table_read_storage_root(self.config.storage.bucket.as_deref())
                    .is_some_and(|root| root.starts_with("s3://"))
            {
                return Err(arco_core::Error::InvalidInput(
                    "governed catalog read requires authenticated S3 on the legacy catalog authority"
                        .to_string(),
                ));
            }
        }

        if !self.config.posture.is_dev() && self.config.debug {
            return Err(arco_core::Error::InvalidInput(
                "debug mode requires posture=dev".to_string(),
            ));
        }

        self.config.compactor_auth.validate(self.config.debug)?;

        // Enforce "no wildcard in production" for CORS.
        if !self.config.debug
            && self
                .config
                .cors
                .allowed_origins
                .iter()
                .any(|origin| origin == "*")
        {
            return Err(arco_core::Error::InvalidInput(
                "cors.allowed_origins cannot include '*' when debug=false".to_string(),
            ));
        }

        if !self.config.debug && self.config.storage.bucket.is_none() {
            return Err(arco_core::Error::InvalidInput(
                "storage.bucket is required when debug=false".to_string(),
            ));
        }

        // Require JWT configuration in production mode.
        if !self.config.debug {
            let has_hs256_secret = self.config.jwt.hs256_secret.is_some();
            let has_rs256_public_key = self.config.jwt.rs256_public_key_pem.is_some();

            if !has_hs256_secret && !has_rs256_public_key {
                return Err(arco_core::Error::InvalidInput(
                    "jwt.hs256_secret or jwt.rs256_public_key_pem is required when debug=false"
                        .to_string(),
                ));
            }
            if has_hs256_secret && has_rs256_public_key {
                return Err(arco_core::Error::InvalidInput(
                    "jwt.hs256_secret and jwt.rs256_public_key_pem are mutually exclusive"
                        .to_string(),
                ));
            }

            if !self.config.posture.is_dev() || governed.is_some() {
                if self
                    .config
                    .jwt
                    .issuer
                    .as_deref()
                    .is_none_or(|value| value.trim().is_empty())
                {
                    return Err(arco_core::Error::InvalidInput(
                        if governed.is_some() {
                            "jwt.issuer is required for governed catalog read"
                        } else {
                            "jwt.issuer is required when debug=false and posture!=dev"
                        }
                        .to_string(),
                    ));
                }
                if self
                    .config
                    .jwt
                    .audience
                    .as_deref()
                    .is_none_or(|value| value.trim().is_empty())
                {
                    return Err(arco_core::Error::InvalidInput(
                        if governed.is_some() {
                            "jwt.audience is required for governed catalog read"
                        } else {
                            "jwt.audience is required when debug=false and posture!=dev"
                        }
                        .to_string(),
                    ));
                }
            }
        }
        if !self.config.debug && governed.is_none() {
            self.config.task_token.validate().map_err(|err| {
                arco_core::Error::InvalidInput(format!(
                    "task token config invalid when debug=false: {err}"
                ))
            })?;

            if !self.config.posture.is_dev() {
                if self
                    .config
                    .task_token
                    .issuer
                    .as_deref()
                    .is_none_or(|value| value.trim().is_empty())
                {
                    return Err(arco_core::Error::InvalidInput(
                        "task_token.issuer is required when debug=false and posture!=dev"
                            .to_string(),
                    ));
                }
                if self
                    .config
                    .task_token
                    .audience
                    .as_deref()
                    .is_none_or(|value| value.trim().is_empty())
                {
                    return Err(arco_core::Error::InvalidInput(
                        "task_token.audience is required when debug=false and posture!=dev"
                            .to_string(),
                    ));
                }
            }
        }

        if governed.is_none()
            && self.config.http_port != 0
            && self.config.grpc_port != 0
            && self.config.http_port == self.config.grpc_port
        {
            return Err(arco_core::Error::InvalidInput(
                "http_port and grpc_port must differ when both are explicitly configured"
                    .to_string(),
            ));
        }

        Ok(())
    }
}

/// Builder for constructing a server.
pub struct ServerBuilder {
    config: Config,
    storage: Arc<dyn arco_core::storage::StorageBackend>,
    sensor_evaluator: Arc<dyn SensorEvaluator>,
    audit_emitter: Option<Arc<AuditEmitter>>,
    managed_delta_storage: Option<arco_catalog::managed_delta::ManagedDeltaStorage>,
}

impl std::fmt::Debug for ServerBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerBuilder")
            .field("config", &self.config)
            .field("storage", &"<StorageBackend>")
            .field("sensor_evaluator", &"<SensorEvaluator>")
            .field("audit_emitter", &self.audit_emitter.is_some())
            .field(
                "managed_delta_storage",
                &self.managed_delta_storage.is_some(),
            )
            .finish()
    }
}

impl Default for ServerBuilder {
    fn default() -> Self {
        Self {
            config: Config::default(),
            storage: Arc::new(arco_core::storage::MemoryBackend::new()),
            sensor_evaluator: Arc::new(NoopSensorEvaluator),
            audit_emitter: None,
            managed_delta_storage: None,
        }
    }
}

impl ServerBuilder {
    /// Creates a new server builder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the HTTP port.
    #[must_use]
    pub fn http_port(mut self, port: u16) -> Self {
        self.config.http_port = port;
        self
    }

    /// Sets the gRPC port.
    #[must_use]
    pub fn grpc_port(mut self, port: u16) -> Self {
        self.config.grpc_port = port;
        self
    }

    /// Enables debug mode.
    ///
    /// See `Config::debug` for behavior changes (header-based auth vs Authorization).
    #[must_use]
    pub fn debug(mut self, enabled: bool) -> Self {
        self.config.debug = enabled;
        self
    }

    /// Sets the JWT HS256 secret used for bearer token verification.
    ///
    /// Required when `debug` is false.
    #[must_use]
    pub fn jwt_hs256_secret(mut self, secret: impl Into<String>) -> Self {
        self.config.jwt.hs256_secret = Some(Redacted::new(secret.into()));
        self
    }

    /// Sets the full configuration (for advanced use cases or testing).
    #[must_use]
    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }

    /// Sets the storage backend used by request handlers.
    ///
    /// By default, the server uses an in-memory backend intended only for tests/dev.
    #[must_use]
    pub fn storage_backend(mut self, storage: Arc<dyn arco_core::storage::StorageBackend>) -> Self {
        self.storage = storage;
        self
    }

    /// Sets the approved managed Delta analytical store.
    ///
    /// By default the server opens `storage.managed_delta_root` from its
    /// configuration. An embedder (or a test) that already holds the store
    /// supplies it here instead, as it supplies the catalog storage through
    /// [`Self::storage_backend`].
    #[must_use]
    pub fn managed_delta_storage(
        mut self,
        storage: arco_catalog::managed_delta::ManagedDeltaStorage,
    ) -> Self {
        self.managed_delta_storage = Some(storage);
        self
    }

    /// Sets the sensor evaluator used for manual sensor evaluate.
    #[must_use]
    pub fn sensor_evaluator(mut self, evaluator: Arc<dyn SensorEvaluator>) -> Self {
        self.sensor_evaluator = evaluator;
        self
    }

    /// Enables Iceberg REST Catalog endpoints.
    #[must_use]
    pub fn iceberg_enabled(mut self, enabled: bool) -> Self {
        self.config.iceberg.enabled = enabled;
        self
    }

    /// Sets a custom audit emitter (primarily for testing).
    #[must_use]
    pub fn audit_emitter(mut self, emitter: Arc<AuditEmitter>) -> Self {
        self.audit_emitter = Some(emitter);
        self
    }

    /// Builds the server.
    #[must_use]
    pub fn build(self) -> Server {
        Server {
            config: self.config,
            storage: self.storage,
            sensor_evaluator: self.sensor_evaluator,
            audit_emitter: self.audit_emitter,
            managed_delta_storage: self.managed_delta_storage,
            #[cfg(feature = "experimental-indexed-catalog")]
            indexed_catalog: None,
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::{Context, Result};
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    use crate::config::Posture;

    #[tokio::test]
    async fn durable_audit_is_wired_to_server_storage() -> Result<()> {
        let storage = Arc::new(arco_core::storage::MemoryBackend::new());
        let state = AppState::new(Config::default(), storage.clone());
        state
            .durable_audit()
            .probe(&arco_core::audit::DecisionAuditScope::new(
                &arco_core::AuthorityScope::workspace("tenant", "workspace")?,
            ))
            .await?;
        let objects = arco_core::storage::StorageBackend::list(
            &*storage,
            "tenant=tenant/workspace=workspace/decision-audit/v1/probes/",
        )
        .await?;
        assert_eq!(objects.len(), 0);
        Ok(())
    }

    #[test]
    fn test_posture_allows_debug_in_dev() -> Result<()> {
        let mut builder = ServerBuilder::new();
        builder.config.posture = Posture::Dev;
        builder.config.debug = true;

        let server = builder.build();
        server.validate_config()?;
        Ok(())
    }

    #[test]
    fn test_posture_blocks_debug_outside_dev() {
        for posture in [Posture::Private, Posture::Public] {
            let mut builder = ServerBuilder::new();
            builder.config.posture = posture;
            builder.config.debug = true;

            let server = builder.build();
            let err = server.validate_config().unwrap_err();
            assert!(matches!(err, arco_core::Error::InvalidInput(_)));
        }
    }

    #[test]
    fn protocol_public_routes_are_exact() {
        assert!(iceberg_public_route(&Method::GET, "/v1/config"));
        assert!(iceberg_public_route(&Method::HEAD, "/openapi.json"));
        assert!(!iceberg_public_route(&Method::POST, "/v1/config"));
        assert!(!iceberg_public_route(&Method::GET, "/private/v1/config"));
        assert!(!iceberg_public_route(&Method::GET, "/private/openapi.json"));

        assert!(unity_catalog_public_route(&Method::GET, "/openapi.json"));
        assert!(unity_catalog_public_route(&Method::HEAD, "/openapi.json"));
        assert!(!unity_catalog_public_route(&Method::POST, "/openapi.json"));
        assert!(!unity_catalog_public_route(
            &Method::GET,
            "/private/openapi.json"
        ));
    }

    #[tokio::test]
    async fn configured_metrics_secret_enforces_documented_headers() -> Result<()> {
        let mut builder = ServerBuilder::new();
        builder.config.metrics_secret = Some("  metrics-test-secret  ".into());
        let router = builder.build().test_router();

        let denied = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .context("build unauthenticated metrics request")?,
            )
            .await
            .map_err(|err| match err {})?;
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);

        let wrong_secret = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header("X-Metrics-Secret", "wrong-secret")
                    .body(Body::empty())
                    .context("build metrics request with wrong secret")?,
            )
            .await
            .map_err(|err| match err {})?;
        assert_eq!(wrong_secret.status(), StatusCode::UNAUTHORIZED);

        let allowed_custom_header = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header("X-Metrics-Secret", "metrics-test-secret")
                    .body(Body::empty())
                    .context("build authenticated metrics request")?,
            )
            .await
            .map_err(|err| match err {})?;
        assert_ne!(allowed_custom_header.status(), StatusCode::UNAUTHORIZED);

        let allowed_bearer = router
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header(header::AUTHORIZATION, "Bearer metrics-test-secret")
                    .body(Body::empty())
                    .context("build bearer-authenticated metrics request")?,
            )
            .await
            .map_err(|err| match err {})?;
        assert_ne!(allowed_bearer.status(), StatusCode::UNAUTHORIZED);
        Ok(())
    }

    #[tokio::test]
    async fn public_posture_hides_metrics_even_with_configured_secret() -> Result<()> {
        let mut builder = ServerBuilder::new();
        builder.config.posture = Posture::Public;
        builder.config.metrics_secret = Some("metrics-test-secret".into());
        let router = builder.build().test_router();

        let response = router
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header("X-Metrics-Secret", "metrics-test-secret")
                    .body(Body::empty())
                    .context("build public metrics request")?,
            )
            .await
            .map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        Ok(())
    }

    #[test]
    fn invalid_compactor_auth_fails_server_validation() {
        let mut builder = ServerBuilder::new();
        builder.config.compactor_auth.mode = crate::config::CompactorAuthMode::StaticBearer;
        builder.config.compactor_auth.static_bearer_token = None;

        let error = builder
            .build()
            .validate_config()
            .expect_err("missing static compactor token must fail at startup");
        assert!(error.to_string().contains("STATIC_BEARER_TOKEN"));
    }

    fn configure_non_dev_jwt(builder: &mut ServerBuilder) {
        builder.config.debug = false;
        builder.config.posture = Posture::Private;
        builder.config.storage.bucket = Some("test-bucket".to_string());
        builder.config.compactor_url = Some("http://compactor:8081".into());
        builder.config.jwt.hs256_secret = Some("test-secret".into());
        builder.config.task_token.hs256_secret = "test-task-token-secret-at-least-32-bytes".into();
        builder.config.task_token.issuer = Some("task-issuer".to_string());
        builder.config.task_token.audience = Some("task-audience".to_string());
    }

    #[test]
    fn test_local_compactor_allowed_when_debug_false() {
        let mut builder = ServerBuilder::new();
        configure_non_dev_jwt(&mut builder);
        builder.config.compactor_url = None;
        builder.config.jwt.issuer = Some("test-issuer".to_string());
        builder.config.jwt.audience = Some("test-audience".to_string());
        assert!(builder.build().validate_config().is_ok());
    }

    #[test]
    fn governed_catalog_config_requires_exact_admission_and_reader_jwt() -> Result<()> {
        let profile = crate::config::GovernedCatalogReadConfig {
            tenant_id: "pilot".to_string(),
            workspace_id: "analytics".to_string(),
            table_ids: vec![uuid::Uuid::now_v7().to_string()],
            delta_preview_table_ids: Vec::new(),
        };
        let mut config = Config {
            posture: Posture::Private,
            governed_catalog_read: Some(profile.clone()),
            ..Config::default()
        };
        config.storage.bucket = Some("s3://governed-bucket".to_string());
        config.jwt.hs256_secret = Some("reader-test-secret".into());
        config.jwt.issuer = Some("reader-test-issuer".to_string());
        config.jwt.audience = Some("reader-test-audience".to_string());
        let validate = |config: &Config| Server::new(config.clone()).validate_config();
        validate(&config)?;
        let mut preview = profile.clone();
        preview.delta_preview_table_ids = vec![uuid::Uuid::now_v7().to_string()];
        config.governed_catalog_read = Some(preview.clone());
        assert!(validate(&config).is_err());
        preview
            .delta_preview_table_ids
            .clone_from(&profile.table_ids);
        config.governed_catalog_read = Some(preview);
        validate(&config)?;
        config.posture = Posture::Public;
        assert!(validate(&config).is_err());
        config.posture = Posture::Private;
        config.governed_catalog_read = Some(profile.clone());
        config.debug = true;
        assert!(validate(&config).is_err());
        config.debug = false;
        config.jwt.audience = None;
        assert!(
            validate(&config)
                .unwrap_err()
                .to_string()
                .contains("audience")
        );
        config.jwt.audience = Some("reader-test-audience".to_string());
        config.governed_catalog_read = Some(crate::config::GovernedCatalogReadConfig {
            table_ids: vec![profile.table_ids[0].clone(); 2],
            ..profile
        });
        assert!(
            validate(&config)
                .unwrap_err()
                .to_string()
                .contains("distinct")
        );
        Ok(())
    }

    #[test]
    fn test_posture_requires_jwt_issuer_outside_dev() {
        let mut builder = ServerBuilder::new();
        configure_non_dev_jwt(&mut builder);
        builder.config.jwt.audience = Some("test-audience".to_string());

        let server = builder.build();
        let err = server.validate_config().unwrap_err();
        let arco_core::Error::InvalidInput(message) = err else {
            panic!("unexpected error: {err:?}");
        };
        assert!(message.contains("jwt.issuer"));
    }

    #[test]
    fn test_posture_requires_jwt_audience_outside_dev() {
        let mut builder = ServerBuilder::new();
        configure_non_dev_jwt(&mut builder);
        builder.config.jwt.issuer = Some("test-issuer".to_string());

        let server = builder.build();
        let err = server.validate_config().unwrap_err();
        let arco_core::Error::InvalidInput(message) = err else {
            panic!("unexpected error: {err:?}");
        };
        assert!(message.contains("jwt.audience"));
    }

    #[test]
    fn test_posture_rejects_empty_jwt_claims_outside_dev() {
        let mut builder = ServerBuilder::new();
        configure_non_dev_jwt(&mut builder);
        builder.config.jwt.issuer = Some(" ".to_string());
        builder.config.jwt.audience = Some(String::new());

        let server = builder.build();
        let err = server.validate_config().unwrap_err();
        let arco_core::Error::InvalidInput(message) = err else {
            panic!("unexpected error: {err:?}");
        };
        assert!(message.contains("jwt.issuer"));
    }

    #[test]
    fn test_posture_accepts_jwt_claims_outside_dev() -> Result<()> {
        let mut builder = ServerBuilder::new();
        configure_non_dev_jwt(&mut builder);
        builder.config.jwt.issuer = Some("test-issuer".to_string());
        builder.config.jwt.audience = Some("test-audience".to_string());

        let server = builder.build();
        server.validate_config()?;
        Ok(())
    }

    #[test]
    fn test_posture_requires_task_token_issuer_outside_dev() {
        let mut builder = ServerBuilder::new();
        configure_non_dev_jwt(&mut builder);
        builder.config.jwt.issuer = Some("test-issuer".to_string());
        builder.config.jwt.audience = Some("test-audience".to_string());
        builder.config.task_token.issuer = None;

        let server = builder.build();
        let err = server.validate_config().unwrap_err();
        let arco_core::Error::InvalidInput(message) = err else {
            panic!("unexpected error: {err:?}");
        };
        assert!(message.contains("task_token.issuer"));
    }

    #[test]
    fn test_posture_requires_task_token_audience_outside_dev() {
        let mut builder = ServerBuilder::new();
        configure_non_dev_jwt(&mut builder);
        builder.config.jwt.issuer = Some("test-issuer".to_string());
        builder.config.jwt.audience = Some("test-audience".to_string());
        builder.config.task_token.audience = None;

        let server = builder.build();
        let err = server.validate_config().unwrap_err();
        let arco_core::Error::InvalidInput(message) = err else {
            panic!("unexpected error: {err:?}");
        };
        assert!(message.contains("task_token.audience"));
    }

    #[tokio::test]
    async fn test_health_endpoint() -> Result<()> {
        let server = ServerBuilder::new().build();
        let router = server.test_router();

        let request = Request::builder()
            .uri("/health")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;

        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .context("read response body")?;
        let health: HealthResponse = serde_json::from_slice(&body).context("parse JSON body")?;
        assert_eq!(health.status, "ok");
        Ok(())
    }

    #[tokio::test]
    async fn test_version_endpoint_reports_build_provenance() -> Result<()> {
        let mut builder = ServerBuilder::new();
        builder.config.code_version = Some("uat-code-version".to_string());
        let server = builder.build();
        let router = server.test_router();

        let request = Request::builder()
            .uri("/version")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;

        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), 2048)
            .await
            .context("read response body")?;
        let version: serde_json::Value =
            serde_json::from_slice(&body).context("parse JSON body")?;

        assert_eq!(version["service"], "arco-api");
        assert_eq!(version["packageVersion"], env!("CARGO_PKG_VERSION"));
        assert_eq!(version["codeVersion"], "uat-code-version");
        assert_eq!(version["gitSha"], "unknown");
        assert_eq!(version["image"], "unknown");
        assert_eq!(version["cloudRunRevision"], "unknown");
        Ok(())
    }

    #[test]
    fn test_first_env_value_skips_empty_before_fallback() {
        let value = first_nonempty_env_value(["", "   ", "fallback"]);

        assert_eq!(value.as_deref(), Some("fallback"));
    }

    #[tokio::test]
    async fn test_ready_endpoint() -> Result<()> {
        let server = ServerBuilder::new().build();
        let router = server.test_router();

        let request = Request::builder()
            .uri("/ready")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;

        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .context("read response body")?;
        let ready: ReadyResponse = serde_json::from_slice(&body).context("parse JSON body")?;
        assert!(ready.ready);
        Ok(())
    }

    #[tokio::test]
    async fn test_iceberg_config_endpoint() -> Result<()> {
        let server = ServerBuilder::new().iceberg_enabled(true).build();
        let router = server.test_router();

        let request = Request::builder()
            .uri("/iceberg/v1/config")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;

        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), 2048)
            .await
            .context("read response body")?;
        let config: serde_json::Value = serde_json::from_slice(&body).context("parse JSON body")?;

        // Verify the response has expected structure
        assert!(config.get("overrides").is_some());
        assert!(config.get("defaults").is_some());
        Ok(())
    }

    #[tokio::test]
    async fn test_iceberg_openapi_endpoint() -> Result<()> {
        let server = ServerBuilder::new().iceberg_enabled(true).build();
        let router = server.test_router();

        let request = Request::builder()
            .uri("/iceberg/openapi.json")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;

        assert_eq!(response.status(), StatusCode::OK);
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok());
        assert!(content_type.is_some_and(|value| value.starts_with("application/json")));

        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .context("read response body")?;
        let text = String::from_utf8(body.to_vec()).context("decode response body")?;
        assert!(text.contains("Iceberg REST Catalog API"));
        Ok(())
    }

    #[tokio::test]
    async fn test_iceberg_auth_uses_iceberg_error_schema() -> Result<()> {
        let server = ServerBuilder::new()
            .debug(true)
            .iceberg_enabled(true)
            .build();
        let router = server.test_router();

        let request = Request::builder()
            .uri("/iceberg/v1/arco/namespaces")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let body = axum::body::to_bytes(response.into_body(), 2048)
            .await
            .context("read response body")?;
        let payload: serde_json::Value =
            serde_json::from_slice(&body).context("parse JSON body")?;

        let error = payload.get("error").context("missing error field")?;
        assert_eq!(
            error.get("type").and_then(|value| value.as_str()),
            Some("UnauthorizedException")
        );
        assert_eq!(
            error.get("code").and_then(serde_json::Value::as_u64),
            Some(401)
        );
        Ok(())
    }

    #[tokio::test]
    async fn iceberg_routes_are_rate_limited_per_tenant() -> Result<()> {
        let mut builder = ServerBuilder::new();
        builder.config.rate_limit.default_requests_per_minute = 1;
        builder.config.rate_limit.burst_size = 1;
        let server = builder.debug(true).iceberg_enabled(true).build();
        let router = server.test_router();

        for (tenant, expected) in [
            ("acme", StatusCode::NOT_FOUND),
            ("bravo", StatusCode::NOT_FOUND),
            ("acme", StatusCode::TOO_MANY_REQUESTS),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/iceberg/v1/arco/namespaces")
                        .header("X-Tenant-Id", tenant)
                        .header("X-Workspace-Id", "analytics")
                        .body(Body::empty())
                        .context("build request")?,
                )
                .await
                .map_err(|err| match err {})?;

            assert_eq!(
                response.status(),
                expected,
                "tenant {tenant} should have an independent Iceberg rate-limit bucket",
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn public_iceberg_routes_share_rate_limit_bucket_when_tenant_header_rotates() -> Result<()>
    {
        for path in ["/iceberg/v1/config", "/iceberg/openapi.json"] {
            let mut builder = ServerBuilder::new();
            builder.config.rate_limit.default_requests_per_minute = 1;
            builder.config.rate_limit.burst_size = 1;
            let server = builder.debug(true).iceberg_enabled(true).build();
            let router = server.test_router();

            for (tenant, expected) in [
                ("acme", StatusCode::OK),
                ("bravo", StatusCode::TOO_MANY_REQUESTS),
            ] {
                let response = router
                    .clone()
                    .oneshot(
                        Request::builder()
                            .uri(path)
                            .header("X-Tenant-Id", tenant)
                            .header("X-Workspace-Id", "analytics")
                            .body(Body::empty())
                            .context("build request")?,
                    )
                    .await
                    .map_err(|err| match err {})?;

                assert_eq!(
                    response.status(),
                    expected,
                    "public Iceberg requests should share a rate-limit bucket even when X-Tenant-Id rotates to {tenant} for {path}",
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn public_iceberg_routes_without_tenant_share_rate_limit_bucket() -> Result<()> {
        for path in ["/iceberg/v1/config", "/iceberg/openapi.json"] {
            let mut builder = ServerBuilder::new();
            builder.config.rate_limit.default_requests_per_minute = 1;
            builder.config.rate_limit.burst_size = 1;
            let server = builder.debug(true).iceberg_enabled(true).build();
            let router = server.test_router();

            for expected in [StatusCode::OK, StatusCode::TOO_MANY_REQUESTS] {
                let response = router
                    .clone()
                    .oneshot(
                        Request::builder()
                            .uri(path)
                            .body(Body::empty())
                            .context("build request")?,
                    )
                    .await
                    .map_err(|err| match err {})?;

                assert_eq!(
                    response.status(),
                    expected,
                    "public Iceberg requests without tenant headers should share a rate-limit bucket for {path}",
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn unity_catalog_routes_are_rate_limited_per_tenant() -> Result<()> {
        let mut builder = ServerBuilder::new();
        builder.config.unity_catalog.enabled = true;
        builder.config.rate_limit.default_requests_per_minute = 1;
        builder.config.rate_limit.burst_size = 1;
        let server = builder.debug(true).build();
        let router = server.test_router();

        for (tenant, expected) in [
            ("acme", StatusCode::OK),
            ("bravo", StatusCode::OK),
            ("acme", StatusCode::TOO_MANY_REQUESTS),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/2.1/unity-catalog/catalogs")
                        .header("X-Tenant-Id", tenant)
                        .header("X-Workspace-Id", "analytics")
                        .body(Body::empty())
                        .context("build request")?,
                )
                .await
                .map_err(|err| match err {})?;

            assert_eq!(
                response.status(),
                expected,
                "tenant {tenant} should have an independent UC rate-limit bucket",
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn public_unity_catalog_routes_share_rate_limit_bucket_when_tenant_header_rotates()
    -> Result<()> {
        let mut builder = ServerBuilder::new();
        builder.config.unity_catalog.enabled = true;
        builder.config.rate_limit.default_requests_per_minute = 1;
        builder.config.rate_limit.burst_size = 1;
        let server = builder.debug(true).build();
        let router = server.test_router();

        for (tenant, expected) in [
            ("acme", StatusCode::OK),
            ("bravo", StatusCode::TOO_MANY_REQUESTS),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/2.1/unity-catalog/openapi.json")
                        .header("X-Tenant-Id", tenant)
                        .header("X-Workspace-Id", "analytics")
                        .body(Body::empty())
                        .context("build request")?,
                )
                .await
                .map_err(|err| match err {})?;

            assert_eq!(
                response.status(),
                expected,
                "public UC requests should share a rate-limit bucket even when X-Tenant-Id rotates to {tenant}",
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn public_unity_catalog_routes_without_tenant_share_rate_limit_bucket() -> Result<()> {
        let mut builder = ServerBuilder::new();
        builder.config.unity_catalog.enabled = true;
        builder.config.rate_limit.default_requests_per_minute = 1;
        builder.config.rate_limit.burst_size = 1;
        let server = builder.debug(true).build();
        let router = server.test_router();

        for expected in [StatusCode::OK, StatusCode::TOO_MANY_REQUESTS] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/2.1/unity-catalog/openapi.json")
                        .body(Body::empty())
                        .context("build request")?,
                )
                .await
                .map_err(|err| match err {})?;

            assert_eq!(
                response.status(),
                expected,
                "public UC requests without tenant headers should share a rate-limit bucket",
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_iceberg_disabled_by_default() -> Result<()> {
        let server = ServerBuilder::new().build();
        let router = server.test_router();

        let request = Request::builder()
            .uri("/iceberg/v1/config")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;

        // When Iceberg is disabled, the route should not exist (404)
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        Ok(())
    }
}
