//! API error types and HTTP response mapping.

use axum::Json;
use axum::http::HeaderValue;
use axum::http::StatusCode;
use axum::http::header::HeaderName;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde_json::Value;
use utoipa::ToSchema;

use arco_catalog::CatalogError;
use arco_core::Error as CoreError;
use arco_flow::error::WorkspaceRefusal;

use crate::redaction::redact_diagnostic;

/// API result type.
pub type ApiResult<T> = Result<T, ApiError>;

/// Standard JSON error response body.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ApiErrorBody {
    /// Stable machine-readable error code.
    pub code: String,
    /// Human-readable message (safe for clients).
    pub message: String,
    /// Optional error category (e.g., `unprocessable_entity`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    /// Optional request ID for correlation.
    pub request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    /// Optional structured diagnostics payload.
    pub details: Option<Value>,
}

/// HTTP API error with stable machine-readable code.
#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    error: Option<&'static str>,
    request_id: Option<String>,
    details: Option<Value>,
    retry_after_secs: Option<u64>,
    missing_flow_pointer: bool,
}

impl ApiError {
    /// Returns an error response for invalid input.
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "BAD_REQUEST", message)
    }

    /// Returns an error response for authentication failures.
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", message)
    }

    /// Returns an error response when the Authorization header is missing.
    #[must_use]
    pub fn missing_auth() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "MISSING_AUTH",
            "Authorization header required",
        )
    }

    /// Returns an error response when the bearer token is invalid.
    #[must_use]
    pub fn invalid_token() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "INVALID_TOKEN",
            "Invalid bearer token",
        )
    }

    /// Returns an error response for authorization failures.
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, "FORBIDDEN", message)
    }

    /// Returns an error response for internal artifacts with private columns.
    ///
    /// Raw artifacts carrying private columns (for example `commits.parquet`
    /// with its commit-authority witness columns) must never be handed out as
    /// signed URLs.
    pub fn projection_only_artifact(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, "PROJECTION_ONLY_ARTIFACT", message)
    }

    /// Returns an error response for missing resources.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "NOT_FOUND", message)
    }

    /// Returns an error response for a retired resource.
    pub(crate) fn gone(message: impl Into<String>) -> Self {
        Self::new(StatusCode::GONE, "GONE", message)
    }

    /// Returns an error response for conflict (already exists / CAS).
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, "CONFLICT", message)
    }

    /// Refuses a whole Flow workspace (`409`, with the code of the refusal).
    pub(crate) fn refused_flow_workspace(refusal: WorkspaceRefusal, message: String) -> Self {
        Self::new(StatusCode::CONFLICT, refusal.code(), message)
    }

    /// The conflict of a workspace that stays refused until an operator acts. Its
    /// code comes from `workspace_conflict_code` of the Flow error.
    pub(crate) fn flow_workspace_conflict(code: &'static str, message: String) -> Self {
        Self::new(StatusCode::CONFLICT, code, message)
    }

    /// The response for a Flow error that refuses the whole workspace.
    pub(crate) fn from_flow_refusal(error: &arco_flow::error::Error) -> Option<Self> {
        let refusal = error.workspace_refusal()?;
        Some(Self::refused_flow_workspace(refusal, error.to_string()))
    }

    pub(crate) fn missing_flow_pointer(message: String) -> Self {
        Self {
            missing_flow_pointer: true,
            ..Self::conflict(message)
        }
    }

    pub(crate) fn into_missing_flow_pointer(self) -> Result<String, Self> {
        if self.missing_flow_pointer {
            Ok(self.message)
        } else {
            Err(self)
        }
    }

    /// Refuses to cancel a run that has finished executing and only awaits
    /// owner verification of a required output (`409`, code
    /// `run_awaiting_publication`). The verification settles the run; a
    /// caller cancelling many runs can skip it as it skips a finished run.
    pub fn run_awaiting_publication(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, "run_awaiting_publication", message)
    }

    /// Returns an error response when the request media type is not supported.
    pub fn unsupported_media_type(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "UNSUPPORTED_MEDIA_TYPE",
            message,
        )
    }

    /// Returns an error response for failed preconditions (`If-Match`).
    pub fn precondition_failed(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::PRECONDITION_FAILED,
            "PRECONDITION_FAILED",
            message,
        )
    }

    /// Returns an error response when a request times out.
    pub fn request_timeout(message: impl Into<String>) -> Self {
        Self::new(StatusCode::REQUEST_TIMEOUT, "REQUEST_TIMEOUT", message)
    }

    /// Returns an internal error response.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL", message)
    }

    /// 503 `DELTA_REPLAY_INDEX_UNAVAILABLE`: the placement-independent Delta
    /// replay index could not be read or written (ADR-045 section 7.2). For a
    /// failed reservation nothing was committed; for a failed completion the
    /// commit is durable and the key stays bound to its principal, whose
    /// identical retry completes it.
    #[must_use]
    pub fn delta_replay_index_unavailable() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "DELTA_REPLAY_INDEX_UNAVAILABLE",
            "delta_replay_index_unavailable",
        )
    }

    /// 409 `DELTA_COMMIT_OUTCOME_UNAVAILABLE`: a keyed Delta commit's
    /// reservation is pending and its table or managed placement is gone, so
    /// whether it committed cannot be determined (ADR-045 section 7.2). The
    /// server never reports a completion it cannot prove; the outcome stays
    /// unavailable for that key.
    #[must_use]
    pub fn delta_commit_outcome_unavailable() -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "DELTA_COMMIT_OUTCOME_UNAVAILABLE",
            "delta_commit_outcome_unavailable",
        )
    }

    /// 409 `DELTA_IDEMPOTENCY_KEY_UNSETTLED`: an identical retry of a keyed
    /// Delta commit was refused again while the key's reservation is pending
    /// (ADR-045 section 7.2). A refusal does not prove that nothing commits
    /// under the key, so the key stays bound to this request: the client
    /// retries the identical request, or sends a corrected request (for
    /// example a fresh `read_version`) with a new Idempotency-Key. A
    /// different payload under this key stays an idempotency conflict.
    #[must_use]
    pub fn delta_idempotency_key_unsettled() -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "DELTA_IDEMPOTENCY_KEY_UNSETTLED",
            "delta_idempotency_key_unsettled: retry the identical request, or send a corrected request with a new Idempotency-Key",
        )
    }

    /// Builds an API error from an HTTP status and message.
    pub fn from_status_and_message(status: u16, message: impl Into<String>) -> Self {
        let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let message = message.into();
        match status {
            StatusCode::BAD_REQUEST => Self::bad_request(message),
            StatusCode::UNAUTHORIZED => Self::unauthorized(message),
            StatusCode::FORBIDDEN => Self::forbidden(message),
            StatusCode::NOT_FOUND => Self::not_found(message),
            StatusCode::CONFLICT => Self::conflict(message),
            StatusCode::UNSUPPORTED_MEDIA_TYPE => Self::unsupported_media_type(message),
            StatusCode::PRECONDITION_FAILED => Self::precondition_failed(message),
            StatusCode::NOT_ACCEPTABLE => Self::not_acceptable(message),
            StatusCode::NOT_IMPLEMENTED => Self::not_implemented(message),
            StatusCode::REQUEST_TIMEOUT => Self::request_timeout(message),
            StatusCode::TOO_MANY_REQUESTS => {
                Self::new(StatusCode::TOO_MANY_REQUESTS, "TOO_MANY_REQUESTS", message)
            }
            StatusCode::UNPROCESSABLE_ENTITY => {
                Self::unprocessable_entity("UNPROCESSABLE_ENTITY", message)
            }
            StatusCode::SERVICE_UNAVAILABLE if message == "scope_not_ready" => {
                Self::new(status, "scope_not_ready", "The catalog scope is not ready")
                    .with_retry_after(1)
            }
            _ => Self::new(status, "UPSTREAM_ERROR", message),
        }
    }

    /// Returns an error response for unsupported operations (406).
    pub fn not_acceptable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_ACCEPTABLE, "NOT_ACCEPTABLE", message)
    }

    /// Returns a not implemented error response.
    pub fn not_implemented(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_IMPLEMENTED, "NOT_IMPLEMENTED", message)
    }

    /// The durable decision-audit sink is unavailable.
    #[must_use]
    pub fn audit_unavailable() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "audit_unavailable",
            "Audit service unavailable",
        )
        .with_retry_after(1)
    }

    /// Returns bounded backpressure when overlapping probes repeatedly race with cleanup.
    #[must_use]
    pub fn managed_storage_probe_busy() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "MANAGED_STORAGE_PROBE_BUSY",
            "Managed storage probe is busy; retry the same operation",
        )
        .with_retry_after(1)
    }

    /// Reports that another writer held the catalog lock for the whole bounded wait.
    ///
    /// The refused request applied nothing, and a later retry can succeed. This
    /// says nothing about an earlier request with the same key. It is distinct from
    /// the 412 for a stale version, which needs a reload and not a retry.
    #[must_use]
    pub fn catalog_write_busy() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "CATALOG_WRITE_BUSY",
            "Another catalog write holds the lock; retry shortly",
        )
        .with_retry_after(5)
    }

    /// Reports that concurrent writers kept the request from committing for the
    /// whole conflict retry budget.
    ///
    /// The refused request applied nothing, and repeating it can succeed. This says
    /// nothing about an earlier request with the same key. It shares
    /// the stable busy code with lock contention so clients handle one signal,
    /// and is distinct from a `409` conflict the caller must resolve.
    #[must_use]
    pub fn catalog_write_contended() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "CATALOG_WRITE_BUSY",
            "Concurrent catalog writes kept this request from committing; retry shortly",
        )
        .with_retry_after(1)
    }

    /// The request did not run, and whether it ran before is no longer known.
    fn outcome_unavailable(message: String) -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "CATALOG_AUTHORITY_OUTCOME_UNAVAILABLE",
            message,
        )
    }

    /// Logs the internal detail of an exhausted conflict retry budget and returns
    /// the redacted retryable refusal.
    fn contended(internal_message: &str) -> Self {
        tracing::warn!(
            internal_error = %redact_diagnostic(internal_message),
            "catalog conflict retry budget exhausted"
        );
        Self::catalog_write_contended()
    }

    /// Rejects table-format commit coordination for the `control/v1` pilot.
    #[must_use]
    pub fn catalog_table_commit_disabled() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "CATALOG_AUTHORITY_TABLE_COMMIT_DISABLED",
            "Table-format commits are not enabled for the control/v1 catalog-DDL pilot",
        )
        .with_retry_after(5)
    }

    /// Rejects the legacy control-plane catalog transaction protocol for a
    /// root whose catalog authority is `control/v1`.
    #[must_use]
    pub fn legacy_catalog_transaction_disabled() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "CATALOG_AUTHORITY_LEGACY_TRANSACTION_DISABLED",
            "The legacy catalog transaction protocol cannot write a control/v1 authority root",
        )
        .with_retry_after(5)
    }

    /// Refuses a catalog snapshot-projection surface when no projection for
    /// the selected `control/v1` authority has been materialized yet.
    #[must_use]
    pub fn catalog_projection_unavailable() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "CATALOG_AUTHORITY_PROJECTION_UNAVAILABLE",
            "The asynchronous catalog projection is not available for this control/v1 root",
        )
        .with_retry_after(5)
    }

    /// Table authorization could not be evaluated for this scope: the permission
    /// view is unavailable, stale, or not admitted. Fail-closed, and independent
    /// of whether any table exists.
    #[must_use]
    pub fn table_authorization_unavailable() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "TABLE_AUTHORIZATION_UNAVAILABLE",
            "Table authorization is not available for this scope",
        )
        .with_retry_after(5)
    }

    /// Returns an unprocessable entity error response.
    pub fn unprocessable_entity(code: &'static str, message: impl Into<String>) -> Self {
        Self::new_with_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            code,
            message,
            Some("unprocessable_entity"),
        )
    }

    /// Attaches a request ID for correlation.
    #[must_use]
    pub fn with_request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    /// Returns the HTTP status code for this error.
    #[must_use]
    pub const fn status(&self) -> StatusCode {
        self.status
    }

    /// Returns the human-readable error message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Returns the request ID, if one was attached.
    #[must_use]
    pub fn request_id(&self) -> Option<&str> {
        self.request_id.as_deref()
    }

    /// Returns the stable machine-readable error code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        self.code
    }

    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self::new_with_error(status, code, message, None)
    }

    fn new_with_error(
        status: StatusCode,
        code: &'static str,
        message: impl Into<String>,
        error: Option<&'static str>,
    ) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            error,
            request_id: None,
            details: None,
            retry_after_secs: None,
            missing_flow_pointer: false,
        }
    }

    /// Attaches structured diagnostics payload to the error body.
    #[must_use]
    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }

    /// Attaches a Retry-After header value in seconds.
    #[must_use]
    pub fn with_retry_after(mut self, seconds: u64) -> Self {
        self.retry_after_secs = Some(seconds);
        self
    }

    /// Returns a 409 Conflict for in-progress idempotent requests with Retry-After header.
    #[must_use]
    pub fn conflict_in_progress(retry_after_secs: u64) -> Self {
        Self::conflict("Request already in progress").with_retry_after(retry_after_secs)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let request_id = self.request_id;
        let details = self.details;
        let retry_after_secs = self.retry_after_secs;
        let mut response = (
            self.status,
            Json(ApiErrorBody {
                code: self.code.to_string(),
                message: self.message,
                error: self.error.map(str::to_string),
                request_id: request_id.clone(),
                details,
            }),
        )
            .into_response();

        if let Some(request_id) = request_id
            && let Ok(value) = HeaderValue::from_str(&request_id)
        {
            response
                .headers_mut()
                .insert(HeaderName::from_static("x-request-id"), value);
        }

        if let Some(secs) = retry_after_secs
            && let Ok(value) = HeaderValue::from_str(&secs.to_string())
        {
            response
                .headers_mut()
                .insert(HeaderName::from_static("retry-after"), value);
        }

        response
    }
}

impl From<CatalogError> for ApiError {
    fn from(value: CatalogError) -> Self {
        match value {
            CatalogError::AuditUnavailable => Self::audit_unavailable(),
            CatalogError::Validation { message } => Self::bad_request(message),
            CatalogError::AlreadyExists { entity, name } => {
                Self::conflict(format!("{entity} already exists: {name}"))
            }
            CatalogError::NotFound { entity, name } => {
                Self::not_found(format!("{entity} not found: {name}"))
            }
            CatalogError::PreconditionFailed { message } => Self::precondition_failed(message),
            CatalogError::CasFailed { message } => Self::conflict(message).with_retry_after(1),
            CatalogError::StaleWriterEpoch { message } => {
                tracing::warn!(internal_error = %redact_diagnostic(&message), "catalog authority fencing failure");
                Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "CATALOG_AUTHORITY_FENCED",
                    "Catalog authority fencing check failed",
                )
                .with_retry_after(1)
            }
            CatalogError::AmbiguousAuthorityOutcome { message } => {
                tracing::warn!(
                    internal_error = %redact_diagnostic(&message),
                    "ambiguous catalog authority outcome"
                );
                Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "CATALOG_AUTHORITY_UNKNOWN_OUTCOME",
                    "Catalog mutation outcome is not yet known",
                )
                .with_retry_after(1)
            }
            CatalogError::OutcomeUnavailable { message } => Self::outcome_unavailable(message),
            CatalogError::MaintenanceBackpressure { message } => {
                tracing::warn!(internal_error = %redact_diagnostic(&message), "catalog authority maintenance backpressure");
                Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "CATALOG_AUTHORITY_MAINTENANCE_BACKPRESSURE",
                    "Catalog authority maintenance is catching up",
                )
                .with_retry_after(5)
            }
            CatalogError::LockContended { message } => {
                tracing::warn!(internal_error = %redact_diagnostic(&message), "catalog write lock busy");
                Self::catalog_write_busy()
            }
            CatalogError::ConflictBudgetExhausted { message } => Self::contended(&message),
            CatalogError::UnsupportedAuthorityFormat { message } => {
                tracing::warn!(internal_error = %redact_diagnostic(&message), "unsupported catalog authority format");
                Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "CATALOG_AUTHORITY_UNSUPPORTED_FORMAT",
                    "Catalog authority format is not supported by this server",
                )
                .with_retry_after(5)
            }
            CatalogError::FormatMarkerUnreadable { path } => {
                tracing::warn!(path = %path, "format-capability marker is unreadable");
                Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "FORMAT_MARKER_UNREADABLE",
                    format!(
                        "this server needs read access to the scope's format-capability marker at {path} (relative to the workspace root)"
                    ),
                )
            }
            CatalogError::RequestFailed {
                http_status,
                message,
            } => Self::from_status_and_message(http_status, message),
            // Storage and integrity failures expose stable public codes and
            // messages. Operator logs retain the cause with URLs and
            // credential headers sanitized.
            CatalogError::Storage { message } => {
                tracing::warn!(internal_error = %redact_diagnostic(&message), "catalog storage error");
                Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "CATALOG_AUTHORITY_UNAVAILABLE",
                    "Catalog authority is temporarily unavailable",
                )
                .with_retry_after(1)
            }
            CatalogError::Serialization { message }
            | CatalogError::Parquet { message }
            | CatalogError::InvariantViolation { message } => {
                tracing::warn!(internal_error = %redact_diagnostic(&message), "redacted corrupt catalog authority state");
                Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "CATALOG_AUTHORITY_CORRUPT",
                    "Catalog authority state failed integrity validation",
                )
            }
            CatalogError::UnsupportedOperation { message } => Self::not_acceptable(message),
            error => {
                tracing::warn!(internal_error = %redact_diagnostic(&error.to_string()), "redacted unknown catalog authority error");
                Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "CATALOG_AUTHORITY_UNAVAILABLE",
                    "Catalog authority is temporarily unavailable",
                )
                .with_retry_after(1)
            }
        }
    }
}

impl From<CoreError> for ApiError {
    fn from(value: CoreError) -> Self {
        match value {
            CoreError::InvalidId { message }
            | CoreError::InvalidInput(message)
            | CoreError::Validation { message } => Self::bad_request(message),
            CoreError::AuditUnavailable => Self::audit_unavailable(),
            CoreError::TenantIsolation { message } => Self::forbidden(message),
            CoreError::NotFound(message) => Self::not_found(message),
            CoreError::ResourceNotFound { resource_type, id } => {
                Self::not_found(format!("{resource_type} not found: {id}"))
            }
            CoreError::PreconditionFailed { message } => Self::precondition_failed(message),
            CoreError::Storage { message, source } => {
                let source = source.map(|error| redact_diagnostic(&error.to_string()));
                tracing::warn!(
                    internal_error = %redact_diagnostic(&message),
                    source = source.as_deref(),
                    "storage operation failed"
                );
                Self::internal("Storage operation failed")
            }
            CoreError::Serialization { message } | CoreError::Internal { message } => {
                Self::internal(message)
            }
            error => Self::internal(error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_unavailable_response_is_retryable_and_stable() {
        let error = ApiError::from(CoreError::AuditUnavailable);
        assert_eq!(error.code(), "audit_unavailable");
        let response = error.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get("retry-after").unwrap(), "1");
    }

    #[test]
    fn storage_error_diagnostics_redact_provider_details() {
        use std::io::{Read, Seek};

        let signature = "storage-error-url-sentinel";
        let password = "storage-error-password-sentinel";
        let header = "storage-error-header-sentinel";
        let message = format!(
            "provider denied GET url=\"https://user:{password}@storage.example/object?sig={signature}\" Authorization: Bearer {header}"
        );
        let source = std::io::Error::other(
            "upstream timeout at https://storage.example/object?token=storage-source-token-sentinel",
        );
        let mut log_file = tempfile::tempfile().expect("log file");
        let subscriber = tracing_subscriber::fmt()
            .with_writer(log_file.try_clone().expect("log writer"))
            .without_time()
            .finish();
        let (core, catalog, ambiguous) = tracing::subscriber::with_default(subscriber, || {
            (
                ApiError::from(CoreError::storage_with_source(&message, source)),
                ApiError::from(CatalogError::Storage {
                    message: message.clone(),
                }),
                ApiError::from(CatalogError::AmbiguousAuthorityOutcome { message }),
            )
        });
        assert_eq!(core.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(core.message(), "Storage operation failed");
        assert_eq!(catalog.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(ambiguous.status(), StatusCode::SERVICE_UNAVAILABLE);
        let mut logs = String::new();
        log_file.rewind().expect("rewind logs");
        log_file.read_to_string(&mut logs).expect("read logs");
        assert!(logs.contains("catalog storage error"));
        assert!(logs.contains("ambiguous catalog authority outcome"));
        assert!(logs.contains("storage operation failed"));
        assert!(logs.contains("provider denied GET"));
        assert!(logs.contains("https://storage.example/object?sig=REDACTED"));
        assert!(logs.contains("upstream timeout"));
        for (field, sentinel) in [
            ("signature", signature),
            ("password", password),
            ("Authorization", header),
            ("source token", "storage-source-token-sentinel"),
        ] {
            assert!(!logs.contains(sentinel), "{field} leaked in storage logs");
            for error in [&core, &catalog, &ambiguous] {
                assert!(
                    !format!("{error:?}").contains(sentinel),
                    "{field} leaked in API error"
                );
            }
        }
    }

    #[test]
    fn test_lock_contention_is_a_retryable_503_distinct_from_a_stale_version() {
        let busy = ApiError::from(CatalogError::LockContended {
            message: "lock held by 01HOLDER after 10 retries".to_string(),
        });
        assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(busy.code(), "CATALOG_WRITE_BUSY");
        assert!(!busy.message().contains("01HOLDER"));
        let response = busy.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response
                .headers()
                .get("retry-after")
                .expect("Retry-After header should be present")
                .to_str()
                .unwrap(),
            "5"
        );

        let stale = ApiError::from(CatalogError::PreconditionFailed {
            message: "version mismatch".to_string(),
        });
        assert_eq!(stale.status(), StatusCode::PRECONDITION_FAILED);
        assert_ne!(stale.code(), "CATALOG_WRITE_BUSY");
    }

    #[test]
    fn test_conflict_in_progress_has_retry_after() {
        let error = ApiError::conflict_in_progress(5);
        assert_eq!(error.status(), StatusCode::CONFLICT);
        assert_eq!(error.code(), "CONFLICT");
        assert!(error.message().contains("in progress"));

        let response = error.into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);

        let retry_after = response
            .headers()
            .get("retry-after")
            .expect("Retry-After header should be present");
        assert_eq!(retry_after.to_str().unwrap(), "5");
    }

    #[test]
    fn test_with_retry_after_sets_header() {
        let error = ApiError::conflict("test").with_retry_after(10);
        let response = error.into_response();

        let retry_after = response
            .headers()
            .get("retry-after")
            .expect("Retry-After header should be present");
        assert_eq!(retry_after.to_str().unwrap(), "10");
    }

    #[test]
    fn test_regular_conflict_has_no_retry_after() {
        let error = ApiError::conflict("test");
        let response = error.into_response();

        assert!(response.headers().get("retry-after").is_none());
    }

    #[test]
    fn cas_failed_conflict_advertises_retry_after() {
        let error = ApiError::from(CatalogError::CasFailed {
            message: "control catalog conflict retry budget exhausted after 1.5 seconds"
                .to_string(),
        });
        assert_eq!(error.status(), StatusCode::CONFLICT);

        let response = error.into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let retry_after = response
            .headers()
            .get("retry-after")
            .expect("Retry-After header should be present on retry budget exhaustion");
        assert_eq!(retry_after.to_str().unwrap(), "1");
    }

    #[test]
    fn conflict_budget_exhaustion_is_a_retryable_503_distinct_from_a_conflict() {
        let busy = ApiError::from(CatalogError::ConflictBudgetExhausted {
            message:
                "control catalog conflict retry budget exhausted after 1.5 seconds: head moved"
                    .to_string(),
        });
        assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(busy.code(), "CATALOG_WRITE_BUSY");
        assert!(!busy.message().contains("head moved"));
        let response = busy.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response
                .headers()
                .get("retry-after")
                .expect("Retry-After header should be present")
                .to_str()
                .unwrap(),
            "1"
        );

        let conflict = ApiError::from(CatalogError::CasFailed {
            message: "head moved".to_string(),
        });
        assert_eq!(conflict.status(), StatusCode::CONFLICT);
        assert_ne!(conflict.code(), "CATALOG_WRITE_BUSY");
    }
}
