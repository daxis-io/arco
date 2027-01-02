//! Request and response types for worker callbacks per ADR-023.

pub use arco_worker_contract::{
    ErrorCategory, HeartbeatRequest, HeartbeatResponse, LeaseLostReason, PublicationDescriptor,
    PublicationOwnerEvidence, TaskCompletedRequest, TaskCompletedResponse, TaskError, TaskMetrics,
    TaskOutput, TaskOutputVisibilityState, TaskStartedRequest, TaskStartedResponse, WorkerOutcome,
};
use serde::{Deserialize, Serialize};

use crate::error::WorkspaceRefusal;

#[cfg(test)]
use chrono::Utc;

// ============================================================================
// Error Responses
// ============================================================================

/// Error response for callback failures.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CallbackError {
    /// Error code.
    pub error: String,
    /// Human-readable message.
    pub message: String,
    /// Machine-readable lease loss after the caller proves its attempt identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<LeaseLostReason>,
    /// Current task state (for 409 Conflict).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Expected attempt (for 409 Conflict).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<u32>,
    /// Received attempt (for 409 Conflict).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub received_attempt: Option<u32>,
    /// Expected attempt ID (for 409 Conflict).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_attempt_id: Option<String>,
    /// Received attempt ID (for 409 Conflict).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub received_attempt_id: Option<String>,
    /// Largest accepted request body in bytes (for 413 Payload Too Large).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_bytes: Option<u64>,
}

impl CallbackError {
    /// Creates an "invalid argument" error (400).
    #[must_use]
    pub fn invalid_argument(field: &str, message: &str) -> Self {
        Self {
            error: "invalid_argument".to_string(),
            message: format!("Invalid {field}: {message}"),
            state: None,
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates a "task already terminal" error (409).
    #[must_use]
    pub fn task_already_terminal(state: &str) -> Self {
        Self {
            error: "task_already_terminal".to_string(),
            message: format!("Task is already in terminal state: {state}"),
            state: Some(state.to_string()),
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates an "attempt already completed" error (409).
    ///
    /// Emitted when durable control-plane state already holds a terminal
    /// completion for the exact attempt a worker is trying to start. This is
    /// the authoritative signal a redelivered dispatch needs in order to
    /// suppress execution: a worker that crashed between its completion
    /// callback and its own bookkeeping has no local memory of the attempt,
    /// so only the control plane can tell it the work is already done.
    #[must_use]
    pub fn attempt_already_completed(state: &str, attempt: u32) -> Self {
        Self {
            error: "attempt_already_completed".to_string(),
            message: format!(
                "Attempt {attempt} already reported a terminal result; task state is {state}"
            ),
            state: Some(state.to_string()),
            expected_attempt: Some(attempt),
            received_attempt: Some(attempt),
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates an "attempt mismatch" error (409).
    #[must_use]
    pub fn attempt_mismatch(expected: u32, received: u32) -> Self {
        Self {
            error: "attempt_mismatch".to_string(),
            message: format!("Expected attempt {expected}, received {received}"),
            state: None,
            expected_attempt: Some(expected),
            received_attempt: Some(received),
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates an "attempt ID mismatch" error (409).
    #[must_use]
    pub fn attempt_id_mismatch(expected: &str, received: &str) -> Self {
        Self {
            error: "attempt_id_mismatch".to_string(),
            message: format!("Expected attempt_id {expected}, received {received}"),
            state: None,
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: Some(expected.to_string()),
            received_attempt_id: Some(received.to_string()),
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates a "task expired" error (410).
    #[must_use]
    pub fn task_expired() -> Self {
        Self {
            error: "task_expired".to_string(),
            message: "Task is no longer active".to_string(),
            state: None,
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates an "invalid token" error (401).
    #[must_use]
    pub fn invalid_token(reason: &str) -> Self {
        Self {
            error: "invalid_token".to_string(),
            message: reason.to_string(),
            state: None,
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates a "task not found" error (404).
    #[must_use]
    pub fn task_not_found(task_id: &str) -> Self {
        Self {
            error: "task_not_found".to_string(),
            message: format!("Task not found: {task_id}"),
            state: None,
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates an "output conflict" error (409): this attempt already
    /// uploaded a task output with different bytes.
    #[must_use]
    pub fn output_conflict() -> Self {
        Self {
            error: "output_conflict".to_string(),
            message: "A different output was already uploaded for this task attempt; \
                      only identical bytes can be re-uploaded"
                .to_string(),
            state: None,
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates a "publication already bound" error (409): the attempt already
    /// succeeded with a publication, so no further output can be published.
    #[must_use]
    pub fn publication_already_bound() -> Self {
        Self {
            error: "publication_already_bound".to_string(),
            message: "This attempt already succeeded with a publication; no further task output \
                      can be published for it"
                .to_string(),
            state: Some("SUCCEEDED".to_string()),
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates an "attempt not active" error (409): the task is not dispatched
    /// or running, so no attempt is executing.
    #[must_use]
    pub fn attempt_not_active(state: &str) -> Self {
        Self {
            error: "attempt_not_active".to_string(),
            message: format!("No attempt is executing; task state is {state}"),
            state: Some(state.to_string()),
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates an "upload capacity exhausted" error (503): the API process is
    /// already handling its configured number of concurrent output uploads.
    #[must_use]
    pub fn output_upload_capacity_exhausted(max_concurrent: usize) -> Self {
        Self {
            error: "upload_capacity_exhausted".to_string(),
            message: format!(
                "The API is already handling {max_concurrent} concurrent task output uploads; \
                 retry after the Retry-After interval"
            ),
            state: None,
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates an "input capacity exhausted" error (503): the API process is
    /// already handling its configured number of concurrent task output
    /// uploads and task input reads, which share one pool of permits.
    #[must_use]
    pub fn input_read_capacity_exhausted(max_concurrent: usize) -> Self {
        Self {
            error: "input_capacity_exhausted".to_string(),
            message: format!(
                "The API is already handling {max_concurrent} concurrent task output uploads \
                 and input reads; retry after the Retry-After interval"
            ),
            state: None,
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }

    /// Creates a "payload too large" error (413) for a task output upload.
    #[must_use]
    pub fn output_too_large(limit_bytes: u64) -> Self {
        Self {
            error: "payload_too_large".to_string(),
            message: format!(
                "Task output exceeds the upload limit of {limit_bytes} bytes; return a smaller \
                 output, or raise ARCO_FLOW_TASK_OUTPUT_MAX_BYTES on the API (at most \
                 268435456) if every proxy in front of the API accepts larger requests"
            ),
            state: None,
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: Some(limit_bytes),
        }
    }

    /// Creates an ambiguous legacy task-id error (400).
    #[must_use]
    pub fn task_id_ambiguous(task_id: &str) -> Self {
        Self {
            error: "task_id_ambiguous".to_string(),
            message: format!("Legacy task id is ambiguous; use opaque taskId: {task_id}"),
            state: None,
            expected_attempt: None,
            received_attempt: None,
            expected_attempt_id: None,
            received_attempt_id: None,
            reason: None,
            limit_bytes: None,
        }
    }
}

/// Storage failure while writing a callback or confirming its selected receipt.
#[derive(Debug, thiserror::Error)]
pub enum CallbackStorageError {
    /// The selected or pending orchestration pointer is missing.
    #[error("{0}")]
    MissingManifestPointer(String),
    /// The whole workspace is refused, for this reason and with this message.
    #[error("{1}")]
    RefusedWorkspace(WorkspaceRefusal, String),
    /// Any other failure to write or reload callback state.
    #[error("{0}")]
    Other(String),
}

impl From<String> for CallbackStorageError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl From<&str> for CallbackStorageError {
    fn from(message: &str) -> Self {
        Self::Other(message.into())
    }
}

/// Result type for callback handlers.
#[derive(Debug, Clone)]
pub enum CallbackResult<T> {
    /// Success (200 OK).
    Ok(T),
    /// Invalid request (400 Bad Request).
    BadRequest(CallbackError),
    /// Task already terminal (409 Conflict).
    Conflict(CallbackError),
    /// Task expired (410 Gone).
    Gone(CallbackError),
    /// Invalid token (401 Unauthorized).
    Unauthorized(CallbackError),
    /// Task not found (404 Not Found).
    NotFound(CallbackError),
    /// The orchestration pointer was lost (409).
    MissingManifestPointer(String),
    /// The whole workspace is refused, for this reason and with this message (409).
    RefusedWorkspace(WorkspaceRefusal, String),
    /// Internal error (500).
    InternalError(String),
}

impl<T> CallbackResult<T> {
    pub(super) fn from_storage_error(
        error: CallbackStorageError,
        fallback: impl FnOnce(String) -> Self,
    ) -> Self {
        match error {
            CallbackStorageError::MissingManifestPointer(message) => {
                Self::MissingManifestPointer(message)
            }
            CallbackStorageError::RefusedWorkspace(refusal, message) => {
                Self::RefusedWorkspace(refusal, message)
            }
            CallbackStorageError::Other(message) => fallback(message),
        }
    }

    /// Returns the HTTP status code for this result.
    #[must_use]
    pub fn status_code(&self) -> u16 {
        match self {
            Self::Ok(_) => 200,
            Self::BadRequest(_) => 400,
            Self::Conflict(_) | Self::MissingManifestPointer(_) | Self::RefusedWorkspace(..) => 409,
            Self::Gone(_) => 410,
            Self::Unauthorized(_) => 401,
            Self::NotFound(_) => 404,
            Self::InternalError(_) => 500,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_task_started_request_serialization() {
        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "01HQ123ATT".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: Some(Utc::now()),
        };

        let json = serde_json::to_string(&request).expect("serialize");
        assert!(json.contains("attempt"));
        assert!(json.contains("attemptId"));
        assert!(json.contains("workerId"));
        assert!(json.contains("startedAt"));
    }

    #[test]
    fn test_heartbeat_request_optional_fields() {
        let json = r#"{"attempt": 1, "attemptId": "01HQ123ATT", "workerId": "worker-abc"}"#;
        let request: HeartbeatRequest = serde_json::from_str(json).expect("deserialize");

        assert_eq!(request.attempt, 1);
        assert_eq!(request.attempt_id, "01HQ123ATT");
        assert_eq!(request.worker_id, "worker-abc");
        assert!(request.heartbeat_at.is_none());
        assert!(request.progress_pct.is_none());
        assert!(request.message.is_none());
    }

    #[test]
    fn test_task_completed_success() {
        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "01HQ123ATT".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Succeeded,
            completed_at: Some(Utc::now()),
            output: Some(TaskOutput {
                materialization_id: Some("mat_123".to_string()),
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
            }),
            error: None,
            metrics: Some(TaskMetrics {
                cpu_time_ms: Some(45000),
                peak_memory_bytes: Some(2147483648),
                io_read_bytes: Some(10485760),
                io_write_bytes: Some(52428800),
            }),
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let json = serde_json::to_string(&request).expect("serialize");
        assert!(json.contains("SUCCEEDED"));
        assert!(json.contains("materializationId"));
        assert!(json.contains("deltaTable"));
        assert!(json.contains("deltaVersion"));
        assert!(json.contains("deltaPartition"));

        let roundtrip: TaskCompletedRequest = serde_json::from_str(&json).expect("deserialize");
        let output = roundtrip.output.expect("output");
        assert_eq!(output.delta_table.as_deref(), Some("analytics.daily"));
        assert_eq!(output.delta_version, Some(17));
        assert_eq!(output.delta_partition.as_deref(), Some("date=2025-01-15"));
        assert_eq!(
            output.output_visibility_state,
            Some(TaskOutputVisibilityState::Visible)
        );
    }

    #[test]
    fn task_output_decodes_publication_descriptor_without_breaking_legacy_output() {
        let request: TaskCompletedRequest = serde_json::from_str(
            r#"{
                "attempt":1,
                "attemptId":"att-1",
                "workerId":"worker-1",
                "outcome":"SUCCEEDED",
                "output":{
                    "materializationId":"mat-1",
                    "publication":{
                        "version":1,
                        "manifestId":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "objectPath":"outputs/run-1/result.parquet",
                        "objectVersion":"7",
                        "checksumSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "byteSize":4,
                        "format":"parquet",
                        "schemaRef":"schema://analytics.daily/v1"
                    }
                }
            }"#,
        )
        .expect("decode publication descriptor");

        let publication = request
            .output
            .expect("output")
            .publication
            .expect("publication");
        assert_eq!(publication.version, 1);
        assert_eq!(publication.object_version, "7");

        let legacy: TaskCompletedRequest = serde_json::from_str(
            r#"{
                "attempt":1,
                "attemptId":"att-1",
                "workerId":"worker-1",
                "outcome":"SUCCEEDED",
                "output":{"materializationId":"mat-1"}
            }"#,
        )
        .expect("decode legacy output");
        assert!(legacy.output.expect("output").publication.is_none());
    }

    #[test]
    fn test_task_completed_failure() {
        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "01HQ123ATT".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Failed,
            completed_at: Some(Utc::now()),
            output: None,
            error: Some(TaskError {
                category: ErrorCategory::UserCode,
                message: "KeyError: 'missing_column'".to_string(),
                stack_trace: Some("Traceback...".to_string()),
                retryable: Some(true),
            }),
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let json = serde_json::to_string(&request).expect("serialize");
        assert!(json.contains("FAILED"));
        assert!(json.contains("USER_CODE"));
    }

    #[test]
    fn test_error_category_default_retryable() {
        assert!(ErrorCategory::UserCode.default_retryable());
        assert!(ErrorCategory::Infrastructure.default_retryable());
        assert!(ErrorCategory::Timeout.default_retryable());
        assert!(!ErrorCategory::DataQuality.default_retryable());
        assert!(!ErrorCategory::Configuration.default_retryable());
        assert!(!ErrorCategory::Cancelled.default_retryable());
    }

    #[test]
    fn test_task_error_effective_retryable() {
        let defaulted = TaskError {
            category: ErrorCategory::DataQuality,
            message: "bad input".to_string(),
            stack_trace: None,
            retryable: None,
        };
        assert!(!defaulted.effective_retryable());

        let overridden = TaskError {
            category: ErrorCategory::DataQuality,
            message: "bad input".to_string(),
            stack_trace: None,
            retryable: Some(true),
        };
        assert!(overridden.effective_retryable());
    }

    #[test]
    fn test_callback_error_variants() {
        let terminal = CallbackError::task_already_terminal("SUCCEEDED");
        assert_eq!(terminal.error, "task_already_terminal");
        assert!(terminal.state.is_some());

        let mismatch = CallbackError::attempt_mismatch(2, 1);
        assert_eq!(mismatch.error, "attempt_mismatch");
        assert_eq!(mismatch.expected_attempt, Some(2));
        assert_eq!(mismatch.received_attempt, Some(1));

        let id_mismatch = CallbackError::attempt_id_mismatch("att-1", "att-2");
        assert_eq!(id_mismatch.error, "attempt_id_mismatch");
        assert_eq!(id_mismatch.expected_attempt_id.as_deref(), Some("att-1"));
        assert_eq!(id_mismatch.received_attempt_id.as_deref(), Some("att-2"));

        let expired = CallbackError::task_expired();
        assert_eq!(expired.error, "task_expired");
    }

    #[test]
    fn test_callback_result_status_codes() {
        let ok: CallbackResult<()> = CallbackResult::Ok(());
        assert_eq!(ok.status_code(), 200);

        let bad: CallbackResult<()> =
            CallbackResult::BadRequest(CallbackError::invalid_argument("attempt", "must be >= 1"));
        assert_eq!(bad.status_code(), 400);

        let conflict: CallbackResult<()> =
            CallbackResult::Conflict(CallbackError::task_already_terminal("SUCCEEDED"));
        assert_eq!(conflict.status_code(), 409);

        let gone: CallbackResult<()> = CallbackResult::Gone(CallbackError::task_expired());
        assert_eq!(gone.status_code(), 410);

        let unauthorized: CallbackResult<()> =
            CallbackResult::Unauthorized(CallbackError::invalid_token("expired"));
        assert_eq!(unauthorized.status_code(), 401);
    }
}
