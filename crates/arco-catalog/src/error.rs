//! Error types for arco-catalog operations.

use std::fmt;

use thiserror::Error;

/// Result type alias for catalog operations.
pub type Result<T> = std::result::Result<T, CatalogError>;

/// Errors that can occur during catalog operations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CatalogError {
    /// Storage operation failed.
    #[error("storage error: {message}")]
    Storage {
        /// Description of the storage failure.
        message: String,
    },

    /// Serialization/deserialization failed.
    #[error("serialization error: {message}")]
    Serialization {
        /// Description of the serialization failure.
        message: String,
    },

    /// Parquet/Arrow encoding or decoding failed.
    #[error("parquet error: {message}")]
    Parquet {
        /// Description of the parquet failure.
        message: String,
    },

    /// Validation failed for user input or request semantics.
    #[error("validation error: {message}")]
    Validation {
        /// Description of the validation failure.
        message: String,
    },

    /// Resource already exists.
    #[error("already exists: {entity} {name}")]
    AlreadyExists {
        /// The entity type (e.g., "namespace", "table").
        entity: String,
        /// The entity name or identifier.
        name: String,
    },

    /// Resource not found.
    #[error("not found: {entity} {name}")]
    NotFound {
        /// The entity type (e.g., "namespace", "table").
        entity: String,
        /// The entity name or identifier.
        name: String,
    },

    /// A precondition for the operation was not met (optimistic locking, CAS, etc).
    #[error("precondition failed: {message}")]
    PreconditionFailed {
        /// Description of the failed precondition.
        message: String,
    },

    /// The durable decision audit is unavailable.
    #[error("audit unavailable")]
    AuditUnavailable,

    /// CAS (Compare-And-Swap) operation failed due to concurrent modification.
    #[error("CAS failed: {message}")]
    CasFailed {
        /// Description of the CAS failure.
        message: String,
    },

    /// A writer with a superseded fencing epoch attempted to publish state.
    #[error("stale writer epoch: {message}")]
    StaleWriterEpoch {
        /// Description of the fencing failure.
        message: String,
    },

    /// A conditional authority write may have landed, but visible durable
    /// state cannot prove either commitment or non-commitment.
    #[error("ambiguous authority outcome: {message}")]
    AmbiguousAuthorityOutcome {
        /// Reconciliation context including the original storage failure.
        message: String,
    },

    /// A request carried an idempotency key without a stored result, and the key
    /// is outside its retry window. The result may have expired, so the server
    /// cannot tell whether the request already ran, and did not run it.
    #[error("outcome unavailable: {message}")]
    OutcomeUnavailable {
        /// What the caller should do instead.
        message: String,
    },

    /// A mandatory bounded-replay anchor cannot fit the supported immutable
    /// segment format, so publication must stop before writing candidates.
    #[error("maintenance backpressure: {message}")]
    MaintenanceBackpressure {
        /// Capacity limit that requires offline consolidation or retention work.
        message: String,
    },

    /// Another writer held the catalog lock for the whole bounded wait.
    ///
    /// Nothing was applied. A later retry can succeed, so this is a retryable
    /// service condition and not a precondition or integrity failure. It has
    /// no replayable status, so an idempotency record never caches it.
    #[error("catalog write lock busy: {message}")]
    LockContended {
        /// The lock holder and attempt count, for operator logs.
        message: String,
    },

    /// Concurrent writers kept winning the compare-and-set for the whole
    /// conflict retry budget.
    ///
    /// Nothing was applied. A later retry of the same request can succeed, so
    /// this is a retryable service condition and not a conflict the caller must
    /// resolve. It has no replayable status, so an idempotency record never
    /// caches it.
    #[error("catalog conflict retry budget exhausted: {message}")]
    ConflictBudgetExhausted {
        /// Which loop gave up and, when known, the last conflict, for operator logs.
        message: String,
    },

    /// Restore recovery encountered authority from a retired/noncanonical
    /// durable layout that this kernel deliberately does not migrate.
    #[error("unsupported authority format: {message}")]
    UnsupportedAuthorityFormat {
        /// Hard-cut diagnosis and operator recovery direction.
        message: String,
    },

    /// The scope's format-capability marker could not be read (ADR-045
    /// section 14.3). The activation check fails closed: a marker that cannot
    /// be read is never treated as absent.
    #[error("format_marker_unreadable: read access to {path} is required")]
    FormatMarkerUnreadable {
        /// The scope-relative marker key the component needs read access to.
        path: String,
    },

    /// Replayed terminal request failure with a preserved HTTP status code.
    #[error("{message}")]
    RequestFailed {
        /// Original HTTP status code for the failed request.
        http_status: u16,
        /// Original failure message.
        message: String,
    },

    /// An internal invariant was violated (bug or corrupted state).
    #[error("invariant violation: {message}")]
    InvariantViolation {
        /// Description of the invariant violation.
        message: String,
    },

    /// The requested operation is not supported.
    #[error("unsupported operation: {message}")]
    UnsupportedOperation {
        /// Description of why the operation is not supported.
        message: String,
    },
}

impl CatalogError {
    /// Creates a storage error from a displayable message.
    #[must_use]
    pub fn storage(message: impl fmt::Display) -> Self {
        Self::Storage {
            message: message.to_string(),
        }
    }

    /// Returns the HTTP status code for this error, or None for 5xx errors.
    #[must_use]
    pub const fn http_status_code(&self) -> Option<u16> {
        match self {
            Self::Validation { .. } => Some(400),
            Self::AlreadyExists { .. }
            | Self::CasFailed { .. }
            | Self::OutcomeUnavailable { .. }
            | Self::StaleWriterEpoch { .. } => Some(409),
            Self::NotFound { .. } => Some(404),
            Self::PreconditionFailed { .. } => Some(412),
            Self::RequestFailed { http_status, .. } => Some(*http_status),
            Self::UnsupportedOperation { .. } => Some(406),
            Self::AuditUnavailable
            | Self::Storage { .. }
            | Self::Serialization { .. }
            | Self::Parquet { .. }
            | Self::InvariantViolation { .. }
            | Self::AmbiguousAuthorityOutcome { .. }
            | Self::MaintenanceBackpressure { .. }
            | Self::LockContended { .. }
            | Self::ConflictBudgetExhausted { .. }
            | Self::UnsupportedAuthorityFormat { .. }
            | Self::FormatMarkerUnreadable { .. } => None,
        }
    }
}

impl From<arco_core::Error> for CatalogError {
    fn from(value: arco_core::Error) -> Self {
        match value {
            arco_core::Error::AuditUnavailable => Self::AuditUnavailable,
            arco_core::Error::AuditRecordCollision => Self::Validation {
                message: "audit record ID collision".into(),
            },
            arco_core::Error::InvalidId { message }
            | arco_core::Error::InvalidInput(message)
            | arco_core::Error::TenantIsolation { message }
            | arco_core::Error::Validation { message } => Self::Validation { message },
            arco_core::Error::Storage { message, source } => {
                if let Some(source) = source {
                    Self::Storage {
                        message: format!("{message}: {source}"),
                    }
                } else {
                    Self::Storage { message }
                }
            }
            arco_core::Error::Serialization { message } => Self::Serialization { message },
            arco_core::Error::UnsupportedOperation { operation } => Self::UnsupportedOperation {
                message: operation.to_owned(),
            },
            arco_core::Error::ResourceNotFound { resource_type, id } => Self::NotFound {
                entity: resource_type.to_string(),
                name: id,
            },
            arco_core::Error::NotFound(message) => Self::NotFound {
                entity: "object".to_string(),
                name: message,
            },
            arco_core::Error::PreconditionFailed { message } => {
                Self::PreconditionFailed { message }
            }
            error @ arco_core::Error::LockContended { .. } => Self::LockContended {
                message: error.to_string(),
            },
            arco_core::Error::Internal { message } => Self::InvariantViolation { message },
            error => Self::InvariantViolation {
                message: error.to_string(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CatalogError;

    #[test]
    fn lock_contention_is_not_a_precondition_failure_and_has_no_replayable_status() {
        let error = CatalogError::from(arco_core::Error::LockContended {
            holder: "01HOLDER".to_string(),
            retries: 10,
        });
        assert!(
            matches!(&error, CatalogError::LockContended { message }
                if message == "lock held by 01HOLDER after 10 retries"),
            "unexpected error: {error:?}"
        );
        assert_eq!(error.http_status_code(), None);

        let stale = CatalogError::from(arco_core::Error::PreconditionFailed {
            message: "version mismatch".to_string(),
        });
        assert!(matches!(stale, CatalogError::PreconditionFailed { .. }));
        assert_eq!(stale.http_status_code(), Some(412));
    }

    #[test]
    fn conflict_budget_exhaustion_is_not_a_cas_conflict_and_has_no_replayable_status() {
        let busy = CatalogError::ConflictBudgetExhausted {
            message: "control catalog conflict retry budget exhausted after 1.5 seconds"
                .to_string(),
        };
        assert_eq!(busy.http_status_code(), None);
        assert!(!matches!(busy, CatalogError::CasFailed { .. }));

        let conflict = CatalogError::CasFailed {
            message: "head moved".to_string(),
        };
        assert_eq!(conflict.http_status_code(), Some(409));
    }
}
