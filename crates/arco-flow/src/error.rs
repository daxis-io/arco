//! Error types for the orchestration domain.

use arco_core::{RunId, TaskId};

/// The result type used throughout arco-flow.
pub type Result<T> = std::result::Result<T, Error>;

pub(crate) const CLAIMED_MANIFEST_POINTER: &str =
    "legacy Flow operation cannot use a claimed orchestration pointer";
/// Starts every refusal of a protected workspace's stored forms.
pub(crate) const PROTECTED_WORKSPACE: &str =
    "this build does not support protected orchestration workspaces";
/// Starts every refusal of a workspace that is not protected by a component that
/// serves only protected ones.
pub(crate) const WORKSPACE_REQUIRES_RECREATION: &str =
    "orchestration workspace requires recreation";
/// Starts every refusal of a protected workspace whose stored forms are damaged,
/// missing or do not match.
pub(crate) const PROTECTED_STATE_DAMAGED: &str = "protected orchestration state is damaged or \
     incomplete; check whether recovery is possible before anything is created again";
pub(crate) const INVALID_POINTER_ENVELOPE_PREFIX: &str = "invalid orchestration pointer envelope: ";

/// Response code of a conflict caused by [`Error::ProtectedWorkspace`].
pub const PROTECTED_WORKSPACE_CODE: &str = "PROTECTED_WORKSPACE";

/// Response code of a conflict caused by [`Error::WorkspaceRequiresRecreation`].
pub const WORKSPACE_REQUIRES_RECREATION_CODE: &str = "WORKSPACE_REQUIRES_RECREATION";

/// Response code of a conflict caused by [`Error::ProtectedWorkspaceDamaged`].
pub const PROTECTED_WORKSPACE_DAMAGED_CODE: &str = "PROTECTED_WORKSPACE_DAMAGED";

/// Most bytes of a refusal message that are kept from another service.
const MAX_RECEIVED_REFUSAL_BYTES: usize = 1024;

/// Response code of a compactor conflict caused by [`Error::ConcurrentPublish`].
pub const CONCURRENT_PUBLISH_CODE: &str = "CONCURRENT_PUBLISH";

/// What the body of a 409 answer from another Arco service says.
///
/// A body that names `code` or `message` twice does not parse. A lenient parser
/// would keep the last one, and so trust an answer that contradicts itself. Use
/// only [`Self::parse`]: the derived decoder alone also takes an array, by position.
#[derive(Debug, serde::Deserialize)]
pub struct ConflictAnswer {
    /// The only response code in the answer.
    pub code: String,
    /// What the other service says about it.
    #[serde(default)]
    pub message: Option<String>,
}

impl ConflictAnswer {
    /// Reads the body of a 409. Returns `None` unless it is an object with exactly
    /// one code. Then the answer is a conflict of an unknown kind.
    #[must_use]
    pub fn parse(body: &[u8]) -> Option<Self> {
        if !body.trim_ascii_start().starts_with(b"{") {
            return None;
        }
        serde_json::from_slice(body).ok()
    }
}

/// Why a whole workspace is refused. Each reason has its own response code, which
/// services send with a 409 and read back.
///
/// None of them ends by itself, so no caller may retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkspaceRefusal {
    /// See [`Error::ProtectedWorkspace`].
    Unsupported,
    /// See [`Error::WorkspaceRequiresRecreation`].
    RequiresRecreation,
    /// See [`Error::ProtectedWorkspaceDamaged`].
    Damaged,
}

impl WorkspaceRefusal {
    /// Every reason.
    pub const ALL: [Self; 3] = [Self::Unsupported, Self::RequiresRecreation, Self::Damaged];

    /// The stable response code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Unsupported => PROTECTED_WORKSPACE_CODE,
            Self::RequiresRecreation => WORKSPACE_REQUIRES_RECREATION_CODE,
            Self::Damaged => PROTECTED_WORKSPACE_DAMAGED_CODE,
        }
    }

    /// The reason with this response code, if it is one.
    #[must_use]
    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|refusal| refusal.code() == code)
    }

    /// The fixed words that start every message of this refusal.
    #[cfg_attr(
        not(any(feature = "gcp", feature = "test-utils", feature = "http-client")),
        allow(dead_code)
    )]
    pub(crate) const fn words(self) -> &'static str {
        match self {
            Self::Unsupported => PROTECTED_WORKSPACE,
            Self::RequiresRecreation => WORKSPACE_REQUIRES_RECREATION,
            Self::Damaged => PROTECTED_STATE_DAMAGED,
        }
    }

    /// Restores the error that another service answered with. A message that is
    /// too long is cut.
    #[must_use]
    pub fn received(self, mut message: String) -> Error {
        if message.len() > MAX_RECEIVED_REFUSAL_BYTES {
            let end = (0..=MAX_RECEIVED_REFUSAL_BYTES)
                .rev()
                .find(|end| message.is_char_boundary(*end))
                .unwrap_or_default();
            message.truncate(end);
            message.push_str(" (cut)");
        }
        self.error(message)
    }

    /// The error of this refusal, with `message` as it is.
    pub(crate) const fn error(self, message: String) -> Error {
        match self {
            Self::Unsupported => Error::ProtectedWorkspace { message },
            Self::RequiresRecreation => Error::WorkspaceRequiresRecreation { message },
            Self::Damaged => Error::ProtectedWorkspaceDamaged { message },
        }
    }
}

/// Evidence available when a missing Flow pointer prevents bootstrap.
#[derive(Debug, thiserror::Error)]
pub enum MissingPointerReason {
    /// Canonical snapshot keys observed by a live reader or provisioner.
    #[error("observed canonical snapshots: {0:?}")]
    CanonicalSnapshots(Vec<String>),
    /// Storage could not list the snapshots for the diagnostic.
    #[error("snapshot listing failed: {0}")]
    SnapshotListingFailed(#[source] arco_core::Error),
    /// Provisioning found state that must be preserved.
    #[error("observed retained orchestration keys ({total} total): {keys:?}")]
    RetainedKeys {
        /// A bounded sample of the observed keys.
        keys: Vec<String>,
        /// Number of observed keys before bounding the sample.
        total: usize,
    },
}

/// Outcome of the final pointer PUT when claimed push compaction cannot acknowledge it.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ClaimedPushPublishStatus {
    /// Storage confirmed that it did not apply the conditional write.
    #[error("pointer CAS rejected")]
    Rejected,
    /// Storage confirmed the pointer write, but its selection could not be verified for this lease.
    #[error("pointer committed at version {pointer_version}, acknowledgment unverified")]
    CommittedUnverified {
        /// Physical version returned by the successful pointer PUT.
        pointer_version: String,
    },
    /// The pointer PUT returned an error without a definite storage outcome.
    #[error("pointer commit unknown")]
    Unknown,
}

/// Errors that can occur in orchestration operations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A cycle was detected in the dependency graph.
    #[error("cycle detected in dependency graph: {cycle:?}")]
    CycleDetected {
        /// The cycle path (asset keys or task IDs).
        cycle: Vec<String>,
    },

    /// A task was not found in the plan or run.
    #[error("task not found: {task_id}")]
    TaskNotFound {
        /// The task ID that was not found.
        task_id: TaskId,
    },

    /// A run was not found.
    #[error("run not found: {run_id}")]
    RunNotFound {
        /// The run ID that was not found.
        run_id: RunId,
    },

    /// An invalid state transition was attempted.
    #[error("invalid state transition: {from} -> {to} ({reason})")]
    InvalidStateTransition {
        /// The current state.
        from: String,
        /// The attempted target state.
        to: String,
        /// The reason the transition is invalid.
        reason: String,
    },

    /// A dependency was not found.
    #[error("dependency not found: {asset_key}")]
    DependencyNotFound {
        /// The asset key of the missing dependency.
        asset_key: String,
    },

    /// No selected head and no usable one-time provisioning grant.
    #[error("orchestration manifest pointer is missing; bootstrap refused ({reason})")]
    MissingManifestPointer {
        /// Evidence for the refusal.
        reason: MissingPointerReason,
    },

    /// Another writer replaced the manifest pointer first, so this publication
    /// did not become visible.
    #[error("manifest publish failed - concurrent write")]
    ConcurrentPublish,

    /// This build refuses the workspace, because a stored reservation, pointer
    /// or manifest marks it as protected. Retrying cannot help.
    #[error("{message}")]
    ProtectedWorkspace {
        /// Names the refused form, and says if it is unknown or damaged.
        message: String,
    },

    /// A component that serves only protected workspaces refuses this one,
    /// because it was not protected from its start. Nothing can add that later,
    /// so neither a retry nor a restore can help.
    #[error("{message}")]
    WorkspaceRequiresRecreation {
        /// Says what is not protected.
        message: String,
    },

    /// A component that serves only protected workspaces refuses this one,
    /// because something shows that it is protected, but its reservation, pointer
    /// and manifest do not agree. An operator must check whether recovery is
    /// possible. It is not certain.
    #[error("{message}")]
    ProtectedWorkspaceDamaged {
        /// Says what is damaged, missing or does not match.
        message: String,
    },

    /// An attempted logical publication could not be acknowledged by the claimed push caller.
    #[error("claimed push publication {manifest_id} at revision {manifest_revision}: {status}")]
    ClaimedPushPublish {
        /// Immutable manifest identifier of the attempted publication.
        manifest_id: String,
        /// Unique revision of the attempted publication.
        manifest_revision: String,
        /// What storage confirmed about the final pointer write.
        status: ClaimedPushPublishStatus,
        /// The storage or acknowledgment verification error.
        #[source]
        source: Box<Self>,
    },

    /// This start request definitively did not reserve an attempt.
    #[error("durable push request did not start: {source}")]
    DurablePushNotStarted {
        /// The reason the reservation was never made by this request.
        #[source]
        source: Box<Self>,
    },

    /// A durable push operation cannot prove its exact outcome.
    #[error("durable push publication is indeterminate: {source}")]
    DurablePushIndeterminate {
        /// The missing proof or failed conditional transition.
        #[source]
        source: Box<Self>,
    },

    /// A stale fencing token was provided for a lock-protected write.
    #[error("stale fencing token: expected {expected}, got {provided}")]
    StaleFencingToken {
        /// Current lock epoch or pointer epoch expected by the system.
        expected: u64,
        /// Caller-provided lock epoch.
        provided: u64,
    },

    /// The fencing lock is missing or expired for the requested write.
    #[error("fencing lock unavailable at {lock_path} for provided epoch {provided}")]
    FencingLockUnavailable {
        /// Lock object path used for fencing validation.
        lock_path: String,
        /// Caller-provided lock epoch.
        provided: u64,
    },

    /// A DAG node was not found (internal graph operation error).
    #[error("DAG node not found: {node}")]
    DagNodeNotFound {
        /// The node identifier (index or value).
        node: String,
    },

    /// Plan generation failed.
    #[error("plan generation failed: {message}")]
    PlanGenerationFailed {
        /// Description of the failure.
        message: String,
    },

    /// Plan exceeds configured guardrails.
    #[error("plan too large: {task_count} tasks (max {max_tasks})")]
    PlanTooLarge {
        /// Number of tasks in the attempted plan.
        task_count: usize,
        /// Maximum allowed tasks.
        max_tasks: usize,
    },

    /// Task execution failed.
    #[error("task execution failed: {message}")]
    TaskExecutionFailed {
        /// Description of the failure.
        message: String,
    },

    /// A storage operation failed.
    #[error("storage error: {message}")]
    Storage {
        /// Description of the storage failure.
        message: String,
        /// The underlying cause, if any.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// A deterministic automation input cannot be planned.
    #[error("{message}")]
    AutomationRejected {
        /// Stable rejection reason.
        reason: &'static str,
        /// Human-readable explanation.
        message: String,
    },

    /// An automation planning proof is inconsistent.
    #[error("{message}")]
    AutomationIntegrity {
        /// Stable integrity reason.
        reason: &'static str,
        /// Human-readable explanation.
        message: String,
    },

    /// A partition key failed validation.
    #[error("{0}")]
    PartitionKey(#[from] crate::orchestration::interim_manifest_planning::PartitionKeyError),

    /// A serialization error occurred.
    #[error("serialization error: {message}")]
    Serialization {
        /// Description of the serialization failure.
        message: String,
    },

    /// A configuration error occurred.
    #[error("configuration error: {message}")]
    Configuration {
        /// Description of the configuration failure.
        message: String,
    },

    /// A dispatch error occurred (task queue operation failed).
    #[error("dispatch error: {message}")]
    Dispatch {
        /// Description of the dispatch failure.
        message: String,
    },

    /// A Parquet encoding/decoding error occurred.
    #[error("parquet error: {message}")]
    Parquet {
        /// Description of the Parquet failure.
        message: String,
    },

    /// An error from arco-core.
    #[error("core error: {0}")]
    Core(#[from] arco_core::error::Error),
}

impl Error {
    /// Returns the pointer-loss refusal after direct or remote compaction.
    #[must_use]
    pub fn missing_manifest_pointer_message(&self) -> Option<String> {
        match self {
            Self::MissingManifestPointer { .. } => Some(self.to_string()),
            Self::Core(arco_core::Error::PreconditionFailed { message })
                if message.starts_with(
                    "orchestration manifest pointer is missing; bootstrap refused",
                ) =>
            {
                Some(message.clone())
            }
            _ => None,
        }
    }

    /// Returns why this error refuses the whole workspace, if it does and the
    /// reason has its own response code. A missing pointer has none.
    #[must_use]
    pub const fn workspace_refusal(&self) -> Option<WorkspaceRefusal> {
        match self {
            Self::ProtectedWorkspace { .. } => Some(WorkspaceRefusal::Unsupported),
            Self::WorkspaceRequiresRecreation { .. } => Some(WorkspaceRefusal::RequiresRecreation),
            Self::ProtectedWorkspaceDamaged { .. } => Some(WorkspaceRefusal::Damaged),
            _ => None,
        }
    }

    /// The code of a 409 answer with this error. A workspace refusal has its own,
    /// and everything else is a plain `CONFLICT`.
    #[must_use]
    pub fn workspace_conflict_code(&self) -> &'static str {
        self.workspace_refusal()
            .map_or("CONFLICT", WorkspaceRefusal::code)
    }

    /// Returns the refusal of a workspace that stays refused until an operator
    /// acts: its pointer is missing, this build does not support it, its
    /// protected state is damaged, or it must be created again.
    #[must_use]
    pub fn workspace_refusal_message(&self) -> Option<String> {
        match self {
            Self::ProtectedWorkspace { message }
            | Self::WorkspaceRequiresRecreation { message }
            | Self::ProtectedWorkspaceDamaged { message } => Some(message.clone()),
            _ => self.missing_manifest_pointer_message(),
        }
    }

    /// Reports a pointer envelope, or a protected workspace, that cannot authorize legacy effects.
    #[must_use]
    pub fn refuses_legacy_pointer_effects(&self) -> bool {
        match self {
            Self::Core(arco_core::Error::PreconditionFailed { message }) => {
                message == CLAIMED_MANIFEST_POINTER
            }
            Self::ProtectedWorkspace { .. }
            | Self::WorkspaceRequiresRecreation { .. }
            | Self::ProtectedWorkspaceDamaged { .. }
            | Self::Core(arco_core::Error::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            }) => true,
            Self::Serialization { message } => message.starts_with(INVALID_POINTER_ENVELOPE_PREFIX),
            _ => false,
        }
    }

    /// Names the kind of error in fixed words.
    ///
    /// The full text can quote stored state or a provider. This never does, so
    /// it can go to a log.
    #[must_use]
    pub fn log_safe_cause(&self) -> &'static str {
        use arco_core::Error as CoreError;

        match self {
            Self::Storage { message, .. } | Self::Core(CoreError::Storage { message, .. }) => {
                // The object store adapter's own descriptions. Any other message
                // can hold a path or a provider's text.
                match message.as_str() {
                    "permission denied" => "storage error: permission denied",
                    "unauthenticated" => "storage error: unauthenticated",
                    "object store error" => "storage error: object store error",
                    _ => "storage error",
                }
            }
            Self::MissingManifestPointer { .. } => "manifest pointer is missing",
            Self::ConcurrentPublish => "another writer published first",
            Self::ProtectedWorkspace { .. } => "protected workspace",
            Self::WorkspaceRequiresRecreation { .. } => "workspace requires recreation",
            Self::ProtectedWorkspaceDamaged { .. } => "protected workspace is damaged",
            Self::StaleFencingToken { .. } => "stale fencing token",
            Self::FencingLockUnavailable { .. } => "fencing lock is missing or expired",
            Self::Serialization { .. } | Self::Core(CoreError::Serialization { .. }) => {
                "serialization error"
            }
            Self::Parquet { .. } => "parquet error",
            Self::Configuration { .. } => "configuration error",
            Self::Dispatch { .. } => "dispatch error",
            Self::Core(CoreError::LockContended { .. }) => "lock attempts ran out",
            Self::Core(CoreError::PreconditionFailed { .. }) => "precondition failed",
            Self::Core(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. }) => "not found",
            Self::Core(
                CoreError::InvalidInput(_)
                | CoreError::InvalidId { .. }
                | CoreError::Validation { .. },
            ) => "invalid input or state",
            Self::Core(CoreError::Internal { .. }) => "internal error",
            Self::Core(CoreError::UnsupportedOperation { .. }) => "unsupported storage operation",
            _ => "other error",
        }
    }

    /// Creates a new storage error.
    #[must_use]
    pub fn storage(message: impl Into<String>) -> Self {
        Self::Storage {
            message: message.into(),
            source: None,
        }
    }

    /// Creates a new storage error with a source.
    #[must_use]
    pub fn storage_with_source(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Storage {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Creates a new serialization error.
    #[must_use]
    pub fn serialization(message: impl Into<String>) -> Self {
        Self::Serialization {
            message: message.into(),
        }
    }

    /// Creates a new configuration error.
    #[must_use]
    pub fn configuration(message: impl Into<String>) -> Self {
        Self::Configuration {
            message: message.into(),
        }
    }

    /// Creates a new dispatch error.
    #[must_use]
    pub fn dispatch(message: impl Into<String>) -> Self {
        Self::Dispatch {
            message: message.into(),
        }
    }

    /// Creates a new Parquet error.
    #[must_use]
    pub fn parquet(message: impl Into<String>) -> Self {
        Self::Parquet {
            message: message.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as StdError;

    /// Operators and older callers know the codes as written here.
    #[test]
    fn a_conflict_answer_is_an_object_with_one_code() {
        let answer =
            ConflictAnswer::parse(b" \r\n\t{\"code\":\"A\",\"message\":\"m\",\"other\":1}")
                .unwrap();
        assert_eq!((&*answer.code, answer.message.as_deref()), ("A", Some("m")));
        for array in [r#"["A","m"]"#, r#" ["A",null]"#] {
            // The derived decoder takes the fields by position.
            assert!(serde_json::from_str::<ConflictAnswer>(array).is_ok());
            assert!(ConflictAnswer::parse(array.as_bytes()).is_none());
        }
        for body in [
            r#"{"code":"A","code":"B"}"#,
            r#"{"code":"A","message":"m","message":"m"}"#,
            r#"{"message":"m"}"#,
            r#"[{"code":"A"}]"#,
            r#""A""#,
            "",
        ] {
            assert!(ConflictAnswer::parse(body.as_bytes()).is_none(), "{body}");
        }
    }

    #[test]
    fn each_workspace_refusal_keeps_its_type_through_its_own_code() {
        for (refusal, code) in [
            (WorkspaceRefusal::Unsupported, "PROTECTED_WORKSPACE"),
            (
                WorkspaceRefusal::RequiresRecreation,
                "WORKSPACE_REQUIRES_RECREATION",
            ),
            (WorkspaceRefusal::Damaged, "PROTECTED_WORKSPACE_DAMAGED"),
        ] {
            assert_eq!(refusal.code(), code);
            assert_eq!(WorkspaceRefusal::from_code(code), Some(refusal));
            let error = refusal.received("refused".into());
            assert_eq!(error.workspace_refusal(), Some(refusal));
            assert_eq!(error.to_string(), "refused");
            assert_eq!(error.workspace_refusal_message(), Some("refused".into()));
            assert!(error.refuses_legacy_pointer_effects());
        }
        for code in ["CONFLICT", CONCURRENT_PUBLISH_CODE, ""] {
            assert_eq!(WorkspaceRefusal::from_code(code), None);
        }
        assert_eq!(Error::ConcurrentPublish.workspace_refusal(), None);
        assert_eq!(
            Error::ConcurrentPublish.workspace_conflict_code(),
            "CONFLICT"
        );
    }

    /// The cut falls inside a character of two bytes.
    #[test]
    fn a_received_refusal_message_is_bounded() {
        let fits = "a".repeat(MAX_RECEIVED_REFUSAL_BYTES);
        let refusal = WorkspaceRefusal::Damaged;
        assert_eq!(refusal.received(fits.clone()).to_string(), fits);

        let long = format!("a{}", "\u{e9}".repeat(MAX_RECEIVED_REFUSAL_BYTES));
        let cut = refusal.received(long.clone()).to_string();
        let kept = cut.strip_suffix(" (cut)").unwrap();
        assert_eq!(kept.len(), MAX_RECEIVED_REFUSAL_BYTES - 1);
        assert!(long.starts_with(kept));
    }

    #[test]
    fn plan_error_display() {
        let err = Error::CycleDetected {
            cycle: vec!["a".into(), "b".into(), "a".into()],
        };
        assert!(err.to_string().contains("cycle detected"));
    }

    #[test]
    fn task_error_display() {
        let err = Error::TaskNotFound {
            task_id: TaskId::generate(),
        };
        assert!(err.to_string().contains("task not found"));
    }

    #[test]
    fn state_transition_error_display() {
        let err = Error::InvalidStateTransition {
            from: "pending".into(),
            to: "completed".into(),
            reason: "must transition through running first".into(),
        };
        let msg = err.to_string();
        assert!(msg.contains("pending"));
        assert!(msg.contains("completed"));
        assert!(msg.contains("must transition"));
    }

    #[test]
    fn missing_pointer_display_distinguishes_listing_failure_from_observed_snapshots() {
        let error = Error::MissingManifestPointer {
            reason: MissingPointerReason::CanonicalSnapshots(vec!["retained.json".into()]),
        };
        assert_eq!(
            error.to_string(),
            r#"orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: ["retained.json"])"#
        );
        let error = Error::MissingManifestPointer {
            reason: MissingPointerReason::SnapshotListingFailed(arco_core::Error::storage(
                "LIST unavailable",
            )),
        };
        assert_eq!(
            error.to_string(),
            "orchestration manifest pointer is missing; bootstrap refused (snapshot listing failed: storage error: LIST unavailable)"
        );
    }

    #[test]
    fn missing_pointer_reason_is_not_an_error_source() {
        let error = Error::MissingManifestPointer {
            reason: MissingPointerReason::SnapshotListingFailed(arco_core::Error::storage(
                "LIST unavailable",
            )),
        };
        assert!(StdError::source(&error).is_none());
    }

    #[test]
    fn storage_error_with_source() {
        let source = std::io::Error::new(std::io::ErrorKind::NotFound, "file not found");
        let err = Error::storage_with_source("failed to read file", source);
        assert!(err.to_string().contains("storage error"));
        assert!(StdError::source(&err).is_some());
    }
}
