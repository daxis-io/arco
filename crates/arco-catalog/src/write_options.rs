//! Write options for catalog mutations.
//!
//! This module defines a single `WriteOptions` struct that carries:
//! - Idempotency context for safe retries
//! - Optimistic concurrency control (`if_match`)
//! - Actor and request metadata for auditing/tracing
//!
//! This is the catalog-facing equivalent of HTTP request context.

use std::sync::Arc;

use crate::authz::enforce::CatalogCaller;
use crate::authz::object_access::ObjectPath;
use crate::writer::CatalogTransactionRequest;

/// The decision-audit sink that receives a write's best-effort shadow
/// records, such as the `would_deny` of a create without a principal
/// (ADR-045 sections 4.1 and 15.3, class D).
#[derive(Clone)]
pub struct DecisionSink(pub(crate) Arc<arco_core::audit::DurableAuditSink>);

impl DecisionSink {
    /// Wraps a durable decision-audit sink.
    #[must_use]
    pub const fn new(sink: Arc<arco_core::audit::DurableAuditSink>) -> Self {
        Self(sink)
    }
}

impl std::fmt::Debug for DecisionSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DecisionSink")
    }
}

/// The one ledger event a catalog transaction is about to append.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogTransactionAppend {
    /// Ledger event identifier.
    pub event_id: String,
    /// Scope-relative path of the event object.
    pub event_path: String,
    /// Exact bytes of the event object.
    pub event_json: String,
    /// Catalog lock path held for the append.
    pub lock_path: String,
    /// Fencing token held for the append.
    pub fencing_token: u64,
}

/// Records a catalog transaction's event before the event is appended.
///
/// Once the append is attempted, the change can become visible even if the
/// request fails: the compactor can publish it and lose the reply, and
/// anti-entropy can publish it later. A durable record made first is what lets
/// a retry settle that outcome instead of running the mutation again.
#[async_trait::async_trait]
pub trait CatalogAppendRecorder: Send + Sync {
    /// Durably records `append`. An error stops the append, so nothing is
    /// written to the ledger.
    async fn record(&self, append: &CatalogTransactionAppend) -> crate::Result<()>;
}

/// The recorder handle carried by [`WriteOptions`].
#[derive(Clone)]
pub(crate) struct AppendRecorder(pub(crate) Arc<dyn CatalogAppendRecorder>);

impl std::fmt::Debug for AppendRecorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AppendRecorder")
    }
}

/// Strongly-typed idempotency key for write operations.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IdempotencyKey(String);

impl IdempotencyKey {
    /// Creates a new idempotency key.
    #[must_use]
    pub fn new(key: impl Into<String>) -> Self {
        Self(key.into())
    }

    /// Returns the key as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Snapshot version used for optimistic locking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SnapshotVersion(u64);

impl SnapshotVersion {
    /// Creates a new snapshot version.
    #[must_use]
    pub const fn new(version: u64) -> Self {
        Self(version)
    }

    /// Returns the version value.
    #[must_use]
    pub const fn as_u64(&self) -> u64 {
        self.0
    }
}

/// Exact transaction identity used by crash-recoverable catalog writers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogTransactionIdentity {
    /// Canonical low-level transaction ULID.
    pub(crate) tx_id: String,
    /// Canonical reviewed request hash bound to the transaction.
    pub(crate) request_hash: String,
    /// Tenant scope proven by exact durable-handle authority.
    pub(crate) tenant_id: String,
    /// Workspace scope proven by exact durable-handle authority.
    pub(crate) workspace_id: String,
    /// Exact request identity owned by the frozen participant.
    pub(crate) request_id: String,
    /// Exact idempotency identity owned by the frozen participant.
    pub(crate) idempotency_key: String,
    /// Durable handle that froze the participant.
    pub(crate) handle_id: String,
    /// Positive staged-mutation ordinal owned by the handle.
    pub(crate) ordinal: u64,
    /// Digest of the exact immutable staged mutation.
    pub(crate) staged_sha256: String,
    /// Typed reviewed request reconstructed from the exact staged mutation.
    pub(crate) reviewed_request: CatalogTransactionRequest,
    /// Whether an exact mutable low-level claim currently authorizes execution.
    pub(crate) mutation_authorized: bool,
}

impl CatalogTransactionIdentity {
    /// Returns the exact low-level transaction ID proven by durable handle authority.
    #[must_use]
    pub fn tx_id(&self) -> &str {
        &self.tx_id
    }
}

/// Write options for all mutating catalog operations.
#[derive(Debug, Clone, Default)]
pub struct WriteOptions {
    /// Idempotency key for safe retries.
    pub idempotency_key: Option<IdempotencyKey>,
    /// Optimistic lock: fail if current version doesn't match.
    pub if_match: Option<SnapshotVersion>,
    /// Actor performing the write (service/user).
    pub actor: Option<String>,
    /// Request ID for tracing/correlation.
    pub request_id: Option<String>,
    /// Optional exact transaction identity for durable event-path recovery.
    pub(crate) transaction_identity: Option<CatalogTransactionIdentity>,
    /// Request hash recomputed by the selected catalog transaction method.
    pub(crate) validated_transaction_request_hash: Option<String>,
    /// Decision committed atomically with a release-2 control authority mutation.
    pub(crate) decision_audit: Option<Box<arco_core::audit::DecisionAuditRecord>>,
    /// The verified caller (ADR-045 section 1.1).
    ///
    /// With a caller, the write records the principal as its actor, checks
    /// bound records on replay, and, once the scope's format-capability
    /// marker is active, records the principal as the owner of a create and
    /// binds its receipts and claims. Without one, a create stays unowned and
    /// records `would_deny`. The caller decides no allow or deny here.
    pub(crate) caller: Option<CatalogCaller>,
    /// Sink for the write's best-effort shadow decision records.
    pub(crate) decision_sink: Option<DecisionSink>,
    /// Digest of the request content that a table registration does not record.
    pub(crate) request_digest: Option<String>,
    /// Records the transaction's event before it is appended.
    pub(crate) append_recorder: Option<AppendRecorder>,
    /// The catalog and schema that the change was authorized on.
    pub(crate) expected_path: Option<ObjectPath>,
    /// See [`Self::with_unattributed_receipts`].
    pub(crate) unattributed_receipts: bool,
}

impl WriteOptions {
    pub(crate) fn reject_legacy_decision(&self) -> crate::Result<()> {
        if self.decision_audit.is_some() {
            return Err(crate::CatalogError::InvariantViolation {
                message: "legacy catalog writer cannot accept a decision audit".into(),
            });
        }
        Ok(())
    }

    /// Supplies the authorized decision for an enabled release-2 control mutation.
    #[must_use]
    pub fn with_decision_audit(mut self, decision: arco_core::audit::DecisionAuditRecord) -> Self {
        self.decision_audit = Some(Box::new(decision));
        self
    }
    /// Creates options with an idempotency key.
    #[must_use]
    pub fn with_idempotency(key: impl Into<String>) -> Self {
        Self {
            idempotency_key: Some(IdempotencyKey::new(key)),
            ..Self::default()
        }
    }

    /// Creates options with an `if-match` snapshot version.
    #[must_use]
    pub fn with_if_match(version: u64) -> Self {
        Self {
            if_match: Some(SnapshotVersion::new(version)),
            ..Self::default()
        }
    }

    /// Sets the idempotency key for safe retries.
    #[must_use]
    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(IdempotencyKey::new(key));
        self
    }

    /// Sets the actor performing the write (service/user).
    #[must_use]
    pub fn with_actor(mut self, actor: impl Into<String>) -> Self {
        self.actor = Some(actor.into());
        self
    }

    /// Sets a request ID for tracing/correlation.
    #[must_use]
    pub fn with_request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    /// Sets the verified caller (ADR-045 section 1.1).
    ///
    /// The caller's principal and scope must come from verified server
    /// context (see [`CatalogCaller::new`]). The write refuses a caller whose
    /// scope is not the scope it writes to.
    #[must_use]
    pub fn with_caller(mut self, caller: CatalogCaller) -> Self {
        self.caller = Some(caller);
        self
    }

    /// The verified caller, if any.
    #[must_use]
    pub const fn caller(&self) -> Option<&CatalogCaller> {
        self.caller.as_ref()
    }

    /// Sends the write's best-effort shadow decision records to `sink`.
    #[must_use]
    pub fn with_decision_sink(mut self, sink: DecisionSink) -> Self {
        self.decision_sink = Some(sink);
        self
    }

    /// Binds a table registration's idempotency key to `digest` as well.
    ///
    /// For a caller whose request carries more than the catalog entry records,
    /// such as an Iceberg schema. A retry with another digest is refused like
    /// any other changed request. Only keyed table registration reads it.
    #[must_use]
    pub fn with_request_digest(mut self, digest: impl Into<String>) -> Self {
        self.request_digest = Some(digest.into());
        self
    }

    /// Applies the change only to the catalog and schema that it was authorized on.
    ///
    /// Every change names its catalog and schema, and a name can lead to another
    /// object by the time the change commits. The commit resolves the names of
    /// `path` again, on the state that it changes, and refuses the change when an
    /// ID differs (ADR-054). A receipt of an earlier attempt answers before that.
    /// An update, rename or drop of a table also binds the table, with a
    /// [`TableExpectation`](crate::TableExpectation).
    #[must_use]
    pub fn with_expected_path(mut self, path: ObjectPath) -> Self {
        self.expected_path = Some(path);
        self
    }

    /// Lets receipts answer this request that do not name their principal, or the
    /// object they are for. They are from before the scope's format-capability
    /// marker, or from an older binary. Without this a named caller gets the
    /// conflict of a key that another request used.
    ///
    /// Only for a metastore administrator (ADR-045 section 7.5).
    #[must_use]
    pub const fn with_unattributed_receipts(mut self) -> Self {
        self.unattributed_receipts = true;
        self
    }

    /// Records the transaction's own event with `recorder` before appending it.
    ///
    /// The implicit `default` catalog event that some mutations append first is
    /// not recorded: it is not the requested change.
    #[must_use]
    pub fn with_append_recorder(mut self, recorder: Arc<dyn CatalogAppendRecorder>) -> Self {
        self.append_recorder = Some(AppendRecorder(recorder));
        self
    }

    /// Enables exact-path recovery with a writer-authorized frozen handle identity.
    ///
    /// The opaque identity can only be obtained after the catalog writer
    /// exact-reads durable handle, staged-mutation, claim, and transaction
    /// authority.
    #[doc(hidden)]
    #[must_use]
    pub fn with_transaction_identity(mut self, identity: CatalogTransactionIdentity) -> Self {
        self.transaction_identity = Some(identity);
        self.validated_transaction_request_hash = None;
        self
    }
}
