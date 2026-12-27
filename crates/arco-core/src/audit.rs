//! Security audit event infrastructure.
//!
//! This module provides the foundation for security decision audit logging
//! in Arco. Audit events capture security-relevant decisions (allow/deny)
//! for authentication, URL minting, credential vending, and Iceberg commits.
//!
//! ## Design Principles
//!
//! 1. **Never include secrets**: JWTs, signed URLs, credentials are never recorded
//! 2. **Append-only semantics**: Events are immutable once written
//! 3. **Fail-open by default**: Audit failures don't block operations
//! 4. **DoS-resistant** (planned): Rate limiting and sampling for high-volume denies
//!
//! ## Usage
//!
//! ```rust
//! use arco_core::audit::{AuditEvent, AuditAction, AuditSinkConfig};
//!
//! let event = AuditEvent::builder()
//!     .action(AuditAction::AuthAllow)
//!     .actor("user:a1b2c3d4e5f67890")
//!     .tenant_id("acme-corp")
//!     .workspace_id("production")
//!     .resource("/api/v1/tables/orders")
//!     .decision_reason("jwt_valid")
//!     .try_build()
//!     .unwrap();
//!
//! // Event is safe to serialize - no secrets included
//! let json = serde_json::to_string(&event).unwrap();
//! assert!(!json.contains("Bearer"));
//! assert!(!json.contains("eyJ")); // JWT prefix
//! ```

use crate::storage::StorageBackend;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// The tenant and durable authority root a decision belongs to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionAuditScope {
    tenant_id: String,
    root: DecisionAuditRoot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum DecisionAuditRoot {
    TenantIdentity,
    Workspace(String),
    Metastore(String),
}

impl DecisionAuditScope {
    /// Captures an already validated authority scope.
    #[must_use]
    pub fn new(scope: &crate::AuthorityScope) -> Self {
        let root = match scope.root() {
            crate::AuthorityRoot::TenantIdentity => DecisionAuditRoot::TenantIdentity,
            crate::AuthorityRoot::Workspace { workspace_id } => {
                DecisionAuditRoot::Workspace(workspace_id.clone())
            }
            crate::AuthorityRoot::Metastore { metastore_id } => {
                DecisionAuditRoot::Metastore(metastore_id.clone())
            }
        };
        Self {
            tenant_id: scope.tenant_id().to_string(),
            root,
        }
    }

    /// Reconstructs and validates the captured authority scope.
    ///
    /// # Errors
    /// Returns an error when persisted scope identifiers are invalid.
    pub fn authority_scope(&self) -> crate::Result<crate::AuthorityScope> {
        match &self.root {
            DecisionAuditRoot::TenantIdentity => {
                crate::AuthorityScope::tenant_identity(&self.tenant_id)
            }
            DecisionAuditRoot::Workspace(id) => {
                crate::AuthorityScope::workspace(&self.tenant_id, id)
            }
            DecisionAuditRoot::Metastore(id) => {
                crate::AuthorityScope::metastore(&self.tenant_id, id)
            }
        }
    }
}

/// Version of the audit event schema.
///
/// Increment when making breaking changes to the schema.
pub const AUDIT_EVENT_VERSION: u32 = 1;

/// Decision information supplied by the trusted authorization caller.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionAuditFields {
    /// Tenant and authority root for this decision.
    pub scope: DecisionAuditScope,
    /// Client request ID, used only for correlation.
    pub request_id: String,
    /// Principal making the request.
    pub principal: String,
    /// Type and ID of the securable.
    pub securable: String,
    /// Requested privilege.
    pub privilege: String,
    /// Internal decision reason.
    pub reason: String,
    /// Authorization arm that allowed the request, if any.
    pub allow_via: Option<String>,
    /// Authorization watermark.
    pub watermark: String,
    /// Tenant identity cut, if applicable.
    pub identity_cut: Option<String>,
    /// Operation being authorized.
    pub operation: String,
}

/// Type of decision audit record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionAuditKind {
    /// Authorization allowed the operation.
    Allow,
    /// Privileged operation attempt, written before its effect.
    Attempt,
    /// Authorization denied the operation.
    Deny,
    /// Shadow evaluation would deny the operation.
    WouldDeny,
    /// Shadow evaluation would allow the operation.
    WouldAllow,
    /// The operation was replayed.
    Replayed,
    /// Result linked to a privileged attempt.
    Outcome {
        /// Server-issued identifier of the attempt.
        attempt_id: String,
        /// Result of the operation.
        result: DecisionAuditOutcome,
    },
}

/// Proven outcome of a privileged attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionAuditOutcome {
    /// The effect committed.
    Committed,
    /// The operation conflicted.
    Conflict,
    /// The operation failed without committing.
    Failed,
}

/// Looks up durable effects for an acknowledged attempt during recovery.
#[async_trait::async_trait]
pub trait DurableEffectResolver: Send + Sync {
    /// Returns a proven outcome, or `None` when it is still unknown.
    /// A failed result is recorded only after the minimum attempt age has elapsed.
    ///
    /// # Errors
    /// Returns an error when authoritative evidence cannot be read.
    async fn resolve(
        &self,
        attempt: &DecisionAuditRecord,
    ) -> crate::Result<Option<DecisionAuditOutcome>>;
}

/// Decision audit priority and durability class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionAuditClass {
    /// Privileged write-ahead attempt.
    A,
    /// Enforced mutation decision, reserved for release 2.
    B,
    /// Read allow.
    C,
    /// Shadow or replay decision.
    D,
}

/// Result of submitting a decision to the sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionAuditSubmission {
    /// Durably acknowledged.
    Accepted,
    /// Queued in memory for best-effort delivery; not yet accepted.
    Queued,
    /// Shed under overload.
    Dropped,
}

/// Read-back probe latency and process-local best-effort loss counts.
#[derive(Debug, Clone, Copy)]
pub struct DecisionAuditHealth {
    /// Time to acknowledge the probe put and read back its contents.
    pub latency: std::time::Duration,
    /// Dropped class C records in this process.
    pub dropped_c: u64,
    /// Dropped class D records in this process.
    pub dropped_d: u64,
    /// Mutation denials lost during this process lifetime.
    pub dropped_b_denies: u64,
    /// Whether a mutation denial was lost.
    pub decision_audit_degraded: bool,
}

/// A decision with a server-generated identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DecisionAuditRecord {
    id: String,
    timestamp: DateTime<Utc>,
    kind: DecisionAuditKind,
    fields: DecisionAuditFields,
}

#[derive(Deserialize)]
struct PersistedDecisionAuditRecord {
    id: String,
    timestamp: DateTime<Utc>,
    kind: DecisionAuditKind,
    fields: DecisionAuditFields,
}

impl From<PersistedDecisionAuditRecord> for DecisionAuditRecord {
    fn from(record: PersistedDecisionAuditRecord) -> Self {
        Self {
            id: record.id,
            timestamp: record.timestamp,
            kind: record.kind,
            fields: record.fields,
        }
    }
}

fn decode_audit_batch(bytes: &[u8]) -> Result<Vec<DecisionAuditRecord>, serde_json::Error> {
    serde_json::from_slice::<Vec<PersistedDecisionAuditRecord>>(bytes)
        .map(|records| records.into_iter().map(DecisionAuditRecord::from).collect())
}

fn decode_audit_record(bytes: &[u8]) -> Result<DecisionAuditRecord, serde_json::Error> {
    serde_json::from_slice::<PersistedDecisionAuditRecord>(bytes).map(DecisionAuditRecord::from)
}

impl DecisionAuditRecord {
    /// Creates deterministic audit data for qualification fixtures.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn new_fixture(
        id: &str,
        timestamp: DateTime<Utc>,
        kind: DecisionAuditKind,
        fields: DecisionAuditFields,
    ) -> Self {
        Self {
            id: id.into(),
            timestamp,
            kind,
            fields,
        }
        .sanitized()
    }

    /// Creates a record with a fresh server-generated identifier.
    #[must_use]
    pub fn new(kind: DecisionAuditKind, fields: DecisionAuditFields) -> Self {
        Self {
            id: ulid::Ulid::new().to_string(),
            timestamp: Utc::now(),
            kind,
            fields,
        }
        .sanitized()
    }

    fn sanitized(mut self) -> Self {
        let fields = &mut self.fields;
        fields.request_id = redact_if_secret(&fields.request_id);
        fields.principal = redact_if_secret(&fields.principal);
        fields.securable = redact_if_secret(&fields.securable);
        fields.privilege = redact_if_secret(&fields.privilege);
        fields.reason = redact_if_secret(&fields.reason);
        fields.allow_via = fields.allow_via.as_deref().map(redact_if_secret);
        fields.watermark = redact_if_secret(&fields.watermark);
        fields.identity_cut = fields.identity_cut.as_deref().map(redact_if_secret);
        fields.operation = redact_if_secret(&fields.operation);
        self
    }

    /// Returns the server-generated record ID.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Returns the record kind.
    #[must_use]
    pub const fn kind(&self) -> &DecisionAuditKind {
        &self.kind
    }

    /// Returns the decision context.
    #[must_use]
    pub const fn fields(&self) -> &DecisionAuditFields {
        &self.fields
    }
}

fn is_malformed_outcome(error: &crate::Error) -> bool {
    match error {
        crate::Error::Serialization { .. } => true,
        crate::Error::Storage { message, .. } => matches!(
            message.as_str(),
            "audit outcome does not match attempt" | "invalid audit outcome link"
        ),
        _ => false,
    }
}

/// Object-store backed decision audit sink.
#[derive(Clone)]
pub struct DurableAuditSink {
    storage: std::sync::Arc<dyn StorageBackend>,
    queue: std::sync::Arc<
        std::sync::Mutex<std::collections::VecDeque<(DecisionAuditClass, DecisionAuditRecord)>>,
    >,
    queue_capacity: usize,
    best_effort_scheduled: std::sync::Arc<std::sync::atomic::AtomicBool>,
    best_effort_closed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    best_effort_flush_lock: std::sync::Arc<tokio::sync::Mutex<()>>,
    dropped_c: std::sync::Arc<std::sync::atomic::AtomicU64>,
    dropped_d: std::sync::Arc<std::sync::atomic::AtomicU64>,
    dropped_b_denies: std::sync::Arc<std::sync::atomic::AtomicU64>,
    collisions: std::sync::Arc<std::sync::atomic::AtomicU64>,
    class_b_enabled: bool,
    acknowledgement_deadline: std::time::Duration,
    class_b_queue: std::sync::Arc<std::sync::Mutex<ClassBQueue>>,
    retention_days: u32,
    malformed: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

#[derive(Default)]
struct ClassBQueue {
    records: Vec<(DecisionAuditRecord, tokio::sync::oneshot::Sender<bool>)>,
    scheduled: bool,
}

struct PendingBestEffort<'a> {
    sink: &'a DurableAuditSink,
    records: std::collections::VecDeque<(DecisionAuditClass, DecisionAuditRecord)>,
}

impl Drop for PendingBestEffort<'_> {
    fn drop(&mut self) {
        for (class, _) in &self.records {
            self.sink.count_drop(*class);
        }
    }
}

impl DurableAuditSink {
    /// Creates a sink using the provided storage backend.
    #[must_use]
    pub fn new(storage: std::sync::Arc<dyn StorageBackend>) -> Self {
        Self::with_queue_capacity(storage, 1024)
    }

    /// Creates a sink with a bounded best-effort queue.
    #[must_use]
    pub fn with_queue_capacity(
        storage: std::sync::Arc<dyn StorageBackend>,
        queue_capacity: usize,
    ) -> Self {
        Self {
            storage,
            queue: std::sync::Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
            queue_capacity,
            best_effort_scheduled: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            best_effort_closed: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            best_effort_flush_lock: std::sync::Arc::new(tokio::sync::Mutex::new(())),
            dropped_c: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            dropped_d: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            dropped_b_denies: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            collisions: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            class_b_enabled: false,
            acknowledgement_deadline: std::time::Duration::from_secs(5),
            class_b_queue: std::sync::Arc::new(std::sync::Mutex::new(ClassBQueue::default())),
            retention_days: 400,
            malformed: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// Enables enforced mutation decision auditing for release 2.
    #[must_use]
    pub fn enable_class_b_for_release2(mut self) -> Self {
        self.class_b_enabled = true;
        self
    }

    /// Sets the maximum time allowed to acknowledge an audit batch.
    #[must_use]
    pub fn with_acknowledgement_deadline(mut self, deadline: std::time::Duration) -> Self {
        self.acknowledgement_deadline = deadline;
        self
    }

    // Identity commands write only acknowledged attempts. Their outcomes are
    // part of the indexed commit, never a separately mutable outcome object.
    fn attempt_storage(&self, scope: &DecisionAuditScope) -> crate::Result<crate::ScopedStorage> {
        crate::ScopedStorage::from_authority_scope(
            self.storage.clone(),
            &scope.authority_scope()?,
            "",
        )
    }

    fn scoped_storage(&self, scope: &DecisionAuditScope) -> crate::Result<crate::ScopedStorage> {
        if matches!(scope.root, DecisionAuditRoot::TenantIdentity) {
            return Err(crate::Error::InvalidInput(
                "tenant identity only supports class A attempts".into(),
            ));
        }
        self.attempt_storage(scope)
    }

    /// Number of malformed audit objects encountered in this process.
    #[must_use]
    pub fn malformed_count(&self) -> u64 {
        self.malformed.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Configures the retention horizon in days.
    ///
    /// # Errors
    /// Returns an error when the retention is zero.
    pub fn with_retention_days(mut self, days: u32) -> crate::Result<Self> {
        if days == 0 || chrono::Duration::try_days(i64::from(days)).is_none() {
            return Err(crate::Error::InvalidInput("invalid audit retention".into()));
        }
        self.retention_days = days;
        Ok(self)
    }

    /// Returns the configured retention horizon in days.
    #[must_use]
    pub const fn retention_days(&self) -> u32 {
        self.retention_days
    }

    /// Deletes recognized immutable audit objects past their retention horizon.
    ///
    /// # Errors
    /// Returns an error if listing or deletion fails, or the cutoff is out of range.
    pub async fn expire(&self, scope: &DecisionAuditScope) -> crate::Result<usize> {
        self.expire_at(scope, Utc::now()).await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "retention checks both paged record and attempt partitions"
    )]
    async fn expire_at(
        &self,
        scope: &DecisionAuditScope,
        now: DateTime<Utc>,
    ) -> crate::Result<usize> {
        let duration = chrono::Duration::try_days(i64::from(self.retention_days))
            .ok_or_else(|| crate::Error::InvalidInput("invalid audit retention".into()))?;
        let cutoff = now.checked_sub_signed(duration).ok_or_else(|| {
            crate::Error::InvalidInput("audit retention cutoff out of range".into())
        })?;
        let storage = self.scoped_storage(scope)?;
        let mut deleted = 0;
        // Attempts have no outcome in this phase, and must not expire unresolved.
        for prefix in ["decision-audit/v1/records/", "decision-audit/v1/probes/"] {
            let mut cursor = None;
            loop {
                let page = storage.list_page(prefix, cursor.as_deref(), 128).await?;
                for object in page.objects {
                    let valid = object
                        .path
                        .strip_prefix(prefix)
                        .and_then(|name| name.strip_suffix(".json"))
                        .is_some_and(|id| id.parse::<ulid::Ulid>().is_ok());
                    if !valid {
                        self.malformed
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        continue;
                    }
                    if object
                        .last_modified
                        .is_some_and(|modified| modified < cutoff)
                    {
                        if prefix.ends_with("records/") {
                            let bytes = storage.get(&object.path).await?;
                            let Ok(batch) = decode_audit_batch(&bytes) else {
                                self.malformed
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                continue;
                            };
                            if batch.is_empty()
                                || batch.iter().any(|record| {
                                    record.fields.scope != *scope
                                        || matches!(record.kind, DecisionAuditKind::Attempt)
                                })
                            {
                                self.malformed
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                continue;
                            }
                        }
                        storage.delete(&object.path).await?;
                        deleted += 1;
                    }
                }
                cursor = page.next_start_after;
                if cursor.is_none() {
                    break;
                }
            }
        }
        // Remove a resolved attempt only while its matching outcome remains durable.
        let prefix = "decision-audit/v1/attempts/";
        let mut cursor = None;
        loop {
            let page = storage.list_page(prefix, cursor.as_deref(), 128).await?;
            for object in page.objects {
                if object
                    .last_modified
                    .is_none_or(|modified| modified >= cutoff)
                {
                    continue;
                }
                let bytes = storage.get(&object.path).await?;
                let Ok(batch) = decode_audit_batch(&bytes) else {
                    self.malformed
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    continue;
                };
                let [attempt] = batch.as_slice() else {
                    self.malformed
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    continue;
                };
                if attempt.kind != DecisionAuditKind::Attempt
                    || attempt.fields.scope != *scope
                    || object.path != format!("{prefix}{}.json", attempt.id)
                {
                    self.malformed
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    continue;
                }
                let outcome_path = format!("decision-audit/v1/outcomes/{}.json", attempt.id);
                let Some(meta) = storage.head(&outcome_path).await? else {
                    continue;
                };
                if meta.last_modified.is_none_or(|modified| modified >= cutoff) {
                    continue;
                }
                match self.attempt_outcome(attempt).await {
                    Ok(Some(_)) => {
                        storage.delete(&object.path).await?;
                        storage.delete(&outcome_path).await?;
                        deleted += 2;
                    }
                    Ok(None) => {}
                    Err(error) if is_malformed_outcome(&error) => {
                        self.malformed
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    Err(error) => return Err(error),
                }
            }
            cursor = page.next_start_after;
            if cursor.is_none() {
                break;
            }
        }
        Ok(deleted)
    }

    /// Returns the process-local counts of dropped class C and D records.
    #[must_use]
    pub fn drop_counts(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering;
        (
            self.dropped_c.load(Ordering::Relaxed),
            self.dropped_d.load(Ordering::Relaxed),
        )
    }

    /// Returns the number of mutation denials lost by this process.
    #[must_use]
    pub fn lost_mutation_denies(&self) -> u64 {
        self.dropped_b_denies
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Returns whether a mutation denial was lost by this process.
    #[must_use]
    pub fn decision_audit_degraded(&self) -> bool {
        self.lost_mutation_denies() > 0
            || self.collisions.load(std::sync::atomic::Ordering::Relaxed) > 0
    }

    fn count_denial_loss(&self) {
        self.dropped_b_denies
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        metrics::counter!("arco_decision_audit_dropped_total", "class" => "b").increment(1);
    }

    fn count_collision(&self) {
        self.collisions
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        metrics::counter!("arco_decision_audit_collisions_total").increment(1);
    }

    fn count_drop(&self, class: DecisionAuditClass) {
        use std::sync::atomic::Ordering;
        match class {
            DecisionAuditClass::C => &self.dropped_c,
            DecisionAuditClass::D => &self.dropped_d,
            DecisionAuditClass::A | DecisionAuditClass::B => {
                unreachable!("only best-effort records are queued")
            }
        }
        .fetch_add(1, Ordering::Relaxed);
        let class = match class {
            DecisionAuditClass::C => "c",
            DecisionAuditClass::D => "d",
            _ => unreachable!(),
        };
        metrics::counter!("arco_decision_audit_dropped_total", "class" => class).increment(1);
    }

    /// Submits a record according to its class. Only class A attempts can use
    /// tenant identity scope. Class B is disabled in release 1.
    ///
    /// # Errors
    /// Returns an error for a disabled or mismatched class, or an unacknowledged class A write.
    pub async fn submit(
        &self,
        class: DecisionAuditClass,
        record: &DecisionAuditRecord,
    ) -> crate::Result<DecisionAuditSubmission> {
        use DecisionAuditClass::{A, B, C, D};
        use DecisionAuditKind::{Allow, Attempt, Deny, Replayed, WouldAllow, WouldDeny};
        if class == A && record.kind == Attempt {
            record.fields.scope.authority_scope()?;
        } else {
            self.scoped_storage(&record.fields.scope)?;
        }
        match (class, &record.kind) {
            (A, Attempt) => {
                self.record(record)
                    .await
                    .map_err(|_| crate::Error::AuditUnavailable)?;
                Ok(DecisionAuditSubmission::Accepted)
            }
            (B, _) if !self.class_b_enabled => {
                Err(crate::Error::storage("class B decision audit is disabled"))
            }
            (B, Allow | Deny) => self.submit_class_b(record).await,
            (C, Allow) | (D, WouldAllow | WouldDeny | Replayed) => {
                let mut queue = self
                    .queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if self
                    .best_effort_closed
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    self.count_drop(class);
                    return Ok(DecisionAuditSubmission::Dropped);
                }
                if queue.len() >= self.queue_capacity {
                    if class == C {
                        if let Some(index) = queue.iter().position(|(queued, _)| *queued == D) {
                            queue.remove(index);
                            metrics::gauge!("arco_decision_audit_queue_depth").decrement(1.0);
                            self.count_drop(D);
                        } else {
                            self.count_drop(C);
                            return Ok(DecisionAuditSubmission::Dropped);
                        }
                    } else {
                        self.count_drop(D);
                        return Ok(DecisionAuditSubmission::Dropped);
                    }
                }
                queue.push_back((class, record.clone()));
                metrics::gauge!("arco_decision_audit_queue_depth").increment(1.0);
                let schedule = !self
                    .best_effort_scheduled
                    .swap(true, std::sync::atomic::Ordering::AcqRel);
                drop(queue);
                if schedule {
                    let sink = self.clone();
                    tokio::spawn(async move {
                        tokio::task::yield_now().await;
                        loop {
                            sink.flush_best_effort().await;
                            let queue = sink
                                .queue
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if queue.is_empty() {
                                sink.best_effort_scheduled
                                    .store(false, std::sync::atomic::Ordering::Release);
                                return;
                            }
                            drop(queue);
                        }
                    });
                }
                Ok(DecisionAuditSubmission::Queued)
            }
            _ => Err(crate::Error::InvalidInput(
                "decision kind does not match audit class".into(),
            )),
        }
    }

    async fn submit_class_b(
        &self,
        record: &DecisionAuditRecord,
    ) -> crate::Result<DecisionAuditSubmission> {
        let deny = record.kind == DecisionAuditKind::Deny;
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let schedule = {
            let mut queue = self
                .class_b_queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if queue.records.len() >= self.queue_capacity {
                if deny {
                    self.count_denial_loss();
                    return Ok(DecisionAuditSubmission::Dropped);
                }
                return Err(crate::Error::AuditUnavailable);
            }
            queue.records.push((record.clone(), sender));
            let schedule = !queue.scheduled;
            queue.scheduled = true;
            schedule
        };
        if schedule {
            let sink = self.clone();
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                sink.flush_class_b().await;
            });
        }
        match tokio::time::timeout(self.acknowledgement_deadline, receiver).await {
            Ok(Ok(true)) => Ok(DecisionAuditSubmission::Accepted),
            Ok(Ok(false)) if deny => Ok(DecisionAuditSubmission::Dropped),
            _ if deny => {
                self.count_denial_loss();
                Ok(DecisionAuditSubmission::Dropped)
            }
            _ => Err(crate::Error::AuditUnavailable),
        }
    }

    async fn flush_class_b(&self) {
        struct ScheduledGuard<'a>(&'a DurableAuditSink);
        impl Drop for ScheduledGuard<'_> {
            fn drop(&mut self) {
                let mut queue = self
                    .0
                    .class_b_queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                queue.scheduled = false;
                queue.records.clear();
            }
        }
        let guard = ScheduledGuard(self);
        loop {
            let records = {
                let mut queue = self
                    .class_b_queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if queue.records.is_empty() {
                    queue.scheduled = false;
                    std::mem::forget(guard);
                    return;
                }
                let Some((first, _)) = queue.records.first() else {
                    unreachable!("queue checked above")
                };
                let scope = first.fields.scope.clone();
                let mut selected = Vec::new();
                let mut rest = Vec::new();
                for item in std::mem::take(&mut queue.records) {
                    if item.0.fields.scope == scope {
                        selected.push(item);
                    } else {
                        rest.push(item);
                    }
                }
                queue.records = rest;
                selected
            };
            let batch: Vec<_> = records.iter().map(|(record, _)| record.clone()).collect();
            let accepted = matches!(
                tokio::time::timeout(
                    self.acknowledgement_deadline,
                    self.write_batch(&ulid::Ulid::new().to_string(), &batch)
                )
                .await,
                Ok(Ok(()))
            );
            for (record, sender) in records {
                if !accepted && record.kind == DecisionAuditKind::Deny && !sender.is_closed() {
                    self.count_denial_loss();
                }
                let _ = sender.send(accepted);
            }
            if !accepted {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }

    /// Attempts delivery of queued best-effort records, counting each failed delivery.
    pub async fn flush_best_effort(&self) {
        let _flush = self.best_effort_flush_lock.lock().await;
        let records = {
            let mut queue = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let records = std::mem::take(&mut *queue);
            drop(queue);
            metrics::gauge!("arco_decision_audit_queue_depth")
                .decrement(f64::from(u32::try_from(records.len()).unwrap_or(u32::MAX)));
            records
        };
        if records.is_empty() {
            return;
        }
        let mut pending = PendingBestEffort {
            sink: self,
            records,
        };
        while let Some((_, first)) = pending.records.front() {
            let scope = first.fields.scope.clone();
            let batch: Vec<_> = pending
                .records
                .iter()
                .filter(|(_, record)| record.fields.scope == scope)
                .map(|(_, record)| record.clone())
                .collect();
            let success = self
                .write_batch(&ulid::Ulid::new().to_string(), &batch)
                .await
                .is_ok();
            pending.records.retain(|(class, record)| {
                if record.fields.scope != scope {
                    return true;
                }
                if !success {
                    self.count_drop(*class);
                }
                false
            });
        }
    }

    /// Stops accepting best-effort records and waits for in-flight and queued delivery.
    pub async fn shutdown_and_drain(&self) {
        {
            let _queue = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.best_effort_closed
                .store(true, std::sync::atomic::Ordering::Release);
        }
        self.flush_best_effort().await;
    }

    /// Records a decision, acknowledging only a successful conditional put.
    ///
    /// # Errors
    /// Returns an error if the put is not acknowledged.
    async fn record(&self, record: &DecisionAuditRecord) -> crate::Result<()> {
        self.deliver_accepted(record).await
    }

    async fn write_batch(&self, id: &str, records: &[DecisionAuditRecord]) -> crate::Result<()> {
        id.parse::<ulid::Ulid>()
            .map_err(|_| crate::Error::InvalidInput("invalid audit record ID".into()))?;
        let records: Vec<_> = records
            .iter()
            .cloned()
            .map(DecisionAuditRecord::sanitized)
            .collect();
        for record in &records {
            record.fields.scope.authority_scope()?;
        }
        let bytes = bytes::Bytes::from(serde_json::to_vec(&records).map_err(|e| {
            crate::Error::Serialization {
                message: e.to_string(),
            }
        })?);
        let first = records
            .first()
            .ok_or_else(|| crate::Error::InvalidInput("empty audit batch".into()))?;
        if records
            .iter()
            .any(|record| record.fields.scope != first.fields.scope)
        {
            return Err(crate::Error::InvalidInput("mixed audit scopes".into()));
        }
        let category = if matches!(first.kind, DecisionAuditKind::Attempt) {
            "attempts"
        } else {
            "records"
        };
        let path = format!("decision-audit/v1/{category}/{id}.json");
        let storage = self.scoped_storage(&first.fields.scope)?;
        match tokio::time::timeout(
            self.acknowledgement_deadline,
            storage.put(
                &path,
                bytes.clone(),
                crate::storage::WritePrecondition::DoesNotExist,
            ),
        )
        .await
        .map_err(|_| crate::Error::AuditUnavailable)??
        {
            crate::storage::WriteResult::Success { .. } => Ok(()),
            crate::storage::WriteResult::PreconditionFailed { .. }
                if storage.get(&path).await? == bytes =>
            {
                Ok(())
            }
            crate::storage::WriteResult::PreconditionFailed { .. } => {
                self.count_collision();
                Err(crate::Error::AuditRecordCollision)
            }
        }
    }

    /// Delivers a record already accepted by an acknowledged authority.
    ///
    /// # Errors
    /// Returns an error if delivery cannot be verified.
    pub(crate) async fn deliver_accepted(&self, record: &DecisionAuditRecord) -> crate::Result<()> {
        record
            .id
            .parse::<ulid::Ulid>()
            .map_err(|_| crate::Error::InvalidInput("invalid audit record ID".into()))?;
        let sanitized = record.clone().sanitized();
        sanitized.fields.scope.authority_scope()?;
        let bytes = bytes::Bytes::from(
            serde_json::to_vec(std::slice::from_ref(&sanitized)).map_err(|e| {
                crate::Error::Serialization {
                    message: e.to_string(),
                }
            })?,
        );
        let category = if matches!(record.kind, DecisionAuditKind::Attempt) {
            "attempts"
        } else {
            "records"
        };
        let path = format!("decision-audit/v1/{category}/{}.json", record.id);
        let storage = if matches!(record.kind, DecisionAuditKind::Attempt) {
            self.attempt_storage(&record.fields.scope)?
        } else {
            self.scoped_storage(&record.fields.scope)?
        };
        match tokio::time::timeout(
            self.acknowledgement_deadline,
            storage.put(
                &path,
                bytes.clone(),
                crate::storage::WritePrecondition::DoesNotExist,
            ),
        )
        .await
        .map_err(|_| crate::Error::AuditUnavailable)??
        {
            crate::storage::WriteResult::Success { .. } => Ok(()),
            crate::storage::WriteResult::PreconditionFailed { .. }
                if storage.get(&path).await? == bytes =>
            {
                Ok(())
            }
            crate::storage::WriteResult::PreconditionFailed { .. } => {
                self.count_collision();
                Err(crate::Error::AuditRecordCollision)
            }
        }
    }

    /// Reads stored decision records for one authority scope. For tenant
    /// identity this returns only the acknowledged-attempt log, including
    /// durable writes whose response was lost.
    ///
    /// # Errors
    /// Returns an error if a stored record cannot be read or decoded.
    pub async fn read_records(
        &self,
        scope: &crate::AuthorityScope,
    ) -> crate::Result<Vec<DecisionAuditRecord>> {
        let expected = DecisionAuditScope::new(scope);
        let storage = self.attempt_storage(&expected)?;
        let mut records = std::collections::BTreeMap::new();
        let attempts_only = matches!(scope.root(), crate::AuthorityRoot::TenantIdentity);
        let prefixes: &[&str] = if attempts_only {
            &["decision-audit/v1/attempts/"]
        } else {
            &[
                "decision-audit/v1/attempts/",
                "decision-audit/v1/records/",
                "decision-audit/v1/outcomes/",
            ]
        };
        for &prefix in prefixes {
            let mut cursor = None;
            loop {
                let page = storage.list_page(prefix, cursor.as_deref(), 128).await?;
                for object in page.objects {
                    let bytes = storage.get(&object.path).await?;
                    let batch = if prefix.ends_with("outcomes/") {
                        decode_audit_record(&bytes)
                            .ok()
                            .filter(|record| match &record.kind {
                                DecisionAuditKind::Outcome { attempt_id, .. } => {
                                    object.path == format!("{prefix}{attempt_id}.json")
                                }
                                _ => false,
                            })
                            .map(|record| vec![record])
                    } else {
                        decode_audit_batch(&bytes).ok()
                    };
                    let Some(batch) = batch.filter(|rows| {
                        !attempts_only
                            || matches!(rows.as_slice(), [row]
                            if row.kind == DecisionAuditKind::Attempt
                                && object.path == format!("{prefix}{}.json", row.id))
                    }) else {
                        self.malformed
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        continue;
                    };
                    for record in batch {
                        if record.id.parse::<ulid::Ulid>().is_err()
                            || record.fields.scope != expected
                        {
                            self.malformed
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            continue;
                        }
                        if let Some(previous) = records.insert(record.id.clone(), record.clone())
                            && previous != record
                        {
                            return Err(crate::Error::storage("conflicting audit record IDs"));
                        }
                    }
                }
                cursor = page.next_start_after;
                if cursor.is_none() {
                    break;
                }
            }
        }
        Ok(records.into_values().collect())
    }

    /// Reads one previously acknowledged class A attempt by exact scoped ID.
    ///
    /// # Errors
    /// Returns an error for a missing, malformed or foreign attempt.
    pub async fn load_attempt(
        &self,
        scope: &DecisionAuditScope,
        id: &str,
    ) -> crate::Result<DecisionAuditRecord> {
        if id.parse::<ulid::Ulid>().is_err() {
            return Err(crate::Error::InvalidInput(
                "invalid audit attempt ID".into(),
            ));
        }
        let storage = self.attempt_storage(scope)?;
        let bytes = storage
            .get(&format!("decision-audit/v1/attempts/{id}.json"))
            .await?;
        let records = decode_audit_batch(&bytes).map_err(|error| crate::Error::Serialization {
            message: error.to_string(),
        })?;
        let mut records = records.into_iter();
        let record = records.next().filter(|record| {
            record.id == id
                && record.fields.scope == *scope
                && record.kind == DecisionAuditKind::Attempt
        });
        match (record, records.next()) {
            (Some(record), None) => Ok(record),
            _ => Err(crate::Error::storage("invalid durable audit attempt")),
        }
    }

    /// Returns the proven result of an attempt, or `None` for unknown.
    ///
    /// # Errors
    /// Returns an error for an invalid attempt or an unreadable outcome.
    pub async fn attempt_outcome(
        &self,
        attempt: &DecisionAuditRecord,
    ) -> crate::Result<Option<DecisionAuditOutcome>> {
        if attempt.kind != DecisionAuditKind::Attempt || attempt.id.parse::<ulid::Ulid>().is_err() {
            return Err(crate::Error::InvalidInput("invalid audit attempt".into()));
        }
        let path = format!("decision-audit/v1/outcomes/{}.json", attempt.id);
        let storage = self.scoped_storage(&attempt.fields.scope)?;
        let bytes = match storage.get(&path).await {
            Ok(bytes) => bytes,
            Err(crate::Error::NotFound(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let outcome: DecisionAuditRecord =
            decode_audit_record(&bytes).map_err(|error| crate::Error::Serialization {
                message: error.to_string(),
            })?;
        if outcome.id.parse::<ulid::Ulid>().is_err()
            || outcome.fields != attempt.clone().sanitized().fields
        {
            return Err(crate::Error::storage(
                "audit outcome does not match attempt",
            ));
        }
        match outcome.kind {
            DecisionAuditKind::Outcome { attempt_id, result } if attempt_id == attempt.id => {
                Ok(Some(result))
            }
            _ => Err(crate::Error::storage("invalid audit outcome link")),
        }
    }

    /// Records a proven outcome, linked to its durable attempt.
    ///
    /// Returns `false` if a matching outcome was already present.
    ///
    /// # Errors
    /// Returns an error if the attempt is missing, the outcome conflicts, or the write is not acknowledged.
    pub async fn record_outcome(
        &self,
        attempt: &DecisionAuditRecord,
        result: DecisionAuditOutcome,
    ) -> crate::Result<bool> {
        if attempt.kind != DecisionAuditKind::Attempt || attempt.id.parse::<ulid::Ulid>().is_err() {
            return Err(crate::Error::InvalidInput("invalid audit attempt".into()));
        }
        let attempt_path = format!("decision-audit/v1/attempts/{}.json", attempt.id);
        let storage = self.scoped_storage(&attempt.fields.scope)?;
        let stored = storage.get(&attempt_path).await?;
        let expected = serde_json::to_vec(std::slice::from_ref(&attempt.clone().sanitized()))
            .map_err(|error| crate::Error::Serialization {
                message: error.to_string(),
            })?;
        if stored.as_ref() != expected {
            return Err(crate::Error::storage(
                "audit attempt does not match durable record",
            ));
        }
        let outcome = DecisionAuditRecord::new(
            DecisionAuditKind::Outcome {
                attempt_id: attempt.id.clone(),
                result,
            },
            attempt.fields.clone(),
        );
        let bytes = serde_json::to_vec(&outcome).map_err(|error| crate::Error::Serialization {
            message: error.to_string(),
        })?;
        let path = format!("decision-audit/v1/outcomes/{}.json", attempt.id);
        match storage
            .put(
                &path,
                bytes.into(),
                crate::storage::WritePrecondition::DoesNotExist,
            )
            .await?
        {
            crate::storage::WriteResult::Success { .. } => Ok(true),
            crate::storage::WriteResult::PreconditionFailed { .. } => {
                if self.attempt_outcome(attempt).await? == Some(result) {
                    Ok(false)
                } else {
                    Err(crate::Error::storage("conflicting audit outcome"))
                }
            }
        }
    }

    /// Reconciles attempts with authoritative durable effects.
    ///
    /// # Errors
    /// Returns an error when records, durable evidence, or outcome writes cannot be read or verified.
    pub async fn sweep_outcomes(
        &self,
        scope: &crate::AuthorityScope,
        resolver: &dyn DurableEffectResolver,
    ) -> crate::Result<usize> {
        let mut recovered = 0;
        for attempt in self
            .read_records(scope)
            .await?
            .into_iter()
            .filter(|record| record.kind == DecisionAuditKind::Attempt)
        {
            let outcome = match self.attempt_outcome(&attempt).await {
                Ok(outcome) => outcome,
                Err(error) if is_malformed_outcome(&error) => {
                    self.malformed
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    continue;
                }
                Err(error) => return Err(error),
            };
            if outcome.is_none()
                && let Some(result) = resolver.resolve(&attempt).await?
                && (result != DecisionAuditOutcome::Failed
                    || Utc::now().signed_duration_since(attempt.timestamp)
                        >= chrono::Duration::minutes(5))
            {
                recovered += usize::from(self.record_outcome(&attempt, result).await?);
            }
        }
        Ok(recovered)
    }

    /// Writes and reads a unique probe object.
    ///
    /// # Errors
    ///
    /// Returns an error when the write or read-back fails.
    pub async fn probe(&self, scope: &DecisionAuditScope) -> crate::Result<DecisionAuditHealth> {
        let storage = self.scoped_storage(scope)?;
        let started = std::time::Instant::now();
        let id = ulid::Ulid::new().to_string();
        let path = format!("decision-audit/v1/probes/{id}.json");
        let bytes = bytes::Bytes::from(id);
        match storage
            .put(
                &path,
                bytes.clone(),
                crate::storage::WritePrecondition::DoesNotExist,
            )
            .await?
        {
            crate::storage::WriteResult::Success { .. } => {}
            crate::storage::WriteResult::PreconditionFailed { .. } => {
                return Err(crate::Error::storage("audit probe already exists"));
            }
        }
        if storage.get(&path).await? != bytes {
            return Err(crate::Error::storage("audit probe read-back mismatch"));
        }
        storage.delete(&path).await?;
        let (dropped_c, dropped_d) = self.drop_counts();
        let dropped_b_denies = self
            .dropped_b_denies
            .load(std::sync::atomic::Ordering::Relaxed);
        Ok(DecisionAuditHealth {
            latency: started.elapsed(),
            dropped_c,
            dropped_d,
            dropped_b_denies,
            decision_audit_degraded: self.decision_audit_degraded(),
        })
    }
}

/// Security decision actions that are audited.
///
/// Each action represents a security decision point in the system.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[non_exhaustive]
pub enum AuditAction {
    /// Authentication succeeded.
    AuthAllow,
    /// Authentication failed.
    AuthDeny,
    /// Signed URL minting succeeded.
    UrlMintAllow,
    /// Signed URL minting denied.
    UrlMintDeny,
    /// Credential vending succeeded.
    CredVendAllow,
    /// Credential vending denied.
    CredVendDeny,
    /// Iceberg table commit succeeded.
    IcebergCommit,
    /// Iceberg table commit failed.
    IcebergCommitDeny,
    /// An operator-authorized control-store mutation was performed.
    ///
    /// Emitted once per mutating control-store operation (outbox drain,
    /// consumer rebind, source trim) so every state change made through the
    /// operator surface is attributable to the principal that made it.
    ControlStoreMutate,
    /// A control-store operator request was refused by authorization.
    ControlStoreDeny,
}

impl AuditAction {
    /// Returns true if this is a denial action.
    #[must_use]
    pub const fn is_deny(&self) -> bool {
        matches!(
            self,
            Self::AuthDeny
                | Self::UrlMintDeny
                | Self::CredVendDeny
                | Self::IcebergCommitDeny
                | Self::ControlStoreDeny
        )
    }

    /// Returns the category of this action for grouping.
    #[must_use]
    pub const fn category(&self) -> &'static str {
        match self {
            Self::AuthAllow | Self::AuthDeny => "auth",
            Self::UrlMintAllow | Self::UrlMintDeny => "url_mint",
            Self::CredVendAllow | Self::CredVendDeny => "cred_vend",
            Self::IcebergCommit | Self::IcebergCommitDeny => "iceberg_commit",
            Self::ControlStoreMutate | Self::ControlStoreDeny => "control_store",
        }
    }
}

impl std::fmt::Display for AuditAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            Self::AuthAllow => "AUTH_ALLOW",
            Self::AuthDeny => "AUTH_DENY",
            Self::UrlMintAllow => "URL_MINT_ALLOW",
            Self::UrlMintDeny => "URL_MINT_DENY",
            Self::CredVendAllow => "CRED_VEND_ALLOW",
            Self::CredVendDeny => "CRED_VEND_DENY",
            Self::IcebergCommit => "ICEBERG_COMMIT",
            Self::IcebergCommitDeny => "ICEBERG_COMMIT_DENY",
            Self::ControlStoreMutate => "CONTROL_STORE_MUTATE",
            Self::ControlStoreDeny => "CONTROL_STORE_DENY",
        };
        write!(f, "{s}")
    }
}

/// A security audit event.
///
/// Captures a security decision (allow/deny) with full context for forensics.
///
/// ## Secret Safety
///
/// This struct is designed to be safe for serialization and logging.
/// It deliberately excludes fields that could contain secrets:
/// - No JWT tokens
/// - No signed URLs
/// - No credentials or API keys
///
/// The `resource` and `decision_reason` fields should contain only
/// safe identifiers (paths, table names, error codes).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuditEvent {
    /// Schema version for evolution.
    pub event_version: u32,

    /// Unique event identifier (ULID format).
    pub event_id: String,

    /// When the event occurred (UTC).
    pub timestamp: DateTime<Utc>,

    /// Request ID for correlation.
    pub request_id: String,

    /// Trace ID for distributed tracing (optional).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,

    /// Actor identity: "user:{sub}", "service:{name}", or "anonymous".
    pub actor: String,

    /// Tenant ID (None for pre-auth denies).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,

    /// Workspace ID (None for pre-auth denies).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,

    /// The security action taken.
    pub action: AuditAction,

    /// Resource being accessed (path, table name, etc.).
    /// MUST NOT contain secrets, signed URLs, or sensitive data.
    pub resource: String,

    /// Reason for the decision (policy name, error code, etc.).
    pub decision_reason: String,

    /// Policy version or config hash that governed this decision.
    pub policy_version: String,
}

impl AuditEvent {
    /// Creates a new builder for constructing audit events.
    #[must_use]
    pub fn builder() -> AuditEventBuilder {
        AuditEventBuilder::default()
    }

    /// Checks if any field contains obvious secret patterns.
    ///
    /// Returns a list of (`field_name`, `pattern_name`) for any detected secrets.
    /// This is advisory - use [`redact_secrets`](Self::redact_secrets) to sanitize.
    #[must_use]
    pub fn detect_secrets(&self) -> Vec<(String, String)> {
        let mut detections = Vec::new();
        let fields_to_check = [
            ("actor", &self.actor),
            ("resource", &self.resource),
            ("decision_reason", &self.decision_reason),
            ("request_id", &self.request_id),
            ("policy_version", &self.policy_version),
        ];

        for (field_name, value) in fields_to_check {
            if let Some(pattern) = detect_secret_pattern(value) {
                detections.push((field_name.to_string(), pattern.to_string()));
            }
        }

        if let Some(ref trace_id) = self.trace_id
            && let Some(pattern) = detect_secret_pattern(trace_id)
        {
            detections.push(("trace_id".to_string(), pattern.to_string()));
        }
        if let Some(ref tenant_id) = self.tenant_id
            && let Some(pattern) = detect_secret_pattern(tenant_id)
        {
            detections.push(("tenant_id".to_string(), pattern.to_string()));
        }
        if let Some(ref workspace_id) = self.workspace_id
            && let Some(pattern) = detect_secret_pattern(workspace_id)
        {
            detections.push(("workspace_id".to_string(), pattern.to_string()));
        }

        detections
    }

    /// Redacts any fields that appear to contain secrets.
    ///
    /// This is the preferred approach over rejection because it prevents
    /// attackers from suppressing audit logs by injecting secret patterns.
    /// The redacted value indicates what type of secret was detected.
    pub fn redact_secrets(&mut self) {
        self.actor = redact_if_secret(&self.actor);
        self.resource = redact_if_secret(&self.resource);
        self.decision_reason = redact_if_secret(&self.decision_reason);
        self.request_id = redact_if_secret(&self.request_id);
        self.policy_version = redact_if_secret(&self.policy_version);

        if let Some(ref trace_id) = self.trace_id {
            self.trace_id = Some(redact_if_secret(trace_id));
        }
        if let Some(ref tenant_id) = self.tenant_id {
            self.tenant_id = Some(redact_if_secret(tenant_id));
        }
        if let Some(ref workspace_id) = self.workspace_id {
            self.workspace_id = Some(redact_if_secret(workspace_id));
        }
    }
}

/// Patterns that indicate potential secrets in audit data.
const SECRET_PATTERNS: &[(&str, &str)] = &[
    ("sig=", "signature_param"),
    ("signature=", "signature_param"),
    ("token=", "token_param"),
    ("key=", "key_param"),
    ("secret=", "secret_param"),
    ("password=", "password_param"),
    ("X-Goog-Signature", "gcs_signature"),
    ("AWSAccessKeyId", "aws_key"),
    ("X-Amz-Signature", "aws_signature"),
    ("X-Amz-Security-Token", "aws_session_token"),
    ("oauth2.token", "oauth_token"),
    ("sas-token", "sas_token"),
    ("access-key", "access_key"),
];

fn detect_secret_pattern(value: &str) -> Option<&'static str> {
    let lower = value.to_lowercase();
    if lower.contains("bearer ") {
        return Some("bearer_token");
    }
    // Base64url is case-sensitive. Keep masking exact fragments and treat folded
    // prefixes as token-like at a segment boundary.
    if value.contains("eyJ")
        || (lower.contains("eyj")
            && lower
                .split(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '-' | '_'))
                .any(|segment| segment.starts_with("eyj")))
    {
        return Some("jwt_token");
    }
    for (pattern, pattern_name) in SECRET_PATTERNS {
        if lower.contains(&pattern.to_lowercase()) {
            return Some(pattern_name);
        }
    }
    if lower.match_indices("authorization").any(|(start, label)| {
        let before = &lower[..start];
        let before = before.strip_suffix("proxy-").unwrap_or(before);
        if before.ends_with(|c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_')) {
            return false;
        }
        let after = &lower[start + label.len()..];
        let unquoted = after.trim_start_matches(['"', '\'', '\\']);
        let Some(credentials) = unquoted.trim_start().strip_prefix([':', '=']) else {
            return false;
        };
        // A header line or quoted field can carry opaque credentials. Inline
        // prose needs an authentication scheme to distinguish it from a decision.
        let line_prefix = before.trim_end_matches(|c: char| c != '\n' && c.is_whitespace());
        line_prefix.is_empty()
            || line_prefix.ends_with('\n')
            || (before.ends_with(['"', '\'']) && unquoted.len() != after.len())
            || matches!(
                credentials.split_ascii_whitespace().next(),
                Some("basic" | "bearer" | "digest" | "negotiate" | "ntlm")
            )
    }) {
        return Some("authorization_header");
    }
    None
}

fn redact_if_secret(value: &str) -> String {
    detect_secret_pattern(value).map_or_else(|| value.to_string(), |p| format!("[REDACTED:{p}]"))
}

/// Error type for audit event validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuditValidationError {
    /// A secret pattern was detected in the event.
    SecretDetected {
        /// The field containing the secret.
        field: String,
        /// The type of secret detected.
        pattern: String,
    },
    /// A required field is missing.
    MissingField {
        /// The name of the missing field.
        field: String,
    },
}

impl std::fmt::Display for AuditValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SecretDetected { field, pattern } => {
                write!(
                    f,
                    "audit event field '{field}' appears to contain a {pattern}"
                )
            }
            Self::MissingField { field } => {
                write!(f, "audit event missing required field: {field}")
            }
        }
    }
}

impl std::error::Error for AuditValidationError {}

/// Builder for constructing [`AuditEvent`] instances.
#[derive(Debug, Default)]
pub struct AuditEventBuilder {
    action: Option<AuditAction>,
    actor: Option<String>,
    tenant_id: Option<String>,
    workspace_id: Option<String>,
    resource: Option<String>,
    decision_reason: Option<String>,
    policy_version: Option<String>,
    request_id: Option<String>,
    trace_id: Option<String>,
}

impl AuditEventBuilder {
    /// Sets the action for this event.
    #[must_use]
    pub fn action(mut self, action: AuditAction) -> Self {
        self.action = Some(action);
        self
    }

    /// Sets the actor identity.
    ///
    /// Format: "user:{sub}", "service:{name}", or "anonymous".
    #[must_use]
    pub fn actor(mut self, actor: impl Into<String>) -> Self {
        self.actor = Some(actor.into());
        self
    }

    /// Sets the tenant ID.
    #[must_use]
    pub fn tenant_id(mut self, tenant_id: impl Into<String>) -> Self {
        self.tenant_id = Some(tenant_id.into());
        self
    }

    /// Sets the workspace ID.
    #[must_use]
    pub fn workspace_id(mut self, workspace_id: impl Into<String>) -> Self {
        self.workspace_id = Some(workspace_id.into());
        self
    }

    /// Sets the resource being accessed.
    ///
    /// MUST NOT contain secrets, signed URLs, or sensitive data.
    #[must_use]
    pub fn resource(mut self, resource: impl Into<String>) -> Self {
        self.resource = Some(resource.into());
        self
    }

    /// Sets the decision reason.
    #[must_use]
    pub fn decision_reason(mut self, reason: impl Into<String>) -> Self {
        self.decision_reason = Some(reason.into());
        self
    }

    /// Sets the policy version.
    #[must_use]
    pub fn policy_version(mut self, version: impl Into<String>) -> Self {
        self.policy_version = Some(version.into());
        self
    }

    /// Sets the request ID for correlation.
    #[must_use]
    pub fn request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    /// Sets the trace ID for distributed tracing.
    #[must_use]
    pub fn trace_id(mut self, trace_id: impl Into<String>) -> Self {
        self.trace_id = Some(trace_id.into());
        self
    }

    /// Builds the audit event.
    ///
    /// # Errors
    ///
    /// Returns an error if required fields are missing.
    pub fn try_build(self) -> Result<AuditEvent, AuditValidationError> {
        let action = self
            .action
            .ok_or_else(|| AuditValidationError::MissingField {
                field: "action".to_string(),
            })?;
        let actor = self
            .actor
            .ok_or_else(|| AuditValidationError::MissingField {
                field: "actor".to_string(),
            })?;
        let resource = self
            .resource
            .ok_or_else(|| AuditValidationError::MissingField {
                field: "resource".to_string(),
            })?;
        let decision_reason =
            self.decision_reason
                .ok_or_else(|| AuditValidationError::MissingField {
                    field: "decision_reason".to_string(),
                })?;

        let event = AuditEvent {
            event_version: AUDIT_EVENT_VERSION,
            event_id: ulid::Ulid::new().to_string(),
            timestamp: Utc::now(),
            request_id: self.request_id.unwrap_or_else(|| "unknown".to_string()),
            trace_id: self.trace_id,
            actor,
            tenant_id: self.tenant_id,
            workspace_id: self.workspace_id,
            action,
            resource,
            decision_reason,
            policy_version: self.policy_version.unwrap_or_else(|| "v1".to_string()),
        };

        // SECURITY: redact (don't reject) to prevent audit suppression
        let mut event = event;
        event.redact_secrets();

        Ok(event)
    }
}

/// Configuration for audit event sink behavior.
///
/// **Note**: Rate limiting and failure mode fields are defined for future implementation
/// but are not yet enforced. Currently all events are emitted in best-effort mode.
#[derive(Debug, Clone)]
pub struct AuditSinkConfig {
    /// Failure mode: fail-open (best-effort) or fail-closed (must-write).
    ///
    /// **Not yet implemented** - all operations use best-effort semantics.
    pub failure_mode: AuditFailureMode,

    /// Maximum events per second per tenant for denial events.
    /// Excess events are sampled/dropped.
    ///
    /// **Not yet implemented** - all events are emitted.
    pub deny_rate_limit_per_tenant: u32,

    /// Maximum events per second globally for unauthenticated denials.
    ///
    /// **Not yet implemented** - all events are emitted.
    pub deny_rate_limit_global: u32,

    /// Sampling rate for high-volume denial events (1.0 = all, 0.1 = 10%).
    ///
    /// **Not yet implemented** - all events are emitted (equivalent to 1.0).
    pub deny_sample_rate: f64,
}

impl Default for AuditSinkConfig {
    fn default() -> Self {
        Self {
            failure_mode: AuditFailureMode::BestEffort,
            deny_rate_limit_per_tenant: 100,
            deny_rate_limit_global: 1000,
            deny_sample_rate: 1.0,
        }
    }
}

/// Audit sink failure mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AuditFailureMode {
    /// Best-effort: log failures but don't block operations.
    #[default]
    BestEffort,
    /// Must-write: fail the operation if audit write fails.
    /// Use sparingly - only for critical compliance requirements.
    MustWrite,
}

// ============================================================================
// Audit Sink Infrastructure
// ============================================================================

/// Trait for audit event sinks.
///
/// Implementations should be lightweight and non-blocking. For production use,
/// prefer buffered/async sinks that don't block request processing.
pub trait AuditSink: Send + Sync {
    /// Emit an audit event.
    ///
    /// This should be non-blocking. For async storage, implementations should
    /// buffer events internally.
    fn emit(&self, event: AuditEvent);

    /// Flush any buffered events.
    ///
    /// Called during graceful shutdown. Default implementation is a no-op.
    fn flush(&self) {}
}

/// Audit emitter that manages sink routing and deny rate limiting.
///
/// This is the main entry point for audit event emission. It handles:
/// - Routing events to configured sinks
/// - Rate limiting denial events to prevent denial-of-service attacks
/// - Optional tracing emission for observability
#[derive(Clone)]
pub struct AuditEmitter {
    sink: std::sync::Arc<dyn AuditSink>,
    config: AuditSinkConfig,
}

impl std::fmt::Debug for AuditEmitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditEmitter")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl AuditEmitter {
    /// Creates a new audit emitter with the given sink and config.
    #[must_use]
    pub fn new(sink: std::sync::Arc<dyn AuditSink>, config: AuditSinkConfig) -> Self {
        Self { sink, config }
    }

    /// Creates an audit emitter with tracing sink (default for production).
    #[must_use]
    pub fn with_tracing() -> Self {
        Self::new(
            std::sync::Arc::new(TracingAuditSink),
            AuditSinkConfig::default(),
        )
    }

    /// Creates an audit emitter with a test sink for unit testing.
    #[must_use]
    pub fn with_test_sink(sink: std::sync::Arc<TestAuditSink>) -> Self {
        Self::new(sink, AuditSinkConfig::default())
    }

    /// Emits an audit event.
    ///
    /// Events are routed to the configured sink. For tracing output,
    /// use `TracingAuditSink` as the sink.
    pub fn emit(&self, event: AuditEvent) {
        self.sink.emit(event);
    }

    /// Emits an audit event, returning Result for must-write mode.
    ///
    /// In best-effort mode, this always returns Ok(()).
    /// In must-write mode, failures propagate.
    ///
    /// # Errors
    ///
    /// Returns an error only in must-write mode when emission fails.
    pub fn emit_checked(&self, event: AuditEvent) -> Result<(), AuditEmitError> {
        self.emit(event);
        Ok(())
    }

    /// Returns the sink configuration.
    #[must_use]
    pub const fn config(&self) -> &AuditSinkConfig {
        &self.config
    }

    /// Flushes any buffered events.
    pub fn flush(&self) {
        self.sink.flush();
    }
}

/// Error type for audit emission failures (must-write mode only).
#[derive(Debug, Clone)]
pub struct AuditEmitError {
    /// Description of the failure.
    pub message: String,
}

impl std::fmt::Display for AuditEmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "audit emit error: {}", self.message)
    }
}

impl std::error::Error for AuditEmitError {}

/// Audit sink that emits events via tracing.
///
/// This is the default sink for production. Events are emitted as structured
/// JSON logs at INFO level with the `audit` target.
#[derive(Debug, Default, Clone)]
pub struct TracingAuditSink;

impl AuditSink for TracingAuditSink {
    fn emit(&self, event: AuditEvent) {
        emit_to_tracing(&event);
    }
}

fn emit_to_tracing(event: &AuditEvent) {
    if event.action.is_deny() {
        tracing::warn!(
            target: "audit",
            event_id = %event.event_id,
            action = %event.action,
            actor = %event.actor,
            tenant_id = ?event.tenant_id,
            workspace_id = ?event.workspace_id,
            resource = %event.resource,
            decision_reason = %event.decision_reason,
            request_id = %event.request_id,
            "security_decision"
        );
    } else {
        tracing::info!(
            target: "audit",
            event_id = %event.event_id,
            action = %event.action,
            actor = %event.actor,
            tenant_id = ?event.tenant_id,
            workspace_id = ?event.workspace_id,
            resource = %event.resource,
            decision_reason = %event.decision_reason,
            request_id = %event.request_id,
            "security_decision"
        );
    }
}

/// Test audit sink that captures events for assertions.
///
/// Use this in unit tests to verify that expected audit events are emitted.
///
/// # Example
///
/// ```rust
/// use std::sync::Arc;
/// use arco_core::audit::{AuditEmitter, TestAuditSink, AuditEvent, AuditAction};
///
/// let sink = Arc::new(TestAuditSink::new());
/// let emitter = AuditEmitter::with_test_sink(sink.clone());
///
/// let event = AuditEvent::builder()
///     .action(AuditAction::AuthAllow)
///     .actor("user:test")
///     .resource("/api/v1/tables")
///     .decision_reason("jwt_valid")
///     .try_build()
///     .unwrap();
/// emitter.emit(event);
///
/// let events = sink.events();
/// assert_eq!(events.len(), 1);
/// assert_eq!(events[0].action, AuditAction::AuthAllow);
/// ```
#[derive(Debug, Default)]
pub struct TestAuditSink {
    events: std::sync::Mutex<Vec<AuditEvent>>,
}

impl TestAuditSink {
    /// Creates a new empty test sink.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a copy of all captured events.
    #[must_use]
    pub fn events(&self) -> Vec<AuditEvent> {
        self.events
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default()
    }

    /// Returns the number of captured events.
    #[must_use]
    pub fn len(&self) -> usize {
        self.events.lock().map_or(0, |guard| guard.len())
    }

    /// Returns true if no events have been captured.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Clears all captured events.
    pub fn clear(&self) {
        if let Ok(mut guard) = self.events.lock() {
            guard.clear();
        }
    }

    /// Returns the last captured event, if any.
    #[must_use]
    pub fn last(&self) -> Option<AuditEvent> {
        self.events
            .lock()
            .ok()
            .and_then(|guard| guard.last().cloned())
    }

    /// Finds events by action type.
    #[must_use]
    pub fn find_by_action(&self, action: AuditAction) -> Vec<AuditEvent> {
        self.events
            .lock()
            .map(|guard| {
                guard
                    .iter()
                    .filter(|e| e.action == action)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }
}

impl AuditSink for TestAuditSink {
    fn emit(&self, event: AuditEvent) {
        if let Ok(mut guard) = self.events.lock() {
            guard.push(event);
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn test_audit_action_display() {
        assert_eq!(AuditAction::AuthAllow.to_string(), "AUTH_ALLOW");
        assert_eq!(AuditAction::AuthDeny.to_string(), "AUTH_DENY");
        assert_eq!(AuditAction::UrlMintAllow.to_string(), "URL_MINT_ALLOW");
        assert_eq!(AuditAction::CredVendDeny.to_string(), "CRED_VEND_DENY");
    }

    #[test]
    fn test_audit_action_is_deny() {
        assert!(!AuditAction::AuthAllow.is_deny());
        assert!(AuditAction::AuthDeny.is_deny());
        assert!(!AuditAction::UrlMintAllow.is_deny());
        assert!(AuditAction::UrlMintDeny.is_deny());
        assert!(!AuditAction::CredVendAllow.is_deny());
        assert!(AuditAction::CredVendDeny.is_deny());
        assert!(!AuditAction::IcebergCommit.is_deny());
        assert!(AuditAction::IcebergCommitDeny.is_deny());
    }

    #[test]
    fn test_audit_action_category() {
        assert_eq!(AuditAction::AuthAllow.category(), "auth");
        assert_eq!(AuditAction::AuthDeny.category(), "auth");
        assert_eq!(AuditAction::UrlMintAllow.category(), "url_mint");
        assert_eq!(AuditAction::CredVendDeny.category(), "cred_vend");
        assert_eq!(AuditAction::IcebergCommit.category(), "iceberg_commit");
    }

    #[test]
    fn test_audit_event_builder() {
        let event = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            .actor("user:alice@example.com")
            .tenant_id("acme-corp")
            .workspace_id("production")
            .resource("/api/v1/tables/orders")
            .decision_reason("jwt_valid")
            .request_id("req-123")
            .try_build()
            .expect("valid event");

        assert_eq!(event.event_version, AUDIT_EVENT_VERSION);
        assert!(!event.event_id.is_empty());
        assert_eq!(event.actor, "user:alice@example.com");
        assert_eq!(event.tenant_id, Some("acme-corp".to_string()));
        assert_eq!(event.workspace_id, Some("production".to_string()));
        assert_eq!(event.action, AuditAction::AuthAllow);
        assert_eq!(event.resource, "/api/v1/tables/orders");
        assert_eq!(event.decision_reason, "jwt_valid");
    }

    #[test]
    fn test_audit_event_builder_missing_required_field() {
        let result = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            // Missing actor
            .resource("/api/v1/tables")
            .decision_reason("test")
            .try_build();

        assert!(matches!(
            result,
            Err(AuditValidationError::MissingField { field }) if field == "actor"
        ));
    }

    #[test]
    fn test_audit_event_serialization_no_secrets() {
        let event = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            .actor("user:alice@example.com")
            .resource("/api/v1/tables/orders")
            .decision_reason("jwt_valid")
            .try_build()
            .expect("valid event");

        let json = serde_json::to_string(&event).expect("serialize");

        // Ensure no secret patterns in output
        assert!(!json.contains("Bearer "), "JSON should not contain Bearer");
        assert!(!json.contains("eyJ"), "JSON should not contain JWT prefix");
        assert!(!json.contains("sig="), "JSON should not contain signature");
        assert!(!json.contains("token="), "JSON should not contain token");
    }

    #[test]
    fn test_audit_event_redacts_jwt_in_actor() {
        let event = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            .actor("Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9")
            .resource("/api/v1/tables")
            .decision_reason("test")
            .try_build()
            .expect("should succeed with redaction");

        assert_eq!(event.actor, "[REDACTED:bearer_token]");
        assert!(!event.actor.contains("eyJ"));
    }

    #[test]
    fn test_audit_event_redacts_signed_url_in_resource() {
        let event = AuditEvent::builder()
            .action(AuditAction::UrlMintAllow)
            .actor("user:alice")
            .resource("https://storage.googleapis.com/bucket/file?X-Goog-Signature=abc123")
            .decision_reason("allowlist_match")
            .try_build()
            .expect("should succeed with redaction");

        assert!(event.resource.starts_with("[REDACTED:"));
        assert!(!event.resource.contains("X-Goog-Signature"));
        assert!(!event.resource.contains("abc123"));
    }

    #[test]
    fn test_audit_event_redacts_jwt_token_in_resource() {
        let event = AuditEvent::builder()
            .action(AuditAction::AuthDeny)
            .actor("anonymous")
            .resource("eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ0ZXN0In0.signature")
            .decision_reason("invalid_token")
            .try_build()
            .expect("should succeed with redaction");

        assert_eq!(event.resource, "[REDACTED:jwt_token]");
        assert!(!event.resource.contains("eyJ"));
    }

    #[test]
    fn test_audit_event_preserves_identifier_with_folded_jwt_marker() {
        let id = "01J0000000000000000000EYJ0";
        assert_eq!(ulid::Ulid::from_string(id).unwrap().to_string(), id);
        let lower_id = id.to_ascii_lowercase();
        let mixed_id = id.replace("EYJ", "eyJ");
        assert_eq!(ulid::Ulid::from_string(&mixed_id).unwrap().to_string(), id);

        let reason = format!("Fence approval {id} binding fixture");
        let resource = format!("authorization-status/{lower_id}.{id}");
        let mut event = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            .actor("user:fixture")
            .request_id(id)
            .resource(&resource)
            .decision_reason(&reason)
            .try_build()
            .unwrap();

        assert_eq!(event.request_id, id);
        assert_eq!(event.resource, resource);
        assert_eq!(event.decision_reason, reason);
        assert!(event.detect_secrets().is_empty());

        event.request_id = mixed_id;
        assert_eq!(
            event.detect_secrets(),
            vec![("request_id".to_owned(), "jwt_token".to_owned())]
        );
        event.redact_secrets();
        assert_eq!(event.request_id, "[REDACTED:jwt_token]");
    }

    #[test]
    fn test_audit_event_preserves_benign_authorization_prose() {
        let reason = "catalog authorization: allow (allowlist_match); table authorization=allow";
        let event = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            .actor("user:fixture")
            .resource("table:orders")
            .decision_reason(reason)
            .try_build()
            .unwrap();

        assert_eq!(event.decision_reason, reason);
        assert!(event.detect_secrets().is_empty());
    }

    #[test]
    fn test_audit_redacts_token_shapes_and_credential_fields() {
        for (value, pattern) in [
            ("jwt=eyJhbGciOiJIUzI1NiJ9.e30.fixture", "jwt_token"),
            ("jwt=eyJhbGciOiJub25lIn0.e30.", "jwt_token"),
            ("jwt=eyJhbGci", "jwt_token"),
            ("jwt=EYJhbGci.", "jwt_token"),
            ("jwt=eyJhbGci..fixture", "jwt_token"),
            ("prefix=fixtureeyJhbGci", "jwt_token"),
            ("Authorization: bEaReR fixture", "bearer_token"),
            (
                "headers Authorization: Basic fixture",
                "authorization_header",
            ),
            (
                "headers Proxy-Authorization: Digest realm=fixture",
                "authorization_header",
            ),
            (
                r#"headers {"Proxy-Authorization":"fixture"}"#,
                "authorization_header",
            ),
            (
                "headers\n  Authorization: 01J0000000000000000000EYJ0",
                "authorization_header",
            ),
            ("token=01J0000000000000000000EYJ0", "token_param"),
            ("/01J0000000000000000000EYJ0?sig=fixture", "signature_param"),
            (
                "https://storage.invalid/object?X-Goog-Signature=fixture",
                "signature_param",
            ),
            ("X-Goog-Signature: fixture", "gcs_signature"),
            ("X-Amz-Security-Token=fixture", "token_param"),
            ("X-Amz-Security-Token: fixture", "aws_session_token"),
            ("password=fixture", "password_param"),
        ] {
            let mut event = AuditEvent::builder()
                .action(AuditAction::AuthDeny)
                .actor("user:fixture")
                .resource(value)
                .decision_reason("invalid_token")
                .try_build()
                .unwrap();
            assert_eq!(event.resource, format!("[REDACTED:{pattern}]"));

            event.resource = value.into();
            assert_eq!(
                event.detect_secrets(),
                vec![("resource".to_owned(), pattern.to_owned())]
            );
        }
    }

    #[test]
    fn test_audit_action_serde_roundtrip() {
        let actions = vec![
            AuditAction::AuthAllow,
            AuditAction::AuthDeny,
            AuditAction::UrlMintAllow,
            AuditAction::UrlMintDeny,
            AuditAction::CredVendAllow,
            AuditAction::CredVendDeny,
            AuditAction::IcebergCommit,
            AuditAction::IcebergCommitDeny,
        ];

        for action in actions {
            let json = serde_json::to_string(&action).expect("serialize");
            let parsed: AuditAction = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(action, parsed);
        }
    }

    #[test]
    fn test_audit_event_serde_roundtrip() {
        let event = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            .actor("user:alice@example.com")
            .tenant_id("acme-corp")
            .workspace_id("production")
            .resource("/api/v1/tables/orders")
            .decision_reason("jwt_valid")
            .request_id("req-123")
            .trace_id("trace-456")
            .policy_version("v2")
            .try_build()
            .expect("valid event");

        let json = serde_json::to_string(&event).expect("serialize");
        let parsed: AuditEvent = serde_json::from_str(&json).expect("deserialize");

        assert_eq!(event.event_version, parsed.event_version);
        assert_eq!(event.event_id, parsed.event_id);
        assert_eq!(event.actor, parsed.actor);
        assert_eq!(event.tenant_id, parsed.tenant_id);
        assert_eq!(event.workspace_id, parsed.workspace_id);
        assert_eq!(event.action, parsed.action);
        assert_eq!(event.resource, parsed.resource);
        assert_eq!(event.decision_reason, parsed.decision_reason);
        assert_eq!(event.policy_version, parsed.policy_version);
        assert_eq!(event.request_id, parsed.request_id);
        assert_eq!(event.trace_id, parsed.trace_id);
    }

    #[test]
    fn test_audit_sink_config_default() {
        let config = AuditSinkConfig::default();
        assert_eq!(config.failure_mode, AuditFailureMode::BestEffort);
        assert_eq!(config.deny_rate_limit_per_tenant, 100);
        assert_eq!(config.deny_rate_limit_global, 1000);
        assert!((config.deny_sample_rate - 1.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_pre_auth_deny_event_no_tenant() {
        // Pre-auth denials may not have tenant/workspace
        let event = AuditEvent::builder()
            .action(AuditAction::AuthDeny)
            .actor("anonymous")
            .resource("/api/v1/tables")
            .decision_reason("missing_auth_header")
            .try_build()
            .expect("valid event");

        assert!(event.tenant_id.is_none());
        assert!(event.workspace_id.is_none());
    }

    // ========================================================================
    // Schema Stability Tests
    // ========================================================================

    #[test]
    fn test_audit_event_schema_fields_present() {
        // This test ensures all expected fields are present in serialized output.
        // If the schema changes, this test should be updated accordingly.
        let event = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            .actor("user:test")
            .tenant_id("tenant")
            .workspace_id("workspace")
            .resource("/test")
            .decision_reason("test")
            .request_id("req")
            .trace_id("trace")
            .policy_version("v1")
            .try_build()
            .expect("valid event");

        let json: serde_json::Value = serde_json::to_value(&event).expect("serialize");
        let obj = json.as_object().expect("should be object");

        // Required fields
        assert!(obj.contains_key("eventVersion"), "missing eventVersion");
        assert!(obj.contains_key("eventId"), "missing eventId");
        assert!(obj.contains_key("timestamp"), "missing timestamp");
        assert!(obj.contains_key("requestId"), "missing requestId");
        assert!(obj.contains_key("actor"), "missing actor");
        assert!(obj.contains_key("action"), "missing action");
        assert!(obj.contains_key("resource"), "missing resource");
        assert!(obj.contains_key("decisionReason"), "missing decisionReason");
        assert!(obj.contains_key("policyVersion"), "missing policyVersion");

        // Optional fields (present when set)
        assert!(obj.contains_key("traceId"), "missing traceId");
        assert!(obj.contains_key("tenantId"), "missing tenantId");
        assert!(obj.contains_key("workspaceId"), "missing workspaceId");
    }

    #[test]
    fn test_audit_event_schema_optional_fields_skipped_when_none() {
        let event = AuditEvent::builder()
            .action(AuditAction::AuthDeny)
            .actor("anonymous")
            .resource("/test")
            .decision_reason("no_auth")
            .try_build()
            .expect("valid event");

        let json: serde_json::Value = serde_json::to_value(&event).expect("serialize");
        let obj = json.as_object().expect("should be object");

        // Optional fields should be absent when None
        assert!(
            !obj.contains_key("traceId"),
            "traceId should be skipped when None"
        );
        assert!(
            !obj.contains_key("tenantId"),
            "tenantId should be skipped when None"
        );
        assert!(
            !obj.contains_key("workspaceId"),
            "workspaceId should be skipped when None"
        );
    }

    // ========================================================================
    // Sink Infrastructure Tests
    // ========================================================================

    #[test]
    fn test_test_audit_sink_captures_events() {
        let sink = std::sync::Arc::new(TestAuditSink::new());
        let emitter = AuditEmitter::with_test_sink(sink.clone());

        let event = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            .actor("user:test")
            .resource("/api/v1/tables")
            .decision_reason("jwt_valid")
            .try_build()
            .expect("valid event");

        emitter.emit(event);

        assert_eq!(sink.len(), 1);
        let captured = sink.events();
        assert_eq!(captured[0].action, AuditAction::AuthAllow);
        assert_eq!(captured[0].actor, "user:test");
    }

    #[test]
    fn test_test_audit_sink_find_by_action() {
        let sink = std::sync::Arc::new(TestAuditSink::new());
        let emitter = AuditEmitter::with_test_sink(sink.clone());

        let allow_event = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            .actor("user:alice")
            .resource("/api/v1/tables")
            .decision_reason("jwt_valid")
            .try_build()
            .expect("valid event");

        let deny_event = AuditEvent::builder()
            .action(AuditAction::AuthDeny)
            .actor("anonymous")
            .resource("/api/v1/tables")
            .decision_reason("missing_token")
            .try_build()
            .expect("valid event");

        emitter.emit(allow_event);
        emitter.emit(deny_event);

        let allows = sink.find_by_action(AuditAction::AuthAllow);
        let denies = sink.find_by_action(AuditAction::AuthDeny);

        assert_eq!(allows.len(), 1);
        assert_eq!(denies.len(), 1);
        assert_eq!(allows[0].actor, "user:alice");
        assert_eq!(denies[0].actor, "anonymous");
    }

    #[test]
    fn test_test_audit_sink_clear() {
        let sink = std::sync::Arc::new(TestAuditSink::new());
        let emitter = AuditEmitter::with_test_sink(sink.clone());

        let event = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            .actor("user:test")
            .resource("/test")
            .decision_reason("test")
            .try_build()
            .expect("valid event");

        emitter.emit(event);
        assert_eq!(sink.len(), 1);

        sink.clear();
        assert!(sink.is_empty());
    }

    #[test]
    fn test_audit_emitter_emit_checked_succeeds() {
        let sink = std::sync::Arc::new(TestAuditSink::new());
        let emitter = AuditEmitter::with_test_sink(sink.clone());

        let event = AuditEvent::builder()
            .action(AuditAction::AuthAllow)
            .actor("user:test")
            .resource("/test")
            .decision_reason("test")
            .try_build()
            .expect("valid event");

        let result = emitter.emit_checked(event);
        assert!(result.is_ok());
        assert_eq!(sink.len(), 1);
    }

    #[test]
    fn test_audit_emitter_with_tracing() {
        let emitter = AuditEmitter::with_tracing();
        assert_eq!(emitter.config().failure_mode, AuditFailureMode::BestEffort);
    }
}

#[cfg(test)]
mod durable_tests {
    use std::sync::Arc;

    use super::{DecisionAuditFields, DecisionAuditKind, DecisionAuditRecord, DurableAuditSink};
    use crate::storage::{MemoryBackend, StorageBackend, WritePrecondition};

    fn test_scope() -> crate::AuthorityScope {
        crate::AuthorityScope::workspace("tenant", "workspace").unwrap()
    }

    fn scope() -> super::DecisionAuditScope {
        super::DecisionAuditScope::new(
            &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
        )
    }

    struct LostAcknowledgement(MemoryBackend, bool, std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl StorageBackend for LostAcknowledgement {
        async fn get(&self, path: &str) -> crate::Result<bytes::Bytes> {
            self.0.get(path).await
        }
        async fn get_range(
            &self,
            path: &str,
            range: std::ops::Range<u64>,
        ) -> crate::Result<bytes::Bytes> {
            self.0.get_range(path, range).await
        }
        async fn put(
            &self,
            path: &str,
            data: bytes::Bytes,
            precondition: WritePrecondition,
        ) -> crate::Result<crate::storage::WriteResult> {
            self.2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.1 {
                std::future::pending::<()>().await;
            }
            match self.0.put(path, data, precondition).await? {
                crate::storage::WriteResult::Success { .. } => {
                    Err(crate::Error::storage("lost acknowledgement"))
                }
                result @ crate::storage::WriteResult::PreconditionFailed { .. } => Ok(result),
            }
        }
        async fn delete(&self, path: &str) -> crate::Result<()> {
            self.0.delete(path).await
        }
        async fn list(&self, prefix: &str) -> crate::Result<Vec<crate::storage::ObjectMeta>> {
            self.0.list(prefix).await
        }
        async fn list_page(
            &self,
            prefix: &str,
            start_after: Option<&str>,
            limit: usize,
        ) -> crate::Result<crate::storage::ListPage> {
            self.0.list_page(prefix, start_after, limit).await
        }
        async fn head(&self, path: &str) -> crate::Result<Option<crate::storage::ObjectMeta>> {
            self.0.head(path).await
        }
        async fn signed_url(
            &self,
            path: &str,
            expiry: std::time::Duration,
        ) -> crate::Result<String> {
            self.0.signed_url(path, expiry).await
        }
    }

    fn identity_attempt() -> DecisionAuditRecord {
        DecisionAuditRecord::new(
            DecisionAuditKind::Attempt,
            DecisionAuditFields {
                scope: super::DecisionAuditScope::new(
                    &crate::AuthorityScope::tenant_identity("tenant").unwrap(),
                ),
                request_id: "setup".into(),
                principal: "operator:bootstrap".into(),
                securable: "TENANT:tenant".into(),
                privilege: "SETUP".into(),
                reason: "offline".into(),
                allow_via: Some("operator".into()),
                watermark: "0".into(),
                identity_cut: None,
                operation: "setup".into(),
            },
        )
    }

    #[tokio::test]
    async fn tenant_attempt_requires_acknowledgement_and_replays_on_its_exact_scope() {
        use super::{DecisionAuditClass, DecisionAuditScope, DecisionAuditSubmission};
        let storage = Arc::new(LostAcknowledgement(
            MemoryBackend::new(),
            false,
            std::sync::atomic::AtomicUsize::new(0),
        ));
        let sink = DurableAuditSink::new(storage.clone());
        let record = identity_attempt();
        assert!(matches!(
            sink.submit(DecisionAuditClass::A, &record).await,
            Err(crate::Error::AuditUnavailable)
        ));
        let fresh = DurableAuditSink::new(storage.clone());
        assert_eq!(
            fresh.submit(DecisionAuditClass::A, &record).await.unwrap(),
            DecisionAuditSubmission::Accepted,
        );
        assert_eq!(
            storage
                .list("tenant=tenant/identity/decision-audit/v1/attempts/")
                .await
                .unwrap()
                .len(),
            1,
        );
        let scope = record.fields.scope.authority_scope().unwrap();
        assert_eq!(
            fresh
                .load_attempt(&record.fields.scope, record.id())
                .await
                .unwrap(),
            record,
        );
        for other in [
            crate::AuthorityScope::tenant_identity("another").unwrap(),
            test_scope(),
            crate::AuthorityScope::metastore("tenant", "tenant").unwrap(),
        ] {
            assert!(
                fresh
                    .load_attempt(&DecisionAuditScope::new(&other), record.id())
                    .await
                    .is_err()
            );
            assert!(fresh.read_records(&other).await.unwrap().is_empty());
        }
        assert_eq!(fresh.read_records(&scope).await.unwrap(), vec![record]);
    }

    #[tokio::test]
    async fn identity_never_accepts_other_audit_classes_or_separate_outcomes() {
        use super::{DecisionAuditClass, DecisionAuditOutcome};
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage.clone()).enable_class_b_for_release2();
        let record = identity_attempt();
        sink.submit(DecisionAuditClass::A, &record).await.unwrap();
        for (class, kind) in [
            (DecisionAuditClass::A, DecisionAuditKind::Allow),
            (DecisionAuditClass::B, DecisionAuditKind::Deny),
            (DecisionAuditClass::C, DecisionAuditKind::Allow),
            (DecisionAuditClass::D, DecisionAuditKind::Replayed),
        ] {
            let other = DecisionAuditRecord::new(kind, record.fields.clone());
            assert!(sink.submit(class, &other).await.is_err());
            assert!(sink.deliver_accepted(&other).await.is_err());
        }
        assert!(
            sink.record_outcome(&record, DecisionAuditOutcome::Committed)
                .await
                .is_err()
        );
        assert!(sink.expire(&record.fields.scope).await.is_err());
        assert!(sink.probe(&record.fields.scope).await.is_err());
        assert_eq!(storage.list("").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn lost_put_acknowledgement_does_not_authorize_effect() {
        let sink = DurableAuditSink::new(Arc::new(LostAcknowledgement(
            MemoryBackend::new(),
            false,
            std::sync::atomic::AtomicUsize::new(0),
        )));
        let record = DecisionAuditRecord::new(
            DecisionAuditKind::Attempt,
            DecisionAuditFields {
                scope: super::DecisionAuditScope::new(
                    &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
                ),
                request_id: "request".into(),
                principal: "alice".into(),
                securable: "table:orders".into(),
                privilege: "MODIFY".into(),
                reason: "grant".into(),
                allow_via: Some("v2".into()),
                watermark: "42".into(),
                identity_cut: None,
                operation: "write".into(),
            },
        );
        let effects = MemoryBackend::new();
        if sink
            .submit(super::DecisionAuditClass::A, &record)
            .await
            .is_ok()
        {
            effects
                .put(
                    "effect",
                    bytes::Bytes::from_static(b"committed"),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
        }
        assert!(effects.list("").await.unwrap().is_empty());
        assert_eq!(
            sink.read_records(&test_scope())
                .await
                .expect("orphaned object")
                .len(),
            1
        );
        assert_eq!(
            sink.submit(super::DecisionAuditClass::A, &record)
                .await
                .unwrap(),
            super::DecisionAuditSubmission::Accepted
        );
    }

    #[tokio::test]
    async fn probe_writes_and_reads_the_durable_store() {
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage);
        sink.probe(&scope()).await.expect("probe must round trip");
        let unavailable = DurableAuditSink::new(Arc::new(LostAcknowledgement(
            MemoryBackend::new(),
            false,
            std::sync::atomic::AtomicUsize::new(0),
        )));
        assert!(unavailable.probe(&scope()).await.is_err());
    }

    #[tokio::test]
    async fn accepted_record_can_be_read_after_restart_and_deduplicated() {
        use crate::storage::StorageBackend;
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage.clone());
        let fields = DecisionAuditFields {
            scope: super::DecisionAuditScope::new(
                &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
            ),
            request_id: "client-request".into(),
            principal: "alice".into(),
            securable: "table:orders".into(),
            privilege: "SELECT".into(),
            reason: "grant".into(),
            allow_via: Some("v2".into()),
            watermark: "42".into(),
            identity_cut: None,
            operation: "read".into(),
        };
        let record = DecisionAuditRecord::new(DecisionAuditKind::Allow, fields);
        assert_ne!(record.id(), "client-request");
        sink.record(&record).await.expect("accepted");
        assert_eq!(
            storage
                .list("tenant=tenant/workspace=workspace/decision-audit/v1/records/")
                .await
                .unwrap()
                .len(),
            1
        );
        let restarted = DurableAuditSink::new(storage);
        restarted
            .deliver_accepted(&record)
            .await
            .expect("adopt same record");
        let records = restarted
            .read_records(&test_scope())
            .await
            .expect("read records");
        assert_eq!(records, vec![record]);
    }

    #[tokio::test]
    async fn overload_sheds_shadow_first_and_counts_each_drop() {
        use super::{DecisionAuditClass, DecisionAuditSubmission};
        let sink = DurableAuditSink::with_queue_capacity(Arc::new(MemoryBackend::new()), 1);
        let fields = DecisionAuditFields {
            scope: super::DecisionAuditScope::new(
                &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
            ),
            request_id: "request".into(),
            principal: "alice".into(),
            securable: "table:orders".into(),
            privilege: "SELECT".into(),
            reason: "grant".into(),
            allow_via: None,
            watermark: "42".into(),
            identity_cut: None,
            operation: "read".into(),
        };
        let shadow = DecisionAuditRecord::new(DecisionAuditKind::WouldDeny, fields.clone());
        let read = DecisionAuditRecord::new(DecisionAuditKind::Allow, fields);
        assert_eq!(
            sink.submit(DecisionAuditClass::D, &shadow).await.unwrap(),
            DecisionAuditSubmission::Queued
        );
        assert_eq!(
            sink.submit(DecisionAuditClass::C, &read).await.unwrap(),
            DecisionAuditSubmission::Queued
        );
        assert_eq!(
            sink.submit(DecisionAuditClass::D, &shadow).await.unwrap(),
            DecisionAuditSubmission::Dropped
        );
        assert_eq!(sink.drop_counts(), (0, 2));
        sink.flush_best_effort().await;
        assert_eq!(sink.read_records(&test_scope()).await.unwrap(), vec![read]);
    }

    #[tokio::test]
    async fn class_b_is_disabled_by_default() {
        use super::DecisionAuditClass;
        let sink = DurableAuditSink::new(Arc::new(MemoryBackend::new()));
        let record = DecisionAuditRecord::new(
            DecisionAuditKind::Allow,
            DecisionAuditFields {
                scope: super::DecisionAuditScope::new(
                    &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
                ),
                request_id: "request".into(),
                principal: "alice".into(),
                securable: "table:orders".into(),
                privilege: "MODIFY".into(),
                reason: "grant".into(),
                allow_via: None,
                watermark: "42".into(),
                identity_cut: None,
                operation: "write".into(),
            },
        );
        assert!(sink.submit(DecisionAuditClass::B, &record).await.is_err());
        assert!(sink.read_records(&test_scope()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn best_effort_batch_failure_counts_every_record() {
        use super::DecisionAuditClass;
        let sink = DurableAuditSink::new(Arc::new(LostAcknowledgement(
            MemoryBackend::new(),
            false,
            std::sync::atomic::AtomicUsize::new(0),
        )));
        let fields = DecisionAuditFields {
            scope: super::DecisionAuditScope::new(
                &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
            ),
            request_id: "request".into(),
            principal: "alice".into(),
            securable: "table:orders".into(),
            privilege: "SELECT".into(),
            reason: "grant".into(),
            allow_via: None,
            watermark: "42".into(),
            identity_cut: None,
            operation: "read".into(),
        };
        sink.submit(
            DecisionAuditClass::C,
            &DecisionAuditRecord::new(DecisionAuditKind::Allow, fields.clone()),
        )
        .await
        .unwrap();
        sink.submit(
            DecisionAuditClass::D,
            &DecisionAuditRecord::new(DecisionAuditKind::Replayed, fields),
        )
        .await
        .unwrap();
        sink.flush_best_effort().await;
        assert_eq!(sink.drop_counts(), (1, 1));
        assert_eq!(
            sink.storage
                .list("tenant=tenant/workspace=workspace/decision-audit/v1/records/")
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn retention_defaults_to_400_days_and_preserves_unrecognized_objects() {
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage.clone());
        sink.probe(&scope()).await.unwrap();
        storage
            .put(
                "tenant=tenant/workspace=workspace/decision-audit/v1/probes/unrecognized.json",
                bytes::Bytes::from_static(b"keep"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        assert_eq!(sink.retention_days(), 400);
        assert_eq!(
            sink.expire_at(&scope(), chrono::Utc::now() + chrono::Duration::days(399))
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            sink.expire_at(&scope(), chrono::Utc::now() + chrono::Duration::days(401))
                .await
                .unwrap(),
            0
        );
        assert!(
            storage
                .get("tenant=tenant/workspace=workspace/decision-audit/v1/probes/unrecognized.json")
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn retention_keeps_unresolved_attempt() {
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage);
        let fields = DecisionAuditFields {
            scope: scope(),
            request_id: "r".into(),
            principal: "p".into(),
            securable: "s".into(),
            privilege: "v".into(),
            reason: "reason".into(),
            allow_via: None,
            watermark: "w".into(),
            identity_cut: None,
            operation: "op".into(),
        };
        let record = DecisionAuditRecord::new(DecisionAuditKind::Attempt, fields);
        sink.submit(super::DecisionAuditClass::A, &record)
            .await
            .unwrap();
        sink.expire_at(&scope(), chrono::Utc::now() + chrono::Duration::days(401))
            .await
            .unwrap();
        assert_eq!(
            sink.read_records(&test_scope()).await.unwrap(),
            vec![record.clone()]
        );
        sink.record_outcome(&record, super::DecisionAuditOutcome::Committed)
            .await
            .unwrap();
        assert_eq!(
            sink.expire_at(&scope(), chrono::Utc::now() + chrono::Duration::days(401))
                .await
                .unwrap(),
            2
        );
        assert!(sink.read_records(&test_scope()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn malformed_record_is_counted_and_isolated_by_scope() {
        use crate::storage::{StorageBackend, WritePrecondition};
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage.clone());
        storage
            .put(
                "tenant=other/workspace=workspace/decision-audit/v1/records/bad.json",
                bytes::Bytes::from_static(b"broken"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        assert!(sink.read_records(&test_scope()).await.unwrap().is_empty());
        assert_eq!(sink.malformed_count(), 0);
        let other = super::DecisionAuditScope::new(
            &crate::AuthorityScope::workspace("other", "workspace").unwrap(),
        );
        assert!(
            sink.read_records(&other.authority_scope().unwrap())
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(sink.malformed_count(), 1);
    }

    #[tokio::test]
    async fn secret_patterns_are_redacted_before_persistence() {
        use super::DecisionAuditClass;
        let sink = DurableAuditSink::new(Arc::new(MemoryBackend::new()));
        let record = DecisionAuditRecord::new(
            DecisionAuditKind::Attempt,
            DecisionAuditFields {
                scope: super::DecisionAuditScope::new(
                    &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
                ),
                request_id: "Bearer secret".into(),
                principal: "alice".into(),
                securable: "table:orders".into(),
                privilege: "MODIFY".into(),
                reason: "grant".into(),
                allow_via: None,
                watermark: "42".into(),
                identity_cut: None,
                operation: "write".into(),
            },
        );
        sink.submit(DecisionAuditClass::A, &record).await.unwrap();
        let bytes = sink
            .storage
            .get(&format!(
                "tenant=tenant/workspace=workspace/decision-audit/v1/attempts/{}.json",
                record.id()
            ))
            .await
            .unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains("Bearer secret"));
    }

    #[tokio::test]
    async fn previously_accepted_record_adopts_matching_ambiguous_put() {
        let sink = DurableAuditSink::new(Arc::new(LostAcknowledgement(
            MemoryBackend::new(),
            false,
            std::sync::atomic::AtomicUsize::new(0),
        )));
        let record = DecisionAuditRecord::new(
            DecisionAuditKind::Allow,
            DecisionAuditFields {
                scope: super::DecisionAuditScope::new(
                    &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
                ),
                request_id: "request".into(),
                principal: "alice".into(),
                securable: "table:orders".into(),
                privilege: "MODIFY".into(),
                reason: "grant".into(),
                allow_via: None,
                watermark: "42".into(),
                identity_cut: None,
                operation: "write".into(),
            },
        );
        assert!(sink.deliver_accepted(&record).await.is_err());
        sink.deliver_accepted(&record)
            .await
            .expect("adopt exact bytes");
        assert_eq!(
            sink.read_records(&test_scope()).await.unwrap(),
            vec![record]
        );
    }

    #[test]
    fn queued_decisions_are_not_accepted_after_process_loss() {
        use super::{DecisionAuditClass, DecisionAuditSubmission};
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage.clone());
        let record = DecisionAuditRecord::new(
            DecisionAuditKind::Allow,
            DecisionAuditFields {
                scope: super::DecisionAuditScope::new(
                    &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
                ),
                request_id: "request".into(),
                principal: "alice".into(),
                securable: "table:orders".into(),
                privilege: "SELECT".into(),
                reason: "grant".into(),
                allow_via: None,
                watermark: "42".into(),
                identity_cut: None,
                operation: "read".into(),
            },
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            assert_eq!(
                sink.submit(DecisionAuditClass::C, &record).await.unwrap(),
                DecisionAuditSubmission::Queued
            );
        });
        drop(runtime);
        drop(sink);
        let restarted = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(
            restarted
                .block_on(DurableAuditSink::new(storage).read_records(&test_scope()))
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn cancelled_flush_counts_the_lost_decision() {
        use super::DecisionAuditClass;
        let sink = DurableAuditSink::new(Arc::new(LostAcknowledgement(
            MemoryBackend::new(),
            true,
            std::sync::atomic::AtomicUsize::new(0),
        )));
        let record = DecisionAuditRecord::new(
            DecisionAuditKind::Allow,
            DecisionAuditFields {
                scope: super::DecisionAuditScope::new(
                    &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
                ),
                request_id: "request".into(),
                principal: "alice".into(),
                securable: "table:orders".into(),
                privilege: "SELECT".into(),
                reason: "grant".into(),
                allow_via: None,
                watermark: "42".into(),
                identity_cut: None,
                operation: "read".into(),
            },
        );
        sink.submit(DecisionAuditClass::C, &record).await.unwrap();
        let mut flush = Box::pin(sink.flush_best_effort());
        assert!(futures::poll!(flush.as_mut()).is_pending());
        drop(flush);
        assert_eq!(sink.drop_counts(), (1, 0));
    }

    #[tokio::test]
    async fn class_b_group_commit_acknowledges_one_batch() {
        use super::{DecisionAuditClass, DecisionAuditSubmission};
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage.clone()).enable_class_b_for_release2();
        let fields = DecisionAuditFields {
            scope: super::DecisionAuditScope::new(
                &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
            ),
            request_id: "request".into(),
            principal: "alice".into(),
            securable: "table:orders".into(),
            privilege: "MODIFY".into(),
            reason: "grant".into(),
            allow_via: None,
            watermark: "42".into(),
            identity_cut: None,
            operation: "write".into(),
        };
        let a = DecisionAuditRecord::new(DecisionAuditKind::Allow, fields.clone());
        let b = DecisionAuditRecord::new(DecisionAuditKind::Allow, fields);
        let (left, right) = tokio::join!(
            sink.submit(DecisionAuditClass::B, &a),
            sink.submit(DecisionAuditClass::B, &b)
        );
        assert_eq!(left.unwrap(), DecisionAuditSubmission::Accepted);
        assert_eq!(right.unwrap(), DecisionAuditSubmission::Accepted);
        assert_eq!(
            storage
                .list("tenant=tenant/workspace=workspace/decision-audit/v1/records/")
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(sink.read_records(&test_scope()).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn redelivery_in_separate_batches_deduplicates_by_record_id() {
        use super::{DecisionAuditClass, DecisionAuditSubmission};
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage.clone()).enable_class_b_for_release2();
        let record = DecisionAuditRecord::new(
            DecisionAuditKind::Allow,
            DecisionAuditFields {
                scope: super::DecisionAuditScope::new(&test_scope()),
                request_id: "request".into(),
                principal: "alice".into(),
                securable: "table:orders".into(),
                privilege: "MODIFY".into(),
                reason: "grant".into(),
                allow_via: None,
                watermark: "42".into(),
                identity_cut: None,
                operation: "write".into(),
            },
        );
        assert_eq!(
            sink.submit(DecisionAuditClass::B, &record).await.unwrap(),
            DecisionAuditSubmission::Accepted
        );
        assert_eq!(
            sink.submit(DecisionAuditClass::B, &record).await.unwrap(),
            DecisionAuditSubmission::Accepted
        );
        assert_eq!(
            storage
                .list("tenant=tenant/workspace=workspace/decision-audit/v1/records/")
                .await
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            sink.read_records(&test_scope()).await.unwrap(),
            vec![record]
        );
    }

    #[test]
    fn class_b_crash_before_acknowledgement_has_no_effect() {
        use super::DecisionAuditClass;
        let backend = Arc::new(LostAcknowledgement(
            MemoryBackend::new(),
            true,
            std::sync::atomic::AtomicUsize::new(0),
        ));
        let sink = DurableAuditSink::new(backend.clone()).enable_class_b_for_release2();
        let record = DecisionAuditRecord::new(
            DecisionAuditKind::Allow,
            DecisionAuditFields {
                scope: super::DecisionAuditScope::new(&test_scope()),
                request_id: "request".into(),
                principal: "alice".into(),
                securable: "table:orders".into(),
                privilege: "MODIFY".into(),
                reason: "grant".into(),
                allow_via: None,
                watermark: "42".into(),
                identity_cut: None,
                operation: "write".into(),
            },
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut submission = Box::pin(sink.submit(DecisionAuditClass::B, &record));
            assert!(futures::poll!(submission.as_mut()).is_pending());
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
            assert!(futures::poll!(submission.as_mut()).is_pending());
            assert_eq!(
                backend.2.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "the stalled put must actually start"
            );
        });
        drop(runtime);
        let restarted = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(restarted.block_on(backend.list("")).unwrap().is_empty());
    }

    #[tokio::test]
    async fn class_b_batches_do_not_cross_authority_scopes() {
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage.clone()).enable_class_b_for_release2();
        let fields = DecisionAuditFields {
            scope: scope(),
            request_id: "r".into(),
            principal: "p".into(),
            securable: "s".into(),
            privilege: "v".into(),
            reason: "reason".into(),
            allow_via: None,
            watermark: "w".into(),
            identity_cut: None,
            operation: "op".into(),
        };
        let one = DecisionAuditRecord::new(DecisionAuditKind::Allow, fields.clone());
        let mut other = fields;
        other.scope = super::DecisionAuditScope::new(
            &crate::AuthorityScope::workspace("other", "workspace").unwrap(),
        );
        let two = DecisionAuditRecord::new(DecisionAuditKind::Allow, other);
        let (one_result, two_result) = tokio::join!(
            sink.submit(super::DecisionAuditClass::B, &one),
            sink.submit(super::DecisionAuditClass::B, &two)
        );
        assert_eq!(
            one_result.unwrap(),
            super::DecisionAuditSubmission::Accepted
        );
        assert_eq!(
            two_result.unwrap(),
            super::DecisionAuditSubmission::Accepted
        );
        assert_eq!(sink.read_records(&test_scope()).await.unwrap(), vec![one]);
        assert_eq!(
            sink.read_records(&crate::AuthorityScope::workspace("other", "workspace").unwrap())
                .await
                .unwrap(),
            vec![two]
        );
    }

    #[tokio::test]
    async fn shutdown_drains_queue_and_rejects_new_best_effort() {
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage);
        let record = DecisionAuditRecord::new(
            DecisionAuditKind::Allow,
            DecisionAuditFields {
                scope: scope(),
                request_id: "r".into(),
                principal: "p".into(),
                securable: "s".into(),
                privilege: "v".into(),
                reason: "reason".into(),
                allow_via: None,
                watermark: "w".into(),
                identity_cut: None,
                operation: "op".into(),
            },
        );
        sink.submit(super::DecisionAuditClass::C, &record)
            .await
            .unwrap();
        sink.shutdown_and_drain().await;
        assert_eq!(
            sink.read_records(&test_scope()).await.unwrap(),
            vec![record.clone()]
        );
        assert_eq!(
            sink.submit(super::DecisionAuditClass::C, &record)
                .await
                .unwrap(),
            super::DecisionAuditSubmission::Dropped
        );
        assert_eq!(sink.drop_counts(), (1, 0));
    }

    #[tokio::test]
    async fn class_b_stalled_put_times_out_without_accepting() {
        let backend = Arc::new(LostAcknowledgement(
            MemoryBackend::new(),
            true,
            std::sync::atomic::AtomicUsize::new(0),
        ));
        let sink = DurableAuditSink::new(backend.clone())
            .enable_class_b_for_release2()
            .with_acknowledgement_deadline(std::time::Duration::from_millis(10));
        let record = DecisionAuditRecord::new(
            DecisionAuditKind::Allow,
            DecisionAuditFields {
                scope: scope(),
                request_id: "r".into(),
                principal: "p".into(),
                securable: "s".into(),
                privilege: "v".into(),
                reason: "reason".into(),
                allow_via: None,
                watermark: "w".into(),
                identity_cut: None,
                operation: "op".into(),
            },
        );
        assert!(matches!(
            sink.submit(super::DecisionAuditClass::B, &record).await,
            Err(crate::Error::AuditUnavailable)
        ));
        assert_eq!(backend.2.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn class_b_lost_ack_fails_allow_but_returns_and_counts_deny() {
        use super::{DecisionAuditClass, DecisionAuditSubmission};
        let sink = DurableAuditSink::new(Arc::new(LostAcknowledgement(
            MemoryBackend::new(),
            false,
            std::sync::atomic::AtomicUsize::new(0),
        )))
        .enable_class_b_for_release2();
        let fields = DecisionAuditFields {
            scope: super::DecisionAuditScope::new(
                &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
            ),
            request_id: "request".into(),
            principal: "alice".into(),
            securable: "table:orders".into(),
            privilege: "MODIFY".into(),
            reason: "grant".into(),
            allow_via: None,
            watermark: "42".into(),
            identity_cut: None,
            operation: "write".into(),
        };
        let allow = DecisionAuditRecord::new(DecisionAuditKind::Allow, fields.clone());
        let deny = DecisionAuditRecord::new(DecisionAuditKind::Deny, fields);
        let (allowed, denied) = tokio::join!(
            sink.submit(DecisionAuditClass::B, &allow),
            sink.submit(DecisionAuditClass::B, &deny)
        );
        let effects = MemoryBackend::new();
        if allowed.is_ok() {
            effects
                .put(
                    "effect",
                    bytes::Bytes::from_static(b"committed"),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
        }
        assert!(allowed.is_err());
        assert!(effects.list("").await.unwrap().is_empty());
        assert_eq!(denied.unwrap(), DecisionAuditSubmission::Dropped);
        assert!(sink.decision_audit_degraded());
        assert_eq!(sink.lost_mutation_denies(), 1);
    }

    #[tokio::test]
    async fn class_b_overload_does_not_admit_allows_and_counts_denies() {
        use super::{DecisionAuditClass, DecisionAuditSubmission};
        let sink = DurableAuditSink::with_queue_capacity(Arc::new(MemoryBackend::new()), 0)
            .enable_class_b_for_release2();
        let fields = DecisionAuditFields {
            scope: super::DecisionAuditScope::new(
                &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
            ),
            request_id: "request".into(),
            principal: "alice".into(),
            securable: "table:orders".into(),
            privilege: "MODIFY".into(),
            reason: "grant".into(),
            allow_via: None,
            watermark: "42".into(),
            identity_cut: None,
            operation: "write".into(),
        };
        let allow = DecisionAuditRecord::new(DecisionAuditKind::Allow, fields.clone());
        let deny = DecisionAuditRecord::new(DecisionAuditKind::Deny, fields);
        assert!(sink.submit(DecisionAuditClass::B, &allow).await.is_err());
        assert_eq!(
            sink.submit(DecisionAuditClass::B, &deny).await.unwrap(),
            DecisionAuditSubmission::Dropped
        );
        assert_eq!(sink.lost_mutation_denies(), 1);
        assert!(sink.read_records(&test_scope()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn lost_group_worker_preserves_deny_and_degrades_health() {
        use super::{DecisionAuditClass, DecisionAuditSubmission};
        let sink =
            DurableAuditSink::new(Arc::new(MemoryBackend::new())).enable_class_b_for_release2();
        let fields = DecisionAuditFields {
            scope: super::DecisionAuditScope::new(
                &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
            ),
            request_id: "request".into(),
            principal: "alice".into(),
            securable: "table:orders".into(),
            privilege: "MODIFY".into(),
            reason: "deny".into(),
            allow_via: None,
            watermark: "42".into(),
            identity_cut: None,
            operation: "write".into(),
        };
        let record = DecisionAuditRecord::new(DecisionAuditKind::Deny, fields);
        let mut submission = Box::pin(sink.submit(DecisionAuditClass::B, &record));
        assert!(futures::poll!(submission.as_mut()).is_pending());
        sink.class_b_queue.lock().unwrap().records.clear();
        assert_eq!(submission.await.unwrap(), DecisionAuditSubmission::Dropped);
        assert_eq!(sink.lost_mutation_denies(), 1);
    }

    #[tokio::test]
    async fn interrupted_attempt_reads_unknown_until_effect_sweep_recovers_outcome() {
        use super::{DecisionAuditClass, DecisionAuditOutcome, DurableEffectResolver};
        struct Resolver(Arc<MemoryBackend>);
        #[async_trait::async_trait]
        impl DurableEffectResolver for Resolver {
            async fn resolve(
                &self,
                attempt: &DecisionAuditRecord,
            ) -> crate::Result<Option<DecisionAuditOutcome>> {
                match self.0.get(&format!("test-effects/{}", attempt.id())).await {
                    Ok(_) => Ok(Some(DecisionAuditOutcome::Committed)),
                    Err(crate::Error::NotFound(_)) => Ok(None),
                    Err(error) => Err(error),
                }
            }
        }
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage.clone());
        let fields = DecisionAuditFields {
            scope: super::DecisionAuditScope::new(
                &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
            ),
            request_id: "request".into(),
            principal: "alice".into(),
            securable: "table:orders".into(),
            privilege: "MANAGE".into(),
            reason: "grant".into(),
            allow_via: None,
            watermark: "42".into(),
            identity_cut: None,
            operation: "grant".into(),
        };
        let attempt = DecisionAuditRecord::new(DecisionAuditKind::Attempt, fields);
        sink.submit(DecisionAuditClass::A, &attempt).await.unwrap();
        assert_eq!(sink.attempt_outcome(&attempt).await.unwrap(), None);
        let resolver = Resolver(storage.clone());
        let scope = crate::AuthorityScope::workspace("tenant", "workspace").unwrap();
        assert_eq!(sink.sweep_outcomes(&scope, &resolver).await.unwrap(), 0);
        storage
            .put(
                &format!("test-effects/{}", attempt.id()),
                bytes::Bytes::from_static(b"committed"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        assert_eq!(sink.sweep_outcomes(&scope, &resolver).await.unwrap(), 1);
        let restarted = DurableAuditSink::new(storage);
        assert_eq!(
            restarted.attempt_outcome(&attempt).await.unwrap(),
            Some(DecisionAuditOutcome::Committed)
        );
        let records = restarted.read_records(&test_scope()).await.unwrap();
        assert!(records.iter().any(|record| matches!(record.kind(), DecisionAuditKind::Outcome { attempt_id, result: DecisionAuditOutcome::Committed } if attempt_id == attempt.id())));
        assert_eq!(
            restarted.sweep_outcomes(&scope, &resolver).await.unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn failed_sweep_waits_for_minimum_attempt_age() {
        struct Failed;
        #[async_trait::async_trait]
        impl super::DurableEffectResolver for Failed {
            async fn resolve(
                &self,
                _: &DecisionAuditRecord,
            ) -> crate::Result<Option<super::DecisionAuditOutcome>> {
                Ok(Some(super::DecisionAuditOutcome::Failed))
            }
        }
        let sink = DurableAuditSink::new(Arc::new(MemoryBackend::new()));
        let fields = DecisionAuditFields {
            scope: scope(),
            request_id: "r".into(),
            principal: "p".into(),
            securable: "s".into(),
            privilege: "v".into(),
            reason: "reason".into(),
            allow_via: None,
            watermark: "w".into(),
            identity_cut: None,
            operation: "op".into(),
        };
        let fresh = DecisionAuditRecord::new(DecisionAuditKind::Attempt, fields.clone());
        let mut old = DecisionAuditRecord::new(DecisionAuditKind::Attempt, fields);
        old.timestamp -= chrono::Duration::minutes(6);
        sink.submit(super::DecisionAuditClass::A, &fresh)
            .await
            .unwrap();
        sink.submit(super::DecisionAuditClass::A, &old)
            .await
            .unwrap();
        assert_eq!(
            sink.sweep_outcomes(&test_scope(), &Failed).await.unwrap(),
            1
        );
        assert_eq!(sink.attempt_outcome(&fresh).await.unwrap(), None);
        assert_eq!(
            sink.attempt_outcome(&old).await.unwrap(),
            Some(super::DecisionAuditOutcome::Failed)
        );
    }

    #[tokio::test]
    async fn corrupted_outcome_cannot_be_used_as_attempt_evidence() {
        use super::{DecisionAuditClass, DecisionAuditOutcome};
        let storage = Arc::new(MemoryBackend::new());
        let sink = DurableAuditSink::new(storage.clone());
        let fields = DecisionAuditFields {
            scope: super::DecisionAuditScope::new(
                &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
            ),
            request_id: "request".into(),
            principal: "alice".into(),
            securable: "table:orders".into(),
            privilege: "MANAGE".into(),
            reason: "grant".into(),
            allow_via: None,
            watermark: "42".into(),
            identity_cut: None,
            operation: "grant".into(),
        };
        let attempt = DecisionAuditRecord::new(DecisionAuditKind::Attempt, fields);
        sink.submit(DecisionAuditClass::A, &attempt).await.unwrap();
        sink.record_outcome(&attempt, DecisionAuditOutcome::Committed)
            .await
            .unwrap();
        let path = format!(
            "tenant=tenant/workspace=workspace/decision-audit/v1/outcomes/{}.json",
            attempt.id()
        );
        let mut outcome: serde_json::Value =
            serde_json::from_slice(&storage.get(&path).await.unwrap()).unwrap();
        outcome["fields"]["principal"] = serde_json::json!("mallory");
        storage
            .put(
                &path,
                serde_json::to_vec(&outcome).unwrap().into(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(sink.attempt_outcome(&attempt).await.is_err());
    }

    #[tokio::test]
    async fn reads_and_sweeps_are_bound_to_the_exact_authority_root() {
        use super::{
            DecisionAuditClass, DecisionAuditOutcome, DecisionAuditScope, DurableEffectResolver,
        };
        struct Resolver;
        #[async_trait::async_trait]
        impl DurableEffectResolver for Resolver {
            async fn resolve(
                &self,
                _: &DecisionAuditRecord,
            ) -> crate::Result<Option<DecisionAuditOutcome>> {
                Ok(Some(DecisionAuditOutcome::Committed))
            }
        }
        let sink = DurableAuditSink::new(Arc::new(MemoryBackend::new()));
        let scope_a = test_scope();
        let scope_b = crate::AuthorityScope::workspace("other-tenant", "workspace").unwrap();
        let fields = DecisionAuditFields {
            scope: DecisionAuditScope::new(&scope_a),
            request_id: "request".into(),
            principal: "alice".into(),
            securable: "table:orders".into(),
            privilege: "MANAGE".into(),
            reason: "grant".into(),
            allow_via: None,
            watermark: "42".into(),
            identity_cut: None,
            operation: "grant".into(),
        };
        let a = DecisionAuditRecord::new(DecisionAuditKind::Attempt, fields.clone());
        let b = DecisionAuditRecord::new(
            DecisionAuditKind::Attempt,
            DecisionAuditFields {
                scope: DecisionAuditScope::new(&scope_b),
                ..fields
            },
        );
        sink.submit(DecisionAuditClass::A, &a).await.unwrap();
        sink.submit(DecisionAuditClass::A, &b).await.unwrap();
        assert_eq!(sink.read_records(&scope_a).await.unwrap(), vec![a.clone()]);
        assert_eq!(sink.sweep_outcomes(&scope_a, &Resolver).await.unwrap(), 1);
        assert_eq!(sink.attempt_outcome(&b).await.unwrap(), None);
        assert_eq!(sink.read_records(&scope_b).await.unwrap(), vec![b]);
    }

    #[tokio::test]
    async fn best_effort_queue_is_flushed_without_a_caller_driving_it() {
        use super::DecisionAuditClass;
        let sink = DurableAuditSink::new(Arc::new(MemoryBackend::new()));
        let fields = DecisionAuditFields {
            scope: super::DecisionAuditScope::new(
                &crate::AuthorityScope::workspace("tenant", "workspace").unwrap(),
            ),
            request_id: "request".into(),
            principal: "alice".into(),
            securable: "table:orders".into(),
            privilege: "SELECT".into(),
            reason: "grant".into(),
            allow_via: None,
            watermark: "42".into(),
            identity_cut: None,
            operation: "read".into(),
        };
        let record = DecisionAuditRecord::new(DecisionAuditKind::Allow, fields);
        sink.submit(DecisionAuditClass::C, &record).await.unwrap();
        for _ in 0..10 {
            tokio::task::yield_now().await;
            if !sink.read_records(&test_scope()).await.unwrap().is_empty() {
                return;
            }
        }
        panic!("best-effort worker did not flush");
    }
}
