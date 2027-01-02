//! Catalog authority selection and the `control/v1` catalog domain adapter.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::{DateTime, Days, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::time::sleep;
use tracing::{debug, warn};
use ulid::Ulid;
use uuid::Uuid;

use arco_core::storage::StorageBackend as _;
use arco_core::{AuthorityRoot, ScopedStorage, TableFormat, WritePrecondition, WriteResult};

use crate::authz::enforce::CatalogCaller;
use crate::authz::formats::{FormatAccess, FormatCapabilityMarkerV1, FormatGate, load_format_gate};
use crate::authz::object_access::ObjectPath;
use crate::authz::ownership::{WriteIdentity, record_ownerless_create};
use crate::error::{CatalogError, Result};
use crate::idempotency::validate_uuidv7;
use crate::parquet_util::{
    CatalogAuditRow, CatalogRecord, ColumnRecord, NamespaceRecord, TableRecord, write_audit_records,
};
use crate::read_model::{CatalogReadModel, CatalogSnapshotIdentity};
use crate::state::CatalogState;
use crate::state_store::projection_outbox_acks::{
    PROJECTION_OUTBOX_ACK_DOMAIN, ProjectionMaterializationStatus, ProjectionOutboxAckWriter,
    ProjectionOutboxDrainReport, ProjectionOutboxHandler, ProjectionOutboxProcessDisposition,
    ProjectionOutboxTrimReport, ProjectionOutboxWorker,
};
use crate::state_store::{
    ArcoStateAdmin, ArcoStateReader, ArcoStateTxn, ControlMvpProjectionOutboxRecord,
    ControlMvpResolvedRestoreNotice, ControlMvpRestoreParticipant, ControlMvpStateStore,
    ControlMvpTxn, ProjectionIntentV1, ProjectionIntentV2, RestoreKeyPolicy, ScanContinuation,
    ScanContinuationKey, ScanRequest, StateRestoreParticipant, StateScope, StateToken, TxnOptions,
};
use crate::tier1_snapshot;
use crate::write_options::{DecisionSink, WriteOptions};
use crate::writer::{
    Catalog, CatalogPatch, CatalogWriter, Column, ColumnDefinition, LOCATION_IS_FIXED,
    RegisterTableInSchemaRequest, Schema, SchemaPatch, Table, TablePatch,
};
use crate::{CatalogReader, SyncCompactor};

mod completed_change;
pub use completed_change::CompletedChanges;

#[cfg(not(feature = "test-utils"))]
pub(crate) mod projection_measurement;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod projection_measurement;

#[cfg(feature = "test-utils")]
tokio::task_local! {
    /// Pauses a mounted request after the table object matches its name index.
    #[doc(hidden)]
    pub static AFTER_TABLE_RESOLVED: std::cell::Cell<Option<(
        tokio::sync::oneshot::Sender<String>,
        tokio::sync::oneshot::Receiver<()>,
    )>>;
}

#[cfg(not(feature = "test-utils"))]
mod schema_point_txn;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod schema_point_txn;
use schema_point_txn::SchemaPointTxn;
#[cfg(not(feature = "test-utils"))]
mod commit_records;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod commit_records;

#[cfg(feature = "experimental-indexed-capture")]
mod indexed_catalog;
#[cfg(feature = "experimental-indexed-capture")]
mod indexed_commit;
#[cfg(feature = "experimental-indexed-capture")]
pub use indexed_commit::IndexedCatalogQueue;
#[cfg(feature = "experimental-indexed-capture")]
pub(crate) use indexed_commit::identity_commit;
#[cfg(feature = "experimental-indexed-capture")]
pub(crate) use indexed_records::{
    engine_error as identity_engine_error, key_starts_new_work, operation_id,
};
#[cfg(feature = "experimental-indexed-capture")]
mod indexed_identity;
#[cfg(feature = "experimental-indexed-capture")]
mod indexed_permissions;
#[cfg(feature = "experimental-indexed-capture")]
pub(crate) use indexed_identity::TenantGate;
#[cfg(feature = "experimental-indexed-capture")]
mod indexed_records;
#[cfg(feature = "experimental-indexed-capture")]
mod indexed_schema;
#[cfg(feature = "experimental-indexed-capture")]
pub use indexed_catalog::{IndexedCatalog, catalog_create_forbidden, catalog_not_found};
#[cfg(feature = "experimental-indexed-capture")]
pub use indexed_records::{CatalogBody, SchemaBody};
#[cfg(feature = "experimental-indexed-capture")]
pub use indexed_schema::{IndexedSchemaCommit, IndexedSchemaWriter};

const OBJECT_KEY_TAG: u8 = 1;
const NAME_INDEX_KEY_TAG: u8 = 2;
const IDEMPOTENCY_KEY_TAG: u8 = 3;
/// Retired key tag. Audit records left the authority KV in retention step 3
/// (they are projection-only now); production never writes this tag again,
/// and only fixtures that model historical authority-8 predecessor rows and
/// the tests that assert the tag stays empty still name it. Tag 4 is reserved
/// forever: format-9 roots written before step 3 may still hold tag-4 rows,
/// and nothing expires or deletes them.
#[cfg(any(test, feature = "test-utils"))]
const AUDIT_KEY_TAG: u8 = 4;
const CATALOG_KIND: u8 = 1;
const SCHEMA_KIND: u8 = 2;
const TABLE_KIND: u8 = 3;
const COLUMN_KIND: u8 = 4;
const RECORD_VERSION: u32 = 1;
/// Version of an owned catalog, schema or table record (ADR-045 section 4.1).
/// Written only after the scope's format-capability marker; it is a version 1
/// record plus `ownerPrincipalId`.
const OWNED_RECORD_VERSION: u32 = 2;
/// Version of a bound `control/v1` idempotency receipt (ADR-045 section 7.1).
/// Version 2 is the bounded authority-8 receipt.
const BOUND_RECEIPT_VERSION: u32 = 3;
/// `operation_family` of the `system.catalog.audit` row of a catalog restore.
const RESTORE_AUDIT_OPERATION_FAMILY: &str = "restore_domain";
/// `actor` of the `system.catalog.audit` row of a catalog restore.
const RESTORE_AUDIT_ACTOR: &str = "restore";
/// Default wall-clock budget of a conflict retry loop.
const RETRY_BUDGET: Duration = Duration::from_millis(1_500);
/// Longest budget a deployment may configure. Requests hold a connection for up
/// to this long plus one backoff when the catalog is contended.
pub const MAX_CONFLICT_BUDGET: Duration = Duration::from_secs(30);

/// Exponential conflict backoff with ULID-derived jitter, capped at 200-400 ms.
fn conflict_backoff(attempt: u32) -> Duration {
    let base = (5_u64 << attempt.min(6)).min(200);
    let jitter = u64::try_from(Ulid::new().random() % u128::from(base)).unwrap_or(0);
    Duration::from_millis(base + jitter)
}

/// Records that a conflict retry loop gave up, with how many attempts fit in
/// the budget. A caller sees only the refusal; this is how an operator tells a
/// refusal after two attempts from one after twenty.
fn record_conflict_exhausted(
    path: &'static str,
    attempts: u32,
    started: Instant,
    budget: Duration,
) {
    warn!(
        path,
        attempts,
        elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        budget_ms = u64::try_from(budget.as_millis()).unwrap_or(u64::MAX),
        "catalog conflict retry budget exhausted"
    );
}

/// The refusal returned when the conflict retry budget runs out, with the
/// attempts recorded. It is a retryable service condition and not a
/// `CasFailed`: `CasFailed` has many other sources, and callers must be able to
/// tell "the catalog was busy; repeat the request unchanged" from "your request
/// conflicts with current state". The message text is unchanged.
fn conflict_budget_exhausted(
    path: &'static str,
    attempts: u32,
    started: Instant,
    budget: Duration,
    detail: Option<&str>,
) -> CatalogError {
    record_conflict_exhausted(path, attempts, started, budget);
    let label = match path {
        "bounded_v2" => "bounded",
        "indexed_schema" | "indexed_catalog" | "indexed_permissions" | "indexed_identity" => {
            "indexed"
        }
        _ => "control",
    };
    let mut message = format!(
        "{label} catalog conflict retry budget exhausted after {:.1} seconds",
        budget.as_secs_f64()
    );
    if let Some(detail) = detail {
        message.push_str(": ");
        message.push_str(detail);
    }
    CatalogError::ConflictBudgetExhausted { message }
}

/// Records a commit that needed more than one attempt. First-attempt successes
/// are the common case and stay silent.
fn record_conflict_recovered(path: &'static str, attempts: u32, started: Instant) {
    if attempts > 1 {
        debug!(
            path,
            attempts,
            elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "catalog commit succeeded after conflict retries"
        );
    }
}
/// Durable outbox kind and single-consumer identity for the catalog Parquet
/// projection worker.
pub const CATALOG_PARQUET_PROJECTION_CONSUMER_ID: &str = "catalog-parquet-v1";

/// How long a keyed catalog request stays replayable with its original
/// response: at least 24 hours from when the adapter accepted the request
/// (the audit record's `occurredAtMs`).
///
/// On format 9 every idempotency receipt is written with this expiry as its
/// purge-eligibility hint; the test-only bounded format 8 refuses expiry
/// hints and writes plain receipts. The hint is never a read filter, so a
/// receipt stays visible (and keeps short-circuiting replays) until a
/// `RetentionHorizon` maintenance job purges it, and that job only purges
/// rows whose expiry lies more than one hour before its clock, adding a
/// clock-skew margin on top of this window.
///
/// Once a receipt is purged its key is free again: a different request of the
/// same operation family under the same key is no longer an idempotency
/// conflict, and an identical one re-executes instead of returning the
/// original response. Either re-execution reuses the deterministic operation
/// id of its (operation family, idempotency key) pair, so while the earlier
/// projection intent is still retained in the outbox it fails closed with an
/// `AlreadyExists` projection-intent conflict and commits nothing, unless the
/// command itself fails first (for example a name conflict).
pub const CATALOG_RECEIPT_RETENTION_MS: i64 = 24 * 60 * 60 * 1000;

/// How long a bound (version 3) receipt stays replayable (ADR-045 D3).
///
/// The default is [`CATALOG_RECEIPT_RETENTION_MS`]. An override is audited:
/// every bound receipt records the instant it stays replayable until, and the
/// override is logged when it is configured. It can never fall below the
/// retry window, so an override only lengthens replayability. Like the
/// default, it is a purge-eligibility hint, never a read filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReceiptLifetime(i64);

impl ReceiptLifetime {
    /// A lifetime of `millis`.
    ///
    /// # Errors
    ///
    /// Returns a validation error below [`CATALOG_RECEIPT_RETENTION_MS`].
    pub fn from_millis(millis: i64) -> Result<Self> {
        if millis < CATALOG_RECEIPT_RETENTION_MS {
            return Err(CatalogError::Validation {
                message: format!(
                    "receipt lifetime {millis} ms is below the {CATALOG_RECEIPT_RETENTION_MS} ms retry window"
                ),
            });
        }
        Ok(Self(millis))
    }

    /// The lifetime in milliseconds.
    #[must_use]
    pub const fn as_millis(self) -> i64 {
        self.0
    }
}

impl Default for ReceiptLifetime {
    fn default() -> Self {
        Self(CATALOG_RECEIPT_RETENTION_MS)
    }
}

/// Restore key policy of the catalog domain: it excludes the idempotency
/// receipt key prefix (key tag 3), so a catalog restore never restores a
/// receipt and leaves none behind.
///
/// Every receipt live in the authority the restore replaces is deleted at the
/// restore sequence, whether or not the restore source holds it, and no
/// receipt is restored from the source. A keyed request replayed after the
/// restore is therefore no longer answered with its original response: it
/// re-executes, exactly as after its receipt expired (see
/// [`CATALOG_RECEIPT_RETENTION_MS`]).
///
/// Key tag 4 (residual audit rows written before audits became
/// projection-only) is not excluded: those rows are the only record of those
/// audits and follow the plain restore rules.
#[must_use]
pub fn catalog_restore_key_policy() -> RestoreKeyPolicy {
    RestoreKeyPolicy::excluding_key_tag(IDEMPOTENCY_KEY_TAG)
}

/// Creates the restore participant of a catalog-domain state store,
/// configured with [`catalog_restore_key_policy`].
///
/// Register this participant, rather than a plain
/// [`ControlMvpRestoreParticipant::new`], for the catalog domain so that a
/// restore never restores idempotency receipts. The key policy governs
/// rendering, not recognition of a committed restore: once a plan's
/// transaction is in the lineage, inspection reports `Visible` whatever the
/// policy, while an unapplied plan bound to another policy is superseded. A
/// version-7 plan (which binds no policy) inspects `Superseded` even when its
/// restore already landed, as version-6 plans do. The key policy applies to
/// the format-9 restore; bounded authority-8 planning and advance refuse it.
///
/// # Errors
///
/// Returns [`CatalogError::Validation`] when `store` is not bound to the
/// `catalog` state domain.
pub fn catalog_restore_participant(
    store: ControlMvpStateStore,
) -> Result<ControlMvpRestoreParticipant> {
    let participant =
        ControlMvpRestoreParticipant::new(store).with_key_policy(catalog_restore_key_policy());
    if StateRestoreParticipant::scope(&participant).domain() != "catalog" {
        return Err(CatalogError::Validation {
            message: "catalog restore participant requires the catalog state domain".to_string(),
        });
    }
    Ok(participant)
}

/// Non-blocking wake-up seam invoked after a catalog authority commit.
///
/// Implementations may enqueue an external notification or schedule a local
/// anti-entropy drain. Returning an error never changes the already-committed
/// catalog mutation; the durable intent remains the recovery source.
pub trait CatalogProjectionNotifier: Send + Sync {
    /// Best-effort notification for one durably committed intent.
    ///
    /// # Errors
    ///
    /// Returns an enqueue or local scheduling error. The caller records and
    /// ignores it because the authority mutation is already committed.
    fn notify(&self, intent: &ProjectionIntentV1) -> Result<()>;
}

/// Non-blocking wake-up seam for one synthetic authority-8 projection intent.
pub trait CatalogProjectionNotifierV2: Send + Sync {
    /// Best-effort notification for one durably committed V2 intent.
    ///
    /// # Errors
    ///
    /// Returns an enqueue or local scheduling error after the authority commit.
    fn notify(&self, intent: &ProjectionIntentV2) -> Result<()>;
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use projection_drain::CatalogProjectionDrainNotifier;
#[cfg(not(feature = "test-utils"))]
use projection_drain::CatalogProjectionDrainNotifier;

/// Process-local post-commit wake-up that serializes and coalesces drains.
mod projection_drain {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex, PoisonError, Weak};

    use arco_core::{AuthorityRoot, ScopedStorage};
    use tracing::warn;

    use super::{CatalogProjectionMaterializer, CatalogProjectionNotifier};
    use crate::error::Result;
    use crate::state_store::ProjectionIntentV1;

    /// One drain gate per authority root.
    ///
    /// `lock` admits one drain at a time. `pending` records wake-ups that
    /// arrived while a drain was running, so the lock holder runs one more
    /// pass covering all of them instead of each queued task replaying full
    /// state and racing on the ack-root pointer.
    #[derive(Default)]
    struct ProjectionDrainGate {
        lock: tokio::sync::Mutex<()>,
        pending: AtomicBool,
    }

    type GateKey = (String, AuthorityRoot);

    /// Gates shared by every notifier for the same root in this process.
    ///
    /// The API constructs one authority per request, so a gate held only by
    /// the authority would not serialize across requests. Entries are weak:
    /// a gate lives exactly as long as some notifier or in-flight drain task
    /// references it, and dead entries are pruned on insertion.
    static GATES: Mutex<BTreeMap<GateKey, Weak<ProjectionDrainGate>>> = Mutex::new(BTreeMap::new());

    fn gate_for(storage: &ScopedStorage) -> Arc<ProjectionDrainGate> {
        let scope = storage.scope();
        let key = (scope.tenant_id().to_string(), scope.root().clone());
        let mut gates = GATES.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(gate) = gates.get(&key).and_then(Weak::upgrade) {
            return gate;
        }
        gates.retain(|_, gate| gate.strong_count() > 0);
        let gate = Arc::new(ProjectionDrainGate::default());
        gates.insert(key, Arc::downgrade(&gate));
        gate
    }

    /// Default catalog projection notifier: schedules a local anti-entropy
    /// drain after each commit, with at most one drain running per root.
    #[derive(Clone)]
    pub struct CatalogProjectionDrainNotifier {
        storage: ScopedStorage,
        gate: Arc<ProjectionDrainGate>,
        drain_passes: Arc<AtomicU64>,
    }

    impl CatalogProjectionDrainNotifier {
        /// Creates the notifier for one exact scoped catalog root.
        #[must_use]
        pub fn new(storage: ScopedStorage) -> Self {
            let gate = gate_for(&storage);
            Self {
                storage,
                gate,
                drain_passes: Arc::new(AtomicU64::new(0)),
            }
        }

        /// Number of drain passes run by wake-ups from this notifier.
        #[cfg(feature = "test-utils")]
        #[must_use]
        pub fn drain_passes(&self) -> u64 {
            self.drain_passes.load(Ordering::SeqCst)
        }
    }

    impl CatalogProjectionNotifier for CatalogProjectionDrainNotifier {
        fn notify(&self, intent: &ProjectionIntentV1) -> Result<()> {
            let materializer = CatalogProjectionMaterializer::new(self.storage.clone())?;
            let intent_id = intent.intent_id().to_string();
            let projection_kind = intent.projection_kind().to_string();
            let gate = Arc::clone(&self.gate);
            let drain_passes = Arc::clone(&self.drain_passes);
            // Publish the wake-up before queueing on the gate: a drain that
            // is already running observes it on its next loop check, and a
            // queued task that finds it consumed simply exits.
            gate.pending.store(true, Ordering::SeqCst);
            tokio::spawn(async move {
                let _serialized = gate.lock.lock().await;
                while gate.pending.swap(false, Ordering::SeqCst) {
                    drain_passes.fetch_add(1, Ordering::SeqCst);
                    if let Err(error) = materializer.drain_once().await {
                        warn!(
                            intent_id,
                            projection_kind,
                            error = %error,
                            "best-effort catalog projection wake failed; durable anti-entropy will retry"
                        );
                    }
                }
            });
            Ok(())
        }
    }
}

/// Catalog authority implementation selected for one exact metastore root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogAuthorityKind {
    /// Existing ledger plus synchronous compactor authority.
    Legacy,
    /// `control/v1` object-store state authority.
    ControlV1,
}

/// Exact tenant/root catalog-authority binding.
///
/// The durable key is `(tenant_id, root)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogAuthorityBinding {
    tenant_id: String,
    root: AuthorityRoot,
    kind: CatalogAuthorityKind,
}

impl CatalogAuthorityBinding {
    /// Creates an exact workspace binding to the legacy catalog authority.
    #[must_use]
    pub fn legacy(tenant_id: impl Into<String>, workspace_id: impl Into<String>) -> Self {
        Self::workspace(tenant_id, workspace_id, CatalogAuthorityKind::Legacy)
    }

    /// Creates an exact workspace binding to the `control/v1` catalog authority.
    #[must_use]
    pub fn control_v1(tenant_id: impl Into<String>, workspace_id: impl Into<String>) -> Self {
        Self::workspace(tenant_id, workspace_id, CatalogAuthorityKind::ControlV1)
    }

    /// Creates a binding for an explicit root family.
    #[must_use]
    pub fn new(
        tenant_id: impl Into<String>,
        root: AuthorityRoot,
        kind: CatalogAuthorityKind,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            root,
            kind,
        }
    }

    fn workspace(
        tenant_id: impl Into<String>,
        workspace_id: impl Into<String>,
        kind: CatalogAuthorityKind,
    ) -> Self {
        Self::new(
            tenant_id,
            AuthorityRoot::Workspace {
                workspace_id: workspace_id.into(),
            },
            kind,
        )
    }
}

/// Validated exact-root binding registry.
///
/// Unlisted roots always resolve to legacy authority. The registry deliberately
/// supports no wildcard or prefix forms, so a pilot binding cannot overlap a
/// customer root by construction. Clones retain one authenticated cache per control
/// root. The registry divides 32 MiB metadata and 128 MiB decoded capacity equally
/// among configured control roots, leaving remainders unused. Separate registries
/// start cold and have independent budgets; these capacities are not an RSS bound.
#[derive(Debug, Clone, Default)]
pub struct CatalogAuthorityBindings {
    exact: Arc<BTreeMap<(String, AuthorityRoot), CatalogAuthorityEntry>>,
    read_cache_config: crate::ControlMvpReadCacheConfig,
    continuation_key: Option<ScanContinuationKey>,
    /// `None` is the default budget.
    conflict_budget: Option<Duration>,
}

#[derive(Debug)]
struct CatalogAuthorityEntry {
    kind: CatalogAuthorityKind,
    read_cache: Mutex<Option<crate::ControlMvpReadCache>>,
}

/// Bounded catalog list request shared by native, UC, and Iceberg adapters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogListRequest {
    max_results: usize,
    page_token: Option<String>,
}

impl CatalogListRequest {
    /// Creates a bounded request.
    ///
    /// # Errors
    ///
    /// Returns a validation error for zero or more than 1,000 results.
    pub fn new(max_results: usize) -> Result<Self> {
        if !(1..=1_000).contains(&max_results) {
            return Err(CatalogError::Validation {
                message: "catalog list max_results must be between 1 and 1000".to_string(),
            });
        }
        Ok(Self {
            max_results,
            page_token: None,
        })
    }

    /// Continues a preceding authority page.
    #[must_use]
    pub fn with_page_token(mut self, page_token: impl Into<String>) -> Self {
        self.page_token = Some(page_token.into());
        self
    }

    /// Returns the validated maximum number of results in this page.
    #[must_use]
    pub const fn max_results(&self) -> usize {
        self.max_results
    }
}

/// One bounded catalog-authority page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogListPage<T> {
    items: Vec<T>,
    next_page_token: Option<String>,
}

impl<T> CatalogListPage<T> {
    /// Returns the selected items.
    #[must_use]
    pub fn items(&self) -> &[T] {
        &self.items
    }

    /// Consumes the page into its selected items.
    #[must_use]
    pub fn into_items(self) -> Vec<T> {
        self.items
    }

    /// Returns the opaque token for the next authority-pinned page.
    #[must_use]
    pub fn next_page_token(&self) -> Option<&str> {
        self.next_page_token.as_deref()
    }
}

impl CatalogAuthorityBindings {
    /// Validates and constructs an exact binding registry.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid scope components or duplicate roots.
    pub fn new(bindings: impl IntoIterator<Item = CatalogAuthorityBinding>) -> Result<Self> {
        Self::new_inner(bindings, None)
    }

    /// Constructs bindings with a deployment-stable 32-byte continuation key.
    ///
    /// Production control bindings must use this constructor so sealed cursors
    /// remain valid across replicas and process restarts.
    ///
    /// # Errors
    ///
    /// Returns validation errors for invalid/duplicate bindings, a key other
    /// than 32 bytes, or a supplied key without a control binding.
    pub fn new_with_continuation_key(
        bindings: impl IntoIterator<Item = CatalogAuthorityBinding>,
        continuation_key: &[u8],
    ) -> Result<Self> {
        Self::new_inner(
            bindings,
            Some(ScanContinuationKey::from_bytes(continuation_key)?),
        )
    }

    fn new_inner(
        bindings: impl IntoIterator<Item = CatalogAuthorityBinding>,
        supplied_continuation_key: Option<ScanContinuationKey>,
    ) -> Result<Self> {
        let mut exact = BTreeMap::new();
        for binding in bindings {
            validate_catalog_authority_root(&binding.tenant_id, &binding.root)?;
            let key = (binding.tenant_id, binding.root);
            if exact
                .insert(
                    key.clone(),
                    CatalogAuthorityEntry {
                        kind: binding.kind,
                        read_cache: Mutex::new(None),
                    },
                )
                .is_some()
            {
                return Err(CatalogError::Validation {
                    message: format!(
                        "duplicate catalog authority binding for tenant={} root={:?}",
                        key.0, key.1
                    ),
                });
            }
        }
        let has_control_binding = exact
            .values()
            .any(|entry| entry.kind == CatalogAuthorityKind::ControlV1);
        let continuation_key = match (has_control_binding, supplied_continuation_key) {
            (true, Some(key)) => Some(key),
            (true, None) => Some(ScanContinuationKey::generate()?),
            (false, Some(_)) => {
                return Err(CatalogError::Validation {
                    message: "scan-continuation key requires an exact control/v1 root binding"
                        .to_string(),
                });
            }
            (false, None) => None,
        };
        let roots = exact
            .values()
            .filter(|entry| entry.kind == CatalogAuthorityKind::ControlV1)
            .count();
        let capacity = crate::ControlMvpReadCacheConfig::default();
        Ok(Self {
            exact: Arc::new(exact),
            read_cache_config: crate::ControlMvpReadCacheConfig {
                metadata_bytes: capacity.metadata_bytes.checked_div(roots).unwrap_or(0),
                decoded_bytes: capacity.decoded_bytes.checked_div(roots).unwrap_or(0),
            },
            continuation_key,
            conflict_budget: None,
        })
    }

    /// Sets the wall-clock budget of the `control/v1` conflict retry loops of
    /// authorities built from these bindings. The default is 1.5 seconds.
    ///
    /// # Errors
    ///
    /// Returns a validation error for a zero budget or one above
    /// [`MAX_CONFLICT_BUDGET`].
    pub fn with_conflict_budget(mut self, budget: Duration) -> Result<Self> {
        if budget.is_zero() || budget > MAX_CONFLICT_BUDGET {
            return Err(CatalogError::Validation {
                message: format!(
                    "conflict retry budget must be above zero and at most {} ms, got {} ms",
                    MAX_CONFLICT_BUDGET.as_millis(),
                    budget.as_millis()
                ),
            });
        }
        self.conflict_budget = Some(budget);
        Ok(self)
    }

    /// The wall-clock budget of the conflict retry loops.
    #[must_use]
    pub fn conflict_budget(&self) -> Duration {
        self.conflict_budget.unwrap_or(RETRY_BUDGET)
    }

    /// Resolves one exact root family, defaulting every unlisted root to legacy.
    #[must_use]
    pub fn resolve_root(&self, tenant_id: &str, root: &AuthorityRoot) -> CatalogAuthorityKind {
        self.exact
            .get(&(tenant_id.to_string(), root.clone()))
            .map_or(CatalogAuthorityKind::Legacy, |entry| entry.kind)
    }

    // Called only after ordinary authority construction validates the exact scope.
    // The lock covers selection/initialization, and no I/O. An incompatible backend
    // stays direct and cannot replace the first retained handle.
    fn reuse_read_cache(
        &self,
        root: &(String, AuthorityRoot),
        store: ControlMvpStateStore,
    ) -> ControlMvpStateStore {
        let Some(entry) = self.exact.get(root) else {
            return store.without_read_cache();
        };
        let store = store.without_read_cache();
        let mut retained = entry
            .read_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(cache) = retained.as_ref() {
            return store
                .clone()
                .with_read_cache(cache.clone())
                .unwrap_or(store);
        }
        // Only the cache configuration is fallible here; scope/constructor errors
        // have already propagated. An unfundable fixed share uses direct reads.
        let configured = store
            .clone()
            .with_read_cache_config(self.read_cache_config)
            .unwrap_or(store);
        *retained = configured.read_cache();
        configured
    }

    /// Returns per-root cache accounting for local qualification only.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    #[must_use]
    pub fn test_read_cache_statistics(&self) -> Vec<crate::ControlMvpReadCacheStatistics> {
        self.exact
            .values()
            .filter_map(|entry| {
                entry
                    .read_cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .as_ref()
                    .map(crate::ControlMvpReadCache::statistics)
            })
            .collect()
    }

    /// Resolves one exact workspace root, defaulting every unlisted root to legacy.
    #[must_use]
    pub fn resolve(&self, tenant_id: &str, workspace_id: &str) -> CatalogAuthorityKind {
        self.resolve_root(
            tenant_id,
            &AuthorityRoot::Workspace {
                workspace_id: workspace_id.to_string(),
            },
        )
    }

    fn control_continuation_key(&self, scope: &StateScope) -> Result<ScanContinuationKey> {
        if self.resolve_root(scope.tenant_id(), scope.root()) != CatalogAuthorityKind::ControlV1 {
            return Err(CatalogError::Validation {
                message: "control catalog authority requires an exact control/v1 root binding"
                    .to_string(),
            });
        }
        self.continuation_key
            .clone()
            .ok_or_else(|| CatalogError::InvariantViolation {
                message: "control/v1 root binding has no continuation key".to_string(),
            })
    }
}

fn validate_catalog_authority_root(tenant_id: &str, root: &AuthorityRoot) -> Result<()> {
    let scope = match root {
        AuthorityRoot::Workspace { workspace_id } => {
            StateScope::new(tenant_id, workspace_id, "catalog")
        }
        AuthorityRoot::Metastore { metastore_id } => {
            StateScope::metastore(tenant_id, metastore_id, "catalog")
        }
        _ => {
            return Err(CatalogError::Validation {
                message: "catalog authority bindings support only workspace and metastore roots"
                    .to_string(),
            });
        }
    };
    scope.validate()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CatalogRecordV1 {
    version: u32,
    id: String,
    name: String,
    description: Option<String>,
    properties: Option<BTreeMap<String, String>>,
    storage_root: Option<String>,
    created_at: i64,
    updated_at: i64,
    /// The owning principal: present exactly in version 2 records
    /// (ADR-045 section 4.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_principal_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SchemaRecordV1 {
    version: u32,
    id: String,
    catalog_id: String,
    name: String,
    description: Option<String>,
    properties: Option<BTreeMap<String, String>>,
    storage_root: Option<String>,
    created_at: i64,
    updated_at: i64,
    /// The owning principal: present exactly in version 2 records
    /// (ADR-045 section 4.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_principal_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TableRecordV1 {
    version: u32,
    id: String,
    schema_id: String,
    name: String,
    description: Option<String>,
    location: Option<String>,
    format: Option<String>,
    table_type: Option<String>,
    properties: Option<BTreeMap<String, String>>,
    created_at: i64,
    updated_at: i64,
    /// The owning principal: present exactly in version 2 records
    /// (ADR-045 section 4.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_principal_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ColumnRecordV1 {
    version: u32,
    id: String,
    table_id: String,
    name: String,
    data_type: String,
    is_nullable: bool,
    ordinal: i32,
    description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind", content = "value")]
enum MutationResponseV1 {
    Catalog(CatalogRecordV1),
    Schema(SchemaRecordV1),
    Table(TableRecordV1),
    Deleted,
    /// A table drop that names the stable ID of the table it dropped, so a
    /// keyed replay is authorized against that table and nothing else. It is a
    /// new format: only a bound receipt persists it (see [`old_format_response`]).
    TableDropped(String),
    /// A table drop with the stable IDs of its catalog and schema too, so that a
    /// keyed replay is authorized where the table was. It replaces `TableDropped` in
    /// new receipts.
    #[serde(rename_all = "camelCase")]
    TableDroppedFrom {
        catalog_id: String,
        schema_id: String,
        id: String,
    },
    /// A catalog drop with the stable ID of the catalog, for the same reason and
    /// in the same receipts.
    CatalogDropped(String),
    /// A schema drop with the stable IDs of the schema and of its catalog, for the
    /// same reason and in the same receipts.
    #[serde(rename_all = "camelCase")]
    SchemaDropped {
        catalog_id: String,
        id: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IdempotencyReceiptV1 {
    version: u32,
    operation_family: String,
    request_digest: String,
    response: MutationResponseV1,
    authority_manifest_id: String,
    logical_sequence: u64,
}

/// A bound `control/v1` idempotency receipt (ADR-045 section 7.1).
///
/// Written only after the scope's format-capability marker. It is a version 1
/// receipt plus the caller binding and the receipt lifetime. An older binary
/// cannot decode it and fails closed instead of replaying it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IdempotencyReceiptV3 {
    version: u32,
    operation_family: String,
    request_digest: String,
    response: MutationResponseV1,
    authority_manifest_id: String,
    logical_sequence: u64,
    /// The scope, principal, operation family and digest the receipt answers.
    binding: arco_core::ReplayBinding,
    /// The receipt's purge-eligibility hint: the request's `occurredAtMs`
    /// plus its audited lifetime, never less than
    /// [`CATALOG_RECEIPT_RETENTION_MS`].
    replayable_until_ms: i64,
}

/// A decoded format-9 receipt.
#[derive(Debug, Clone)]
enum StoredReceipt {
    /// Written before the scope's marker: no binding.
    Unbound(Box<IdempotencyReceiptV1>),
    /// Written after the marker: bound to its caller.
    Bound(Box<IdempotencyReceiptV3>),
}

impl StoredReceipt {
    fn request_digest(&self) -> &str {
        match self {
            Self::Unbound(receipt) => &receipt.request_digest,
            Self::Bound(receipt) => &receipt.request_digest,
        }
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        #[derive(Deserialize)]
        struct VersionProbe {
            version: u32,
        }
        let probe: VersionProbe = decode_json(bytes, "catalog idempotency receipt")?;
        match probe.version {
            RECORD_VERSION => Ok(Self::Unbound(Box::new(decode_json(
                bytes,
                "catalog idempotency receipt",
            )?))),
            BOUND_RECEIPT_VERSION => {
                let receipt: IdempotencyReceiptV3 =
                    decode_json(bytes, "bound catalog idempotency receipt")?;
                receipt
                    .binding
                    .validate()
                    .map_err(|error| CatalogError::InvariantViolation {
                        message: format!("invalid bound catalog receipt: {error}"),
                    })?;
                if receipt.binding.operation_family != receipt.operation_family
                    || receipt.binding.request_digest != receipt.request_digest
                {
                    return Err(CatalogError::InvariantViolation {
                        message: "bound catalog receipt binding does not match its request".into(),
                    });
                }
                Ok(Self::Bound(Box::new(receipt)))
            }
            version => Err(CatalogError::UnsupportedAuthorityFormat {
                message: format!("unsupported catalog idempotency receipt version {version}"),
            }),
        }
    }

    /// Replay admission (ADR-045 section 7.1). An unbound receipt replays as
    /// before. A bound receipt replays only for `request`, the binding the
    /// replaying request would write; `None` (no principal) never matches.
    /// Every mismatch is the same `idempotency_conflict`, so a mismatch never
    /// discloses whether the operation completed.
    fn replay(
        self,
        family: &str,
        digest: &str,
        request: Option<&arco_core::ReplayBinding>,
    ) -> Result<MutationResponseV1> {
        match self {
            Self::Unbound(receipt) => {
                if receipt.operation_family != family || receipt.request_digest != digest {
                    return Err(idempotency_conflict());
                }
                Ok(receipt.response)
            }
            Self::Bound(receipt) => {
                if receipt.operation_family != family
                    || receipt.request_digest != digest
                    || receipt.binding.admits(request).is_err()
                {
                    return Err(idempotency_conflict());
                }
                Ok(receipt.response)
            }
        }
    }
}

#[cfg(feature = "test-utils")]
pub(crate) fn validate_recovery_receipt(
    bytes: &[u8],
    binding: &arco_core::ReplayBinding,
    selected: &StateToken,
) -> Result<()> {
    let StoredReceipt::Bound(receipt) = StoredReceipt::decode(bytes)? else {
        return Err(idempotency_conflict());
    };
    if receipt.binding.admits(Some(binding)).is_err()
        || receipt.replayable_until_ms <= Utc::now().timestamp_millis()
        || receipt.logical_sequence == 0
        || receipt.logical_sequence > selected.logical_sequence()
        || receipt.authority_manifest_id.is_empty()
        || (receipt.logical_sequence == selected.logical_sequence()
            && receipt.authority_manifest_id != selected.authority_manifest_id())
    {
        return Err(idempotency_conflict());
    }
    response_catalog(receipt.response)?;
    Ok(())
}

#[cfg(feature = "test-utils")]
pub(crate) fn is_keyed_create_receipt(key: &[u8]) -> bool {
    let mut prefix = vec![IDEMPOTENCY_KEY_TAG];
    push_component(&mut prefix, b"create_catalog");
    key.strip_prefix(prefix.as_slice())
        .and_then(|suffix| suffix.strip_suffix(&[0, 0]))
        .is_some_and(|digest| {
            digest.len() == 64
                && digest
                    .iter()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
        })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CatalogAuditRecordV1 {
    version: u32,
    operation_id: String,
    operation_family: String,
    request_digest: String,
    actor: String,
    occurred_at_ms: i64,
    authority_manifest_id: String,
    logical_sequence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decision_audit: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedDecisionAudit {
    id: String,
    timestamp: DateTime<Utc>,
    kind: arco_core::audit::DecisionAuditKind,
    fields: arco_core::audit::DecisionAuditFields,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IdempotencyReceiptV2 {
    version: u32,
    operation_family: String,
    request_digest: String,
    response: MutationResponseV1,
    logical_commit_id: String,
    logical_sequence: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CatalogAuditRecordV2 {
    version: u32,
    operation_id: String,
    operation_family: String,
    request_digest: String,
    actor: String,
    occurred_at_ms: i64,
    logical_commit_id: String,
    logical_sequence: u64,
}

#[derive(Debug, Clone)]
struct FrozenMutation {
    operation_id: String,
    family: &'static str,
    digest: String,
    actor: String,
    occurred_at_ms: i64,
    receipt_key: Vec<u8>,
    request_id: Option<String>,
    decision_audit: Option<Box<arco_core::audit::DecisionAuditRecord>>,
    /// The verified caller (ADR-045 section 1.1).
    caller: Option<CatalogCaller>,
    /// Sink for the mutation's best-effort shadow records.
    decision_sink: Option<DecisionSink>,
    /// The catalog and schema that the mutation was authorized on. It is not in
    /// the digest: a receipt answers whatever the names lead to now.
    expected_path: Option<ObjectPath>,
    /// See [`WriteOptions::with_unattributed_receipts`].
    unattributed_receipts: bool,
    command: FrozenCommand,
}

/// A fully frozen synthetic authority-8 catalog mutation for cost fixtures.
///
/// This is deliberately test-only: production callers continue to use the
/// public catalog methods, which construct their command at request time.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Clone)]
pub struct PreparedBoundedCatalogMutation(FrozenMutation);

#[cfg(any(test, feature = "test-utils"))]
impl PreparedBoundedCatalogMutation {
    /// Returns the fixed logical operation ID recorded by the fixture.
    #[must_use]
    pub fn operation_id(&self) -> &str {
        &self.0.operation_id
    }

    /// Returns the fixed logical request digest recorded by the fixture.
    #[must_use]
    pub fn request_digest(&self) -> &str {
        &self.0.digest
    }

    /// Returns the fixed command timestamp recorded by the fixture.
    #[must_use]
    pub const fn occurred_at_ms(&self) -> i64 {
        self.0.occurred_at_ms
    }
}

/// Test-only catalog command shape whose IDs and request bytes are fixed before
/// a bounded cost request starts.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Clone)]
pub enum BoundedCatalogTestCommand {
    /// Creates one catalog with the supplied stable object ID.
    CreateCatalog {
        /// Stable catalog object ID.
        id: String,
        /// Catalog name.
        name: String,
    },
    /// Creates one schema with the supplied stable object ID.
    CreateSchema {
        /// Stable schema object ID.
        id: String,
        /// Parent catalog name.
        catalog: String,
        /// Schema name.
        name: String,
    },
    /// Registers one single-column table with supplied stable IDs.
    RegisterTable {
        /// Stable table object ID.
        id: String,
        /// Stable single-column object ID.
        column_id: String,
        /// Parent catalog name.
        catalog: String,
        /// Parent schema name.
        schema: String,
        /// Frozen table request.
        request: RegisterTableInSchemaRequest,
    },
    /// Patches one existing catalog.
    PatchCatalog {
        /// Existing catalog name.
        name: String,
        /// Frozen catalog patch.
        patch: CatalogPatch,
    },
    /// Renames one existing table.
    RenameTable {
        /// Parent catalog name.
        catalog: String,
        /// Parent schema name.
        schema: String,
        /// Existing table name.
        name: String,
        /// Replacement table name.
        new_name: String,
    },
    /// Drops one existing table.
    DropTable {
        /// Parent catalog name.
        catalog: String,
        /// Parent schema name.
        schema: String,
        /// Existing table name.
        name: String,
    },
}

#[cfg(any(test, feature = "test-utils"))]
impl BoundedCatalogTestCommand {
    fn family(&self) -> &'static str {
        match self {
            Self::CreateCatalog { .. } => "create_catalog",
            Self::CreateSchema { .. } => "create_schema",
            Self::RegisterTable { .. } => "register_table",
            Self::PatchCatalog { .. } => "patch_catalog",
            Self::RenameTable { .. } => "rename_table",
            Self::DropTable { .. } => "drop_table",
        }
    }

    fn into_frozen(self) -> FrozenCommand {
        match self {
            Self::CreateCatalog { id, name } => FrozenCommand::CreateCatalog {
                id,
                name,
                description: None,
                properties: None,
                storage_root: None,
            },
            Self::CreateSchema { id, catalog, name } => FrozenCommand::CreateSchema {
                id,
                catalog,
                name,
                description: None,
                properties: None,
                storage_root: None,
            },
            Self::RegisterTable {
                id,
                column_id,
                catalog,
                schema,
                request,
            } => FrozenCommand::RegisterTable {
                id,
                column_ids: vec![column_id],
                catalog,
                schema,
                request,
            },
            Self::PatchCatalog { name, patch } => FrozenCommand::PatchCatalog { name, patch },
            Self::RenameTable {
                catalog,
                schema,
                name,
                new_name,
            } => FrozenCommand::RenameTable {
                catalog,
                schema,
                name,
                new_name,
                expect: TableExpectation::Unchecked,
            },
            Self::DropTable {
                catalog,
                schema,
                name,
            } => FrozenCommand::DropTable {
                catalog,
                schema,
                name,
                expect: TableExpectation::Unchecked,
            },
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl ControlCatalogAuthority {
    /// Authenticates complete replay on the bound store to prime its read cache.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn test_prime_format9_replay(&self) -> Result<usize> {
        Ok(self.store.current_projection_outbox().await?.len())
    }

    /// Returns directory, certificate and block residency in the bound cache.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    #[must_use]
    pub fn test_format9_replay_residency(&self) -> Option<[usize; 3]> {
        self.store.read_cache().map(|cache| cache.test_residency())
    }

    /// Prepares an exact synthetic authority-8 command before cost measurement.
    ///
    /// # Errors
    ///
    /// Returns validation errors from the ordinary catalog command freezer, or
    /// rejects an authority without an injected V2 notifier.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "the freezer consumes the request options into immutable command identity"
    )]
    pub fn prepare_synthetic_bounded_command(
        &self,
        command: BoundedCatalogTestCommand,
        options: WriteOptions,
    ) -> Result<PreparedBoundedCatalogMutation> {
        if self.projection_notifier_v2.is_none() {
            return Err(CatalogError::UnsupportedAuthorityFormat {
                message: "prepared V2 catalog command requires synthetic bounded authority".into(),
            });
        }
        let family = command.family();
        Ok(PreparedBoundedCatalogMutation(freeze_mutation(
            family,
            &command.clone().into_frozen(),
            options,
        )?))
    }

    /// Executes one previously prepared synthetic authority-8 catalog command.
    ///
    /// # Errors
    ///
    /// Returns the normal catalog execution and bounded-publication errors.
    pub async fn execute_prepared_synthetic_bounded_command(
        &self,
        command: PreparedBoundedCatalogMutation,
    ) -> Result<()> {
        self.execute_v2(command.0).await.map(|_| ())
    }

    /// Replaces the synthetic authority's empty read cache for one cost mode.
    ///
    /// # Errors
    ///
    /// Returns cache-capacity validation errors.
    pub fn with_synthetic_bounded_read_cache(
        mut self,
        config: Option<crate::state_store::ControlMvpReadCacheConfig>,
    ) -> Result<Self> {
        self.store = match config {
            Some(config) => self.store.with_read_cache_config(config)?,
            None => self.store.without_read_cache(),
        };
        Ok(self)
    }

    /// Returns the synthetic authority's independent cache ownership snapshot.
    #[must_use]
    pub fn synthetic_bounded_read_cache_statistics(
        &self,
    ) -> Option<crate::state_store::ControlMvpReadCacheStatistics> {
        self.store.read_cache().map(|cache| cache.statistics())
    }
}

#[derive(Debug, Clone)]
enum FrozenCommand {
    CreateCatalog {
        id: String,
        name: String,
        description: Option<String>,
        properties: Option<BTreeMap<String, String>>,
        storage_root: Option<String>,
    },
    PatchCatalog {
        name: String,
        patch: CatalogPatch,
    },
    DeleteCatalog {
        name: String,
        force: bool,
    },
    CreateSchema {
        id: String,
        catalog: String,
        name: String,
        description: Option<String>,
        properties: Option<BTreeMap<String, String>>,
        storage_root: Option<String>,
    },
    PatchSchema {
        catalog: String,
        name: String,
        patch: SchemaPatch,
    },
    DeleteSchema {
        catalog: String,
        name: String,
        force: bool,
    },
    RegisterTable {
        id: String,
        column_ids: Vec<String>,
        catalog: String,
        schema: String,
        request: RegisterTableInSchemaRequest,
    },
    UpdateTable {
        catalog: String,
        schema: String,
        name: String,
        patch: TablePatch,
        /// The live table precondition. A required format also binds the receipt.
        expect: TableExpectation,
    },
    RenameTable {
        catalog: String,
        schema: String,
        name: String,
        new_name: String,
        /// The live table precondition, which is not part of the receipt digest.
        expect: TableExpectation,
    },
    DropTable {
        catalog: String,
        schema: String,
        name: String,
        /// The live table precondition. A required format also binds the receipt.
        expect: TableExpectation,
    },
}

/// Receipt identity and caller binding of a local qualification create.
#[cfg(feature = "test-utils")]
pub struct InlineCatalogCreate<'a> {
    /// The exact key used by the authority to look up the receipt.
    pub receipt_key: &'a [u8],
    /// The authority's admitted scope, principal and canonical request digest.
    pub binding: Option<&'a arco_core::ReplayBinding>,
}

/// Local qualification seam for opening a pinned catalog cut on the normal create/read path.
#[cfg(feature = "test-utils")]
#[async_trait::async_trait]
pub trait InlineCatalogFixture: Send + Sync {
    /// Hydrates the selected cut and, for a create, may return a single-use publisher.
    ///
    /// # Errors
    /// Returns an error for an unsupported cut or a failed pin.
    async fn open(
        &self,
        storage: &ScopedStorage,
        create: Option<InlineCatalogCreate<'_>>,
    ) -> Result<(ScopedStorage, Option<Box<dyn InlineCatalogPublication>>)>;
}

/// Single-use publication right for one privately rendered create.
#[cfg(feature = "test-utils")]
#[async_trait::async_trait]
pub trait InlineCatalogPublication: Send + Sync {
    /// Conditionally publishes the rendered cut before notification or acknowledgement.
    ///
    /// # Errors
    /// Returns a conflict on a definite conditional miss or ambiguity on a lost response.
    async fn publish(self: Box<Self>) -> Result<()>;
}

/// `control/v1` implementation of catalog authority for one exact root.
#[derive(Clone)]
pub struct ControlCatalogAuthority {
    store: ControlMvpStateStore,
    #[cfg(feature = "test-utils")]
    inline_fixture: Option<Arc<dyn InlineCatalogFixture>>,
    authority_scope: arco_core::AuthorityScope,
    /// The authority root's storage, for the format-capability marker.
    storage: ScopedStorage,
    /// The scope's active marker, once observed. A marker is forward-only, so
    /// an observed marker stays active; absence is re-read on every write.
    active_format_marker: Arc<std::sync::OnceLock<Box<FormatCapabilityMarkerV1>>>,
    receipt_lifetime: ReceiptLifetime,
    continuation_key: ScanContinuationKey,
    projection_notifier: Arc<dyn CatalogProjectionNotifier>,
    projection_notifier_v2: Option<Arc<dyn CatalogProjectionNotifierV2>>,
    class_b_enabled: bool,
    /// Wall-clock budget of this authority's conflict retry loops.
    conflict_budget: Duration,
}

/// Object prefix of the `system.catalog.audit` projection, relative to an
/// exact catalog authority root.
///
/// The catalog projection materializer writes immutable single-row Parquet
/// files beneath it (see [`catalog_audit_artifact_path`]). Every acknowledged
/// intent has exactly one file here, and so does every acknowledged restore
/// notice (at `dt=YYYY-MM-DD/{result_logical_sequence:020}-restore-{restore_id}-{attempt}-{domain}.parquet`,
/// the notice record id with each `:` replaced by `-`; see
/// [`CatalogProjectionMaterializer`]). Each file is written before the
/// acknowledgement and kept until
/// [`CatalogProjectionMaterializer::expire_audit_partitions`] deletes its day
/// partition (after [`CATALOG_AUDIT_RETENTION_DAYS`] by default). A
/// quarantined intent or notice may or may not have one (for example, one
/// quarantined for a divergent snapshot manifest after its audit file
/// landed); a present file still describes a committed mutation or restore.
/// The files are not listed in any snapshot manifest.
pub const CATALOG_AUDIT_PROJECTION_PREFIX: &str = "control/v1/projections/catalog-audit/";

/// Default retention of `system.catalog.audit` day partitions, in days.
///
/// [`CatalogProjectionMaterializer::expire_audit_partitions`] deletes the
/// partition of day `D` once `D` is strictly before the UTC date
/// `retention_days` days before the sweep's clock. With this default a
/// partition is kept through day `D + 400` and deleted by the first sweep on
/// day `D + 401` or later. The scheduled control-store worker sweeps with this
/// value unless its deployment configures another.
pub const CATALOG_AUDIT_RETENTION_DAYS: u32 = 400;

/// Objects one audit retention listing page returns, at most.
const AUDIT_RETENTION_PAGE_LIMIT: usize = 1000;

/// What one [`CatalogProjectionMaterializer::expire_audit_partitions`] call
/// did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuditRetentionReport {
    /// Distinct partitions the call visited: every expired partition it
    /// reached, the first retained day partition (which ends the walk through
    /// the day partitions), and every unrecognized partition it reached.
    pub partitions_examined: u64,
    /// Of the examined partitions, the unrecognized ones: directories whose
    /// name is not a well-formed day, and loose objects directly under the
    /// prefix (each its own partition). They are never deleted, and each is
    /// logged at warn once per call.
    pub partitions_unrecognized: u64,
    /// Visited partitions with at least one object deleted by this call.
    pub partitions_expired: u64,
    /// Objects this call deleted; never more than its budget.
    pub objects_deleted: u64,
    /// Listed sizes of the deleted objects, in bytes.
    pub bytes_reclaimed: u64,
    /// The deletion budget ran out while expired objects remained: the call
    /// found another expired object after its last permitted deletion. The
    /// next call continues with it.
    pub truncated: bool,
}

/// Where a listed object sits beneath [`CATALOG_AUDIT_PROJECTION_PREFIX`],
/// judged by its first path segment.
enum AuditPartition<'a> {
    /// A well-formed day partition directory, `dt=YYYY-MM-DD/`.
    Day {
        /// The directory segment, trailing `/` included.
        segment: &'a str,
        /// The partition's UTC day.
        day: NaiveDate,
    },
    /// A directory whose name is not a well-formed day. Never deleted.
    UnrecognizedDirectory {
        /// The directory segment, trailing `/` included.
        segment: &'a str,
        /// The directory name, without the trailing `/`.
        name: &'a str,
    },
    /// An object directly under the prefix, its own partition. Never
    /// deleted.
    Loose {
        /// The object name.
        segment: &'a str,
    },
}

impl<'a> AuditPartition<'a> {
    /// Classifies a path relative to [`CATALOG_AUDIT_PROJECTION_PREFIX`].
    fn of(relative: &'a str) -> Self {
        let segment = relative.split_inclusive('/').next().unwrap_or(relative);
        let Some(name) = segment.strip_suffix('/') else {
            return Self::Loose { segment };
        };
        audit_partition_day(name).map_or(Self::UnrecognizedDirectory { segment, name }, |day| {
            Self::Day { segment, day }
        })
    }

    /// The first path segment, which identifies the partition: a directory's
    /// segment keeps its trailing `/`, so a loose object never shares a
    /// directory's identity.
    const fn segment(&self) -> &'a str {
        match self {
            Self::Day { segment, .. }
            | Self::UnrecognizedDirectory { segment, .. }
            | Self::Loose { segment } => segment,
        }
    }
}

/// The day of a partition directory name, only in exactly the form
/// [`catalog_audit_partition`] writes: `dt=` and a canonical existing
/// `YYYY-MM-DD` with a four-digit year, any date in `0000-01-01..=9999-12-31`.
/// Years before 1970 are never written, but such a partition would be
/// treated as expired. Accepted names are fixed-width and have a digit after
/// `dt=`, so they sort chronologically and all sort before
/// [`cursor_past_day_partitions`].
fn audit_partition_day(name: &str) -> Option<NaiveDate> {
    let text = name.strip_prefix("dt=")?;
    if text.len() != 10 {
        return None;
    }
    let day = NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()?;
    (day.format("%Y-%m-%d").to_string() == text).then_some(day)
}

/// The listing cursor past every well-formed day partition:
/// `{CATALOG_AUDIT_PROJECTION_PREFIX}dt=:`.
///
/// Every day partition name [`audit_partition_day`] accepts is `dt=` and a
/// digit, and `:` (0x3A) directly follows `9` (0x39), so every object of every
/// day partition sorts before this cursor, and every name after `dt=` that
/// starts with a later character sorts after it. `start_after` is exclusive,
/// so an object named exactly `dt=:` is also skipped; it is unrecognized and
/// never deleted.
fn cursor_past_day_partitions() -> String {
    format!("{CATALOG_AUDIT_PROJECTION_PREFIX}dt=:")
}

/// The listing cursor past every object of the directory `name/` beneath
/// [`CATALOG_AUDIT_PROJECTION_PREFIX`]: `{prefix}{name}0`, where `name` has no
/// trailing `/`.
///
/// `/` (0x2F) and `0` (0x30) are adjacent, so every `{name}/…` path sorts
/// before this cursor and no other path sorts between the directory and it.
/// `start_after` is exclusive, so an object named exactly `{name}0` is also
/// skipped; it has no `/`, so it is an unrecognized loose object, never
/// deleted.
fn cursor_past_directory(name: &str) -> String {
    format!("{CATALOG_AUDIT_PROJECTION_PREFIX}{name}0")
}

/// Names what the audit sweep was doing in a storage or validation error,
/// keeping the error's variant so callers classify it unchanged.
fn audit_sweep_error(error: arco_core::Error, action: impl FnOnce() -> String) -> CatalogError {
    match CatalogError::from(error) {
        CatalogError::Storage { message } => CatalogError::Storage {
            message: format!("catalog audit retention could not {}: {message}", action()),
        },
        CatalogError::Validation { message } => CatalogError::Validation {
            message: format!("catalog audit retention could not {}: {message}", action()),
        },
        other => other,
    }
}

/// Bookkeeping of one audit retention call.
struct AuditRetentionTally {
    report: AuditRetentionReport,
    /// Segment of the partition being visited. A partition's objects share
    /// its segment as a path prefix, so they are contiguous in path order.
    partition: Option<String>,
    /// Whether this call deleted an object of the partition being visited.
    partition_expired: bool,
    /// Deletions left in this call's budget.
    budget: usize,
}

impl AuditRetentionTally {
    fn new(budget: usize) -> Self {
        Self {
            report: AuditRetentionReport::default(),
            partition: None,
            partition_expired: false,
            budget,
        }
    }

    /// Whether the call's deletion budget is spent.
    const fn exhausted(&self) -> bool {
        self.budget == 0
    }

    /// Counts a partition the first time the walk reaches it, and warns about
    /// an unrecognized one.
    fn visit(&mut self, partition: &AuditPartition<'_>) {
        let segment = partition.segment();
        if self.partition.as_deref() == Some(segment) {
            return;
        }
        self.report.partitions_examined += 1;
        self.partition = Some(segment.to_owned());
        self.partition_expired = false;
        if !matches!(partition, AuditPartition::Day { .. }) {
            self.report.partitions_unrecognized += 1;
            warn!(
                prefix = CATALOG_AUDIT_PROJECTION_PREFIX,
                partition = segment,
                "catalog audit retention skipped an unrecognized partition; it is never deleted"
            );
        }
    }

    /// Records one deletion from the partition being visited.
    fn deleted(&mut self, bytes: u64) {
        self.budget = self.budget.saturating_sub(1);
        self.report.objects_deleted += 1;
        self.report.bytes_reclaimed = self.report.bytes_reclaimed.saturating_add(bytes);
        if !self.partition_expired {
            self.partition_expired = true;
            self.report.partitions_expired += 1;
        }
    }

    /// The report of a walk that finished within its budget.
    fn finish(self) -> AuditRetentionReport {
        self.report
    }

    /// The report of a walk that found an expired object with no budget left.
    fn truncated(self) -> AuditRetentionReport {
        AuditRetentionReport {
            truncated: true,
            ..self.report
        }
    }
}

/// The last millisecond whose UTC date has a four-digit year,
/// 9999-12-31T23:59:59.999Z. Bounding partitions to four-digit years keeps
/// their lexicographic order chronological.
const LAST_AUDIT_PARTITION_MS: i64 = 253_402_300_799_999;

/// Returns the day partition, `dt=YYYY-MM-DD/`, of an audit record that
/// occurred at `occurred_at_ms` milliseconds since the Unix epoch.
///
/// The day is the UTC calendar day, so partition names sort chronologically.
///
/// # Errors
///
/// Returns a validation error when `occurred_at_ms` lies before the Unix
/// epoch or after the last millisecond of the year 9999 (UTC).
pub fn catalog_audit_partition(occurred_at_ms: i64) -> Result<String> {
    let day = if (0..=LAST_AUDIT_PARTITION_MS).contains(&occurred_at_ms) {
        DateTime::from_timestamp_millis(occurred_at_ms)
    } else {
        None
    };
    let day = day.ok_or_else(|| CatalogError::Validation {
        message: format!(
            "catalog audit occurrence {occurred_at_ms} ms has no day partition between 1970-01-01 and 9999-12-31 UTC"
        ),
    })?;
    Ok(format!("dt={}/", day.format("%Y-%m-%d")))
}

/// Returns the `system.catalog.audit` artifact path of one committed catalog
/// projection intent.
///
/// The path is relative to the catalog authority root:
/// `control/v1/projections/catalog-audit/dt=YYYY-MM-DD/{source_logical_sequence:020}-{intent_id}.parquet`.
///
/// The day is the UTC day of the audit record's `occurredAtMs` (see
/// [`catalog_audit_partition`]). The file name pairs the intent's source
/// logical sequence with its id because keyed operation ids are
/// deterministic and recur once their idempotency receipt is purged and the
/// request re-executes: the audit identity is `(operation_id,
/// logical_sequence)`. Intent ids are validated path-safe components (no
/// `/`, `\`, `%`, dot segments, or control characters), so the file never
/// leaves its partition. Every `:` of the id becomes `-` in the file name
/// (catalog intent ids, `op-…`, contain none), so Hadoop-style path readers,
/// which reject `:` in a file name, can read every audit file.
///
/// # Errors
///
/// Returns a validation error unless the payload decodes as the catalog audit
/// record of this intent (a version-1 record with operation id = intent id,
/// logical sequence = source sequence, authority manifest id = source
/// manifest id), or when the record's occurrence has no day partition.
pub fn catalog_audit_artifact_path(intent: &ProjectionIntentV1) -> Result<String> {
    audit_artifact_path(&catalog_audit_row(intent)?)
}

/// Decodes the audit row an intent's payload carries; see
/// [`decode_catalog_audit_row`].
fn catalog_audit_row(intent: &ProjectionIntentV1) -> Result<CatalogAuditRow> {
    decode_catalog_audit_row(
        intent.payload(),
        intent.intent_id(),
        intent.source_logical_sequence(),
        intent.source_authority_manifest_id(),
    )
}

/// The artifact path of an audit row:
/// `dt=<day of occurred_at_ms>/{logical_sequence:020}-{file id}.parquet`
/// beneath [`CATALOG_AUDIT_PROJECTION_PREFIX`].
///
/// An intent's row comes from [`decode_catalog_audit_row`], which checks its
/// operation id and logical sequence against the intent; a restore's row
/// comes from [`restore_audit_row`] over an authenticated restore notice,
/// whose operation id is the notice record id
/// `restore:{restore_id}:{attempt}:{domain}`. The file id is the operation id
/// with every `:` replaced by `-`, because Hadoop-style path readers reject
/// `:` in a file name; the row keeps the exact operation id. Names stay unique
/// per logical sequence: catalog intent ids (`op-…`) contain no `:`, and a
/// restore commit carries no intent.
fn audit_artifact_path(row: &CatalogAuditRow) -> Result<String> {
    Ok(format!(
        "{CATALOG_AUDIT_PROJECTION_PREFIX}{}{:020}-{}.parquet",
        catalog_audit_partition(row.occurred_at_ms)?,
        row.logical_sequence,
        row.operation_id.replace(':', "-")
    ))
}

/// Decodes a V1 catalog projection intent's payload into its audit row and
/// requires the record to belong to the intent that carries it.
///
/// Only the production `CatalogAuditRecordV1` shape is accepted. Bounded
/// `CatalogAuditRecordV2` records ride only `ProjectionIntentV2` envelopes on
/// format-8 roots, which refuse V1 outbox staging and reads, so a V2 record
/// inside a V1 envelope is malformed. Every failure is a validation error,
/// which the materializer quarantines instead of retrying forever.
fn decode_catalog_audit_row(
    payload: &[u8],
    intent_id: &str,
    source_logical_sequence: u64,
    source_authority_manifest_id: &str,
) -> Result<CatalogAuditRow> {
    let record = serde_json::from_slice::<CatalogAuditRecordV1>(payload).map_err(|error| {
        CatalogError::Validation {
            message: format!(
                "catalog projection intent payload is not a catalog audit record: {error}"
            ),
        }
    })?;
    if (record.version != RECORD_VERSION || record.decision_audit.is_some())
        && (record.version != 2 || record.decision_audit.is_none())
    {
        return Err(CatalogError::Validation {
            message: format!(
                "catalog audit record version {} is unsupported",
                record.version
            ),
        });
    }
    if record.operation_id != intent_id {
        return Err(CatalogError::Validation {
            message: format!(
                "catalog audit record names operation {} but rides projection intent {intent_id}",
                record.operation_id
            ),
        });
    }
    if record.logical_sequence != source_logical_sequence {
        return Err(CatalogError::Validation {
            message: format!(
                "catalog audit record names logical sequence {} but its intent was committed at {source_logical_sequence}",
                record.logical_sequence
            ),
        });
    }
    if record.authority_manifest_id != source_authority_manifest_id {
        return Err(CatalogError::Validation {
            message: format!(
                "catalog audit record names authority manifest {} but its intent was committed by {source_authority_manifest_id}",
                record.authority_manifest_id
            ),
        });
    }
    Ok(CatalogAuditRow {
        record_version: record.version,
        operation_id: record.operation_id,
        operation_family: record.operation_family,
        request_digest: record.request_digest,
        actor: record.actor,
        occurred_at_ms: record.occurred_at_ms,
        logical_sequence: record.logical_sequence,
        authority_manifest_id: Some(record.authority_manifest_id),
        logical_commit_id: None,
    })
}

/// Restart-safe anti-entropy worker for catalog Parquet projections.
///
/// For every catalog projection intent it materializes, it publishes the
/// catalog snapshot under `control/v1/projections/catalog-parquet/` and the
/// intent's audit record under [`CATALOG_AUDIT_PROJECTION_PREFIX`], and only
/// then acknowledges the intent. [`Self::expire_audit_partitions`] ages those
/// audit records out by day partition.
///
/// # Restore notices
///
/// A catalog restore commits one outbox record that is not a projection
/// intent: its restore notice (record id `restore:{restore_id}:{attempt}:{domain}`).
/// The worker recognises any record whose id starts with `restore:` before
/// decoding an intent, authenticates it with
/// [`ControlMvpStateStore::resolve_restore_notice_source`], and materializes
/// it like a mutation: the restored catalog state as the snapshot at the
/// restore's result sequence and manifest, then one audit row for the restore
/// (operation id = the notice record id, family `restore_domain`, request
/// digest = SHA-256 hex of the notice payload, actor `restore`, occurrence =
/// the result manifest's `committed_at_ms`), then the snapshot manifest; the
/// notice is acknowledged after that and trimmed like an intent.
///
/// The audit file is named after the notice record id with each `:`
/// replaced by `-`; the row keeps the exact record id.
///
/// Failures of a `restore:` record are settled like those of an intent:
///
/// - Authentication errors that are retryable (`Storage`, `CasFailed`,
///   `MaintenanceBackpressure`, `AmbiguousAuthorityOutcome`; an unreadable or
///   missing manifest on the ancestry path or a missing restore transaction
///   is ambiguous) record a retryable failure and leave the notice pending;
///   every other authentication error (a malformed notice, or one the
///   authenticated lineage refutes) quarantines it `INVALID_RESTORE_NOTICE`.
/// - Once authenticated, the notice shares the intents' publication path: the
///   same errors are retried, and every other publication error (for example
///   a divergent existing artifact) quarantines it
///   `INCOMPATIBLE_PROJECTION_INTENT`.
///
/// A `restore:` record that already carries a terminal disposition (any
/// code) is reported quarantined again without being authenticated or
/// published; in particular, notices quarantined `INVALID_PROJECTION_INTENT`
/// before restores were materialized stay quarantined. This worker never
/// revisits a terminal disposition.
pub struct CatalogProjectionMaterializer {
    storage: ScopedStorage,
    source: ControlMvpStateStore,
    status: ProjectionOutboxAckWriter,
    explicit_epoch: Option<u64>,
}

impl CatalogProjectionMaterializer {
    /// Creates a materializer for the exact scoped catalog authority root.
    ///
    /// # Errors
    ///
    /// Returns scope or state-store construction errors.
    pub fn new(storage: ScopedStorage) -> Result<Self> {
        let source_scope = StateScope::from_authority_scope(storage.scope(), "catalog")?;
        let ack_scope =
            StateScope::from_authority_scope(storage.scope(), PROJECTION_OUTBOX_ACK_DOMAIN)?;
        Ok(Self {
            source: ControlMvpStateStore::new(storage.clone(), source_scope)?,
            status: ProjectionOutboxAckWriter::new(storage.clone(), ack_scope)?,
            storage,
            explicit_epoch: None,
        })
    }

    /// Pins source/ack maintenance commits to an explicit published epoch.
    ///
    /// # Errors
    ///
    /// Returns validation errors for unsupported epochs.
    pub fn with_writer_epoch(mut self, writer_epoch: u64) -> Result<Self> {
        self.status = self.status.with_writer_epoch(writer_epoch)?;
        self.explicit_epoch = Some(writer_epoch);
        Ok(self)
    }

    /// Runs one anti-entropy drain. Each pending intent is materialized and
    /// durably marked successful before the generic worker acknowledges it.
    ///
    /// # Errors
    ///
    /// Returns materialization, status, acknowledgement, or authority errors.
    pub async fn drain_once(&self) -> Result<ProjectionOutboxDrainReport> {
        self.outbox_worker()?.drain_fixed_consumer(self).await
    }

    /// Trims the catalog outbox records this materializer's consumer has
    /// acknowledged, through the fixed-consumer path: an exact-incarnation
    /// trim at the fixed identity that writes no binding metadata to the
    /// catalog root (a generic trim's binding would make every later
    /// [`Self::drain_once`] refuse the root). Intended for the scheduled
    /// control-store worker after its drain; the operator endpoint keeps
    /// refusing catalog trims.
    ///
    /// # Errors
    ///
    /// Returns storage or CAS errors, or an invariant violation when the
    /// catalog root carries generic binding metadata.
    pub async fn trim_once(&self) -> Result<ProjectionOutboxTrimReport> {
        self.outbox_worker()?.trim_fixed_consumer().await
    }

    /// The fixed catalog consumer's outbox worker, pinned to the explicit
    /// epoch when one was configured.
    fn outbox_worker(&self) -> Result<ProjectionOutboxWorker> {
        let worker = ProjectionOutboxWorker::new(
            self.storage.clone(),
            "catalog",
            CATALOG_PARQUET_PROJECTION_CONSUMER_ID,
        )?;
        match self.explicit_epoch {
            Some(epoch) => worker.with_writer_epoch(epoch),
            None => Ok(worker),
        }
    }

    /// Reads durable materialization status.
    ///
    /// # Errors
    ///
    /// Returns storage or corrupt-record errors.
    pub async fn status(&self) -> Result<Option<ProjectionMaterializationStatus>> {
        self.status
            .projection_status(CATALOG_PARQUET_PROJECTION_CONSUMER_ID)
            .await
    }

    /// Deletes the `system.catalog.audit` day partitions older than
    /// `retention_days`, at most `max_objects` objects per call.
    ///
    /// A partition `dt=D/` is expired when `D` is strictly before the cutoff
    /// day, the UTC date `retention_days` days before `now`: a partition
    /// exactly `retention_days` days old is kept, and since `retention_days`
    /// is at least one, today's partition is never deleted. The cutoff is a
    /// date, so every instant of one UTC day yields the same cutoff.
    ///
    /// The call walks [`CATALOG_AUDIT_PROJECTION_PREFIX`] in path order in
    /// bounded pages (at most `min(max_objects, 1000)` objects each) and
    /// deletes the objects of expired partitions. Well-formed day partition
    /// names sort chronologically, so the first object of a retained day
    /// partition ends the walk through the day partitions: every later one is
    /// at least as new. The walk then resumes past all of them (their names
    /// start `dt=` and a digit, so they sort before `dt=:`) and lists no other
    /// retained day partition.
    ///
    /// Every other name beneath the prefix is unrecognized and never deleted:
    /// a directory whose name is not a canonical existing day (for example
    /// `dt=not-a-date/`), or a loose object directly under the prefix (even a
    /// day-like name such as `dt=2026-01-01` without a `/`). The walk logs it
    /// at warn once per call, counts it as examined and unrecognized, and
    /// continues past it: after the first object of an unrecognized directory
    /// the listing resumes past the whole directory, so such a directory
    /// costs one visit however many objects it holds, and one sorting before
    /// the day partitions does not stop the sweep. Unrecognized names that
    /// sort among the day partitions after the first retained one are
    /// skipped with them. Nothing outside the prefix is listed or deleted,
    /// and an empty prefix yields a default report.
    ///
    /// Objects are deleted one at a time in path order, so an interrupted or
    /// truncated call leaves only the newest expired objects, and the next
    /// call resumes with the oldest survivor. When the budget is spent the
    /// walk looks for one more expired object: finding one sets
    /// [`AuditRetentionReport::truncated`]; reaching a retained day partition
    /// or the end of the listing leaves it unset.
    ///
    /// # Redelivery
    ///
    /// The sweep does not coordinate with [`Self::drain_once`]. A redelivered
    /// intent whose partition has already expired rewrites its audit file (the
    /// does-not-exist put succeeds), and the next sweep deletes it again. If a
    /// sweep deletes the file after a redelivered intent's does-not-exist put
    /// failed and before the materializer reads the existing bytes back, the
    /// read reports `NotFound`, which is not retryable, so the intent is
    /// quarantined as incompatible. Both need an intent that stayed
    /// unacknowledged, or was redelivered, for more than `retention_days`
    /// after it occurred; that edge is accepted.
    ///
    /// # Errors
    ///
    /// Returns a validation error when `retention_days` or `max_objects` is
    /// zero. Storage errors from listing or deleting stay storage errors and
    /// name the listing cursor or the object; objects deleted before an error
    /// stay deleted.
    pub async fn expire_audit_partitions(
        &self,
        now: DateTime<Utc>,
        retention_days: u32,
        max_objects: usize,
    ) -> Result<AuditRetentionReport> {
        if retention_days == 0 || max_objects == 0 {
            return Err(CatalogError::Validation {
                message: format!(
                    "catalog audit retention needs at least one day and one object per call, got {retention_days} days and {max_objects} objects"
                ),
            });
        }
        // `None` when the cutoff predates the calendar: nothing is old enough.
        let cutoff = now
            .date_naive()
            .checked_sub_days(Days::new(u64::from(retention_days)));
        let page_limit = max_objects.min(AUDIT_RETENTION_PAGE_LIMIT);
        let mut tally = AuditRetentionTally::new(max_objects);
        let mut cursor: Option<String> = None;
        loop {
            let page = self
                .storage
                .list_page_meta(
                    CATALOG_AUDIT_PROJECTION_PREFIX,
                    cursor.as_deref(),
                    page_limit,
                )
                .await
                .map_err(|error| {
                    audit_sweep_error(error, || {
                        format!(
                            "list {CATALOG_AUDIT_PROJECTION_PREFIX} after {}",
                            cursor.as_deref().unwrap_or("the start")
                        )
                    })
                })?;
            let mut next = page.next_start_after;
            for object in page.objects {
                let path = object.path.as_str();
                let relative = path
                    .strip_prefix(CATALOG_AUDIT_PROJECTION_PREFIX)
                    .ok_or_else(|| CatalogError::InvariantViolation {
                        message: format!(
                            "catalog audit retention listed {path} outside {CATALOG_AUDIT_PROJECTION_PREFIX}"
                        ),
                    })?;
                let partition = AuditPartition::of(relative);
                tally.visit(&partition);
                let skip_to = match partition {
                    AuditPartition::Loose { .. } => None,
                    AuditPartition::UnrecognizedDirectory { name, .. } => {
                        Some(cursor_past_directory(name))
                    }
                    AuditPartition::Day { day, .. }
                        if cutoff.is_some_and(|cutoff| day < cutoff) =>
                    {
                        if tally.exhausted() {
                            return Ok(tally.truncated());
                        }
                        self.storage.delete(path).await.map_err(|error| {
                            audit_sweep_error(error, || format!("delete {path}"))
                        })?;
                        tally.deleted(object.size);
                        None
                    }
                    // Retained, and so is every later day partition.
                    AuditPartition::Day { .. } => Some(cursor_past_day_partitions()),
                };
                if let Some(skip_to) = skip_to {
                    debug_assert!(
                        path < skip_to.as_str(),
                        "the audit retention cursor {skip_to} must advance past {path}"
                    );
                    next = Some(skip_to);
                    break;
                }
            }
            match next {
                Some(start_after) => cursor = Some(start_after),
                None => return Ok(tally.finish()),
            }
        }
    }

    /// Materializes one V1 catalog projection intent: the catalog state at the
    /// intent's source manifest and the audit record its payload carries.
    async fn materialize(
        &self,
        intent: &ProjectionIntentV1,
        record: &ControlMvpProjectionOutboxRecord,
    ) -> Result<String> {
        if intent.projection_kind() != CATALOG_PARQUET_PROJECTION_CONSUMER_ID
            || intent.source_scope().domain() != "catalog"
        {
            return Err(CatalogError::Validation {
                message: "catalog materializer received an incompatible projection intent"
                    .to_string(),
            });
        }
        // A payload that is not this intent's audit record is a validation
        // error, quarantined without leaving snapshot files behind.
        let audit_row = catalog_audit_row(intent)?;
        let audit: CatalogAuditRecordV1 =
            serde_json::from_slice(intent.payload()).map_err(|error| CatalogError::Validation {
                message: format!("invalid catalog audit payload: {error}"),
            })?;
        if let Some(decision) = &audit.decision_audit {
            let decision: PersistedDecisionAudit = serde_json::from_value(decision.clone())
                .map_err(|error| CatalogError::Validation {
                    message: format!("invalid decision audit: {error}"),
                })?;
            if decision.kind != arco_core::audit::DecisionAuditKind::Allow
                || decision.fields.principal != audit.actor
                || !decision_operation_matches(&audit.operation_family, &decision.fields.operation)
                || decision
                    .fields
                    .scope
                    .authority_scope()
                    .map_err(CatalogError::from)?
                    != *self.storage.scope()
                || decision.id.parse::<Ulid>().is_err()
            {
                return Err(CatalogError::Validation {
                    message: "atomic decision audit does not match catalog mutation".into(),
                });
            }
            let token = self
                .source
                .resolve_projection_source(record, intent)
                .await?;
            let path = format!("decision-audit/v1/records/{}.json", decision.id);
            let bytes = encode_json(&[decision], "decision audit batch")?;
            match self
                .storage
                .put(&path, bytes.clone(), WritePrecondition::DoesNotExist)
                .await?
            {
                WriteResult::Success { .. } => {}
                WriteResult::PreconditionFailed { .. }
                    if self.storage.get(&path).await? == bytes => {}
                WriteResult::PreconditionFailed { .. } => {
                    metrics::counter!("arco_decision_audit_collisions_total").increment(1);
                    metrics::gauge!("arco_decision_audit_degraded").set(1.0);
                    return Err(CatalogError::Validation {
                        message: "audit record ID collision".into(),
                    });
                }
            }
            return self
                .publish_projection(std::future::ready(Ok(token)), &audit_row)
                .await;
        }
        self.publish_projection(
            self.source.resolve_projection_source(record, intent),
            &audit_row,
        )
        .await
    }

    /// Materializes one authenticated restore notice: the restored catalog
    /// state at the restore's result manifest and the restore's audit row
    /// (see [`restore_audit_row`]).
    async fn materialize_restore(
        &self,
        record: &ControlMvpProjectionOutboxRecord,
        restore: &ControlMvpResolvedRestoreNotice,
    ) -> Result<String> {
        let audit_row = restore_audit_row(record, restore);
        self.publish_projection(std::future::ready(Ok(restore.token().clone())), &audit_row)
            .await
    }

    /// Publishes one catalog projection and returns its snapshot manifest
    /// path: the catalog snapshot of the state at the token `source` resolves,
    /// under `control/v1/projections/catalog-parquet/{sequence:020}-{manifest_id}/`
    /// of that token, then `audit_row`'s audit file, then the snapshot
    /// manifest. Every write is immutable and accepts an identical rewrite, so
    /// a redelivery republishes the same bytes. `source` is awaited inside the
    /// `projection-source` measurement phase, after the audit row is encoded.
    async fn publish_projection(
        &self,
        source: impl Future<Output = Result<StateToken>>,
        audit_row: &CatalogAuditRow,
    ) -> Result<String> {
        // Encode the audit row before anything is read or written: a row
        // without a day partition fails before any snapshot file lands.
        let audit_path = audit_artifact_path(audit_row)?;
        let audit_bytes = write_audit_records(std::slice::from_ref(audit_row))?;
        let (token, state) = projection_measurement::phase("projection-source", async {
            let token = source.await?;
            let reader = self.source.read_at(token.clone()).await?;
            let state = catalog_state_from_reader(reader.as_ref()).await?;
            Ok::<_, CatalogError>((token, state))
        })
        .await?;
        projection_measurement::phase("projection-publication", async {
            let directory = format!(
                "control/v1/projections/catalog-parquet/{:020}-{}/",
                token.logical_sequence(),
                token.authority_manifest_id()
            );
            // ADR-045 section 14.3: owned rows are new-format state, published
            // only with a new-format permit (an active marker and a binary
            // that writes format level 1).
            let permit = if state.has_owned_rows() {
                Some(crate::authz::formats::require_new_format_writes(&self.storage).await?)
            } else {
                None
            };
            let snapshot = tier1_snapshot::write_catalog_snapshot_in_dir(
                &self.storage,
                token.logical_sequence(),
                &directory,
                &state,
                permit.as_ref(),
            )
            .await?;
            // The immutable audit artifact lands after the snapshot files and
            // before the snapshot manifest. Publication returns Ok, and so
            // lets the record be acknowledged, only after this put succeeds;
            // writing it before the manifest also makes a published manifest
            // imply an audit file.
            self.publish_audit_artifact(&audit_path, audit_bytes)
                .await?;
            let manifest_path = format!("{directory}manifest.json");
            self.publish_snapshot_manifest(&manifest_path, snapshot)
                .await?;
            Ok(manifest_path)
        })
        .await
    }

    /// Writes one snapshot manifest under a does-not-exist precondition. An
    /// existing manifest is accepted only when it differs from `snapshot` in
    /// nothing but its first publication time.
    async fn publish_snapshot_manifest(
        &self,
        manifest_path: &str,
        mut snapshot: crate::manifest::SnapshotInfo,
    ) -> Result<()> {
        let manifest_bytes = Bytes::from(serde_json::to_vec(&snapshot).map_err(|error| {
            CatalogError::Serialization {
                message: format!("catalog projection manifest encode failed: {error}"),
            }
        })?);
        match self
            .storage
            .put_raw(
                manifest_path,
                manifest_bytes,
                WritePrecondition::DoesNotExist,
            )
            .await?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => {
                let existing = self.storage.get_raw(manifest_path).await?;
                let published: crate::manifest::SnapshotInfo = serde_json::from_slice(&existing)
                    .map_err(|error| CatalogError::Serialization {
                        message: format!("catalog projection manifest decode failed: {error}"),
                    })?;
                // At-least-once delivery retains the first publication time.
                // Every other manifest field and all immutable file bytes must agree.
                snapshot.published_at = published.published_at;
                let retry_bytes =
                    serde_json::to_vec(&snapshot).map_err(|error| CatalogError::Serialization {
                        message: format!("catalog projection manifest encode failed: {error}"),
                    })?;
                if existing.as_ref() == retry_bytes {
                    Ok(())
                } else {
                    Err(CatalogError::PreconditionFailed {
                        message: "catalog projection manifest already exists with different bytes"
                            .to_string(),
                    })
                }
            }
        }
    }

    /// Writes one immutable audit artifact under a does-not-exist
    /// precondition. At-least-once delivery rewrites the same deterministic
    /// bytes, which are accepted; anything else at the path fails closed.
    async fn publish_audit_artifact(&self, path: &str, bytes: Bytes) -> Result<()> {
        match self
            .storage
            .put_raw(path, bytes.clone(), WritePrecondition::DoesNotExist)
            .await?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { current_version } => {
                if self.storage.get_raw(path).await? == bytes {
                    Ok(())
                } else {
                    Err(CatalogError::PreconditionFailed {
                        message: format!(
                            "catalog audit artifact already exists with different content at {path} with version {current_version}"
                        ),
                    })
                }
            }
        }
    }

    /// Settles a failed materialization. A retryable error is recorded as a
    /// retryable failure observed at `observed_sequence` and returned, so the
    /// record is redelivered; any other error is logged and quarantines the
    /// record at its origin `source_sequence` under `terminal_code`.
    async fn settle_failure(
        &self,
        record: &ControlMvpProjectionOutboxRecord,
        source_sequence: u64,
        observed_sequence: u64,
        error: CatalogError,
        terminal_code: &str,
        at_ms: i64,
    ) -> Result<ProjectionOutboxProcessDisposition> {
        let retryable = matches!(
            error,
            CatalogError::Storage { .. }
                | CatalogError::CasFailed { .. }
                | CatalogError::MaintenanceBackpressure { .. }
                | CatalogError::AmbiguousAuthorityOutcome { .. }
        );
        if retryable {
            projection_measurement::phase(
                "projection-status-ack",
                self.status.record_projection_failure(
                    CATALOG_PARQUET_PROJECTION_CONSUMER_ID,
                    observed_sequence,
                    "CATALOG_PROJECTION_FAILED",
                    true,
                    at_ms,
                ),
            )
            .await?;
            return Err(error);
        }
        warn!(
            record_id = record.record_id(),
            source_sequence,
            failure_code = terminal_code,
            error = %error,
            "catalog projection intent quarantined"
        );
        self.quarantine(record, source_sequence, terminal_code, at_ms)
            .await
    }

    /// Records a durable terminal disposition for `record`; it is never
    /// acknowledged.
    async fn quarantine(
        &self,
        record: &ControlMvpProjectionOutboxRecord,
        source_sequence: u64,
        failure_code: &str,
        at_ms: i64,
    ) -> Result<ProjectionOutboxProcessDisposition> {
        projection_measurement::phase(
            "projection-status-ack",
            self.status.record_projection_quarantine(
                CATALOG_PARQUET_PROJECTION_CONSUMER_ID,
                source_sequence,
                record.record_id(),
                failure_code,
                at_ms,
            ),
        )
        .await?;
        Ok(ProjectionOutboxProcessDisposition::Quarantined)
    }
}

/// The `system.catalog.audit` row of one authenticated catalog restore.
///
/// A restore has no adapter audit record, so the row is derived from the
/// restore notice record and the restore's result manifest: operation id =
/// the notice record id (`restore:{restore_id}:{attempt}:{domain}`), family
/// `restore_domain`, request digest = SHA-256 hex of the notice payload bytes,
/// actor `restore`, occurrence = the result manifest's `committed_at_ms`,
/// logical sequence = the result sequence, authority manifest = the result
/// manifest. Every input is committed and deterministic, so a redelivery
/// rebuilds identical audit bytes.
fn restore_audit_row(
    record: &ControlMvpProjectionOutboxRecord,
    restore: &ControlMvpResolvedRestoreNotice,
) -> CatalogAuditRow {
    CatalogAuditRow {
        record_version: RECORD_VERSION,
        operation_id: record.record_id().to_string(),
        operation_family: RESTORE_AUDIT_OPERATION_FAMILY.to_string(),
        request_digest: sha256_hex(record.payload()),
        actor: RESTORE_AUDIT_ACTOR.to_string(),
        occurred_at_ms: restore.committed_at_ms(),
        logical_sequence: restore.notice().result_logical_sequence(),
        authority_manifest_id: Some(restore.result_manifest_id().to_string()),
        logical_commit_id: None,
    }
}

#[async_trait::async_trait]
impl ProjectionOutboxHandler for CatalogProjectionMaterializer {
    async fn process(
        &self,
        record: &ControlMvpProjectionOutboxRecord,
    ) -> Result<ProjectionOutboxProcessDisposition> {
        let at_ms = Utc::now().timestamp_millis();
        let source_sequence =
            record
                .origin_sequence()
                .ok_or_else(|| CatalogError::InvariantViolation {
                    message: "committed catalog projection intent is missing its origin sequence"
                        .to_string(),
                })?;
        // A restore notice that already carries a terminal disposition stays
        // quarantined without being authenticated or published again: one
        // recorded before restores were materialized has another code, and
        // recording a second disposition at its sequence would fail every
        // later drain.
        if record.claims_restore_notice()
            && self
                .status
                .projection_quarantine(CATALOG_PARQUET_PROJECTION_CONSUMER_ID, source_sequence)
                .await?
                .is_some_and(|disposition| disposition.source_record_id() == record.record_id())
        {
            return Ok(ProjectionOutboxProcessDisposition::Quarantined);
        }
        // A restore notice is recognised before the intent decode: it is not
        // a projection intent, and one that fails authentication is
        // quarantined as an invalid notice.
        let restore = match self.source.resolve_restore_notice_source(record).await {
            Ok(restore) => restore,
            Err(error) => {
                // A notice commits at its result sequence, so its origin is
                // both the quarantine key and the observed sequence.
                return self
                    .settle_failure(
                        record,
                        source_sequence,
                        source_sequence,
                        error,
                        "INVALID_RESTORE_NOTICE",
                        at_ms,
                    )
                    .await;
            }
        };
        let (applied_sequence, materialized) = if let Some(restore) = restore {
            (
                restore.notice().result_logical_sequence(),
                self.materialize_restore(record, &restore).await,
            )
        } else {
            let Ok(intent) = serde_json::from_slice::<ProjectionIntentV1>(record.payload()) else {
                return self
                    .quarantine(record, source_sequence, "INVALID_PROJECTION_INTENT", at_ms)
                    .await;
            };
            (
                intent.source_logical_sequence(),
                self.materialize(&intent, record).await,
            )
        };
        match materialized {
            Ok(manifest_path) => {
                projection_measurement::phase(
                    "projection-status-ack",
                    self.status.record_projection_success(
                        CATALOG_PARQUET_PROJECTION_CONSUMER_ID,
                        applied_sequence,
                        &manifest_path,
                        at_ms,
                    ),
                )
                .await?;
                Ok(ProjectionOutboxProcessDisposition::Materialized)
            }
            Err(error) => {
                self.settle_failure(
                    record,
                    source_sequence,
                    applied_sequence,
                    error,
                    "INCOMPATIBLE_PROJECTION_INTENT",
                    at_ms,
                )
                .await
            }
        }
    }
}

/// The table identity a guarded table mutation was authorized against.
///
/// The commit resolves the name under the same serialized state it writes
/// from, and admits the mutation only when that resolution matches. A mismatch
/// fails closed before any durable effect, so a table that was dropped and
/// recreated under the same name between authorization and commit is never
/// written by the authorization for its predecessor.
///
/// It also states which decision the caller holds, and so which stored receipt
/// may answer the request. A receipt the decision did not cover is refused
/// even when it matches the request, because it may have been committed after
/// the caller looked for one. A new request finds it and authorizes for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableExpectation {
    /// No identity check. This is the by-name contract of the unguarded
    /// methods, which callers outside the authorized native and UC routes use.
    Unchecked,
    /// Authorized on this stable table ID. The name must resolve to it, and
    /// only a receipt that records it replays.
    Existing(String),
    /// The same stable table ID and format must still be present at commit.
    /// A replay must record this ID and match the format in the request digest.
    ExistingWithFormat {
        /// The stable table ID observed before the mutation.
        id: String,
        /// The required table format.
        format: TableFormat,
    },
    /// Authorized on the schema. The name must not resolve to any table, and
    /// only a receipt that records no table replays.
    Absent,
}

impl TableExpectation {
    /// Admits the row that the name resolves to in the mutation's own state.
    pub(crate) fn admit(&self, observed: Option<(&str, Option<&str>)>) -> Result<()> {
        self.admit_id(observed.map(|(id, _)| id))?;
        if let Self::ExistingWithFormat { format, .. } = self
            && !observed
                .and_then(|(_, stored)| stored)
                .is_some_and(|stored| stored.eq_ignore_ascii_case(format.as_str()))
        {
            return Err(CatalogError::PreconditionFailed {
                message: "table format changed before commit".to_string(),
            });
        }
        Ok(())
    }

    fn admit_id(&self, observed: Option<&str>) -> Result<()> {
        let admitted = match self {
            Self::Unchecked => true,
            Self::Existing(expected) | Self::ExistingWithFormat { id: expected, .. } => {
                observed == Some(expected.as_str())
            }
            Self::Absent => observed.is_none(),
        };
        if admitted {
            Ok(())
        } else {
            Err(table_identity_changed())
        }
    }

    /// Admits a stored replay whose receipt recorded `recorded`, the table ID
    /// the original mutation committed, or `None` for an unbound drop receipt.
    /// Called after the receipt matches the request digest, including any
    /// required format. The receipt must need exactly the decision the caller holds.
    ///
    /// The refusal is the one a changed live identity gets, so it does not
    /// disclose that a receipt exists.
    pub(crate) fn admit_replay(&self, recorded: Option<&str>) -> Result<()> {
        self.admit_id(recorded)
    }
}

fn table_identity_changed() -> CatalogError {
    CatalogError::PreconditionFailed {
        message: "table identity changed after authorization".to_string(),
    }
}

/// What a keyed replay probe found for one table mutation.
///
/// Returned only when a receipt for the operation's idempotency key exists and
/// admits the probing caller. It names the table the original mutation
/// committed and the schema it was in, so the caller authorizes the replay there,
/// whatever the names lead to now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyedTableReplay {
    table_id: Option<String>,
    path: ObjectPath,
}

impl KeyedTableReplay {
    /// The stable table ID the original mutation committed. `None` for an
    /// unbound drop receipt, whose format does not record one.
    #[must_use]
    pub fn table_id(&self) -> Option<&str> {
        self.table_id.as_deref()
    }
}

pub(crate) fn table_without_parents() -> CatalogError {
    CatalogError::InvariantViolation {
        message: "the schema or catalog of a table is missing".into(),
    }
}

/// The table that a mutation addressed by name acts on.
///
/// The caller authorizes [`Self::table_id`] and then calls [`Self::admit`], so
/// a receipt that cannot be read is not reported to a caller without authority.
#[derive(Debug)]
pub struct MutationTarget {
    path: ObjectPath,
    table_id: Option<String>,
    replayed: bool,
    unreadable: Option<CatalogError>,
}

impl MutationTarget {
    /// Chooses the table and its path. `path` and `current` are what the names
    /// resolve to, read before `probe`, the result of looking up the request's
    /// receipt.
    ///
    /// A receipt that admits the caller decides, also when it names no table. A
    /// receipt that does not admit them is not disclosed here: the mutation
    /// meets it after authorization and reports the conflict.
    #[must_use]
    pub fn resolve(
        path: ObjectPath,
        current: Option<String>,
        probe: Result<Option<KeyedTableReplay>>,
    ) -> Self {
        let (path, table_id, replayed, unreadable) = match probe {
            Ok(Some(replay)) => (replay.path, replay.table_id, true, None),
            Ok(None) | Err(CatalogError::PreconditionFailed { .. }) => (path, current, false, None),
            Err(error) => (path, current, false, Some(error)),
        };
        Self {
            path,
            table_id,
            replayed,
            unreadable,
        }
    }

    /// The catalog and schema to authorize, and to bind with
    /// [`WriteOptions::with_expected_path`]. A replay has those that its receipt
    /// recorded. A receipt that did not record them, or whose schema is gone,
    /// leaves them unresolved, which admits only a metastore administrator.
    #[must_use]
    pub const fn path(&self) -> &ObjectPath {
        &self.path
    }

    /// The table to authorize. Without one, the schema is authorized, which
    /// covers any table the name resolved to.
    #[must_use]
    pub fn table_id(&self) -> Option<&str> {
        self.table_id.as_deref()
    }

    /// Whether an earlier attempt with the same key already made the change.
    #[must_use]
    pub const fn replayed(&self) -> bool {
        self.replayed
    }

    /// What the mutation must find, after the caller was authorized.
    ///
    /// # Errors
    ///
    /// Returns the error of a receipt that could not be read.
    pub fn admit(self) -> Result<TableExpectation> {
        match self.unreadable {
            Some(error) => Err(error),
            None => Ok(self
                .table_id
                .map_or(TableExpectation::Absent, TableExpectation::Existing)),
        }
    }
}

/// The result of a table registration, with what the caller may undo.
#[derive(Debug, Clone)]
pub struct TableRegistration {
    /// The registered table. For a replay this is the result the authority
    /// recorded, which may since have been changed or dropped.
    pub table: Table,
    /// An earlier request with the same idempotency key created the table, so
    /// this request must not remove it.
    pub replayed: bool,
    /// The authority recorded the idempotency key, so another request with the
    /// same key can receive this table. False for a request without a key, and
    /// for a legacy scope that has no `default` catalog, which ignores the key.
    pub key_recorded: bool,
}

/// The registration that an idempotency key was used for. It may have been another
/// request than the current one.
#[derive(Debug, Clone)]
pub struct KeyedRegistration {
    /// The ID of the registered or reserved table.
    pub table_id: String,
    /// The record names its caller, who is then the current one. Otherwise nobody can
    /// show that it is theirs.
    pub attributed: bool,
    /// The table as it was registered. `None` on the legacy authority, which records
    /// only a hash of the request.
    pub registered: Option<Table>,
}

/// What an earlier attempt of the same create, by the same caller, recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedCreate {
    /// The ID of the created object, which may have been dropped since.
    pub id: String,
    /// The attempt finished. Otherwise it only reserved the ID.
    pub committed: bool,
}

/// The table ID a stored table-mutation response names, if it names one.
fn response_table_id(response: &MutationResponseV1) -> Option<&str> {
    match response {
        MutationResponseV1::Table(record) => Some(record.id.as_str()),
        MutationResponseV1::TableDropped(id) | MutationResponseV1::TableDroppedFrom { id, .. } => {
            Some(id.as_str())
        }
        MutationResponseV1::Catalog(_)
        | MutationResponseV1::Schema(_)
        | MutationResponseV1::CatalogDropped(_)
        | MutationResponseV1::SchemaDropped { .. }
        | MutationResponseV1::Deleted => None,
    }
}

/// The response as the formats before the scope's marker record it (ADR-045
/// section 14.3): a drop does not name its object there.
fn old_format_response(response: &MutationResponseV1) -> MutationResponseV1 {
    match response {
        MutationResponseV1::TableDropped(_)
        | MutationResponseV1::TableDroppedFrom { .. }
        | MutationResponseV1::CatalogDropped(_)
        | MutationResponseV1::SchemaDropped { .. } => MutationResponseV1::Deleted,
        other => other.clone(),
    }
}

/// One deep catalog interface selected before protocol route handling.
///
/// Every native, UC, and Iceberg catalog-facing handler can use this type
/// without learning which durable authority owns the exact root.
#[derive(Clone)]
pub enum CatalogAuthority {
    /// Existing catalog snapshots plus synchronous compaction.
    Legacy {
        /// Mutation facade for the legacy authority.
        writer: Arc<CatalogWriter>,
        /// Snapshot reader for the legacy authority.
        reader: Arc<CatalogReader>,
    },
    /// `control/v1` authority and asynchronous projections.
    ControlV1(Box<ControlCatalogAuthority>),
}

impl ControlCatalogAuthority {
    /// Creates a catalog authority bound to one exact `catalog` state scope.
    ///
    /// # Errors
    ///
    /// Returns an error when scope/storage do not match or the domain is not `catalog`.
    pub fn new(storage: ScopedStorage, scope: StateScope) -> Result<Self> {
        Self::new_with_continuation_key(storage, scope, ScanContinuationKey::generate()?)
    }

    fn new_with_continuation_key(
        storage: ScopedStorage,
        scope: StateScope,
        continuation_key: ScanContinuationKey,
    ) -> Result<Self> {
        let projection_notifier = Arc::new(CatalogProjectionDrainNotifier::new(storage.clone()));
        if scope.domain() != "catalog" {
            return Err(CatalogError::Validation {
                message: "control catalog authority requires the catalog state domain".to_string(),
            });
        }
        let authority_scope = storage.scope().clone();
        Ok(Self {
            store: ControlMvpStateStore::new(storage.clone(), scope)?,
            authority_scope,
            storage,
            active_format_marker: Arc::default(),
            receipt_lifetime: ReceiptLifetime::default(),
            continuation_key,
            projection_notifier,
            projection_notifier_v2: None,
            #[cfg(feature = "test-utils")]
            inline_fixture: None,
            class_b_enabled: false,
            conflict_budget: RETRY_BUDGET,
        })
    }

    /// Creates the explicit synthetic authority-8 catalog path.
    ///
    /// Production construction remains authority 9; callers must inject the
    /// V2 notifier because V1 notifiers cannot consume V2 envelopes.
    ///
    /// # Errors
    ///
    /// Returns scope, synthetic-state-store, or continuation-key validation errors.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new_synthetic_bounded(
        storage: ScopedStorage,
        scope: StateScope,
        projection_notifier_v2: Arc<dyn CatalogProjectionNotifierV2>,
    ) -> Result<Self> {
        if scope.domain() != "catalog" {
            return Err(CatalogError::Validation {
                message: "control catalog authority requires the catalog state domain".to_string(),
            });
        }
        let projection_notifier = Arc::new(CatalogProjectionDrainNotifier::new(storage.clone()));
        let authority_scope = storage.scope().clone();
        Ok(Self {
            store: ControlMvpStateStore::new_synthetic_bounded(storage.clone(), scope)?,
            authority_scope,
            storage,
            active_format_marker: Arc::default(),
            receipt_lifetime: ReceiptLifetime::default(),
            continuation_key: ScanContinuationKey::generate()?,
            projection_notifier,
            projection_notifier_v2: Some(projection_notifier_v2),
            #[cfg(feature = "test-utils")]
            inline_fixture: None,
            class_b_enabled: false,
            conflict_budget: RETRY_BUDGET,
        })
    }

    /// The refusal for a conflict retry loop that ran out of this authority's
    /// budget.
    fn budget_exhausted(
        &self,
        path: &'static str,
        attempts: u32,
        started: Instant,
        detail: Option<&str>,
    ) -> CatalogError {
        conflict_budget_exhausted(path, attempts, started, self.conflict_budget, detail)
    }

    /// Selects the local rolling-upgrade fixture for keyed creates and point reads.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn with_inline_catalog_fixture(mut self, fixture: Arc<dyn InlineCatalogFixture>) -> Self {
        self.inline_fixture = Some(fixture);
        self
    }

    #[cfg(feature = "test-utils")]
    fn hydrated_store(&self, memory: ScopedStorage) -> Result<ControlMvpStateStore> {
        let scope = StateScope::new(
            self.storage.tenant_id(),
            self.storage.workspace_id(),
            "catalog",
        );
        let mut store = ControlMvpStateStore::new(memory, scope)?;
        store.inline_fixture_ids = true;
        Ok(store)
    }

    /// Gives privately rendered qualification candidates disjoint immutable identities.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn with_inline_fixture_ids(mut self) -> Self {
        self.store.inline_fixture_ids = true;
        self
    }

    /// Looks up an unbound keyed create on a hydrated inline qualification cut.
    /// Absence leaves the result of an in-flight publication unresolved.
    ///
    /// # Errors
    ///
    /// Returns read, decoding or replay admission errors for the selected receipt.
    #[cfg(feature = "test-utils")]
    pub async fn replay_inline_fixture_create(
        &self,
        key: &str,
        name: &str,
        description: &str,
    ) -> Result<Option<(Catalog, Bytes)>> {
        let command = FrozenCommand::CreateCatalog {
            // Generated IDs are excluded from the create request digest.
            id: String::new(),
            name: name.to_owned(),
            description: Some(description.to_owned()),
            properties: None,
            storage_root: None,
        };
        let request = freeze_mutation(
            "create_catalog",
            &command,
            WriteOptions::with_idempotency(key),
        )?;
        let Some(bytes) = self.store.get(&request.receipt_key).await? else {
            return Ok(None);
        };
        let response =
            StoredReceipt::decode(&bytes)?.replay(request.family, &request.digest, None)?;
        Ok(Some((response_catalog(response)?, bytes)))
    }

    /// Replaces the default process-local wake-up with an injected
    /// cloud-neutral notifier. The notifier remains best effort after commit.
    #[must_use]
    pub fn with_projection_notifier(
        mut self,
        projection_notifier: Arc<dyn CatalogProjectionNotifier>,
    ) -> Self {
        self.projection_notifier = projection_notifier;
        self
    }

    /// Overrides how long bound receipts stay replayable (ADR-045 D3).
    ///
    /// The override is logged here and recorded in every bound receipt.
    #[must_use]
    pub fn with_receipt_lifetime(mut self, lifetime: ReceiptLifetime) -> Self {
        if lifetime != ReceiptLifetime::default() {
            tracing::warn!(
                lifetime_ms = lifetime.as_millis(),
                default_ms = CATALOG_RECEIPT_RETENTION_MS,
                "catalog receipt lifetime override"
            );
        }
        self.receipt_lifetime = lifetime;
        self
    }

    /// The scope's format gate for a write, caching an active marker.
    async fn write_format_gate(&self) -> Result<FormatGate> {
        crate::authz::formats::cached_write_format_gate(&self.storage, &self.active_format_marker)
            .await
    }

    /// Enables atomic decision auditing for release-2 control mutations.
    ///
    /// Deploy readers that support version-2 decision payloads before enabling
    /// any writer; older readers cannot process those payloads safely.
    #[must_use]
    pub fn enable_class_b_for_release2(mut self) -> Self {
        self.class_b_enabled = true;
        self
    }

    /// Lists one bounded, authority-pinned catalog page.
    ///
    /// # Errors
    ///
    /// Returns validation, corruption, or authority-read errors.
    pub async fn list_catalogs_page(
        &self,
        request: CatalogListRequest,
    ) -> Result<CatalogListPage<Catalog>> {
        let continuation = self.decode_scan_continuation(&request, None)?;
        let page = Self::scan_name_index_page(
            &self.store,
            name_index_prefix(CATALOG_KIND, None),
            &request,
            continuation,
        )
        .await?;
        let reader = self.reader_for_page(&page).await?;
        let mut items = Vec::with_capacity(page.entries().len());
        for entry in page.entries() {
            let id = decode_index_id(entry.value().bytes())?;
            let bytes = reader
                .get(&object_key(CATALOG_KIND, &id))
                .await?
                .ok_or_else(|| CatalogError::InvariantViolation {
                    message: format!("catalog name index points to missing object {id}"),
                })?;
            items.push(Catalog::from(decode_catalog(&bytes)?));
        }
        Ok(CatalogListPage {
            items,
            next_page_token: encode_scan_page_token(&page, &self.continuation_key, None)?,
        })
    }

    /// Lists one bounded, authority-pinned schema page.
    ///
    /// # Errors
    ///
    /// Returns missing-parent, validation, corruption, or authority-read errors.
    pub async fn list_schemas_page(
        &self,
        catalog: &str,
        request: CatalogListRequest,
    ) -> Result<CatalogListPage<Schema>> {
        self.list_schemas_page_bound(catalog, None, None, request)
            .await
    }

    async fn list_schemas_page_bound(
        &self,
        catalog: &str,
        required_schema: Option<&str>,
        query_binding: Option<&[u8]>,
        request: CatalogListRequest,
    ) -> Result<CatalogListPage<Schema>> {
        let continuation = self.decode_scan_continuation(&request, query_binding)?;
        let catalog_record = if let Some(continuation) = continuation.as_ref() {
            let reader = self
                .store
                .read_at(continuation.observed_token()?.clone())
                .await?;
            let catalog_record = get_catalog_from_reader(reader.as_ref(), catalog).await?;
            if let Some(parent) = required_schema {
                get_schema_from_reader(reader.as_ref(), catalog, parent)
                    .await?
                    .ok_or_else(|| CatalogError::NotFound {
                        entity: "schema".to_string(),
                        name: format!("{catalog}.{parent}"),
                    })?;
            }
            catalog_record
        } else {
            if let Some(parent) = required_schema {
                self.get_schema(catalog, parent)
                    .await?
                    .ok_or_else(|| CatalogError::NotFound {
                        entity: "schema".to_string(),
                        name: format!("{catalog}.{parent}"),
                    })?;
            }
            self.get_catalog(catalog).await?
        }
        .ok_or_else(|| CatalogError::NotFound {
            entity: "catalog".to_string(),
            name: catalog.to_string(),
        })?;
        let page = Self::scan_name_index_page(
            &self.store,
            name_index_prefix(SCHEMA_KIND, Some(&catalog_record.id)),
            &request,
            continuation,
        )
        .await?;
        let reader = self.reader_for_page(&page).await?;
        let mut items = Vec::with_capacity(page.entries().len());
        for entry in page.entries() {
            let id = decode_index_id(entry.value().bytes())?;
            let bytes = reader
                .get(&object_key(SCHEMA_KIND, &id))
                .await?
                .ok_or_else(|| CatalogError::InvariantViolation {
                    message: format!("schema name index points to missing object {id}"),
                })?;
            items.push(Schema::from(decode_schema(&bytes)?));
        }
        Ok(CatalogListPage {
            items,
            next_page_token: encode_scan_page_token(&page, &self.continuation_key, query_binding)?,
        })
    }

    /// Lists an Iceberg namespace page whose retained continuation is bound
    /// to the exact parent filter and separator used to interpret flat schema
    /// names. Parent existence is evaluated at the retained authority cut.
    ///
    /// # Errors
    ///
    /// Returns missing-parent, continuation, corruption, or authority-read
    /// errors.
    pub async fn list_iceberg_namespaces_page(
        &self,
        parent_name: Option<&str>,
        separator: &str,
        request: CatalogListRequest,
    ) -> Result<CatalogListPage<Schema>> {
        let query_binding = iceberg_namespace_query_binding(parent_name, separator);
        self.list_schemas_page_bound("default", parent_name, Some(&query_binding), request)
            .await
    }

    /// Lists one bounded, authority-pinned table page.
    ///
    /// # Errors
    ///
    /// Returns missing-parent, validation, corruption, or authority-read errors.
    pub async fn list_tables_page(
        &self,
        catalog: &str,
        schema: &str,
        request: CatalogListRequest,
    ) -> Result<CatalogListPage<Table>> {
        let (page, _, _) = self
            .list_tables_page_with_reader(catalog, schema, request)
            .await?;
        Ok(page)
    }

    async fn list_tables_page_with_reader(
        &self,
        catalog: &str,
        schema: &str,
        request: CatalogListRequest,
    ) -> Result<(CatalogListPage<Table>, ObjectPath, Box<dyn ArcoStateReader>)> {
        let continuation = self.decode_scan_continuation(&request, None)?;
        let store = &self.store;
        // Keep the qualification fixture's format gate and use the same
        // hydrated cut for the whole current page.
        #[cfg(feature = "test-utils")]
        let hydrated = if continuation.is_none()
            && let Some(fixture) = &self.inline_fixture
        {
            load_format_gate(&self.storage, FormatAccess::Read).await?;
            let (memory, _) = fixture.open(&self.storage, None).await?;
            Some(self.hydrated_store(memory)?)
        } else {
            None
        };
        #[cfg(feature = "test-utils")]
        let store = hydrated.as_ref().unwrap_or(store);
        let missing = || CatalogError::NotFound {
            entity: "schema".to_string(),
            name: format!("{catalog}.{schema}"),
        };
        let lookup = match &continuation {
            Some(cursor) => {
                store
                    .begin_compound_read_at(cursor.observed_token()?.clone())
                    .await?
            }
            None => store.begin_compound_read().await?.ok_or_else(missing)?,
        };
        let provisional = self
            .resolve_table_page(
                lookup.reader(),
                catalog,
                schema,
                &request,
                continuation.as_ref(),
            )
            .await?;
        let (reader, valid) = lookup.finish().await;
        let page = if valid {
            provisional
        } else {
            // The pinned revision is unchanged. Repeat without the memo and
            // release the previous page before allocating the replacement.
            drop(provisional);
            self.resolve_table_page(&reader, catalog, schema, &request, continuation.as_ref())
                .await?
        };
        let (page, path, token) = page.ok_or_else(missing)?;
        store.recheck_page_token(&token).await?;
        Ok((page, path, Box::new(reader)))
    }

    async fn resolve_table_page(
        &self,
        reader: &dyn ArcoStateReader,
        catalog: &str,
        schema: &str,
        request: &CatalogListRequest,
        continuation: Option<&ScanContinuation>,
    ) -> Result<Option<(CatalogListPage<Table>, ObjectPath, StateToken)>> {
        let Some(parent) = get_schema_from_reader(reader, catalog, schema).await? else {
            return Ok(None);
        };
        #[cfg(test)]
        table_lookup_tests::after_page_parent().await;
        let page = Self::scan_name_index_page(
            reader,
            name_index_prefix(TABLE_KIND, Some(&parent.id)),
            request,
            continuation.cloned(),
        )
        .await?;
        let token = page
            .observed_token()
            .ok_or_else(|| CatalogError::InvariantViolation {
                message: "catalog authority page has no observed state token".to_string(),
            })?
            .clone();
        let mut items = Vec::with_capacity(page.entries().len());
        for entry in page.entries() {
            let id = decode_index_id(entry.value().bytes())?;
            let bytes = reader
                .get(&object_key(TABLE_KIND, &id))
                .await?
                .ok_or_else(|| CatalogError::InvariantViolation {
                    message: format!("table name index points to missing object {id}"),
                })?;
            items.push(Table::from(decode_table(&bytes)?));
        }
        let tables = CatalogListPage {
            items,
            next_page_token: encode_scan_page_token(&page, &self.continuation_key, None)?,
        };
        Ok(Some((tables, schema_object_path(catalog, parent), token)))
    }

    async fn scan_name_index_page(
        reader: &dyn ArcoStateReader,
        prefix: Vec<u8>,
        request: &CatalogListRequest,
        continuation: Option<ScanContinuation>,
    ) -> Result<crate::state_store::ScanPage> {
        let mut scan = ScanRequest::new(prefix).with_limits(
            request.max_results,
            crate::state_store::MAX_SCAN_PAGE_BYTES,
            crate::state_store::MAX_SCAN_PAGE_SEGMENTS,
        );
        if let Some(continuation) = continuation {
            scan = scan.with_token(continuation);
        }
        reader.scan(scan).await
    }

    fn decode_scan_continuation(
        &self,
        request: &CatalogListRequest,
        query_binding: Option<&[u8]>,
    ) -> Result<Option<ScanContinuation>> {
        request
            .page_token
            .as_deref()
            .map(|token| {
                let continuation = ScanContinuation::decode_opaque(token, &self.continuation_key)?;
                continuation.validate_query_binding(query_binding)?;
                Ok(continuation)
            })
            .transpose()
    }

    async fn reader_for_page(
        &self,
        page: &crate::state_store::ScanPage,
    ) -> Result<Box<dyn ArcoStateReader>> {
        let token = page
            .observed_token()
            .ok_or_else(|| CatalogError::InvariantViolation {
                message: "catalog authority page has no observed state token".to_string(),
            })?
            .clone();
        self.store.read_at(token).await
    }

    /// Lists catalogs from the selected authority cut.
    ///
    /// # Errors
    ///
    /// Returns an error for corrupt, unavailable, or over-budget authority state.
    pub async fn list_catalogs(&self) -> Result<Vec<Catalog>> {
        let mut catalogs = self
            .scan_objects(CATALOG_KIND)
            .await?
            .into_iter()
            .map(|bytes| decode_catalog(&bytes).map(Catalog::from))
            .collect::<Result<Vec<_>>>()?;
        catalogs.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(catalogs)
    }

    /// Gets a catalog by its exact name.
    ///
    /// # Errors
    ///
    /// Returns an error for corrupt or unavailable authority state.
    pub async fn get_catalog(&self, name: &str) -> Result<Option<Catalog>> {
        #[cfg(feature = "test-utils")]
        if let Some(fixture) = &self.inline_fixture {
            load_format_gate(&self.storage, FormatAccess::Read).await?;
            let (memory, _) = fixture.open(&self.storage, None).await?;
            let mut pinned = self.clone();
            pinned.store = self.hydrated_store(memory)?;
            return pinned.get_catalog_at_current_store(name).await;
        }
        self.get_catalog_at_current_store(name).await
    }

    async fn get_catalog_at_current_store(&self, name: &str) -> Result<Option<Catalog>> {
        let Some(id) = self.lookup_name(CATALOG_KIND, None, name).await? else {
            return Ok(None);
        };
        self.load_catalog(&id)
            .await
            .map(|value| value.map(Catalog::from))
    }

    /// Gets a schema by exact catalog and schema names.
    ///
    /// # Errors
    ///
    /// Returns an error for corrupt or unavailable authority state.
    pub async fn get_schema(&self, catalog: &str, schema: &str) -> Result<Option<Schema>> {
        let Some(catalog) = self.get_catalog(catalog).await? else {
            return Ok(None);
        };
        let Some(id) = self
            .lookup_name(SCHEMA_KIND, Some(&catalog.id), schema)
            .await?
        else {
            return Ok(None);
        };
        self.load_schema(&id)
            .await
            .map(|value| value.map(Schema::from))
    }

    /// Resolves a catalog name, and a schema name in it, to their stable IDs on
    /// one authority view.
    ///
    /// # Errors
    ///
    /// Returns an error for corrupt or unavailable authority state.
    pub async fn resolve_path(&self, catalog: &str, schema: Option<&str>) -> Result<ObjectPath> {
        let reader = self.store.read_current().await?;
        let mut catalog_id = None;
        let mut schema_id = None;
        if let Some(reader) = &reader {
            catalog_id = lookup_name_from_reader(reader, CATALOG_KIND, None, catalog).await?;
            if let (Some(catalog_id), Some(schema)) = (&catalog_id, schema) {
                schema_id =
                    lookup_name_from_reader(reader, SCHEMA_KIND, Some(catalog_id), schema).await?;
            }
        }
        let path = ObjectPath::catalog(catalog, catalog_id);
        Ok(match schema {
            Some(schema) => path.with_schema(schema, schema_id),
            None => path,
        })
    }

    /// Lists schemas under one catalog stable ID.
    ///
    /// # Errors
    ///
    /// Returns an error for missing catalogs or corrupt, unavailable, or over-budget state.
    pub async fn list_schemas(&self, catalog: &str) -> Result<Vec<Schema>> {
        let catalog = self
            .get_catalog(catalog)
            .await?
            .ok_or_else(|| CatalogError::NotFound {
                entity: "catalog".to_string(),
                name: catalog.to_string(),
            })?;
        let mut schemas = self
            .scan_objects(SCHEMA_KIND)
            .await?
            .into_iter()
            .map(|bytes| decode_schema(&bytes))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .filter(|schema| schema.catalog_id == catalog.id)
            .map(Schema::from)
            .collect::<Vec<_>>();
        schemas.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(schemas)
    }

    /// Gets a table by exact catalog, schema, and table names at one authority revision.
    ///
    /// # Errors
    ///
    /// Returns an error for corrupt or unavailable authority state.
    pub async fn get_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<Table>> {
        Ok(self
            .get_table_with_reader(catalog, schema, table)
            .await?
            .map(|(table, _, _)| table))
    }

    async fn get_table_with_reader<'a>(
        &'a self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<(Table, ObjectPath, impl ArcoStateReader + use<'a>)>> {
        let Some(lookup) = self.store.begin_compound_read().await? else {
            return Ok(None);
        };
        let provisional = Self::resolve_table(lookup.reader(), catalog, schema, table).await?;
        let (reader, valid) = lookup.finish().await;
        let record = if valid {
            provisional
        } else {
            Self::resolve_table(&reader, catalog, schema, table).await?
        };
        let Some((record, path)) = record else {
            return Ok(None);
        };
        #[cfg(feature = "test-utils")]
        if let Ok(Some((resolved, resume))) = AFTER_TABLE_RESOLVED.try_with(std::cell::Cell::take) {
            let _ = resolved.send(record.id.clone());
            let _ = resume.await;
        }
        Ok(Some((Table::from(record), path, reader)))
    }

    async fn resolve_table(
        reader: &dyn ArcoStateReader,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<(TableRecordV1, ObjectPath)>> {
        let Some(schema) = get_schema_from_reader(reader, catalog, schema).await? else {
            return Ok(None);
        };
        let Some(id) = lookup_name_from_reader(reader, TABLE_KIND, Some(&schema.id), table).await?
        else {
            return Ok(None);
        };
        #[cfg(test)]
        table_lookup_tests::after_index_read().await;
        let bytes = reader
            .get(&object_key(TABLE_KIND, &id))
            .await?
            .ok_or_else(|| CatalogError::InvariantViolation {
                message: format!("table name index points to missing object {id}"),
            })?;
        let record = decode_table(&bytes)?;
        if record.id != id || record.schema_id != schema.id || record.name != table {
            return Err(CatalogError::InvariantViolation {
                message: format!("table name index does not match its object {id}"),
            });
        }
        Ok(Some((record, schema_object_path(catalog, schema))))
    }

    /// Lists tables under one exact catalog/schema pair.
    ///
    /// # Errors
    ///
    /// Returns an error for missing parents or corrupt, unavailable, or over-budget state.
    pub async fn list_tables(&self, catalog: &str, schema: &str) -> Result<Vec<Table>> {
        let schema =
            self.get_schema(catalog, schema)
                .await?
                .ok_or_else(|| CatalogError::NotFound {
                    entity: "schema".to_string(),
                    name: format!("{catalog}.{schema}"),
                })?;
        let mut tables = self
            .scan_objects(TABLE_KIND)
            .await?
            .into_iter()
            .map(|bytes| decode_table(&bytes))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .filter(|table| table.schema_id == schema.id)
            .map(Table::from)
            .collect::<Vec<_>>();
        tables.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(tables)
    }

    /// Gets a table by stable ID.
    ///
    /// # Errors
    ///
    /// Returns an error for corrupt or unavailable authority state.
    pub async fn get_table_by_id(&self, table_id: &str) -> Result<Option<Table>> {
        self.load_table(table_id)
            .await
            .map(|value| value.map(Table::from))
    }

    async fn explicit_table_catalog_id(
        &self,
        table_id: &str,
        namespace_id: &str,
    ) -> Result<Option<String>> {
        Ok(self
            .table_ancestry(table_id)
            .await?
            .filter(|(table, _)| table.schema_id == namespace_id)
            .and_then(|(_, parents)| parents)
            .map(|(schema, _)| schema.catalog_id))
    }

    /// A table with its schema and catalog, from one authority view. The parents
    /// are `None` when a record of one is missing.
    async fn table_ancestry(
        &self,
        table_id: &str,
    ) -> Result<Option<(TableRecordV1, Option<(SchemaRecordV1, CatalogRecordV1)>)>> {
        let Some(reader) = self.store.read_current().await? else {
            return Ok(None);
        };
        let Some(table) = reader.get(&object_key(TABLE_KIND, table_id)).await? else {
            return Ok(None);
        };
        let table = decode_table(&table)?;
        if table.id != table_id {
            return Err(CatalogError::InvariantViolation {
                message: "table ID differs from its key".into(),
            });
        }
        let Some(schema) = reader
            .get(&object_key(SCHEMA_KIND, &table.schema_id))
            .await?
        else {
            return Ok(Some((table, None)));
        };
        let schema = decode_schema(&schema)?;
        let Some(catalog) = reader
            .get(&object_key(CATALOG_KIND, &schema.catalog_id))
            .await?
        else {
            return Ok(Some((table, None)));
        };
        let catalog = decode_catalog(&catalog)?;
        if schema.id != table.schema_id || catalog.id != schema.catalog_id {
            return Err(CatalogError::InvariantViolation {
                message: "table catalog ancestry differs from its keys".into(),
            });
        }
        Ok(Some((table, Some((schema, catalog)))))
    }

    /// Lists columns in stable ordinal order for one table ID.
    ///
    /// # Errors
    ///
    /// Returns an error for corrupt, unavailable, or over-budget authority state.
    pub async fn get_columns(&self, table_id: &str) -> Result<Vec<Column>> {
        get_columns_from_reader(&self.store, table_id).await
    }

    async fn lookup_name(
        &self,
        kind: u8,
        parent_id: Option<&str>,
        name: &str,
    ) -> Result<Option<String>> {
        self.store
            .get(&name_index_key(kind, parent_id, name))
            .await?
            .map(|bytes| decode_index_id(&bytes))
            .transpose()
    }

    async fn load_catalog(&self, id: &str) -> Result<Option<CatalogRecordV1>> {
        self.store
            .get(&object_key(CATALOG_KIND, id))
            .await?
            .map(|bytes| decode_catalog(&bytes))
            .transpose()
    }

    async fn load_schema(&self, id: &str) -> Result<Option<SchemaRecordV1>> {
        self.store
            .get(&object_key(SCHEMA_KIND, id))
            .await?
            .map(|bytes| decode_schema(&bytes))
            .transpose()
    }

    async fn load_table(&self, id: &str) -> Result<Option<TableRecordV1>> {
        self.store
            .get(&object_key(TABLE_KIND, id))
            .await?
            .map(|bytes| decode_table(&bytes))
            .transpose()
    }

    async fn scan_objects(&self, kind: u8) -> Result<Vec<Bytes>> {
        self.scan_prefix(&object_prefix(kind)).await
    }

    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Bytes>> {
        let mut values = Vec::new();
        let mut continuation: Option<ScanContinuation> = None;
        loop {
            let mut request = ScanRequest::new(prefix).with_limits(10_000, 4 * 1024 * 1024, 64);
            if let Some(token) = continuation.take() {
                request = request.with_token(token);
            }
            let page = self.store.scan(request).await?;
            values.extend(
                page.entries()
                    .iter()
                    .map(|entry| entry.value().bytes().clone()),
            );
            continuation = page.continuation().cloned();
            if continuation.is_none() {
                return Ok(values);
            }
        }
    }
}

/// Selected registration revision used to fence a table inventory read.
#[doc(hidden)]
#[derive(Debug, PartialEq, Eq)]
pub enum CatalogTableReadCut {
    /// Published legacy catalog snapshot.
    Legacy(CatalogSnapshotIdentity),
    /// Selected control authority state.
    ControlV1(StateToken),
}

/// One selected legacy catalog snapshot for native reads.
///
/// Every lookup answers from the same catalog version and issues no storage
/// request.
#[derive(Debug)]
pub struct LegacyTableSnapshot {
    model: Arc<CatalogReadModel>,
}

impl LegacyTableSnapshot {
    /// The catalog with a stable ID.
    #[must_use]
    pub fn catalog_by_id(&self, id: &str) -> Option<&Catalog> {
        self.model.catalog_by_id(id)
    }

    /// The schema with a stable ID, after the current name of its catalog.
    #[must_use]
    pub fn schema_by_id(&self, id: &str) -> Option<(ObjectPath, &Schema)> {
        self.model.schema_by_id(id)
    }

    /// The table with a stable ID, after the current name of its catalog and its
    /// schema.
    ///
    /// # Errors
    ///
    /// Returns an error for a table whose schema or catalog is missing.
    pub fn table_by_id(&self, id: &str) -> Result<Option<(ObjectPath, &Table)>> {
        self.model.table_by_id(id)
    }

    /// Resolves a catalog name, and a schema name in it, to their stable IDs.
    #[must_use]
    pub fn resolve_path(&self, catalog: &str, schema: Option<&str>) -> ObjectPath {
        self.model.resolve_path(catalog, schema)
    }

    /// Lists the tables of a schema in a catalog.
    ///
    /// # Errors
    ///
    /// Returns a not-found error when the catalog or schema is absent.
    pub fn list_tables_in_schema(&self, catalog: &str, schema: &str) -> Result<Vec<Table>> {
        self.model.list_tables_in_schema(catalog, schema)
    }

    /// Lists the tables in a native namespace.
    ///
    /// # Errors
    ///
    /// Returns a not-found error when the namespace is absent.
    pub fn list_tables(&self, namespace: &str) -> Result<Vec<Table>> {
        self.model.list_tables(namespace)
    }

    /// Gets a table by native namespace and name.
    ///
    /// # Errors
    ///
    /// Returns a not-found error when the namespace is absent.
    pub fn get_table(&self, namespace: &str, name: &str) -> Result<Option<Table>> {
        self.model.get_table(namespace, name)
    }

    /// Lists the columns of a table by stable table ID, in ordinal order.
    #[must_use]
    pub fn get_columns(&self, table_id: &str) -> Vec<Column> {
        self.model.get_columns(table_id)
    }
}

/// Column access bound to the exact table lookup or list revision.
///
/// The native API checks visibility using the selected table IDs before it
/// fetches any columns. The reader remains request-local, even for cursors.
pub struct NativeTableColumns<'a>(TableColumnSource<'a>);

enum TableColumnSource<'a> {
    Legacy(LegacyTableSnapshot),
    ControlV1(Box<dyn ArcoStateReader + 'a>),
}

impl From<LegacyTableSnapshot> for NativeTableColumns<'_> {
    fn from(snapshot: LegacyTableSnapshot) -> Self {
        Self(TableColumnSource::Legacy(snapshot))
    }
}

impl NativeTableColumns<'_> {
    /// Gets ordered columns at the selected revision.
    ///
    /// # Errors
    ///
    /// Returns any error reading or decoding the selected column records.
    pub async fn get_columns(&self, table_id: &str) -> Result<Vec<Column>> {
        match &self.0 {
            TableColumnSource::Legacy(snapshot) => Ok(snapshot.get_columns(table_id)),
            TableColumnSource::ControlV1(reader) => {
                get_columns_from_reader(reader.as_ref(), table_id).await
            }
        }
    }
}

impl CatalogAuthority {
    /// Constructs a legacy authority after the caller has proven it is initialized.
    ///
    /// This read-path constructor performs no durable initialization writes.
    #[must_use]
    pub fn legacy_existing(storage: ScopedStorage, compactor: Arc<dyn SyncCompactor>) -> Self {
        Self::Legacy {
            writer: Arc::new(CatalogWriter::new(storage.clone()).with_sync_compactor(compactor)),
            reader: Arc::new(CatalogReader::new(storage)),
        }
    }

    /// Constructs the legacy authority, validating completed initialization with fresh reads.
    ///
    /// Missing or incomplete bootstrap state uses the locked initialization path.
    ///
    /// # Errors
    ///
    /// Returns an error when legacy authority initialization fails.
    pub async fn legacy(storage: ScopedStorage, compactor: Arc<dyn SyncCompactor>) -> Result<Self> {
        let writer = Arc::new(CatalogWriter::new(storage.clone()).with_sync_compactor(compactor));
        // Completed opens validate fresh state; only provisioning needs the initialization lock.
        if !crate::Tier1Writer::new(storage.clone())
            .validate_initialized()
            .await?
        {
            writer.initialize().await?;
        }
        Ok(Self::Legacy {
            writer,
            reader: Arc::new(CatalogReader::new(storage)),
        })
    }

    /// Constructs the `control/v1` catalog authority for one exact root.
    ///
    /// # Errors
    ///
    /// Returns an error when the root and storage scope differ.
    pub fn control_v1(storage: ScopedStorage, scope: StateScope) -> Result<Self> {
        Ok(Self::ControlV1(Box::new(ControlCatalogAuthority::new(
            storage, scope,
        )?)))
    }

    /// Constructs the `control/v1` authority with the server-shared sealed
    /// continuation key from its exact-root registry.
    ///
    /// # Errors
    ///
    /// Returns an error unless the scope is the exact configured control root.
    pub fn control_v1_bound(
        storage: ScopedStorage,
        scope: StateScope,
        bindings: &CatalogAuthorityBindings,
    ) -> Result<Self> {
        let key = bindings.control_continuation_key(&scope)?;
        let root = (scope.tenant_id().to_string(), scope.root().clone());
        let mut authority =
            ControlCatalogAuthority::new_with_continuation_key(storage, scope, key)?;
        authority.store = bindings.reuse_read_cache(&root, authority.store);
        authority.conflict_budget = bindings.conflict_budget();
        Ok(Self::ControlV1(Box::new(authority)))
    }

    /// The production activation check for serving `access` in this
    /// authority's scope (ADR-045 section 14.3).
    ///
    /// Request paths call it when they resolve the authority: a scope whose
    /// marker is invalid, bound to another scope, or above this binary's
    /// reader level (or, for writes, writer level) is refused before any
    /// catalog state is read or written.
    ///
    /// # Errors
    ///
    /// Returns the activation check's refusal.
    pub async fn format_gate(&self, access: FormatAccess) -> Result<FormatGate> {
        match self {
            Self::Legacy { writer, .. } => load_format_gate(writer.storage(), access).await,
            Self::ControlV1(authority) => match access {
                FormatAccess::Write => authority.write_format_gate().await,
                FormatAccess::Read => {
                    load_format_gate(&authority.storage, FormatAccess::Read).await
                }
            },
        }
    }

    /// Returns the selected durable authority kind.
    #[must_use]
    pub const fn kind(&self) -> CatalogAuthorityKind {
        match self {
            Self::Legacy { .. } => CatalogAuthorityKind::Legacy,
            Self::ControlV1(_) => CatalogAuthorityKind::ControlV1,
        }
    }

    /// Lists catalogs from the selected authority.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn list_catalogs(&self) -> Result<Vec<Catalog>> {
        match self {
            Self::Legacy { reader, .. } => reader.list_catalogs().await,
            Self::ControlV1(authority) => authority.list_catalogs().await,
        }
    }

    /// Lists one bounded catalog page without aggregating control authority.
    ///
    /// # Errors
    ///
    /// Returns validation or authority read errors.
    pub async fn list_catalogs_page(
        &self,
        request: CatalogListRequest,
    ) -> Result<CatalogListPage<Catalog>> {
        match self {
            Self::Legacy { reader, .. } => {
                let items = reader.list_catalogs().await?;
                legacy_catalog_page(items, &request, |item| &item.name)
            }
            Self::ControlV1(authority) => authority.list_catalogs_page(request).await,
        }
    }

    /// Gets one catalog by exact name.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn get_catalog(&self, name: &str) -> Result<Option<Catalog>> {
        match self {
            Self::Legacy { reader, .. } => reader.get_catalog(name).await,
            Self::ControlV1(authority) => authority.get_catalog(name).await,
        }
    }

    /// Lists schemas in one catalog.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn list_schemas(&self, catalog: &str) -> Result<Vec<Schema>> {
        match self {
            Self::Legacy { reader, .. } => reader.list_schemas(catalog).await,
            Self::ControlV1(authority) => authority.list_schemas(catalog).await,
        }
    }

    /// Lists one bounded schema page without aggregating control authority.
    ///
    /// # Errors
    ///
    /// Returns validation, missing-parent, or authority read errors.
    pub async fn list_schemas_page(
        &self,
        catalog: &str,
        request: CatalogListRequest,
    ) -> Result<CatalogListPage<Schema>> {
        match self {
            Self::Legacy { reader, .. } => {
                let items = reader.list_schemas(catalog).await?;
                legacy_catalog_page(items, &request, |item| &item.name)
            }
            Self::ControlV1(authority) => authority.list_schemas_page(catalog, request).await,
        }
    }

    /// Gets one schema by exact catalog and schema names.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn get_schema(&self, catalog: &str, schema: &str) -> Result<Option<Schema>> {
        match self {
            Self::Legacy { reader, .. } => Ok(reader
                .list_schemas(catalog)
                .await?
                .into_iter()
                .find(|candidate| candidate.name == schema)),
            Self::ControlV1(authority) => authority.get_schema(catalog, schema).await,
        }
    }

    /// Lists tables in one exact catalog/schema pair.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn list_tables(&self, catalog: &str, schema: &str) -> Result<Vec<Table>> {
        match self {
            Self::Legacy { reader, .. } => reader.list_tables_in_schema(catalog, schema).await,
            Self::ControlV1(authority) => authority.list_tables(catalog, schema).await,
        }
    }

    /// Lists one bounded table page without aggregating control authority.
    ///
    /// # Errors
    ///
    /// Returns validation, missing-parent, or authority read errors.
    pub async fn list_tables_page(
        &self,
        catalog: &str,
        schema: &str,
        request: CatalogListRequest,
    ) -> Result<CatalogListPage<Table>> {
        match self {
            Self::Legacy { reader, .. } => {
                let items = reader.list_tables_in_schema(catalog, schema).await?;
                legacy_catalog_page(items, &request, |item| &item.name)
            }
            Self::ControlV1(authority) => {
                authority.list_tables_page(catalog, schema, request).await
            }
        }
    }

    /// Gets one table by exact catalog/schema/table names.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn get_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<Table>> {
        match self {
            Self::Legacy { reader, .. } => reader.get_table_in_schema(catalog, schema, table).await,
            Self::ControlV1(authority) => authority.get_table(catalog, schema, table).await,
        }
    }

    /// Gets a named table and the path it was found under, from one authority
    /// view.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn get_table_with_path(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<(Table, ObjectPath)>> {
        match self {
            Self::Legacy { reader, .. } => {
                let model = reader.current_catalog_snapshot().await?;
                let found = model.get_table_in_schema(catalog, schema, table)?;
                Ok(found.map(|table| (table, model.resolve_path(catalog, Some(schema)))))
            }
            Self::ControlV1(authority) => Ok(authority
                .get_table_with_reader(catalog, schema, table)
                .await?
                .map(|(table, path, _)| (table, path))),
        }
    }

    /// Lists one bounded table page and the path of its schema, from one
    /// authority view. For a continuation that is the retained view.
    ///
    /// # Errors
    ///
    /// Returns validation, missing-parent, or authority read errors.
    pub async fn list_tables_page_with_path(
        &self,
        catalog: &str,
        schema: &str,
        request: CatalogListRequest,
    ) -> Result<(CatalogListPage<Table>, ObjectPath)> {
        match self {
            Self::Legacy { reader, .. } => {
                let model = reader.current_catalog_snapshot().await?;
                let items = model.list_tables_in_schema(catalog, schema)?;
                let page = legacy_catalog_page(items, &request, |item| &item.name)?;
                Ok((page, model.resolve_path(catalog, Some(schema))))
            }
            Self::ControlV1(authority) => {
                let (page, path, _) = authority
                    .list_tables_page_with_reader(catalog, schema, request)
                    .await?;
                Ok((page, path))
            }
        }
    }

    /// Gets a named table, its ordered columns and the path it was found under,
    /// from one authority view.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn get_table_with_columns(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
    ) -> Result<Option<(Table, Vec<Column>, ObjectPath)>> {
        let result = match self {
            Self::Legacy { reader, .. } => {
                let model = reader.current_catalog_snapshot().await?;
                let Some(table) = model.get_table_in_schema(catalog, schema, name)? else {
                    return Ok(None);
                };
                let columns = model.get_columns(&table.id);
                (table, columns, model.resolve_path(catalog, Some(schema)))
            }
            Self::ControlV1(authority) => {
                let Some((table, path, reader)) = authority
                    .get_table_with_reader(catalog, schema, name)
                    .await?
                else {
                    return Ok(None);
                };
                let columns = get_columns_from_reader(&reader, &table.id).await?;
                (table, columns, path)
            }
        };
        Ok(Some(result))
    }

    /// Reads all registered tables at one workspace catalog cut for storage
    /// overlap checks. This internal inventory reads the full table catalog.
    #[doc(hidden)]
    pub async fn tables_at_current_cut(&self) -> Result<(CatalogTableReadCut, Vec<Table>)> {
        match self {
            Self::Legacy { reader, .. } => {
                let (cut, tables) = reader.tables_at_current_cut().await?;
                Ok((CatalogTableReadCut::Legacy(cut), tables))
            }
            Self::ControlV1(authority) => {
                let token = authority.store.current_state_token().await?;
                let reader = authority.store.read_at(token.clone()).await?;
                let tables = scan_reader_values(reader.as_ref(), &object_prefix(TABLE_KIND))
                    .await?
                    .into_iter()
                    .map(|bytes| decode_table(&bytes).map(Table::from))
                    .collect::<Result<_>>()?;
                Ok((CatalogTableReadCut::ControlV1(token), tables))
            }
        }
    }

    /// Reads the current cutoff for a previously checked registration inventory.
    #[doc(hidden)]
    pub async fn table_read_cut(&self) -> Result<CatalogTableReadCut> {
        match self {
            Self::Legacy { reader, .. } => reader
                .current_catalog_snapshot_identity()
                .await
                .map(CatalogTableReadCut::Legacy),
            Self::ControlV1(authority) => authority
                .store
                .current_state_token()
                .await
                .map(CatalogTableReadCut::ControlV1),
        }
    }

    /// Gets one table by stable ID.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn get_table_by_id(&self, table_id: &str) -> Result<Option<Table>> {
        match self {
            Self::Legacy { reader, .. } => reader.get_table_by_id(table_id).await,
            Self::ControlV1(authority) => authority.get_table_by_id(table_id).await,
        }
    }

    /// Resolves a catalog name, and a schema name in it, to their stable IDs on
    /// one authority view. Authorization decides on these IDs (ADR-054).
    ///
    /// # Errors
    ///
    /// Returns selected-authority read errors. A name that does not resolve is
    /// not an error: the path then has no ID for it.
    pub async fn resolve_path(&self, catalog: &str, schema: Option<&str>) -> Result<ObjectPath> {
        match self {
            Self::Legacy { reader, .. } => reader.resolve_path(catalog, schema).await,
            Self::ControlV1(authority) => authority.resolve_path(catalog, schema).await,
        }
    }

    /// The catalog and schema that hold a table, from one authority view, or
    /// `None` when no table has the ID.
    ///
    /// # Errors
    ///
    /// Returns selected-authority read or integrity errors, also for a table
    /// whose schema or catalog is missing.
    pub async fn table_path(&self, table_id: &str) -> Result<Option<ObjectPath>> {
        match self {
            Self::Legacy { reader, .. } => reader.table_path(table_id).await,
            Self::ControlV1(authority) => match authority.table_ancestry(table_id).await? {
                None => Ok(None),
                Some((_, None)) => Err(table_without_parents()),
                Some((_, Some((schema, catalog)))) => Ok(Some(
                    ObjectPath::catalog(catalog.name, Some(catalog.id))
                        .with_schema(schema.name, Some(schema.id)),
                )),
            },
        }
    }

    /// Resolves a table's explicitly registered UC catalog ID from one authority view.
    ///
    /// # Errors
    ///
    /// Returns selected-authority read or integrity errors. Legacy implicit
    /// default catalog aliases do not supply a catalog ID.
    pub async fn explicit_table_catalog_id(
        &self,
        table_id: &str,
        namespace_id: &str,
    ) -> Result<Option<String>> {
        match self {
            Self::Legacy { reader, .. } => {
                reader
                    .explicit_table_catalog_id(table_id, namespace_id)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .explicit_table_catalog_id(table_id, namespace_id)
                    .await
            }
        }
    }

    /// Lists columns for one stable table ID.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn get_columns(&self, table_id: &str) -> Result<Vec<Column>> {
        match self {
            Self::Legacy { reader, .. } => reader.get_columns(table_id).await,
            Self::ControlV1(authority) => authority.get_columns(table_id).await,
        }
    }

    /// Lists namespaces through the native API's implicit `default` catalog
    /// compatibility contract.
    ///
    /// # Errors
    ///
    /// Returns selected-authority read errors.
    pub async fn list_native_namespaces(&self) -> Result<Vec<Schema>> {
        match self {
            Self::Legacy { reader, .. } => reader.list_namespaces().await,
            Self::ControlV1(authority) => authority.list_schemas("default").await,
        }
    }

    /// Lists one bounded native namespace page.
    ///
    /// # Errors
    ///
    /// Returns validation or selected-authority read errors.
    pub async fn list_native_namespaces_page(
        &self,
        request: CatalogListRequest,
    ) -> Result<CatalogListPage<Schema>> {
        match self {
            Self::Legacy { reader, .. } => {
                legacy_catalog_page(reader.list_namespaces().await?, &request, |item| &item.name)
            }
            Self::ControlV1(authority) => authority.list_schemas_page("default", request).await,
        }
    }

    /// Lists one bounded Iceberg namespace page, binding any continuation to
    /// the complete parent-filter query and resolving that parent at the
    /// retained authority cut.
    ///
    /// Legacy callers retain the protocol's established offset pagination;
    /// this method is intended for an exact control/v1 binding.
    ///
    /// # Errors
    ///
    /// Returns selected-authority, missing-parent, or continuation errors.
    pub async fn list_iceberg_namespaces_page(
        &self,
        parent_name: Option<&str>,
        separator: &str,
        request: CatalogListRequest,
    ) -> Result<CatalogListPage<Schema>> {
        match self {
            Self::Legacy { reader, .. } => {
                legacy_catalog_page(reader.list_namespaces().await?, &request, |item| &item.name)
            }
            Self::ControlV1(authority) => {
                authority
                    .list_iceberg_namespaces_page(parent_name, separator, request)
                    .await
            }
        }
    }

    /// Gets a namespace through the native API's implicit `default` catalog
    /// compatibility contract.
    ///
    /// # Errors
    ///
    /// Returns selected-authority read errors.
    pub async fn get_native_namespace(&self, name: &str) -> Result<Option<Schema>> {
        match self {
            Self::Legacy { reader, .. } => reader.get_namespace(name).await,
            Self::ControlV1(authority) => authority.get_schema("default", name).await,
        }
    }

    /// Selects one legacy catalog snapshot, so a caller can read tables and
    /// then their columns from the same version without more storage requests.
    ///
    /// Returns `None` for `control/v1`, which has no legacy snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error if the legacy snapshot cannot be read.
    pub async fn legacy_table_snapshot(&self) -> Result<Option<LegacyTableSnapshot>> {
        match self {
            Self::Legacy { reader, .. } => {
                let model = reader.current_catalog_snapshot().await?;
                Ok(Some(LegacyTableSnapshot { model }))
            }
            Self::ControlV1(_) => Ok(None),
        }
    }

    /// Lists tables through the native API's implicit `default` catalog
    /// compatibility contract.
    ///
    /// # Errors
    ///
    /// Returns selected-authority read errors.
    pub async fn list_native_tables(&self, namespace: &str) -> Result<Vec<Table>> {
        match self {
            Self::Legacy { reader, .. } => reader.list_tables(namespace).await,
            Self::ControlV1(authority) => authority.list_tables("default", namespace).await,
        }
    }

    /// Lists one bounded native table page.
    ///
    /// # Errors
    ///
    /// Returns validation or selected-authority read errors.
    pub async fn list_native_tables_page(
        &self,
        namespace: &str,
        request: CatalogListRequest,
    ) -> Result<CatalogListPage<Table>> {
        let (page, _, _) = self
            .list_native_tables_page_with_reader(namespace, request)
            .await?;
        Ok(page)
    }

    /// Lists a native page with the path of its schema, and retains its revision
    /// for authorized column reads.
    ///
    /// # Errors
    ///
    /// Returns pagination, snapshot or selected-authority read errors.
    pub async fn list_native_tables_page_with_reader(
        &self,
        namespace: &str,
        request: CatalogListRequest,
    ) -> Result<(CatalogListPage<Table>, ObjectPath, NativeTableColumns<'_>)> {
        match self {
            Self::Legacy { reader, .. } => {
                let snapshot = LegacyTableSnapshot {
                    model: reader.current_catalog_snapshot().await?,
                };
                let page =
                    legacy_catalog_page(snapshot.list_tables(namespace)?, &request, |t| &t.name)?;
                let path = snapshot.resolve_path("default", Some(namespace));
                Ok((page, path, snapshot.into()))
            }
            Self::ControlV1(authority) => {
                let (page, path, reader) = authority
                    .list_tables_page_with_reader("default", namespace, request)
                    .await?;
                Ok((
                    page,
                    path,
                    NativeTableColumns(TableColumnSource::ControlV1(reader)),
                ))
            }
        }
    }

    /// Gets a native table with the path it was found under, and retains its
    /// revision for authorized column reads.
    ///
    /// # Errors
    ///
    /// Returns snapshot or selected-authority read errors.
    pub async fn get_native_table_with_reader(
        &self,
        namespace: &str,
        name: &str,
    ) -> Result<Option<(Table, ObjectPath, NativeTableColumns<'_>)>> {
        match self {
            Self::Legacy { reader, .. } => {
                let snapshot = LegacyTableSnapshot {
                    model: reader.current_catalog_snapshot().await?,
                };
                let path = snapshot.resolve_path("default", Some(namespace));
                Ok(snapshot
                    .get_table(namespace, name)?
                    .map(|table| (table, path, snapshot.into())))
            }
            Self::ControlV1(authority) => {
                let Some((table, path, reader)) = authority
                    .get_table_with_reader("default", namespace, name)
                    .await?
                else {
                    return Ok(None);
                };
                Ok(Some((
                    table,
                    path,
                    NativeTableColumns(TableColumnSource::ControlV1(Box::new(reader))),
                )))
            }
        }
    }

    /// Gets a table through the native API's implicit `default` catalog
    /// compatibility contract.
    ///
    /// # Errors
    ///
    /// Returns selected-authority read errors.
    pub async fn get_native_table(&self, namespace: &str, table: &str) -> Result<Option<Table>> {
        match self {
            Self::Legacy { reader, .. } => reader.get_table(namespace, table).await,
            Self::ControlV1(authority) => authority.get_table("default", namespace, table).await,
        }
    }

    /// Creates a catalog including UC metadata.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn create_catalog_with_metadata(
        &self,
        name: &str,
        description: Option<&str>,
        properties: Option<BTreeMap<String, String>>,
        storage_root: Option<&str>,
        opts: WriteOptions,
    ) -> Result<Catalog> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .create_catalog_with_metadata(name, description, properties, storage_root, opts)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .create_catalog_with_metadata(name, description, properties, storage_root, opts)
                    .await
            }
        }
    }

    /// Patches or renames a catalog.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn patch_catalog(
        &self,
        name: &str,
        patch: CatalogPatch,
        opts: WriteOptions,
    ) -> Result<Catalog> {
        match self {
            Self::Legacy { writer, .. } => writer.patch_catalog(name, patch, opts).await,
            Self::ControlV1(authority) => authority.patch_catalog(name, patch, opts).await,
        }
    }

    /// Deletes a catalog with an optional cascade.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn delete_catalog(&self, name: &str, force: bool, opts: WriteOptions) -> Result<()> {
        match self {
            Self::Legacy { writer, .. } => writer.delete_catalog(name, force, opts).await,
            Self::ControlV1(authority) => authority.delete_catalog(name, force, opts).await,
        }
    }

    /// Creates a schema including UC metadata.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_schema_with_metadata(
        &self,
        catalog: &str,
        name: &str,
        description: Option<&str>,
        properties: Option<BTreeMap<String, String>>,
        storage_root: Option<&str>,
        opts: WriteOptions,
    ) -> Result<Schema> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .create_schema_with_metadata(
                        catalog,
                        name,
                        description,
                        properties,
                        storage_root,
                        opts,
                    )
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .create_schema_with_metadata(
                        catalog,
                        name,
                        description,
                        properties,
                        storage_root,
                        opts,
                    )
                    .await
            }
        }
    }

    /// Creates a namespace through the native API's implicit `default`
    /// catalog compatibility contract.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn create_native_namespace(
        &self,
        name: &str,
        description: Option<&str>,
        opts: WriteOptions,
    ) -> Result<Schema> {
        validate_write_options_idempotency(&opts)?;
        match self {
            Self::Legacy { writer, reader } => {
                if reader.get_catalog("default").await?.is_none() {
                    // A caller who was authorized on an existing `default` may not
                    // create one. Only a path without it, which admits only a
                    // metastore administrator, lets the catalog be created.
                    if let Some(expected) = &opts.expected_path {
                        expected.require_current(&ObjectPath::unresolved("default", None))?;
                    }
                    // The implicit `default` catalog is created for the
                    // request's caller: it is owned by the caller after the
                    // marker, and an anonymous bootstrap records `would_deny`
                    // (ADR-045 section 4.1).
                    let bootstrap_options = WriteOptions {
                        actor: opts.actor.clone(),
                        request_id: opts.request_id.clone(),
                        caller: opts.caller.clone(),
                        decision_sink: opts.decision_sink.clone(),
                        ..WriteOptions::default()
                    };
                    match writer
                        .create_catalog_with_metadata(
                            "default",
                            None,
                            None,
                            None,
                            bootstrap_options,
                        )
                        .await
                    {
                        Ok(_) | Err(CatalogError::AlreadyExists { .. }) => {}
                        Err(error) => return Err(error),
                    }
                }
                writer
                    .create_schema_with_metadata("default", name, description, None, None, opts)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .create_schema_with_metadata("default", name, description, None, None, opts)
                    .await
            }
        }
    }

    /// Updates a namespace through the native API's implicit `default`
    /// catalog compatibility contract.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn patch_native_namespace(
        &self,
        name: &str,
        patch: SchemaPatch,
        opts: WriteOptions,
    ) -> Result<Schema> {
        match self {
            Self::Legacy { writer, .. } => {
                if patch.new_name.is_some()
                    || patch.properties.is_some()
                    || patch.storage_root.is_some()
                {
                    return Err(CatalogError::UnsupportedOperation {
                        message: "native namespace updates only support description changes"
                            .to_string(),
                    });
                }
                let description = patch.description.flatten();
                writer
                    .update_namespace(name, description.as_deref(), opts)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .patch_schema_in_catalog("default", name, patch, opts)
                    .await
            }
        }
    }

    /// Patches or renames a schema.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn patch_schema(
        &self,
        catalog: &str,
        schema: &str,
        patch: SchemaPatch,
        opts: WriteOptions,
    ) -> Result<Schema> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .patch_schema_in_catalog(catalog, schema, patch, opts)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .patch_schema_in_catalog(catalog, schema, patch, opts)
                    .await
            }
        }
    }

    /// Deletes a schema with an optional cascade.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn delete_schema(
        &self,
        catalog: &str,
        schema: &str,
        force: bool,
        opts: WriteOptions,
    ) -> Result<()> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .delete_schema_in_catalog(catalog, schema, force, opts)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .delete_schema_in_catalog(catalog, schema, force, opts)
                    .await
            }
        }
    }

    /// Deletes a namespace through the native API's implicit `default`
    /// catalog compatibility contract.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn delete_native_namespace(&self, name: &str, opts: WriteOptions) -> Result<()> {
        match self {
            Self::Legacy { writer, .. } => writer.delete_namespace(name, opts).await,
            Self::ControlV1(authority) => {
                authority
                    .delete_schema_in_catalog("default", name, false, opts)
                    .await
            }
        }
    }

    /// Reconciles a selected legacy table DDL event into the permission ledger.
    ///
    /// Intended for explicit delivery in a workspace with the owned ledger protocol
    /// and format marker active. All serving readers must understand the registration event.
    /// Successful delivery advances the permission ledger only.
    ///
    /// # Errors
    ///
    /// Returns an error for unsupported authorities or unverified or unsettled delivery.
    pub async fn reconcile_table_securable(&self, event_id: arco_core::EventId) -> Result<()> {
        match self {
            Self::Legacy { writer, .. } => writer.reconcile_table_securable(event_id).await,
            Self::ControlV1(_) => Err(CatalogError::UnsupportedOperation {
                message: "control/v1 table securable reconciliation requires a catalog intent"
                    .into(),
            }),
        }
    }

    /// Registers a table and its columns.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn register_table(
        &self,
        catalog: &str,
        schema: &str,
        request: RegisterTableInSchemaRequest,
        opts: WriteOptions,
    ) -> Result<Table> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .register_table_in_schema(catalog, schema, request, opts)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .register_table_in_schema(catalog, schema, request, opts)
                    .await
            }
        }
    }

    /// Registers a table through the native API's implicit `default` catalog
    /// compatibility contract.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn register_native_table(
        &self,
        namespace: &str,
        request: RegisterTableInSchemaRequest,
        opts: WriteOptions,
    ) -> Result<Table> {
        self.register_native_table_reporting(namespace, request, opts)
            .await
            .map(|registration| registration.table)
    }

    /// Registers a table like [`Self::register_native_table`] and reports
    /// whether this request created it, for callers that write further state
    /// for the table and must know what they may undo.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn register_native_table_reporting(
        &self,
        namespace: &str,
        request: RegisterTableInSchemaRequest,
        opts: WriteOptions,
    ) -> Result<TableRegistration> {
        validate_write_options_idempotency(&opts)?;
        let keyed = opts.idempotency_key.is_some();
        let ((table, replayed), key_recorded) = match self {
            Self::Legacy { writer, reader } => {
                if request.table_type.is_some() {
                    return Err(CatalogError::Validation {
                        message: "native table registration does not accept a UC table type"
                            .to_string(),
                    });
                }
                if reader.get_catalog("default").await?.is_some() {
                    let registered = writer
                        .register_table_in_schema_reporting("default", namespace, request, opts)
                        .await?;
                    (registered, keyed)
                } else {
                    // This path predates idempotency records and ignores the key.
                    let table = writer
                        .register_table(
                            crate::writer::RegisterTableRequest {
                                namespace: namespace.to_string(),
                                name: request.name,
                                description: request.description,
                                location: request.location,
                                format: request.format,
                                columns: request.columns,
                            },
                            opts,
                        )
                        .await?;
                    ((table, false), false)
                }
            }
            Self::ControlV1(authority) => {
                let registered = authority
                    .register_table_in_schema_reporting("default", namespace, request, opts)
                    .await?;
                (registered, keyed)
            }
        };
        Ok(TableRegistration {
            table,
            replayed,
            key_recorded,
        })
    }

    /// The table that an earlier native registration with the idempotency key in
    /// `opts` registered or reserved an ID for, without writing anything. `None`
    /// also when that attempt failed, belongs to another caller, or names no caller
    /// and this one may not use such a receipt.
    ///
    /// The request is not compared with the recorded one, so the result alone does not
    /// answer it. [`Self::recorded_native_registration`] compares them.
    ///
    /// # Errors
    ///
    /// Returns record decoding and storage errors.
    pub async fn keyed_native_registration(
        &self,
        opts: &WriteOptions,
    ) -> Result<Option<KeyedRegistration>> {
        match self {
            Self::Legacy { writer, .. } => writer.keyed_registration(opts).await,
            Self::ControlV1(authority) => authority.keyed_registration(opts).await,
        }
    }

    /// The table that an earlier attempt of exactly this registration, by this
    /// caller, made or reserved an ID for. Writes nothing. `None` also when the key
    /// is for another request or caller, which the registration itself refuses.
    ///
    /// # Errors
    ///
    /// Returns record decoding and storage errors.
    pub async fn recorded_native_registration(
        &self,
        namespace: &str,
        request: &RegisterTableInSchemaRequest,
        opts: &WriteOptions,
    ) -> Result<Option<RecordedCreate>> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .recorded_registration("default", namespace, request, opts)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .recorded_registration(namespace, request, opts.clone())
                    .await
            }
        }
    }

    /// The schema that an earlier attempt of exactly this
    /// [`Self::create_native_namespace`], by this caller, made or reserved an ID for.
    /// Writes nothing.
    ///
    /// # Errors
    ///
    /// Returns record decoding and storage errors.
    pub async fn recorded_native_namespace(
        &self,
        name: &str,
        description: Option<&str>,
        opts: &WriteOptions,
    ) -> Result<Option<RecordedCreate>> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .recorded_schema("default", name, description, opts)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .recorded_namespace(name, description, opts.clone())
                    .await
            }
        }
    }

    /// Whether [`Self::register_native_table_reporting`] with the same arguments
    /// would register a table as far as its idempotency key is concerned. It
    /// writes nothing. `false` when the registration would answer with a recorded
    /// outcome, or refuse a key that another request or a running attempt holds.
    ///
    /// The answer is not reserved: a request that claims the key after this call
    /// makes the registration refuse.
    ///
    /// # Errors
    ///
    /// Returns an invalid key, and record decoding and storage errors.
    pub async fn native_registration_proceeds(
        &self,
        namespace: &str,
        request: &RegisterTableInSchemaRequest,
        opts: &WriteOptions,
    ) -> Result<bool> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .registration_proceeds("default", namespace, request, opts)
                    .await
            }
            Self::ControlV1(authority) => authority.registration_proceeds(opts).await,
        }
    }

    /// Updates table metadata.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn update_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        patch: TablePatch,
        opts: WriteOptions,
    ) -> Result<Table> {
        match self {
            Self::Legacy { writer, reader } => {
                writer
                    .update_table_in_schema_transaction(catalog, schema, table, patch, opts)
                    .await?;
                reader
                    .get_table_in_schema(catalog, schema, table)
                    .await?
                    .ok_or_else(|| CatalogError::InvariantViolation {
                        message: "legacy table update published without a readable table"
                            .to_string(),
                    })
            }
            Self::ControlV1(authority) => {
                authority
                    .update_table_in_schema(catalog, schema, table, patch, opts)
                    .await
            }
        }
    }

    /// Updates a table through the native API's implicit `default` catalog
    /// compatibility contract.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn update_native_table(
        &self,
        namespace: &str,
        table: &str,
        patch: TablePatch,
        opts: WriteOptions,
    ) -> Result<Table> {
        match self {
            Self::Legacy { writer, .. } => writer.update_table(namespace, table, patch, opts).await,
            Self::ControlV1(authority) => {
                authority
                    .update_table_in_schema("default", namespace, table, patch, opts)
                    .await
            }
        }
    }

    /// Renames a table while retaining its stable ID.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn rename_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        new_name: &str,
        opts: WriteOptions,
    ) -> Result<Table> {
        match self {
            Self::Legacy { writer, reader } => {
                writer
                    .rename_table_in_schema_transaction(catalog, schema, table, new_name, opts)
                    .await?;
                reader
                    .get_table_in_schema(catalog, schema, new_name)
                    .await?
                    .ok_or_else(|| CatalogError::InvariantViolation {
                        message: "legacy table rename published without a readable table"
                            .to_string(),
                    })
            }
            Self::ControlV1(authority) => {
                authority
                    .rename_table(catalog, schema, table, new_name, opts)
                    .await
            }
        }
    }

    /// Renames a table through the native API's implicit `default` catalog
    /// compatibility contract.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn rename_native_table(
        &self,
        namespace: &str,
        table: &str,
        new_name: &str,
        opts: WriteOptions,
    ) -> Result<Table> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .rename_table(namespace, table, namespace, new_name, opts)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .rename_table("default", namespace, table, new_name, opts)
                    .await
            }
        }
    }

    /// Renames a table through the native API's `default` catalog only if
    /// `table` still resolves as `expect` admits, checked by the commit.
    ///
    /// # Errors
    ///
    /// Returns `PreconditionFailed` when the identity changed after
    /// authorization, and the selected authority's mutation errors.
    pub async fn rename_native_table_expecting(
        &self,
        namespace: &str,
        table: &str,
        new_name: &str,
        expect: TableExpectation,
        opts: WriteOptions,
    ) -> Result<Table> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .rename_table_expecting(namespace, table, namespace, new_name, &expect, opts)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .rename_table_expecting("default", namespace, table, new_name, expect, opts)
                    .await
            }
        }
    }

    /// Looks up the keyed replay of a native table rename. The legacy authority
    /// keeps no receipt for a rename, so it has nothing to replay.
    ///
    /// # Errors
    ///
    /// Returns receipt decoding and replay admission errors.
    pub async fn keyed_native_rename_replay(
        &self,
        namespace: &str,
        table: &str,
        new_name: &str,
        opts: WriteOptions,
    ) -> Result<Option<KeyedTableReplay>> {
        match self {
            Self::Legacy { .. } => Ok(None),
            Self::ControlV1(authority) => {
                authority
                    .keyed_rename_replay("default", namespace, table, new_name, opts)
                    .await
            }
        }
    }

    /// Drops a table and all column records.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn drop_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        opts: WriteOptions,
    ) -> Result<()> {
        match self {
            Self::Legacy { writer, .. } => writer
                .drop_table_in_schema_transaction(catalog, schema, table, opts)
                .await
                .map(|_| ()),
            Self::ControlV1(authority) => authority.drop_table(catalog, schema, table, opts).await,
        }
    }

    /// Drops a table through the native API's implicit `default` catalog
    /// compatibility contract.
    ///
    /// # Errors
    ///
    /// Returns selected-authority mutation errors.
    pub async fn drop_native_table(
        &self,
        namespace: &str,
        table: &str,
        opts: WriteOptions,
    ) -> Result<()> {
        match self {
            Self::Legacy { writer, .. } => writer.drop_table(namespace, table, opts).await,
            Self::ControlV1(authority) => {
                authority
                    .drop_table("default", namespace, table, opts)
                    .await
            }
        }
    }

    /// Updates a table through the native API's `default` catalog only if
    /// `table` still resolves as `expect` admits, checked by the commit.
    ///
    /// # Errors
    ///
    /// Returns `PreconditionFailed` when the identity changed after
    /// authorization, and the selected authority's mutation errors.
    pub async fn update_native_table_expecting(
        &self,
        namespace: &str,
        table: &str,
        patch: TablePatch,
        expect: TableExpectation,
        opts: WriteOptions,
    ) -> Result<Table> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .update_table_expecting(namespace, table, patch, &expect, opts)
                    .await
            }
            Self::ControlV1(authority) => {
                authority
                    .update_table_expecting("default", namespace, table, patch, expect, opts)
                    .await
            }
        }
    }

    /// Drops a table through the native API's `default` catalog only if
    /// `table` still resolves as `expect` admits, checked by the commit.
    ///
    /// # Errors
    ///
    /// Returns `PreconditionFailed` when the identity changed after
    /// authorization, and the selected authority's mutation errors.
    pub async fn drop_native_table_expecting(
        &self,
        namespace: &str,
        table: &str,
        expect: TableExpectation,
        opts: WriteOptions,
    ) -> Result<()> {
        match self {
            Self::Legacy { writer, .. } => {
                writer
                    .drop_table_expecting(namespace, table, &expect, opts)
                    .await
            }
            Self::ControlV1(authority) => authority
                .drop_table_expecting("default", namespace, table, expect, opts)
                .await
                .map(|_| ()),
        }
    }

    /// Drops a table in a catalog and schema only if `table` still resolves as
    /// `expect` admits, checked by the commit.
    ///
    /// With [`TableExpectation::Existing`], success means that this request, or
    /// the replay of its own receipt, dropped exactly that table, so derived
    /// state keyed by its ID may be removed. A replayed receipt that names
    /// another table, or no table, is refused.
    ///
    /// # Errors
    ///
    /// Returns `PreconditionFailed` when the identity changed after
    /// authorization, and the selected authority's mutation errors.
    pub async fn drop_table_expecting(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        expect: TableExpectation,
        opts: WriteOptions,
    ) -> Result<()> {
        match self {
            Self::Legacy { writer, .. } => writer
                .drop_table_in_schema_transaction_expecting(catalog, schema, table, &expect, opts)
                .await
                .map(|_| ()),
            Self::ControlV1(authority) => authority
                .drop_table_expecting(catalog, schema, table, expect, opts)
                .await
                .map(|_| ()),
        }
    }

    /// Looks up the keyed replay of a native table update. The legacy
    /// authority keeps no receipt for an update, so it has nothing to replay.
    ///
    /// # Errors
    ///
    /// Returns receipt decoding and replay admission errors.
    pub async fn keyed_native_update_replay(
        &self,
        namespace: &str,
        table: &str,
        patch: TablePatch,
        opts: WriteOptions,
    ) -> Result<Option<KeyedTableReplay>> {
        match self {
            Self::Legacy { .. } => Ok(None),
            Self::ControlV1(authority) => {
                authority
                    .keyed_update_replay("default", namespace, table, patch, opts)
                    .await
            }
        }
    }

    /// Looks up the keyed replay of a table drop. `format` is the format that
    /// the drop requires, if any: it is part of the request the receipt answers.
    /// The legacy authority keeps no receipt for a drop, so it has nothing to
    /// replay.
    ///
    /// # Errors
    ///
    /// Returns receipt decoding and replay admission errors.
    pub async fn keyed_drop_replay(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        format: Option<TableFormat>,
        opts: WriteOptions,
    ) -> Result<Option<KeyedTableReplay>> {
        match self {
            Self::Legacy { .. } => Ok(None),
            Self::ControlV1(authority) => {
                authority
                    .keyed_drop_replay(catalog, schema, table, format, opts)
                    .await
            }
        }
    }
}

fn validate_write_options_idempotency(opts: &WriteOptions) -> Result<()> {
    if let Some(key) = opts.idempotency_key.as_ref() {
        validate_uuidv7(key.as_str()).map_err(|error| CatalogError::Validation {
            message: error.to_string(),
        })?;
    }
    Ok(())
}

impl From<CatalogRecordV1> for Catalog {
    fn from(record: CatalogRecordV1) -> Self {
        Self {
            id: record.id,
            name: record.name,
            description: record.description,
            properties: record.properties,
            storage_root: record.storage_root,
            created_at: record.created_at,
            updated_at: record.updated_at,
            owner_principal_id: record.owner_principal_id,
        }
    }
}

impl From<SchemaRecordV1> for Schema {
    fn from(record: SchemaRecordV1) -> Self {
        Self {
            id: record.id,
            catalog_id: Some(record.catalog_id),
            name: record.name,
            description: record.description,
            properties: record.properties,
            storage_root: record.storage_root,
            created_at: record.created_at,
            updated_at: record.updated_at,
            owner_principal_id: record.owner_principal_id,
        }
    }
}

impl From<TableRecordV1> for Table {
    fn from(record: TableRecordV1) -> Self {
        Self {
            id: record.id,
            namespace_id: record.schema_id,
            name: record.name,
            description: record.description,
            location: record.location,
            format: record.format,
            table_type: record.table_type,
            properties: record.properties,
            created_at: record.created_at,
            updated_at: record.updated_at,
            owner_principal_id: record.owner_principal_id,
        }
    }
}

impl From<ColumnRecordV1> for Column {
    fn from(record: ColumnRecordV1) -> Self {
        Self {
            id: record.id,
            table_id: record.table_id,
            name: record.name,
            data_type: record.data_type,
            is_nullable: record.is_nullable,
            ordinal: record.ordinal,
            description: record.description,
        }
    }
}

fn response_catalog(response: MutationResponseV1) -> Result<Catalog> {
    match response {
        MutationResponseV1::Catalog(record) => Ok(record.into()),
        _ => Err(response_kind_mismatch("catalog")),
    }
}

fn response_schema(response: MutationResponseV1) -> Result<Schema> {
    match response {
        MutationResponseV1::Schema(record) => Ok(record.into()),
        _ => Err(response_kind_mismatch("schema")),
    }
}

fn response_table(response: MutationResponseV1) -> Result<Table> {
    match response {
        MutationResponseV1::Table(record) => Ok(record.into()),
        _ => Err(response_kind_mismatch("table")),
    }
}

fn response_deleted(response: &MutationResponseV1) -> Result<()> {
    match response {
        MutationResponseV1::Deleted
        | MutationResponseV1::TableDropped(_)
        | MutationResponseV1::TableDroppedFrom { .. }
        | MutationResponseV1::CatalogDropped(_)
        | MutationResponseV1::SchemaDropped { .. } => Ok(()),
        _ => Err(response_kind_mismatch("deleted")),
    }
}

/// The table identity a table mutation carries into its commit, if it has one.
fn table_expectation(command: &FrozenCommand) -> Option<&TableExpectation> {
    match command {
        FrozenCommand::UpdateTable { expect, .. }
        | FrozenCommand::RenameTable { expect, .. }
        | FrozenCommand::DropTable { expect, .. } => Some(expect),
        _ => None,
    }
}

fn response_kind_mismatch(expected: &str) -> CatalogError {
    CatalogError::InvariantViolation {
        message: format!("idempotency receipt response is not a {expected} result"),
    }
}

fn freeze_mutation(
    family: &'static str,
    command: &FrozenCommand,
    opts: WriteOptions,
) -> Result<FrozenMutation> {
    let mut request = command_value(command);
    if let Some(TableExpectation::ExistingWithFormat { format, .. }) = table_expectation(command) {
        // A receipt may answer a format-bound request only if the committed write had that guard.
        let fields = request
            .as_object_mut()
            .ok_or_else(|| CatalogError::InvariantViolation {
                message: "table mutation request is not a JSON object".to_string(),
            })?;
        fields.insert(
            "expected_format".to_string(),
            serde_json::Value::String(format.as_str().to_string()),
        );
    }
    // Absent when unset, so the digests of other requests stay the same.
    if matches!(command, FrozenCommand::RegisterTable { .. })
        && let (Some(digest), Some(fields)) = (&opts.request_digest, request.as_object_mut())
    {
        fields.insert("request_digest".to_string(), digest.as_str().into());
    }
    let canonical = serde_json::to_vec(&request).map_err(|error| serialization_error(&error))?;
    let digest = sha256_hex(&canonical);
    let idempotency_hash = opts
        .idempotency_key
        .as_ref()
        .map(|key| sha256_hex(key.as_str().as_bytes()));
    // The projection intent id is derived from the operation id alone, while
    // the receipt key is scoped by family. Folding the family into a keyed
    // operation id keeps one idempotency key reusable across families
    // without colliding on that family-agnostic identity. A keyed retry after
    // its receipt was purged re-executes under the same operation id. While
    // the earlier intent is still retained, staging fails closed with a
    // projection-intent conflict until the worker drains and trims it.
    let operation_id = opts.idempotency_key.as_ref().map_or_else(
        || format!("op-{}", Ulid::new().to_string().to_ascii_lowercase()),
        |key| {
            let scoped = sha256_hex(format!("{family}\0{}", key.as_str()).as_bytes());
            format!("op-{}", &scoped[..32])
        },
    );
    let receipt_identity = idempotency_hash.as_deref().unwrap_or(&operation_id);
    let receipt_key = receipt_key(family, receipt_identity);
    Ok(FrozenMutation {
        operation_id,
        family,
        digest,
        // The admitted principal replaces the service actor (ADR-045
        // section 4.4).
        actor: opts.caller.as_ref().map_or_else(
            || opts.actor.unwrap_or_else(|| "api".to_string()),
            |caller| caller.principal_id().to_string(),
        ),
        occurred_at_ms: Utc::now().timestamp_millis(),
        receipt_key,
        request_id: opts.request_id,
        decision_audit: opts.decision_audit,
        caller: opts.caller,
        decision_sink: opts.decision_sink,
        expected_path: opts.expected_path,
        unattributed_receipts: opts.unattributed_receipts,
        command: command.clone(),
    })
}

#[allow(clippy::too_many_lines)]
fn command_value(command: &FrozenCommand) -> serde_json::Value {
    match command {
        FrozenCommand::CreateCatalog {
            name,
            description,
            properties,
            storage_root,
            ..
        } => serde_json::json!({
            "type": "create_catalog",
            "name": name,
            "description": description,
            "properties": properties,
            "storage_root": storage_root,
        }),
        FrozenCommand::PatchCatalog { name, patch } => serde_json::json!({
            "type": "patch_catalog",
            "name": name,
            "description": patch.description,
            "new_name": patch.new_name,
            "properties": patch.properties,
            "storage_root": patch.storage_root,
        }),
        FrozenCommand::DeleteCatalog { name, force } => serde_json::json!({
            "type": "delete_catalog",
            "name": name,
            "force": force,
        }),
        FrozenCommand::CreateSchema {
            catalog,
            name,
            description,
            properties,
            storage_root,
            ..
        } => serde_json::json!({
            "type": "create_schema",
            "catalog": catalog,
            "name": name,
            "description": description,
            "properties": properties,
            "storage_root": storage_root,
        }),
        FrozenCommand::PatchSchema {
            catalog,
            name,
            patch,
        } => serde_json::json!({
            "type": "patch_schema",
            "catalog": catalog,
            "name": name,
            "description": patch.description,
            "new_name": patch.new_name,
            "properties": patch.properties,
            "storage_root": patch.storage_root,
        }),
        FrozenCommand::DeleteSchema {
            catalog,
            name,
            force,
        } => serde_json::json!({
            "type": "delete_schema",
            "catalog": catalog,
            "name": name,
            "force": force,
        }),
        FrozenCommand::RegisterTable {
            catalog,
            schema,
            request,
            ..
        } => serde_json::json!({
            "type": "register_table",
            "catalog": catalog,
            "schema": schema,
            "name": request.name,
            "description": request.description,
            "location": request.location,
            "format": request.format,
            "table_type": request.table_type,
            "properties": request.properties,
            "columns": request.columns.iter().map(|column| serde_json::json!({
                "name": column.name,
                "data_type": column.data_type,
                "is_nullable": column.is_nullable,
                "ordinal": column.ordinal,
                "description": column.description,
            })).collect::<Vec<_>>(),
        }),
        FrozenCommand::UpdateTable {
            catalog,
            schema,
            name,
            patch,
            ..
        } => serde_json::json!({
            "type": "update_table",
            "catalog": catalog,
            "schema": schema,
            "name": name,
            "description": patch.description,
            "location": patch.location,
            "format": patch.format,
        }),
        FrozenCommand::RenameTable {
            catalog,
            schema,
            name,
            new_name,
            expect: _,
        } => serde_json::json!({
            "type": "rename_table",
            "catalog": catalog,
            "schema": schema,
            "name": name,
            "new_name": new_name,
        }),
        FrozenCommand::DropTable {
            catalog,
            schema,
            name,
            ..
        } => serde_json::json!({
            "type": "drop_table",
            "catalog": catalog,
            "schema": schema,
            "name": name,
        }),
    }
}

async fn load_receipt(txn: &mut impl SchemaPointTxn, key: &[u8]) -> Result<Option<StoredReceipt>> {
    txn.point_get(key)
        .await?
        .map(|value| StoredReceipt::decode(value.bytes()))
        .transpose()
}

async fn load_receipt_v2(
    txn: &mut ControlMvpTxn,
    key: &[u8],
) -> Result<Option<IdempotencyReceiptV2>> {
    txn.get(key)
        .await?
        .map(|value| decode_receipt_v2(value.bytes()))
        .transpose()
}

/// Decodes a bounded authority-8 receipt, whose version is always 2.
fn decode_receipt_v2(bytes: &[u8]) -> Result<IdempotencyReceiptV2> {
    let receipt: IdempotencyReceiptV2 = decode_json(bytes, "bounded catalog idempotency receipt")?;
    if receipt.version != 2 {
        return Err(CatalogError::UnsupportedAuthorityFormat {
            message: format!(
                "unsupported bounded catalog idempotency receipt version {}",
                receipt.version
            ),
        });
    }
    Ok(receipt)
}

fn commit_record_bytes_v2(
    frozen: &FrozenMutation,
    response: &MutationResponseV1,
    logical_commit_id: &str,
    logical_sequence: u64,
) -> Result<(Bytes, Bytes)> {
    let receipt = IdempotencyReceiptV2 {
        version: 2,
        operation_family: frozen.family.into(),
        request_digest: frozen.digest.clone(),
        response: old_format_response(response),
        logical_commit_id: logical_commit_id.into(),
        logical_sequence,
    };
    let audit = CatalogAuditRecordV2 {
        version: 2,
        operation_id: frozen.operation_id.clone(),
        operation_family: frozen.family.into(),
        request_digest: frozen.digest.clone(),
        actor: frozen.actor.clone(),
        occurred_at_ms: frozen.occurred_at_ms,
        logical_commit_id: logical_commit_id.into(),
        logical_sequence,
    };
    Ok((
        encode_json(&receipt, "receipt")?,
        encode_json(&audit, "audit")?,
    ))
}

async fn stage_commit_records_v2(
    txn: &mut ControlMvpTxn,
    frozen: &FrozenMutation,
    response: &MutationResponseV1,
    logical_commit_id: &str,
    logical_sequence: u64,
) -> Result<()> {
    let (receipt, audit) =
        commit_record_bytes_v2(frozen, response, logical_commit_id, logical_sequence)?;
    // The bounded (format 8) authority is test-only and refuses expiry
    // hints, so its receipt stays a plain put with no retention window.
    txn.put(&frozen.receipt_key, receipt).await?;
    // The audit record is projection-only: it rides the intent and never
    // lands in the authority KV.
    txn.stage_projection_intent_v2(
        frozen.operation_id.clone(),
        CATALOG_PARQUET_PROJECTION_CONSUMER_ID,
        audit,
    )
    .await
}

/// Stages the receipt and the audit projection intent of the mutation this
/// transaction will commit. The receipt is the only commit record in the
/// authority KV and carries [`CATALOG_RECEIPT_RETENTION_MS`] from the
/// mutation's frozen `occurred_at_ms` as its purge-eligibility hint; the audit
/// record is the intent payload and is never written as a KV row.
async fn stage_commit_records(
    txn: &mut ControlMvpTxn,
    frozen: &FrozenMutation,
    response: &MutationResponseV1,
    predicted: &StateToken,
    binding: Option<&arco_core::ReplayBinding>,
    lifetime: ReceiptLifetime,
) -> Result<()> {
    let (receipt, expires_at_ms, audit) = commit_record_bytes(
        frozen,
        response,
        &commit_records::CommitSource::from_token(predicted),
        binding,
        lifetime,
    )?;
    txn.put_with_expiry(&frozen.receipt_key, receipt, expires_at_ms)
        .await?;
    txn.stage_projection_intent(
        frozen.operation_id.clone(),
        CATALOG_PARQUET_PROJECTION_CONSUMER_ID,
        audit,
    )
    .await?;
    Ok(())
}

fn commit_record_bytes(
    frozen: &FrozenMutation,
    response: &MutationResponseV1,
    predicted: &commit_records::CommitSource,
    binding: Option<&arco_core::ReplayBinding>,
    lifetime: ReceiptLifetime,
) -> Result<(Bytes, i64, Bytes)> {
    // Before the scope's marker, or without a principal, the receipt keeps
    // the version 1 format and the default retention. After it, the receipt
    // is bound to its caller (version 3) and records its lifetime.
    let (receipt, expires_at_ms) = match binding {
        None => (
            encode_json(
                &IdempotencyReceiptV1 {
                    version: RECORD_VERSION,
                    operation_family: frozen.family.to_string(),
                    request_digest: frozen.digest.clone(),
                    response: old_format_response(response),
                    authority_manifest_id: predicted.authority_manifest_id().to_string(),
                    logical_sequence: predicted.logical_sequence(),
                },
                "catalog idempotency receipt",
            )?,
            frozen
                .occurred_at_ms
                .saturating_add(CATALOG_RECEIPT_RETENTION_MS),
        ),
        Some(binding) => {
            let replayable_until_ms = frozen.occurred_at_ms.saturating_add(lifetime.as_millis());
            (
                encode_json(
                    &IdempotencyReceiptV3 {
                        version: BOUND_RECEIPT_VERSION,
                        operation_family: frozen.family.to_string(),
                        request_digest: frozen.digest.clone(),
                        response: response.clone(),
                        authority_manifest_id: predicted.authority_manifest_id().to_string(),
                        logical_sequence: predicted.logical_sequence(),
                        binding: binding.clone(),
                        replayable_until_ms,
                    },
                    "bound catalog idempotency receipt",
                )?,
                replayable_until_ms,
            )
        }
    };
    let audit = CatalogAuditRecordV1 {
        version: if frozen.decision_audit.is_some() {
            2
        } else {
            RECORD_VERSION
        },
        operation_id: frozen.operation_id.clone(),
        operation_family: frozen.family.to_string(),
        request_digest: frozen.digest.clone(),
        actor: frozen.actor.clone(),
        occurred_at_ms: frozen.occurred_at_ms,
        authority_manifest_id: predicted.authority_manifest_id().to_string(),
        logical_sequence: predicted.logical_sequence(),
        decision_audit: frozen
            .decision_audit
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|error| CatalogError::Serialization {
                message: error.to_string(),
            })?,
    };
    Ok((
        receipt,
        expires_at_ms,
        encode_json(&audit, "catalog audit record")?,
    ))
}

#[allow(clippy::too_many_lines)]
async fn apply_command(
    txn: &mut ControlMvpTxn,
    command: &FrozenCommand,
    occurred_at_ms: i64,
    owner: Option<&str>,
    owners_allowed: bool,
) -> Result<MutationResponseV1> {
    match command {
        FrozenCommand::CreateCatalog {
            id,
            name,
            description,
            properties,
            storage_root,
        } => {
            stage_catalog(
                txn,
                id,
                name,
                description.clone(),
                properties.clone(),
                storage_root.clone(),
                occurred_at_ms,
                owner,
            )
            .await
        }
        FrozenCommand::PatchCatalog { name, patch } => {
            patch_catalog(txn, name, patch.clone(), occurred_at_ms, owners_allowed).await
        }
        FrozenCommand::DeleteCatalog { name, force } => delete_catalog(txn, name, *force).await,
        FrozenCommand::CreateSchema {
            id,
            catalog,
            name,
            description,
            properties,
            storage_root,
        } => {
            create_schema(
                txn,
                id,
                catalog,
                name,
                description.clone(),
                properties.clone(),
                storage_root.clone(),
                occurred_at_ms,
                owner,
            )
            .await
        }
        FrozenCommand::PatchSchema {
            catalog,
            name,
            patch,
        } => {
            patch_schema(
                txn,
                catalog,
                name,
                patch.clone(),
                occurred_at_ms,
                owners_allowed,
            )
            .await
        }
        FrozenCommand::DeleteSchema {
            catalog,
            name,
            force,
        } => delete_schema(txn, catalog, name, *force).await,
        FrozenCommand::RegisterTable {
            id,
            column_ids,
            catalog,
            schema,
            request,
        } => {
            register_table(
                txn,
                id,
                column_ids,
                catalog,
                schema,
                request.clone(),
                occurred_at_ms,
                owner,
            )
            .await
        }
        FrozenCommand::UpdateTable {
            catalog,
            schema,
            name,
            patch,
            expect,
        } => {
            update_table(
                txn,
                catalog,
                schema,
                name,
                patch.clone(),
                occurred_at_ms,
                owners_allowed,
                expect,
            )
            .await
        }
        FrozenCommand::RenameTable {
            catalog,
            schema,
            name,
            new_name,
            expect,
        } => {
            rename_table(
                txn,
                catalog,
                schema,
                name,
                new_name,
                occurred_at_ms,
                owners_allowed,
                expect,
            )
            .await
        }
        FrozenCommand::DropTable {
            catalog,
            schema,
            name,
            expect,
        } => drop_table(txn, catalog, schema, name, expect).await,
    }
}

#[allow(clippy::too_many_arguments)]
async fn stage_catalog(
    txn: &mut (impl SchemaPointTxn + ?Sized),
    id: &str,
    name: &str,
    description: Option<String>,
    properties: Option<BTreeMap<String, String>>,
    storage_root: Option<String>,
    occurred_at_ms: i64,
    owner: Option<&str>,
) -> Result<MutationResponseV1> {
    validate_name(name, "catalog")?;
    let index_key = name_index_key(CATALOG_KIND, None, name);
    assert_name_available(txn, &index_key, "catalog", name).await?;
    let record = CatalogRecordV1 {
        version: owned_record_version(owner),
        id: id.to_string(),
        name: name.to_string(),
        description,
        properties,
        storage_root,
        created_at: occurred_at_ms,
        updated_at: occurred_at_ms,
        owner_principal_id: owner.map(str::to_string),
    };
    txn.point_put(
        &object_key(CATALOG_KIND, id),
        encode_json(&record, "catalog object")?,
    )
    .await?;
    txn.point_put(&index_key, Bytes::copy_from_slice(id.as_bytes()))
        .await?;
    Ok(MutationResponseV1::Catalog(record))
}

async fn patch_catalog(
    txn: &mut ControlMvpTxn,
    name: &str,
    patch: CatalogPatch,
    occurred_at_ms: i64,
    owners_allowed: bool,
) -> Result<MutationResponseV1> {
    let (old_index, mut record) = resolve_catalog(txn, name).await?;
    ensure_record_writable(&record, owners_allowed)?;
    let next_name = patch
        .new_name
        .clone()
        .unwrap_or_else(|| record.name.clone());
    validate_name(&next_name, "catalog")?;
    if record.name == "default" && next_name != record.name {
        return Err(CatalogError::Validation {
            message: "default catalog cannot be renamed".to_string(),
        });
    }
    if next_name == "default" && record.name != "default" {
        return Err(CatalogError::Validation {
            message: "catalogs cannot be renamed to reserved name 'default'".to_string(),
        });
    }
    if next_name != record.name {
        let next_index = name_index_key(CATALOG_KIND, None, &next_name);
        assert_name_available(txn, &next_index, "catalog", &next_name).await?;
        txn.delete(&old_index).await?;
        txn.put(&next_index, Bytes::copy_from_slice(record.id.as_bytes()))
            .await?;
        record.name = next_name;
    }
    if let Some(description) = patch.description {
        record.description = description;
    }
    if let Some(properties) = patch.properties {
        record.properties = properties;
    }
    if let Some(storage_root) = patch.storage_root {
        record.storage_root = storage_root;
    }
    record.updated_at = occurred_at_ms;
    txn.put(
        &object_key(CATALOG_KIND, &record.id),
        encode_json(&record, "catalog object")?,
    )
    .await?;
    Ok(MutationResponseV1::Catalog(record))
}

async fn delete_catalog(
    txn: &mut ControlMvpTxn,
    name: &str,
    force: bool,
) -> Result<MutationResponseV1> {
    if name == "default" {
        return Err(CatalogError::Validation {
            message: "default catalog cannot be deleted".to_string(),
        });
    }
    let (index_key, record) = resolve_catalog(txn, name).await?;
    let schemas = txn_scan_decoded::<SchemaRecordV1>(txn, &object_prefix(SCHEMA_KIND)).await?;
    let children = schemas
        .into_iter()
        .filter(|(_, schema)| schema.catalog_id == record.id)
        .collect::<Vec<_>>();
    if !force && !children.is_empty() {
        return Err(CatalogError::PreconditionFailed {
            message: format!("catalog {name} is not empty"),
        });
    }
    for (schema_key, schema) in children {
        delete_schema_record(txn, schema_key, schema, true).await?;
    }
    txn.delete(&index_key).await?;
    txn.delete(&object_key(CATALOG_KIND, &record.id)).await?;
    Ok(MutationResponseV1::CatalogDropped(record.id))
}

#[allow(
    clippy::too_many_arguments,
    reason = "the frozen command fields remain explicit at the shared interpreter boundary"
)]
async fn create_schema(
    txn: &mut (impl SchemaPointTxn + ?Sized),
    id: &str,
    catalog: &str,
    name: &str,
    description: Option<String>,
    properties: Option<BTreeMap<String, String>>,
    storage_root: Option<String>,
    occurred_at_ms: i64,
    owner: Option<&str>,
) -> Result<MutationResponseV1> {
    validate_name(name, "schema")?;
    let (_, catalog_record) = resolve_catalog(txn, catalog).await?;
    stage_schema(
        txn,
        id,
        catalog_record.id,
        name,
        description,
        properties,
        storage_root,
        occurred_at_ms,
        owner,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn stage_schema(
    txn: &mut (impl SchemaPointTxn + ?Sized),
    id: &str,
    catalog_id: String,
    name: &str,
    description: Option<String>,
    properties: Option<BTreeMap<String, String>>,
    storage_root: Option<String>,
    occurred_at_ms: i64,
    owner: Option<&str>,
) -> Result<MutationResponseV1> {
    let index_key = name_index_key(SCHEMA_KIND, Some(&catalog_id), name);
    assert_name_available(txn, &index_key, "schema", name).await?;
    let record = SchemaRecordV1 {
        version: owned_record_version(owner),
        id: id.to_string(),
        catalog_id,
        name: name.to_string(),
        description,
        properties,
        storage_root,
        created_at: occurred_at_ms,
        updated_at: occurred_at_ms,
        owner_principal_id: owner.map(str::to_string),
    };
    txn.point_put(
        &object_key(SCHEMA_KIND, id),
        encode_json(&record, "schema object")?,
    )
    .await?;
    txn.point_put(&index_key, Bytes::copy_from_slice(id.as_bytes()))
        .await?;
    Ok(MutationResponseV1::Schema(record))
}

async fn patch_schema(
    txn: &mut ControlMvpTxn,
    catalog: &str,
    name: &str,
    patch: SchemaPatch,
    occurred_at_ms: i64,
    owners_allowed: bool,
) -> Result<MutationResponseV1> {
    let (_, catalog_record) = resolve_catalog(txn, catalog).await?;
    let (old_index, mut record) = resolve_schema(txn, &catalog_record.id, name).await?;
    ensure_record_writable(&record, owners_allowed)?;
    let next_name = patch
        .new_name
        .clone()
        .unwrap_or_else(|| record.name.clone());
    validate_name(&next_name, "schema")?;
    if next_name != record.name {
        let next_index = name_index_key(SCHEMA_KIND, Some(&catalog_record.id), &next_name);
        assert_name_available(txn, &next_index, "schema", &next_name).await?;
        txn.delete(&old_index).await?;
        txn.put(&next_index, Bytes::copy_from_slice(record.id.as_bytes()))
            .await?;
        record.name = next_name;
    }
    if let Some(description) = patch.description {
        record.description = description;
    }
    if let Some(properties) = patch.properties {
        record.properties = properties;
    }
    if let Some(storage_root) = patch.storage_root {
        record.storage_root = storage_root;
    }
    record.updated_at = occurred_at_ms;
    txn.put(
        &object_key(SCHEMA_KIND, &record.id),
        encode_json(&record, "schema object")?,
    )
    .await?;
    Ok(MutationResponseV1::Schema(record))
}

async fn delete_schema(
    txn: &mut ControlMvpTxn,
    catalog: &str,
    name: &str,
    force: bool,
) -> Result<MutationResponseV1> {
    let (_, catalog_record) = resolve_catalog(txn, catalog).await?;
    let (_index, record) = resolve_schema(txn, &catalog_record.id, name).await?;
    let key = object_key(SCHEMA_KIND, &record.id);
    let dropped = MutationResponseV1::SchemaDropped {
        catalog_id: record.catalog_id.clone(),
        id: record.id.clone(),
    };
    delete_schema_record(txn, key, record, force).await?;
    Ok(dropped)
}

#[allow(clippy::too_many_arguments)]
async fn register_table(
    txn: &mut ControlMvpTxn,
    id: &str,
    column_ids: &[String],
    catalog: &str,
    schema: &str,
    mut request: RegisterTableInSchemaRequest,
    occurred_at_ms: i64,
    owner: Option<&str>,
) -> Result<MutationResponseV1> {
    validate_name(&request.name, "table")?;
    validate_columns(&request.columns, column_ids)?;
    request.format = Some(normalize_new_table_format(request.format.as_deref())?);
    let (_, catalog_record) = resolve_catalog(txn, catalog).await?;
    let (_, schema_record) = resolve_schema(txn, &catalog_record.id, schema).await?;
    let index_key = name_index_key(TABLE_KIND, Some(&schema_record.id), &request.name);
    assert_name_available(txn, &index_key, "table", &request.name).await?;
    let record = TableRecordV1 {
        version: owned_record_version(owner),
        id: id.to_string(),
        schema_id: schema_record.id,
        name: request.name,
        description: request.description,
        location: request.location,
        format: request.format,
        table_type: request.table_type,
        properties: request.properties,
        created_at: occurred_at_ms,
        updated_at: occurred_at_ms,
        owner_principal_id: owner.map(str::to_string),
    };
    require_separate_files(txn, &record).await?;
    txn.put(
        &object_key(TABLE_KIND, id),
        encode_json(&record, "table object")?,
    )
    .await?;
    txn.put(&index_key, Bytes::copy_from_slice(id.as_bytes()))
        .await?;
    for (definition, column_id) in request.columns.into_iter().zip(column_ids) {
        let column = ColumnRecordV1 {
            version: RECORD_VERSION,
            id: column_id.clone(),
            table_id: id.to_string(),
            name: definition.name,
            data_type: definition.data_type,
            is_nullable: definition.is_nullable,
            ordinal: definition.ordinal,
            description: definition.description,
        };
        txn.put(
            &column_key(id, column.ordinal, &column.id)?,
            encode_json(&column, "column object")?,
        )
        .await?;
    }
    Ok(MutationResponseV1::Table(record))
}

#[allow(clippy::too_many_arguments)]
async fn update_table(
    txn: &mut ControlMvpTxn,
    catalog: &str,
    schema: &str,
    name: &str,
    patch: TablePatch,
    occurred_at_ms: i64,
    owners_allowed: bool,
    expect: &TableExpectation,
) -> Result<MutationResponseV1> {
    let (_, catalog_record) = resolve_catalog(txn, catalog).await?;
    let (_, schema_record) = resolve_schema(txn, &catalog_record.id, schema).await?;
    let (_, mut record) = resolve_table_expecting(txn, &schema_record.id, name, expect).await?;
    ensure_record_writable(&record, owners_allowed)?;
    let format = record.format.clone();
    if let Some(description) = patch.description {
        record.description = description;
    }
    if let Some(location) = patch.location
        && location != record.location
    {
        return Err(CatalogError::Validation {
            message: LOCATION_IS_FIXED.to_string(),
        });
    }
    if let Some(format) = patch.format {
        record.format = format
            .as_deref()
            .map(TableFormat::normalize)
            .transpose()
            .map_err(CatalogError::from)?;
    }
    if record.format != format {
        let tables = workspace_tables(txn).await?;
        let scope = txn.scope();
        crate::table_location::require_unshared_files(
            scope.tenant_id(),
            scope.workspace_id(),
            &Table::from(record.clone()),
            &tables,
        )?;
    }
    record.updated_at = occurred_at_ms;
    txn.put(
        &object_key(TABLE_KIND, &record.id),
        encode_json(&record, "table object")?,
    )
    .await?;
    Ok(MutationResponseV1::Table(record))
}

#[allow(clippy::too_many_arguments)]
async fn rename_table(
    txn: &mut ControlMvpTxn,
    catalog: &str,
    schema: &str,
    name: &str,
    new_name: &str,
    occurred_at_ms: i64,
    owners_allowed: bool,
    expect: &TableExpectation,
) -> Result<MutationResponseV1> {
    validate_name(new_name, "table")?;
    let (_, catalog_record) = resolve_catalog(txn, catalog).await?;
    let (_, schema_record) = resolve_schema(txn, &catalog_record.id, schema).await?;
    let (old_index, mut record) =
        resolve_table_expecting(txn, &schema_record.id, name, expect).await?;
    ensure_record_writable(&record, owners_allowed)?;
    if new_name != record.name {
        let next_index = name_index_key(TABLE_KIND, Some(&schema_record.id), new_name);
        assert_name_available(txn, &next_index, "table", new_name).await?;
        txn.delete(&old_index).await?;
        txn.put(&next_index, Bytes::copy_from_slice(record.id.as_bytes()))
            .await?;
        record.name = new_name.to_string();
        record.updated_at = occurred_at_ms;
        txn.put(
            &object_key(TABLE_KIND, &record.id),
            encode_json(&record, "table object")?,
        )
        .await?;
    }
    Ok(MutationResponseV1::Table(record))
}

async fn drop_table(
    txn: &mut ControlMvpTxn,
    catalog: &str,
    schema: &str,
    name: &str,
    expect: &TableExpectation,
) -> Result<MutationResponseV1> {
    let (_, catalog_record) = resolve_catalog(txn, catalog).await?;
    let (_, schema_record) = resolve_schema(txn, &catalog_record.id, schema).await?;
    let (index_key, record) = resolve_table_expecting(txn, &schema_record.id, name, expect).await?;
    let dropped = MutationResponseV1::TableDroppedFrom {
        catalog_id: catalog_record.id,
        schema_id: schema_record.id,
        id: record.id.clone(),
    };
    delete_table_record(txn, index_key, record).await?;
    Ok(dropped)
}

async fn delete_schema_record(
    txn: &mut ControlMvpTxn,
    object_key: Vec<u8>,
    schema: SchemaRecordV1,
    force: bool,
) -> Result<()> {
    let tables = txn_scan_decoded::<TableRecordV1>(txn, &object_prefix(TABLE_KIND)).await?;
    let children = tables
        .into_iter()
        .filter(|(_, table)| table.schema_id == schema.id)
        .collect::<Vec<_>>();
    if !force && !children.is_empty() {
        return Err(CatalogError::PreconditionFailed {
            message: format!("schema {} is not empty", schema.name),
        });
    }
    for (_, table) in children {
        let index_key = name_index_key(TABLE_KIND, Some(&schema.id), &table.name);
        delete_table_record(txn, index_key, table).await?;
    }
    txn.delete(&name_index_key(
        SCHEMA_KIND,
        Some(&schema.catalog_id),
        &schema.name,
    ))
    .await?;
    txn.delete(&object_key).await
}

async fn delete_table_record(
    txn: &mut ControlMvpTxn,
    index_key: Vec<u8>,
    table: TableRecordV1,
) -> Result<()> {
    let columns = txn_scan_pairs(txn, &column_prefix(&table.id)).await?;
    for (key, _) in columns {
        txn.delete(&key).await?;
    }
    txn.delete(&index_key).await?;
    txn.delete(&object_key(TABLE_KIND, &table.id)).await
}

/// Requires that the names of `expected` lead to the same objects in `txn`, whose
/// commit fails if that changes.
async fn require_expected_path(
    txn: &mut ControlMvpTxn,
    expected: Option<&ObjectPath>,
) -> Result<()> {
    let Some(expected) = expected else {
        return Ok(());
    };
    let (catalog, schema) = expected.names();
    let catalog_id = lookup_index(txn, &name_index_key(CATALOG_KIND, None, catalog)).await?;
    let schema_id = match (&catalog_id, schema) {
        (Some(catalog_id), Some(schema)) => {
            lookup_index(txn, &name_index_key(SCHEMA_KIND, Some(catalog_id), schema)).await?
        }
        _ => None,
    };
    let mut current = ObjectPath::catalog(catalog, catalog_id);
    if let Some(schema) = schema {
        current = current.with_schema(schema, schema_id);
    }
    expected.require_current(&current)
}

async fn resolve_catalog(
    txn: &mut (impl SchemaPointTxn + ?Sized),
    name: &str,
) -> Result<(Vec<u8>, CatalogRecordV1)> {
    let index_key = name_index_key(CATALOG_KIND, None, name);
    let id = require_index(txn, &index_key, "catalog", name).await?;
    let record = require_record(txn, &object_key(CATALOG_KIND, &id), "catalog", name).await?;
    Ok((index_key, record))
}

async fn resolve_schema(
    txn: &mut ControlMvpTxn,
    catalog_id: &str,
    name: &str,
) -> Result<(Vec<u8>, SchemaRecordV1)> {
    let index_key = name_index_key(SCHEMA_KIND, Some(catalog_id), name);
    let id = require_index(txn, &index_key, "schema", name).await?;
    let record = require_record(txn, &object_key(SCHEMA_KIND, &id), "schema", name).await?;
    Ok((index_key, record))
}

/// Resolves a table by name and admits the resolution against `expect` under
/// the same transaction the mutation writes in. An unresolved name is
/// `NotFound` only when the expectation allowed the name to be absent.
async fn resolve_table_expecting(
    txn: &mut ControlMvpTxn,
    schema_id: &str,
    name: &str,
    expect: &TableExpectation,
) -> Result<(Vec<u8>, TableRecordV1)> {
    let index_key = name_index_key(TABLE_KIND, Some(schema_id), name);
    let observed = txn
        .point_get(&index_key)
        .await?
        .map(|value| decode_index_id(value.bytes()))
        .transpose()?;
    expect.admit_id(observed.as_deref())?;
    let id = observed.ok_or_else(|| CatalogError::NotFound {
        entity: "table".to_string(),
        name: name.to_string(),
    })?;
    let record: TableRecordV1 =
        require_record(txn, &object_key(TABLE_KIND, &id), "table", name).await?;
    if record.id != id || record.schema_id != schema_id || record.name != name {
        return Err(CatalogError::InvariantViolation {
            message: format!("table name index does not match its object {id}"),
        });
    }
    expect.admit(Some((&record.id, record.format.as_deref())))?;
    Ok((index_key, record))
}

async fn lookup_index(
    txn: &mut (impl SchemaPointTxn + ?Sized),
    key: &[u8],
) -> Result<Option<String>> {
    txn.point_get(key)
        .await?
        .map(|value| decode_index_id(value.bytes()))
        .transpose()
}

async fn require_index(
    txn: &mut (impl SchemaPointTxn + ?Sized),
    key: &[u8],
    entity: &str,
    name: &str,
) -> Result<String> {
    lookup_index(txn, key)
        .await?
        .ok_or_else(|| CatalogError::NotFound {
            entity: entity.to_string(),
            name: name.to_string(),
        })
}

async fn require_record<T: AuthorityRecord>(
    txn: &mut (impl SchemaPointTxn + ?Sized),
    key: &[u8],
    entity: &str,
    name: &str,
) -> Result<T> {
    txn.point_get(key)
        .await?
        .map(|value| decode_authority_record(value.bytes()))
        .transpose()?
        .ok_or_else(|| CatalogError::InvariantViolation {
            message: format!("{entity} name index for {name} points to a missing object"),
        })
}

async fn assert_name_available(
    txn: &mut (impl SchemaPointTxn + ?Sized),
    key: &[u8],
    entity: &str,
    name: &str,
) -> Result<()> {
    if txn.point_get(key).await?.is_some() {
        return Err(CatalogError::AlreadyExists {
            entity: entity.to_string(),
            name: name.to_string(),
        });
    }
    txn.point_assert_absent(key).await
}

/// Applies [`crate::table_location`] to the tables this transaction commits on.
/// The commit compares the authority head, so a table registered meanwhile
/// makes it start again.
async fn require_separate_files(txn: &mut ControlMvpTxn, record: &TableRecordV1) -> Result<()> {
    let tables = workspace_tables(txn).await?;
    let scope = txn.scope();
    crate::table_location::require_separate_files(
        scope.tenant_id(),
        scope.workspace_id(),
        &Table::from(record.clone()),
        &tables,
    )
}

/// The tables to compare a location with. There is no index of locations, so
/// this reads all of them, and any change to a table makes the commit retry.
async fn workspace_tables(txn: &mut ControlMvpTxn) -> Result<Vec<Table>> {
    match txn_scan_decoded::<TableRecordV1>(txn, &object_prefix(TABLE_KIND)).await {
        Ok(rows) => Ok(rows.into_iter().map(|(_, row)| Table::from(row)).collect()),
        // A bounded authority reads at most 16 blocks in a transaction.
        Err(CatalogError::MaintenanceBackpressure { .. }) => {
            Err(CatalogError::MaintenanceBackpressure {
                message: "the workspace has too many tables for this authority format: a new \
                          location or format is compared with every table, and the format cannot \
                          read them in one transaction; nothing was changed"
                    .into(),
            })
        }
        Err(error) => Err(error),
    }
}

async fn txn_scan_decoded<T: AuthorityRecord>(
    txn: &mut ControlMvpTxn,
    prefix: &[u8],
) -> Result<Vec<(Vec<u8>, T)>> {
    txn_scan_pairs(txn, prefix)
        .await?
        .into_iter()
        .map(|(key, bytes)| decode_authority_record(&bytes).map(|value| (key, value)))
        .collect()
}

async fn txn_scan_pairs(txn: &mut ControlMvpTxn, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
    let mut pairs = Vec::new();
    let mut continuation: Option<ScanContinuation> = None;
    loop {
        let mut request = ScanRequest::new(prefix).with_limits(10_000, 4 * 1024 * 1024, 64);
        if let Some(token) = continuation.take() {
            request = request.with_token(token);
        }
        let page = txn.scan(request).await?;
        pairs.extend(
            page.entries()
                .iter()
                .map(|entry| (entry.key().to_vec(), entry.value().bytes().clone())),
        );
        continuation = page.continuation().cloned();
        if continuation.is_none() {
            return Ok(pairs);
        }
    }
}

fn validate_name(name: &str, entity: &str) -> Result<()> {
    if name.trim().is_empty() || name.chars().any(char::is_control) || name.len() > 255 {
        return Err(CatalogError::Validation {
            message: format!(
                "{entity} name must be nonblank, at most 255 bytes, and contain no control characters"
            ),
        });
    }
    Ok(())
}

fn validate_columns(columns: &[ColumnDefinition], ids: &[String]) -> Result<()> {
    if columns.len() != ids.len() {
        return Err(CatalogError::InvariantViolation {
            message: "frozen table column IDs do not match the request".to_string(),
        });
    }
    let mut names = BTreeSet::new();
    for (expected, column) in columns.iter().enumerate() {
        validate_name(&column.name, "column")?;
        if column.data_type.trim().is_empty() {
            return Err(CatalogError::Validation {
                message: format!("column {} has an empty data type", column.name),
            });
        }
        let expected = i32::try_from(expected).map_err(|_| CatalogError::Validation {
            message: "table has too many columns".to_string(),
        })?;
        if column.ordinal != expected {
            return Err(CatalogError::Validation {
                message: "column ordinals must be contiguous and start at zero".to_string(),
            });
        }
        if !names.insert(column.name.as_str()) {
            return Err(CatalogError::AlreadyExists {
                entity: "column".to_string(),
                name: column.name.clone(),
            });
        }
    }
    Ok(())
}

fn normalize_new_table_format(format: Option<&str>) -> Result<String> {
    format.map_or_else(
        || Ok(TableFormat::default_for_new_tables().as_str().to_string()),
        |value| TableFormat::normalize(value).map_err(CatalogError::from),
    )
}

async fn catalog_state_from_reader(reader: &dyn ArcoStateReader) -> Result<CatalogState> {
    let mut state = catalog_identity_rows(reader).await?;
    state.columns = scan_reader_values(reader, &object_prefix(COLUMN_KIND))
        .await?
        .into_iter()
        .map(|bytes| decode_column(&bytes).map(|column| ColumnRecord::from(&Column::from(column))))
        .collect::<Result<Vec<_>>>()?;
    Ok(state)
}

// Read identity rows from one pinned revision, never from mutable projections.
pub(crate) async fn migration_catalog_rows(reader: &dyn ArcoStateReader) -> Result<CatalogState> {
    let state = catalog_identity_rows(reader).await?;
    let names = state
        .catalogs
        .iter()
        .map(|row| (CATALOG_KIND, None, &row.name, &row.id))
        .chain(
            state
                .namespaces
                .iter()
                .map(|row| (SCHEMA_KIND, row.catalog_id.as_deref(), &row.name, &row.id)),
        )
        .chain(state.tables.iter().map(|row| {
            (
                TABLE_KIND,
                Some(row.namespace_id.as_str()),
                &row.name,
                &row.id,
            )
        }));
    for (kind, parent, name, id) in names {
        let stored_id = reader
            .get(&object_key(kind, id))
            .await?
            .map(|bytes| match kind {
                CATALOG_KIND => decode_catalog(&bytes).map(|row| row.id),
                SCHEMA_KIND => decode_schema(&bytes).map(|row| row.id),
                TABLE_KIND => decode_table(&bytes).map(|row| row.id),
                _ => Err(CatalogError::InvariantViolation {
                    message: "unexpected migration object kind".into(),
                }),
            })
            .transpose()?;
        if lookup_name_from_reader(reader, kind, parent, name)
            .await?
            .as_ref()
            != Some(id)
            || stored_id.as_ref() != Some(id)
        {
            return Err(CatalogError::InvariantViolation {
                message: format!(
                    "migration catalog revision has a mismatched object or name index: {id}"
                ),
            });
        }
    }
    Ok(state)
}

async fn catalog_identity_rows(reader: &dyn ArcoStateReader) -> Result<CatalogState> {
    let catalogs = scan_reader_values(reader, &object_prefix(CATALOG_KIND))
        .await?
        .into_iter()
        .map(|bytes| {
            let catalog = Catalog::from(decode_catalog(&bytes)?);
            CatalogRecord::try_from(&catalog)
        })
        .collect::<Result<Vec<_>>>()?;
    let namespaces = scan_reader_values(reader, &object_prefix(SCHEMA_KIND))
        .await?
        .into_iter()
        .map(|bytes| {
            let schema = Schema::from(decode_schema(&bytes)?);
            NamespaceRecord::try_from(&schema)
        })
        .collect::<Result<Vec<_>>>()?;
    let tables = scan_reader_values(reader, &object_prefix(TABLE_KIND))
        .await?
        .into_iter()
        .map(|bytes| {
            let table = Table::from(decode_table(&bytes)?);
            TableRecord::try_from(&table)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(CatalogState {
        catalogs,
        namespaces,
        tables,
        ..CatalogState::empty()
    })
}

async fn get_columns_from_reader(
    reader: &dyn ArcoStateReader,
    table_id: &str,
) -> Result<Vec<Column>> {
    let mut columns = scan_reader_values(reader, &column_prefix(table_id))
        .await?
        .into_iter()
        .map(|bytes| decode_column(&bytes).map(Column::from))
        .collect::<Result<Vec<_>>>()?;
    columns.sort_by_key(|column| column.ordinal);
    Ok(columns)
}

async fn scan_reader_values(reader: &dyn ArcoStateReader, prefix: &[u8]) -> Result<Vec<Bytes>> {
    let mut values = Vec::new();
    let mut continuation = None;
    loop {
        let mut request = ScanRequest::new(prefix).with_limits(
            10_000,
            crate::state_store::MAX_SCAN_PAGE_BYTES,
            crate::state_store::MAX_SCAN_PAGE_SEGMENTS,
        );
        if let Some(token) = continuation.take() {
            request = request.with_token(token);
        }
        let page = reader.scan(request).await?;
        values.extend(
            page.entries()
                .iter()
                .map(|entry| entry.value().bytes().clone()),
        );
        continuation = page.continuation().cloned();
        if continuation.is_none() {
            return Ok(values);
        }
    }
}

fn object_prefix(kind: u8) -> Vec<u8> {
    vec![OBJECT_KEY_TAG, kind]
}

fn object_key(kind: u8, id: &str) -> Vec<u8> {
    let mut key = object_prefix(kind);
    push_component(&mut key, id.as_bytes());
    key
}

fn name_index_key(kind: u8, parent_id: Option<&str>, name: &str) -> Vec<u8> {
    let mut key = name_index_prefix(kind, parent_id);
    push_component(&mut key, name.as_bytes());
    key
}

fn name_index_prefix(kind: u8, parent_id: Option<&str>) -> Vec<u8> {
    let mut key = vec![NAME_INDEX_KEY_TAG, kind];
    push_component(&mut key, parent_id.unwrap_or_default().as_bytes());
    key
}

fn column_prefix(table_id: &str) -> Vec<u8> {
    let mut key = vec![OBJECT_KEY_TAG, COLUMN_KIND];
    push_component(&mut key, table_id.as_bytes());
    key
}

fn column_key(table_id: &str, ordinal: i32, column_id: &str) -> Result<Vec<u8>> {
    let ordinal = u32::try_from(ordinal).map_err(|_| CatalogError::Validation {
        message: "column ordinal cannot be negative".to_string(),
    })?;
    let mut key = column_prefix(table_id);
    key.extend_from_slice(&ordinal.to_be_bytes());
    push_component(&mut key, column_id.as_bytes());
    Ok(key)
}

fn receipt_key(family: &str, idempotency_hash: &str) -> Vec<u8> {
    let mut key = vec![IDEMPOTENCY_KEY_TAG];
    push_component(&mut key, family.as_bytes());
    push_component(&mut key, idempotency_hash.as_bytes());
    key
}

/// Key of a historical authority-8 audit row. Fixture-only since retention
/// step 3: see [`AUDIT_KEY_TAG`].
#[cfg(any(test, feature = "test-utils"))]
fn audit_key(operation_id: &str) -> Vec<u8> {
    let mut key = vec![AUDIT_KEY_TAG];
    push_component(&mut key, operation_id.as_bytes());
    key
}

fn push_component(key: &mut Vec<u8>, component: &[u8]) {
    for byte in component {
        if *byte == 0 {
            key.extend_from_slice(&[0, 255]);
        } else {
            key.push(*byte);
        }
    }
    key.extend_from_slice(&[0, 0]);
}

fn encode_scan_page_token(
    page: &crate::state_store::ScanPage,
    key: &ScanContinuationKey,
    query_binding: Option<&[u8]>,
) -> Result<Option<String>> {
    page.continuation()
        .cloned()
        .map(|continuation| continuation.bind_query(query_binding).encode_opaque(key))
        .transpose()
}

fn iceberg_namespace_query_binding(parent_name: Option<&str>, separator: &str) -> Vec<u8> {
    #[cfg(feature = "test-utils")]
    crate::state_store::control_mvp::record_sha256_work(
        b"arco/iceberg/namespace-list/v1\0".len()
            + (usize::BITS / 8) as usize
            + separator.len()
            + 1
            + parent_name.map_or(0, |name| (usize::BITS / 8) as usize + name.len()),
    );
    let mut digest = Sha256::new();
    digest.update(b"arco/iceberg/namespace-list/v1\0");
    digest.update(separator.len().to_be_bytes());
    digest.update(separator.as_bytes());
    if let Some(parent_name) = parent_name {
        digest.update([1]);
        digest.update(parent_name.len().to_be_bytes());
        digest.update(parent_name.as_bytes());
    } else {
        digest.update([0]);
    }
    digest.finalize().to_vec()
}

fn legacy_catalog_page<T>(
    mut items: Vec<T>,
    request: &CatalogListRequest,
    key: impl Fn(&T) -> &str,
) -> Result<CatalogListPage<T>> {
    let start = request
        .page_token
        .as_deref()
        .map(|token| {
            token
                .parse::<usize>()
                .map_err(|_| CatalogError::Validation {
                    message: "invalid page_token: expected non-negative integer offset".to_string(),
                })
        })
        .transpose()?
        .unwrap_or(0);
    items.sort_by(|left, right| key(left).cmp(key(right)));
    if start >= items.len() {
        return Ok(CatalogListPage {
            items: Vec::new(),
            next_page_token: None,
        });
    }
    let end = start.saturating_add(request.max_results).min(items.len());
    let next_page_token = (end < items.len()).then(|| end.to_string());
    let selected = items.into_iter().skip(start).take(end - start).collect();
    Ok(CatalogListPage {
        items: selected,
        next_page_token,
    })
}

fn decode_index_id(bytes: &[u8]) -> Result<String> {
    String::from_utf8(bytes.to_vec()).map_err(|error| CatalogError::InvariantViolation {
        message: format!("catalog name index contains a non-UTF-8 stable ID: {error}"),
    })
}

async fn lookup_name_from_reader(
    reader: &dyn ArcoStateReader,
    kind: u8,
    parent_id: Option<&str>,
    name: &str,
) -> Result<Option<String>> {
    reader
        .get(&name_index_key(kind, parent_id, name))
        .await?
        .map(|bytes| decode_index_id(&bytes))
        .transpose()
}

async fn get_catalog_from_reader(
    reader: &dyn ArcoStateReader,
    name: &str,
) -> Result<Option<Catalog>> {
    let Some(id) = lookup_name_from_reader(reader, CATALOG_KIND, None, name).await? else {
        return Ok(None);
    };
    reader
        .get(&object_key(CATALOG_KIND, &id))
        .await?
        .map(|bytes| decode_catalog(&bytes).map(Catalog::from))
        .transpose()
}

/// The path of `schema`, which was read under the catalog name `catalog`.
fn schema_object_path(catalog: &str, schema: Schema) -> ObjectPath {
    ObjectPath::catalog(catalog, schema.catalog_id).with_schema(schema.name, Some(schema.id))
}

async fn get_schema_from_reader(
    reader: &dyn ArcoStateReader,
    catalog: &str,
    schema: &str,
) -> Result<Option<Schema>> {
    let Some(catalog) = get_catalog_from_reader(reader, catalog).await? else {
        return Ok(None);
    };
    let Some(id) = lookup_name_from_reader(reader, SCHEMA_KIND, Some(&catalog.id), schema).await?
    else {
        return Ok(None);
    };
    reader
        .get(&object_key(SCHEMA_KIND, &id))
        .await?
        .map(|bytes| decode_schema(&bytes).map(Schema::from))
        .transpose()
}

fn encode_json<T: Serialize>(value: &T, label: &str) -> Result<Bytes> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|error| CatalogError::Serialization {
            message: format!("failed to encode {label}: {error}"),
        })
}

fn decode_json<T: for<'de> Deserialize<'de>>(bytes: &[u8], label: &str) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|error| CatalogError::InvariantViolation {
        message: format!("failed to decode {label}: {error}"),
    })
}

/// A `control/v1` catalog object record. Every read of one, on the read
/// paths and inside mutation transactions alike, decodes through
/// [`decode_authority_record`], so a record of an unknown version or with an
/// owner that does not match its version is never read as current or
/// rewritten.
trait AuthorityRecord: for<'de> Deserialize<'de> {
    /// The entity name used in errors.
    const ENTITY: &'static str;

    /// Checks the record's version and owner.
    fn validate_format(&self) -> Result<()>;

    /// The record's owner: new-format state (ADR-045 section 4.1).
    fn owner(&self) -> Option<&str> {
        None
    }
}

impl AuthorityRecord for CatalogRecordV1 {
    const ENTITY: &'static str = "catalog";

    fn validate_format(&self) -> Result<()> {
        validate_owned_record_version(self.version, self.owner(), Self::ENTITY)
    }

    fn owner(&self) -> Option<&str> {
        self.owner_principal_id.as_deref()
    }
}

impl AuthorityRecord for SchemaRecordV1 {
    const ENTITY: &'static str = "schema";

    fn validate_format(&self) -> Result<()> {
        validate_owned_record_version(self.version, self.owner(), Self::ENTITY)
    }

    fn owner(&self) -> Option<&str> {
        self.owner_principal_id.as_deref()
    }
}

impl AuthorityRecord for TableRecordV1 {
    const ENTITY: &'static str = "table";

    fn validate_format(&self) -> Result<()> {
        validate_owned_record_version(self.version, self.owner(), Self::ENTITY)
    }

    fn owner(&self) -> Option<&str> {
        self.owner_principal_id.as_deref()
    }
}

impl AuthorityRecord for ColumnRecordV1 {
    const ENTITY: &'static str = "column";

    fn validate_format(&self) -> Result<()> {
        validate_record_version(self.version, Self::ENTITY)
    }
}

fn decode_authority_record<T: AuthorityRecord>(bytes: &[u8]) -> Result<T> {
    let record: T = decode_json(bytes, &format!("{} object", T::ENTITY))?;
    record.validate_format()?;
    Ok(record)
}

fn decode_catalog(bytes: &[u8]) -> Result<CatalogRecordV1> {
    decode_authority_record(bytes)
}

fn decode_schema(bytes: &[u8]) -> Result<SchemaRecordV1> {
    decode_authority_record(bytes)
}

fn decode_table(bytes: &[u8]) -> Result<TableRecordV1> {
    decode_authority_record(bytes)
}

/// ADR-045 section 14.3: an owned (version 2) record is new-format state.
/// A mutation rewrites one only when the scope's format-capability marker is
/// active and this binary meets its writer minimum.
fn ensure_record_writable<T: AuthorityRecord>(record: &T, owners_allowed: bool) -> Result<()> {
    if record.owner().is_some() && !owners_allowed {
        return Err(CatalogError::UnsupportedAuthorityFormat {
            message: format!(
                "an owned {} record is rewritten only after the scope's format-capability marker",
                T::ENTITY
            ),
        });
    }
    Ok(())
}

/// The version of a created record: 2 when it is owned, otherwise 1.
const fn owned_record_version(owner: Option<&str>) -> u32 {
    if owner.is_some() {
        OWNED_RECORD_VERSION
    } else {
        RECORD_VERSION
    }
}

/// The created object of a create response, as a typed securable reference.
fn created_securable(response: &MutationResponseV1) -> Option<String> {
    match response {
        MutationResponseV1::Catalog(record) => Some(format!("CATALOG:{}", record.id)),
        MutationResponseV1::Schema(record) => Some(format!("SCHEMA:{}", record.id)),
        MutationResponseV1::Table(record) => Some(format!("TABLE:{}", record.id)),
        MutationResponseV1::Deleted
        | MutationResponseV1::TableDropped(_)
        | MutationResponseV1::TableDroppedFrom { .. }
        | MutationResponseV1::CatalogDropped(_)
        | MutationResponseV1::SchemaDropped { .. } => None,
    }
}

/// Version 1 records are unowned. Version 2 records carry a non-empty owner
/// (ADR-045 section 4.1). Any other combination fails closed.
fn validate_owned_record_version(version: u32, owner: Option<&str>, entity: &str) -> Result<()> {
    match (version, owner) {
        (RECORD_VERSION, None) => Ok(()),
        (OWNED_RECORD_VERSION, Some(owner)) if !owner.is_empty() => Ok(()),
        (RECORD_VERSION | OWNED_RECORD_VERSION, _) => Err(CatalogError::InvariantViolation {
            message: format!(
                "control catalog {entity} record version {version} has an inconsistent owner"
            ),
        }),
        _ => Err(CatalogError::UnsupportedAuthorityFormat {
            message: format!("unsupported control catalog {entity} record version {version}"),
        }),
    }
}

fn decode_column(bytes: &[u8]) -> Result<ColumnRecordV1> {
    decode_authority_record(bytes)
}

fn validate_record_version(version: u32, entity: &str) -> Result<()> {
    if version == RECORD_VERSION {
        Ok(())
    } else {
        Err(CatalogError::UnsupportedAuthorityFormat {
            message: format!("unsupported control catalog {entity} record version {version}"),
        })
    }
}

fn serialization_error(error: &serde_json::Error) -> CatalogError {
    CatalogError::Serialization {
        message: format!("failed to encode canonical catalog command: {error}"),
    }
}

fn decision_operation_matches(family: &str, operation: &str) -> bool {
    match family {
        "patch_catalog" | "delete_catalog" => operation == "manage_catalog",
        "patch_schema" | "delete_schema" => operation == "manage_schema",
        "register_table" => matches!(operation, "create_table" | "register_table"),
        _ => operation == family,
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    #[cfg(feature = "test-utils")]
    crate::state_store::control_mvp::record_sha256_work(bytes.len());
    hex::encode(Sha256::digest(bytes))
}

fn idempotency_conflict() -> CatalogError {
    CatalogError::PreconditionFailed {
        message: "idempotency key was already used for a different catalog request".to_string(),
    }
}

impl ControlCatalogAuthority {
    /// Creates a catalog and its exact name index atomically.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn create_catalog(
        &self,
        name: &str,
        description: Option<&str>,
        opts: WriteOptions,
    ) -> Result<Catalog> {
        self.create_catalog_with_metadata(name, description, None, None, opts)
            .await
    }

    /// Creates a catalog through the explicit synthetic authority-8 route.
    ///
    /// # Errors
    ///
    /// Returns an error unless this authority was created with a V2 notifier,
    /// or when the catalog mutation cannot commit.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn create_catalog_v2(
        &self,
        name: &str,
        description: Option<&str>,
        opts: WriteOptions,
    ) -> Result<Catalog> {
        if self.projection_notifier_v2.is_none() {
            return Err(CatalogError::UnsupportedAuthorityFormat {
                message: "V2 catalog create requires synthetic bounded authority".to_string(),
            });
        }
        self.create_catalog(name, description, opts).await
    }

    /// Creates a catalog including authoritative UC metadata.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn create_catalog_with_metadata(
        &self,
        name: &str,
        description: Option<&str>,
        properties: Option<BTreeMap<String, String>>,
        storage_root: Option<&str>,
        opts: WriteOptions,
    ) -> Result<Catalog> {
        #[cfg(feature = "test-utils")]
        if self.inline_fixture.is_some() && opts.idempotency_key.is_none() {
            return Err(CatalogError::Validation {
                message: "inline create requires an idempotency key".into(),
            });
        }
        let command = FrozenCommand::CreateCatalog {
            id: Uuid::now_v7().to_string(),
            name: name.to_string(),
            description: description.map(str::to_string),
            properties,
            storage_root: storage_root.map(str::to_string),
        };
        let response = self
            .execute(freeze_mutation("create_catalog", &command, opts)?)
            .await?;
        response_catalog(response)
    }

    /// Patches or renames a catalog while retaining its stable ID.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn patch_catalog(
        &self,
        name: &str,
        patch: CatalogPatch,
        opts: WriteOptions,
    ) -> Result<Catalog> {
        let command = FrozenCommand::PatchCatalog {
            name: name.to_string(),
            patch,
        };
        let response = self
            .execute(freeze_mutation("patch_catalog", &command, opts)?)
            .await?;
        response_catalog(response)
    }

    /// Deletes a catalog, optionally cascading through schemas, tables, and columns.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn delete_catalog(&self, name: &str, force: bool, opts: WriteOptions) -> Result<()> {
        let command = FrozenCommand::DeleteCatalog {
            name: name.to_string(),
            force,
        };
        let response = self
            .execute(freeze_mutation("delete_catalog", &command, opts)?)
            .await?;
        response_deleted(&response)
    }

    /// Creates a schema and its parent-scoped name index atomically.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn create_schema(
        &self,
        catalog: &str,
        name: &str,
        description: Option<&str>,
        opts: WriteOptions,
    ) -> Result<Schema> {
        self.create_schema_with_metadata(catalog, name, description, None, None, opts)
            .await
    }

    /// Creates a schema including authoritative UC metadata.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn create_schema_with_metadata(
        &self,
        catalog: &str,
        name: &str,
        description: Option<&str>,
        properties: Option<BTreeMap<String, String>>,
        storage_root: Option<&str>,
        opts: WriteOptions,
    ) -> Result<Schema> {
        let command = FrozenCommand::CreateSchema {
            id: Uuid::now_v7().to_string(),
            catalog: catalog.to_string(),
            name: name.to_string(),
            description: description.map(str::to_string),
            properties,
            storage_root: storage_root.map(str::to_string),
        };
        let response = self
            .execute(freeze_mutation("create_schema", &command, opts)?)
            .await?;
        response_schema(response)
    }

    /// Patches or renames a schema while retaining its stable ID.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn patch_schema_in_catalog(
        &self,
        catalog: &str,
        name: &str,
        patch: SchemaPatch,
        opts: WriteOptions,
    ) -> Result<Schema> {
        let command = FrozenCommand::PatchSchema {
            catalog: catalog.to_string(),
            name: name.to_string(),
            patch,
        };
        let response = self
            .execute(freeze_mutation("patch_schema", &command, opts)?)
            .await?;
        response_schema(response)
    }

    /// Deletes a schema, optionally cascading through its tables and columns.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn delete_schema_in_catalog(
        &self,
        catalog: &str,
        name: &str,
        force: bool,
        opts: WriteOptions,
    ) -> Result<()> {
        let command = FrozenCommand::DeleteSchema {
            catalog: catalog.to_string(),
            name: name.to_string(),
            force,
        };
        let response = self
            .execute(freeze_mutation("delete_schema", &command, opts)?)
            .await?;
        response_deleted(&response)
    }

    /// Registers a table and all ordered column records atomically.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn register_table_in_schema(
        &self,
        catalog: &str,
        schema: &str,
        request: RegisterTableInSchemaRequest,
        opts: WriteOptions,
    ) -> Result<Table> {
        self.register_table_in_schema_reporting(catalog, schema, request, opts)
            .await
            .map(|(table, _)| table)
    }

    /// Registers a table like [`Self::register_table_in_schema`] and reports
    /// whether an earlier request with the same key had already created it.
    async fn register_table_in_schema_reporting(
        &self,
        catalog: &str,
        schema: &str,
        request: RegisterTableInSchemaRequest,
        opts: WriteOptions,
    ) -> Result<(Table, bool)> {
        let id = Uuid::now_v7().to_string();
        let column_ids = request
            .columns
            .iter()
            .map(|_| Uuid::now_v7().to_string())
            .collect();
        let command = FrozenCommand::RegisterTable {
            id: id.clone(),
            column_ids,
            catalog: catalog.to_string(),
            schema: schema.to_string(),
            request,
        };
        let response = self
            .execute(freeze_mutation("register_table", &command, opts)?)
            .await?;
        let table = response_table(response)?;
        // A receipt keeps the ID its own request generated, so any other ID
        // here belongs to an earlier request.
        let replayed = table.id != id;
        Ok((table, replayed))
    }

    /// Applies a table metadata patch while retaining its stable ID and columns.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn update_table_in_schema(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
        patch: TablePatch,
        opts: WriteOptions,
    ) -> Result<Table> {
        self.update_table_expecting(
            catalog,
            schema,
            name,
            patch,
            TableExpectation::Unchecked,
            opts,
        )
        .await
    }

    /// Applies a table metadata patch only if `name` still resolves as
    /// `expect` admits, checked in the commit's own transaction.
    ///
    /// # Errors
    ///
    /// Returns `PreconditionFailed` when the identity changed after
    /// authorization, and the same semantic conflict, validation, capacity,
    /// or publication errors as [`Self::update_table_in_schema`].
    pub async fn update_table_expecting(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
        patch: TablePatch,
        expect: TableExpectation,
        opts: WriteOptions,
    ) -> Result<Table> {
        let command = FrozenCommand::UpdateTable {
            catalog: catalog.to_string(),
            schema: schema.to_string(),
            name: name.to_string(),
            patch,
            expect,
        };
        let response = self
            .execute(freeze_mutation("update_table", &command, opts)?)
            .await?;
        response_table(response)
    }

    /// Looks up the keyed replay of an update, without writing anything.
    ///
    /// # Errors
    ///
    /// Returns receipt decoding and replay admission errors. A receipt that
    /// does not admit `opts` is the same `PreconditionFailed` a replay returns.
    pub async fn keyed_update_replay(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
        patch: TablePatch,
        opts: WriteOptions,
    ) -> Result<Option<KeyedTableReplay>> {
        let command = FrozenCommand::UpdateTable {
            catalog: catalog.to_string(),
            schema: schema.to_string(),
            name: name.to_string(),
            patch,
            expect: TableExpectation::Unchecked,
        };
        self.keyed_table_replay("update_table", &command, opts)
            .await
    }

    /// Renames a table atomically with its name index.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn rename_table(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
        new_name: &str,
        opts: WriteOptions,
    ) -> Result<Table> {
        self.rename_table_expecting(
            catalog,
            schema,
            name,
            new_name,
            TableExpectation::Unchecked,
            opts,
        )
        .await
    }

    /// Looks up the keyed replay of a rename, without writing anything.
    ///
    /// # Errors
    ///
    /// Returns receipt decoding and replay admission errors.
    pub async fn keyed_rename_replay(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
        new_name: &str,
        opts: WriteOptions,
    ) -> Result<Option<KeyedTableReplay>> {
        let command = FrozenCommand::RenameTable {
            catalog: catalog.to_string(),
            schema: schema.to_string(),
            name: name.to_string(),
            new_name: new_name.to_string(),
            expect: TableExpectation::Unchecked,
        };
        self.keyed_table_replay("rename_table", &command, opts)
            .await
    }

    /// Renames a table only if `name` still resolves as `expect` admits,
    /// checked in the commit's own transaction.
    ///
    /// # Errors
    ///
    /// Returns `PreconditionFailed` when the identity changed after
    /// authorization, and the same errors as [`Self::rename_table`].
    pub async fn rename_table_expecting(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
        new_name: &str,
        expect: TableExpectation,
        opts: WriteOptions,
    ) -> Result<Table> {
        let command = FrozenCommand::RenameTable {
            catalog: catalog.to_string(),
            schema: schema.to_string(),
            name: name.to_string(),
            new_name: new_name.to_string(),
            expect,
        };
        let response = self
            .execute(freeze_mutation("rename_table", &command, opts)?)
            .await?;
        response_table(response)
    }

    /// Drops a table, its name index, and every column record atomically.
    ///
    /// # Errors
    ///
    /// Returns semantic conflict, validation, capacity, or authority publication errors.
    pub async fn drop_table(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
        opts: WriteOptions,
    ) -> Result<()> {
        self.drop_table_expecting(catalog, schema, name, TableExpectation::Unchecked, opts)
            .await
            .map(|_| ())
    }

    /// Drops a table only if `name` still resolves as `expect` admits, checked
    /// in the commit's own transaction. Returns the stable ID of the table this
    /// request dropped, or `None` when an unbound receipt was replayed, which
    /// does not say which table it dropped.
    ///
    /// # Errors
    ///
    /// Returns `PreconditionFailed` when the identity changed after
    /// authorization, and the same semantic conflict, validation, capacity,
    /// or publication errors as [`Self::drop_table`].
    pub async fn drop_table_expecting(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
        expect: TableExpectation,
        opts: WriteOptions,
    ) -> Result<Option<String>> {
        let command = FrozenCommand::DropTable {
            catalog: catalog.to_string(),
            schema: schema.to_string(),
            name: name.to_string(),
            expect,
        };
        let response = self
            .execute(freeze_mutation("drop_table", &command, opts)?)
            .await?;
        response_deleted(&response)?;
        Ok(response_table_id(&response).map(str::to_string))
    }

    /// Looks up the keyed replay of a drop, without writing anything.
    /// `format` is the one the drop requires, if any.
    ///
    /// # Errors
    ///
    /// Returns receipt decoding and replay admission errors.
    pub async fn keyed_drop_replay(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
        format: Option<TableFormat>,
        opts: WriteOptions,
    ) -> Result<Option<KeyedTableReplay>> {
        let command = FrozenCommand::DropTable {
            catalog: catalog.to_string(),
            schema: schema.to_string(),
            name: name.to_string(),
            // The digest covers the required format, not the table ID.
            expect: format.map_or(TableExpectation::Unchecked, |format| {
                TableExpectation::ExistingWithFormat {
                    id: String::new(),
                    format,
                }
            }),
        };
        self.keyed_table_replay("drop_table", &command, opts).await
    }

    /// Probes the receipt for a keyed table mutation without writing. It runs
    /// the same identity and replay admission the mutation runs first, so a
    /// probe and a replayed mutation agree on the receipt they find.
    async fn keyed_table_replay(
        &self,
        family: &'static str,
        command: &FrozenCommand,
        opts: WriteOptions,
    ) -> Result<Option<KeyedTableReplay>> {
        if opts.idempotency_key.is_none() {
            return Ok(None);
        }
        if self.projection_notifier_v2.is_some() {
            return Err(CatalogError::UnsupportedAuthorityFormat {
                message:
                    "keyed table replay probes are not supported on synthetic bounded authority"
                        .into(),
            });
        }
        let frozen = freeze_mutation(family, command, opts)?;
        let gate = self.write_format_gate().await?;
        let identity =
            WriteIdentity::resolve_with(&self.authority_scope, frozen.caller.as_ref(), || {
                std::future::ready(Ok(gate))
            })
            .await?;
        let request_binding = identity.request_binding(frozen.family, &frozen.digest)?;
        let Some(bytes) = self.store.get(&frozen.receipt_key).await? else {
            return Ok(None);
        };
        let receipt = StoredReceipt::decode(&bytes)?;
        completed_change::require_receipt_access(&frozen, &receipt)?;
        let response = receipt.replay(frozen.family, &frozen.digest, request_binding.as_ref())?;
        Ok(Some(KeyedTableReplay {
            table_id: response_table_id(&response).map(str::to_string),
            path: self.recorded_table_path(command, &response).await?,
        }))
    }

    /// Where the table of a receipt was, under the names of the request. The path is
    /// unresolved when the receipt does not tell, or when the schema is gone.
    async fn recorded_table_path(
        &self,
        command: &FrozenCommand,
        response: &MutationResponseV1,
    ) -> Result<ObjectPath> {
        let (FrozenCommand::UpdateTable {
            catalog, schema, ..
        }
        | FrozenCommand::RenameTable {
            catalog, schema, ..
        }
        | FrozenCommand::DropTable {
            catalog, schema, ..
        }) = command
        else {
            return Err(response_kind_mismatch("table"));
        };
        let (catalog_id, schema_id) = match response {
            MutationResponseV1::TableDroppedFrom {
                catalog_id,
                schema_id,
                ..
            } => (catalog_id.clone(), schema_id.clone()),
            MutationResponseV1::Table(table) => {
                let record = self
                    .store
                    .get(&object_key(SCHEMA_KIND, &table.schema_id))
                    .await?;
                let Some(record) = record else {
                    return Ok(ObjectPath::unresolved(catalog, Some(schema)));
                };
                let record = decode_schema(&record)?;
                (record.catalog_id, record.id)
            }
            _ => return Ok(ObjectPath::unresolved(catalog, Some(schema))),
        };
        Ok(ObjectPath::catalog(catalog, Some(catalog_id)).with_schema(schema, Some(schema_id)))
    }

    /// A receipt is written in the transaction that registers the table, so a key
    /// without one is unused, and one with any receipt registers nothing more.
    async fn registration_proceeds(&self, opts: &WriteOptions) -> Result<bool> {
        let Some(key) = &opts.idempotency_key else {
            return Ok(true);
        };
        validate_write_options_idempotency(opts)?;
        let key = receipt_key("register_table", &sha256_hex(key.as_str().as_bytes()));
        Ok(self.store.get(&key).await?.is_none())
    }

    async fn keyed_registration(&self, opts: &WriteOptions) -> Result<Option<KeyedRegistration>> {
        const FAMILY: &str = "register_table";
        let Some(key) = &opts.idempotency_key else {
            return Ok(None);
        };
        let key = receipt_key(FAMILY, &sha256_hex(key.as_str().as_bytes()));
        let Some(bytes) = self.store.get(&key).await? else {
            return Ok(None);
        };
        let receipt = StoredReceipt::decode(&bytes)?;
        if !completed_change::may_use_receipt(
            &receipt,
            opts.caller.is_some(),
            opts.unattributed_receipts,
        ) {
            return Ok(None);
        }
        let attributed = matches!(receipt, StoredReceipt::Bound(_));
        let digest = receipt.request_digest().to_string();
        let gate = self.write_format_gate().await?;
        let identity =
            WriteIdentity::resolve_with(&self.authority_scope, opts.caller.as_ref(), || {
                std::future::ready(Ok(gate))
            })
            .await?;
        let binding = identity.request_binding(FAMILY, &digest)?;
        // Only a receipt of another caller does not admit its own digest.
        let Ok(response) = receipt.replay(FAMILY, &digest, binding.as_ref()) else {
            return Ok(None);
        };
        let table = response_table(response)?;
        Ok(Some(KeyedRegistration {
            table_id: table.id.clone(),
            attributed,
            registered: Some(table),
        }))
    }

    fn execute(&self, frozen: FrozenMutation) -> impl Future<Output = Result<MutationResponseV1>> {
        #[cfg(not(feature = "test-utils"))]
        let execution = self.execute_mutation(frozen);
        #[cfg(feature = "test-utils")]
        let execution = self.execute_mutation(frozen, None);
        // Keep qualification state out of every caller's async stack frame.
        #[cfg(feature = "test-utils")]
        let execution = Box::pin(execution);
        execution
    }

    #[allow(clippy::too_many_lines)]
    async fn execute_mutation(
        &self,
        frozen: FrozenMutation,
        #[cfg(feature = "test-utils")] fixture_schema_time: Option<i64>,
    ) -> Result<MutationResponseV1> {
        match (self.class_b_enabled, frozen.decision_audit.as_ref()) {
            (true, Some(record))
                if record.kind() == &arco_core::audit::DecisionAuditKind::Allow
                    && record.fields().principal == frozen.actor
                    && record
                        .fields()
                        .scope
                        .authority_scope()
                        .is_ok_and(|scope| scope == self.authority_scope)
                    && decision_operation_matches(frozen.family, &record.fields().operation) => {}
            (false, None) => {}
            _ => {
                return Err(CatalogError::InvariantViolation {
                    message: "decision audit is disabled, missing, or does not match the mutation"
                        .into(),
                });
            }
        }
        if frozen.decision_audit.is_some() && self.projection_notifier_v2.is_some() {
            return Err(CatalogError::UnsupportedAuthorityFormat {
                message: "atomic decision audit is not supported on synthetic bounded authority"
                    .into(),
            });
        }
        if self.projection_notifier_v2.is_some() {
            if frozen.caller.is_some() {
                return Err(CatalogError::UnsupportedAuthorityFormat {
                    message: "the synthetic bounded authority does not record callers".into(),
                });
            }
            return self.execute_v2(frozen).await;
        }
        // The production activation check (ADR-045 section 14.3): a scope
        // whose marker is invalid, bound to another scope, or requires a
        // higher reader or writer level than this binary refuses the mutation
        // before anything is read or written. Without an active marker the
        // mutation writes, and rewrites, only old formats.
        let gate = self.write_format_gate().await?;
        let owners_allowed =
            crate::authz::formats::new_format_permit(&gate, &self.authority_scope).is_some();
        // What the mutation records about its caller (ADR-045 sections 4.1,
        // 7.1 and 14.3). It changes no allow or deny decision.
        let identity =
            WriteIdentity::resolve_with(&self.authority_scope, frozen.caller.as_ref(), || {
                std::future::ready(Ok(gate))
            })
            .await?;
        let is_create = matches!(
            frozen.command,
            FrozenCommand::CreateCatalog { .. }
                | FrozenCommand::CreateSchema { .. }
                | FrozenCommand::RegisterTable { .. }
        );
        let owner = identity.owner_for_create().filter(|_| is_create);
        let request_binding = identity.request_binding(frozen.family, &frozen.digest)?;
        let record_binding = identity.record_binding(frozen.family, &frozen.digest)?;
        let store = &self.store;
        #[cfg(feature = "test-utils")]
        let mut cut = if let Some(fixture) = &self.inline_fixture {
            if !owners_allowed || !matches!(frozen.command, FrozenCommand::CreateCatalog { .. }) {
                return Err(CatalogError::UnsupportedAuthorityFormat {
                    message: "inline fixture requires an active marker and a catalog create".into(),
                });
            }
            let (memory, publisher) = fixture
                .open(
                    &self.storage,
                    Some(InlineCatalogCreate {
                        receipt_key: &frozen.receipt_key,
                        binding: request_binding.as_ref(),
                    }),
                )
                .await?;
            Some((Box::new(self.hydrated_store(memory)?), publisher))
        } else {
            None
        };
        #[cfg(feature = "test-utils")]
        let store = cut
            .as_ref()
            .map_or(store, |(hydrated, _)| hydrated.as_ref());
        let started = Instant::now();
        let mut attempt = 0_u32;
        loop {
            attempt = attempt.saturating_add(1);
            let mut options = TxnOptions::default()
                .with_operation_id(format!("{}-{:04}", frozen.operation_id, attempt));
            if let Some(request_id) = &frozen.request_id {
                options = options.with_request_id(request_id);
            }
            // A HEAD pin that loses its retry budget is a conflict like a lost
            // commit CAS; it shares the same wall-clock budget and backoff.
            let mut txn = match store.begin_control_txn(options).await {
                Ok(txn) => txn,
                Err(CatalogError::CasFailed { .. }) if started.elapsed() < self.conflict_budget => {
                    sleep(conflict_backoff(attempt)).await;
                    continue;
                }
                Err(CatalogError::CasFailed { message }) => {
                    return Err(self.budget_exhausted(
                        "control_v1",
                        attempt,
                        started,
                        Some(&message),
                    ));
                }
                Err(error) => return Err(error),
            };
            if let Some(receipt) = load_receipt(&mut txn, &frozen.receipt_key).await? {
                completed_change::require_receipt_access(&frozen, &receipt)?;
                let response =
                    receipt.replay(frozen.family, &frozen.digest, request_binding.as_ref())?;
                if let Some(expect) = table_expectation(&frozen.command) {
                    expect.admit_replay(response_table_id(&response))?;
                }
                completed_change::require_recorded_path(&frozen, &response)?;
                return Ok(response);
            }

            #[cfg(feature = "test-utils")]
            if matches!(cut, Some((_, None))) {
                return Err(CatalogError::AmbiguousAuthorityOutcome {
                    message: "no selected receipt; the activation winner may still publish".into(),
                });
            }
            let occurred_at_ms = Utc::now().timestamp_millis();
            #[cfg(feature = "test-utils")]
            let occurred_at_ms = fixture_schema_time.unwrap_or(occurred_at_ms);
            require_expected_path(&mut txn, frozen.expected_path.as_ref()).await?;
            let response = apply_command(
                &mut txn,
                &frozen.command,
                occurred_at_ms,
                owner.as_deref(),
                owners_allowed,
            )
            .await?;
            let predicted = txn.predicted_state_token()?;
            stage_commit_records(
                &mut txn,
                &frozen,
                &response,
                &predicted,
                record_binding
                    .as_ref()
                    .map(crate::authz::formats::PermittedBinding::binding),
                self.receipt_lifetime,
            )
            .await?;
            match txn.commit().await {
                Ok(outcome) => {
                    if outcome.state_token() != &predicted {
                        return Err(CatalogError::InvariantViolation {
                            message: "control catalog commit returned a different StateToken than its atomically bound records".to_string(),
                        });
                    }
                    #[cfg(feature = "test-utils")]
                    if let Some((_, Some(publisher))) = cut.take() {
                        publisher.publish().await?;
                    }
                    for intent in outcome.projection_intents() {
                        if let Err(error) = self.projection_notifier.notify(intent) {
                            warn!(
                                intent_id = intent.intent_id(),
                                projection_kind = intent.projection_kind(),
                                error = %error,
                                "catalog projection notification failed after authority commit; durable anti-entropy will retry"
                            );
                        }
                    }
                    if is_create
                        && identity.principal().is_none()
                        && let Some(securable) = created_securable(&response)
                    {
                        record_ownerless_create(
                            frozen.decision_sink.as_ref(),
                            frozen.request_id.as_deref(),
                            &self.authority_scope,
                            frozen.family,
                            &securable,
                        )
                        .await;
                    }
                    record_conflict_recovered("control_v1", attempt, started);
                    return Ok(response);
                }
                Err(CatalogError::CasFailed { .. }) if started.elapsed() < self.conflict_budget => {
                    sleep(conflict_backoff(attempt)).await;
                }
                Err(CatalogError::CasFailed { .. }) => {
                    return Err(self.budget_exhausted("control_v1", attempt, started, None));
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn execute_v2(&self, frozen: FrozenMutation) -> Result<MutationResponseV1> {
        let projection_notifier = self.projection_notifier_v2.as_ref().ok_or_else(|| {
            CatalogError::InvariantViolation {
                message: "synthetic bounded catalog authority has no V2 notifier".to_string(),
            }
        })?;
        let started = Instant::now();
        let mut attempt = 0_u32;
        loop {
            attempt = attempt.saturating_add(1);
            let mut options = TxnOptions::default().with_operation_id(frozen.operation_id.clone());
            if let Some(request_id) = &frozen.request_id {
                options = options.with_request_id(request_id);
            }
            // A HEAD pin that loses its retry budget is a conflict like a lost
            // commit CAS; it shares the same wall-clock budget and backoff.
            // Format 8 classifies pin exhaustion as `AmbiguousAuthorityOutcome`
            // (the kernel keeps that classification for restore preflight). At
            // begin nothing has been written yet, so the outcome is not actually
            // ambiguous for this mutation and re-executing is safe. The same
            // error from `commit_v2` below is left alone: after a HEAD put the
            // mutation may already be durable, and only candidate recovery may
            // decide that.
            let mut txn = match self.store.begin_control_txn(options).await {
                Ok(txn) => txn,
                Err(
                    CatalogError::CasFailed { .. } | CatalogError::AmbiguousAuthorityOutcome { .. },
                ) if started.elapsed() < self.conflict_budget => {
                    sleep(conflict_backoff(attempt)).await;
                    continue;
                }
                Err(
                    CatalogError::CasFailed { message }
                    | CatalogError::AmbiguousAuthorityOutcome { message },
                ) => {
                    return Err(self.budget_exhausted(
                        "bounded_v2",
                        attempt,
                        started,
                        Some(&message),
                    ));
                }
                Err(error) => return Err(error),
            };
            txn.set_logical_operation(&frozen.operation_id, frozen.family, &frozen.digest)?;
            if let Some(receipt) = load_receipt_v2(&mut txn, &frozen.receipt_key).await? {
                if receipt.operation_family != frozen.family
                    || receipt.request_digest != frozen.digest
                {
                    return Err(idempotency_conflict());
                }
                if let Some(expect) = table_expectation(&frozen.command) {
                    expect.admit_replay(response_table_id(&receipt.response))?;
                }
                completed_change::require_recorded_path(&frozen, &receipt.response)?;
                return Ok(receipt.response);
            }

            require_expected_path(&mut txn, frozen.expected_path.as_ref()).await?;
            let response = apply_command(
                &mut txn,
                &frozen.command,
                frozen.occurred_at_ms,
                None,
                false,
            )
            .await?;
            let logical_commit_id = txn.logical_commit_id()?;
            let predicted = txn.predicted_state_token()?;
            stage_commit_records_v2(
                &mut txn,
                &frozen,
                &response,
                &logical_commit_id,
                predicted.logical_sequence(),
            )
            .await?;
            match Box::pin(txn.commit_v2()).await {
                Ok(outcome) => {
                    if outcome.token().logical_sequence() != predicted.logical_sequence()
                        || outcome.logical_commit_id() != logical_commit_id
                    {
                        return Err(CatalogError::InvariantViolation {
                            message: "bounded catalog commit changed its logical identity"
                                .to_string(),
                        });
                    }
                    for intent in outcome.projection_intents() {
                        if let Err(error) = projection_notifier.notify(intent) {
                            warn!(
                                intent_id = intent.intent_id(),
                                projection_kind = intent.projection_kind(),
                                error = %error,
                                "bounded catalog projection notification failed after authority commit; durable anti-entropy will retry"
                            );
                        }
                    }
                    record_conflict_recovered("bounded_v2", attempt, started);
                    return Ok(response);
                }
                Err(CatalogError::CasFailed { .. }) if started.elapsed() < self.conflict_budget => {
                    sleep(conflict_backoff(attempt)).await;
                }
                Err(CatalogError::CasFailed { .. }) => {
                    return Err(self.budget_exhausted("bounded_v2", attempt, started, None));
                }
                Err(error) => return Err(error),
            }
        }
    }
}

/// Synthetic capacity inventory using the production receipt record and key
/// encoders: one receipt row per modelled mutation, since audit records are
/// projection-only (retention step 3) and leave no KV row behind. These rows
/// are not evidence of executed catalog mutations.
#[cfg(test)]
pub(crate) fn capacity_fixture_record(template: &[u8], ordinal: u64) -> Result<(Vec<u8>, Vec<u8>)> {
    let identity = format!("{ordinal:064x}");
    let manifest = format!(
        "manifest-{ordinal:020}-op-{ordinal:032x}-0001-head-{ordinal:064x}-rg-{0:020}",
        0
    );
    let mut record: IdempotencyReceiptV1 = decode_json(template, "capacity receipt")?;
    record.logical_sequence = ordinal;
    assert_eq!(record.authority_manifest_id.len(), manifest.len());
    record.authority_manifest_id = manifest;
    record.request_digest.clone_from(&identity);
    Ok((
        receipt_key(&record.operation_family, &identity),
        encode_json(&record, "capacity receipt")?.to_vec(),
    ))
}

/// Receipt and audit `(key, value)` pairs for explicit synthetic genesis.
#[cfg(any(test, feature = "test-utils"))]
pub type BoundedCapacityV2RecordPair = ((Vec<u8>, Vec<u8>), (Vec<u8>, Vec<u8>));

/// Returns one deterministic authority-8 receipt/audit pair using the production
/// catalog record encoders.
///
/// The two tuples are `(key, value)` pairs in receipt then audit order. They are
/// fixture input for explicit synthetic genesis only, rather than evidence of a
/// catalog command or a substitute for normal authority-8 publication. The
/// audit row models the pre-retention-step-3 row shape the recorded bounded
/// cost measurements were taken with; production no longer writes it.
///
/// # Errors
/// Returns validation errors for zero ordinals or record encoding failures.
#[cfg(any(test, feature = "test-utils"))]
pub fn bounded_capacity_v2_record_pair(ordinal: u64) -> Result<BoundedCapacityV2RecordPair> {
    if ordinal == 0 {
        return Err(CatalogError::Validation {
            message: "bounded capacity fixture ordinal must be positive".to_string(),
        });
    }
    let digest = format!("{ordinal:064x}");
    let operation_id = format!("op-{ordinal:032x}");
    let frozen = FrozenMutation {
        operation_id: operation_id.clone(),
        family: "delete_catalog",
        digest: digest.clone(),
        actor: "capacity-fixture".into(),
        occurred_at_ms: 0,
        receipt_key: receipt_key("delete_catalog", &digest),
        request_id: None,
        decision_audit: None,
        caller: None,
        decision_sink: None,
        expected_path: None,
        unattributed_receipts: false,
        command: FrozenCommand::DeleteCatalog {
            name: "capacity".into(),
            force: false,
        },
    };
    let (receipt, audit) =
        commit_record_bytes_v2(&frozen, &MutationResponseV1::Deleted, &digest, ordinal)?;
    Ok((
        (frozen.receipt_key, receipt.to_vec()),
        (audit_key(&operation_id), audit.to_vec()),
    ))
}

/// Returns one deterministic historical V2 intent with a production-shaped
/// catalog audit payload for explicit synthetic genesis.
///
/// `origin_sequence` and `ordinal` remain caller controlled so a fixture can
/// model retained historical incarnations, including ordinal gaps after trims.
///
/// # Errors
///
/// Returns fixture-record or V2 intent validation errors.
#[cfg(any(test, feature = "test-utils"))]
pub fn bounded_capacity_v2_intent(
    scope: StateScope,
    origin_sequence: u64,
    ordinal: u64,
) -> Result<ProjectionIntentV2> {
    let (_, (_, audit)) = bounded_capacity_v2_record_pair(origin_sequence)?;
    ProjectionIntentV2::new(
        format!("intent-{origin_sequence:020}-{ordinal:020}"),
        CATALOG_PARQUET_PROJECTION_CONSUMER_ID,
        scope,
        origin_sequence,
        format!("{origin_sequence:064x}"),
        ordinal,
        audit,
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod bounded_record_tests {
    use super::*;

    #[test]
    fn v2_receipt_and_audit_use_logical_provenance() {
        let frozen = FrozenMutation {
            operation_id: "op-fixed".into(),
            family: "delete_catalog",
            digest: "11".repeat(32),
            actor: "api".into(),
            occurred_at_ms: 42,
            receipt_key: b"receipt".to_vec(),
            request_id: None,
            decision_audit: None,
            caller: None,
            decision_sink: None,
            expected_path: None,
            unattributed_receipts: false,
            command: FrozenCommand::DeleteCatalog {
                name: "catalog".into(),
                force: false,
            },
        };
        let identity = "22".repeat(32);
        let records =
            commit_record_bytes_v2(&frozen, &MutationResponseV1::Deleted, &identity, 7).unwrap();
        let repeated =
            commit_record_bytes_v2(&frozen, &MutationResponseV1::Deleted, &identity, 7).unwrap();
        assert_eq!(records, repeated);
        for bytes in [&records.0, &records.1] {
            let value: serde_json::Value = serde_json::from_slice(bytes).unwrap();
            assert_eq!(value["version"], 2);
            assert_eq!(value["logicalCommitId"], identity);
            assert_eq!(value["logicalSequence"], 7);
            assert!(value.get("authorityManifestId").is_none());
        }
        let receipt: serde_json::Value = serde_json::from_slice(&records.0).unwrap();
        assert_eq!(receipt["response"], serde_json::json!({"kind":"deleted"}));
        let audit: serde_json::Value = serde_json::from_slice(&records.1).unwrap();
        assert_eq!(audit["occurredAtMs"], 42);
        assert_eq!(audit["operationId"], "op-fixed");
    }

    #[test]
    fn v2_capacity_fixture_pair_uses_production_logical_record_shape() {
        let ((receipt_key, receipt), (audit_key, audit)) =
            bounded_capacity_v2_record_pair(42).expect("fixture pair");
        assert_eq!(receipt_key[0], IDEMPOTENCY_KEY_TAG);
        assert_eq!(audit_key[0], AUDIT_KEY_TAG);
        let receipt: serde_json::Value = serde_json::from_slice(&receipt).expect("receipt JSON");
        let audit: serde_json::Value = serde_json::from_slice(&audit).expect("audit JSON");
        for value in [&receipt, &audit] {
            assert_eq!(value["version"], 2);
            assert_eq!(value["logicalSequence"], 42);
            assert_eq!(value["logicalCommitId"], format!("{:064x}", 42));
            assert!(value.get("authorityManifestId").is_none());
        }
        assert_eq!(audit["operationId"], "op-0000000000000000000000000000002a");
        assert_eq!(receipt["requestDigest"], format!("{:064x}", 42));
        assert!(bounded_capacity_v2_record_pair(0).is_err());
    }

    #[test]
    fn v2_capacity_fixture_intent_keeps_historical_origin_and_production_audit_payload() {
        let intent =
            bounded_capacity_v2_intent(StateScope::new("tenant", "workspace", "catalog"), 7, 9)
                .expect("fixture intent");
        assert_eq!(
            intent.intent_id(),
            "intent-00000000000000000007-00000000000000000009"
        );
        assert_eq!(intent.source_logical_sequence(), 7);
        assert_eq!(intent.logical_commit_id(), format!("{:064x}", 7));
        assert_eq!(intent.ordinal(), 9);
        let audit: serde_json::Value =
            serde_json::from_slice(intent.payload()).expect("audit JSON");
        assert_eq!(audit["version"], 2);
        assert_eq!(audit["logicalSequence"], 7);
        assert!(audit.get("authorityManifestId").is_none());
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod receipt_expiry_tests {
    use super::*;
    use crate::state_store::control_mvp::StagedKvWrite;

    use arco_core::MemoryBackend;

    const OCCURRED_AT_MS: i64 = 1_800_000_000_000;

    fn frozen_delete(receipt_identity: &str) -> FrozenMutation {
        FrozenMutation {
            operation_id: "op-fixed".into(),
            family: "delete_catalog",
            digest: "11".repeat(32),
            actor: "api".into(),
            occurred_at_ms: OCCURRED_AT_MS,
            receipt_key: receipt_key("delete_catalog", receipt_identity),
            request_id: None,
            decision_audit: None,
            caller: None,
            decision_sink: None,
            expected_path: None,
            unattributed_receipts: false,
            command: FrozenCommand::DeleteCatalog {
                name: "catalog".into(),
                force: false,
            },
        }
    }

    #[test]
    fn receipt_retention_is_one_day() {
        assert_eq!(CATALOG_RECEIPT_RETENTION_MS, 86_400_000);
    }

    #[tokio::test]
    async fn stage_commit_records_stages_one_expiring_receipt_and_one_audit_intent() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .unwrap();
        let frozen = frozen_delete(&"22".repeat(32));
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        let predicted = txn.predicted_state_token().unwrap();
        stage_commit_records(
            &mut txn,
            &frozen,
            &MutationResponseV1::Deleted,
            &predicted,
            None,
            ReceiptLifetime::default(),
        )
        .await
        .unwrap();

        // Exactly one KV write: the receipt, carrying the retention expiry.
        assert_eq!(
            txn.staged_kv_writes(),
            vec![(
                frozen.receipt_key.clone(),
                StagedKvWrite::Put {
                    expires_at_ms: Some(OCCURRED_AT_MS + CATALOG_RECEIPT_RETENTION_MS),
                },
            )]
        );

        let outcome = txn.commit().await.unwrap();
        assert_eq!(outcome.state_token(), &predicted);
        let intents = outcome.projection_intents();
        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].intent_id(), "op-fixed");
        assert_eq!(
            intents[0].projection_kind(),
            CATALOG_PARQUET_PROJECTION_CONSUMER_ID
        );
        let audit: CatalogAuditRecordV1 =
            decode_json(intents[0].payload(), "intent audit payload").unwrap();
        assert_eq!(audit.version, RECORD_VERSION);
        assert_eq!(audit.operation_id, "op-fixed");
        assert_eq!(audit.operation_family, "delete_catalog");
        assert_eq!(audit.request_digest, "11".repeat(32));
        assert_eq!(audit.occurred_at_ms, OCCURRED_AT_MS);
        assert_eq!(
            audit.authority_manifest_id,
            predicted.authority_manifest_id()
        );
        assert_eq!(audit.logical_sequence, predicted.logical_sequence());

        // Committed state: the receipt is read-visible, no audit row exists.
        let receipts = store
            .scan(ScanRequest::new([IDEMPOTENCY_KEY_TAG]))
            .await
            .unwrap();
        assert_eq!(receipts.entries().len(), 1);
        assert_eq!(receipts.entries()[0].key(), frozen.receipt_key.as_slice());
        let receipt: IdempotencyReceiptV1 =
            decode_json(receipts.entries()[0].value().bytes(), "receipt").unwrap();
        assert_eq!(receipt.request_digest, "11".repeat(32));
        assert!(matches!(receipt.response, MutationResponseV1::Deleted));
        let audit_rows = store.scan(ScanRequest::new([AUDIT_KEY_TAG])).await.unwrap();
        assert!(audit_rows.entries().is_empty());
        assert_eq!(store.current_projection_outbox().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn stage_commit_records_v2_keeps_a_plain_receipt_and_no_audit_row() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new_synthetic_bounded(
            storage,
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let frozen = frozen_delete(&"33".repeat(32));
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.set_logical_operation(&frozen.operation_id, frozen.family, &frozen.digest)
            .unwrap();
        stage_commit_records_v2(
            &mut txn,
            &frozen,
            &MutationResponseV1::Deleted,
            &"44".repeat(32),
            1,
        )
        .await
        .unwrap();
        // The bounded format refuses expiry hints: one plain receipt put.
        assert_eq!(
            txn.staged_kv_writes(),
            vec![(
                frozen.receipt_key.clone(),
                StagedKvWrite::Put {
                    expires_at_ms: None
                }
            )]
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod audit_projection_tests {
    use super::*;

    use arco_core::MemoryBackend;

    /// 2027-01-15T08:00:00Z.
    const OCCURRED_AT_MS: i64 = 1_800_000_000_000;
    /// 2027-01-15T00:00:00Z.
    const DAY_START_MS: i64 = 1_799_971_200_000;
    /// 9999-12-31T23:59:59.999Z, the last millisecond with a four-digit year.
    const LAST_PARTITIONABLE_MS: i64 = 253_402_300_799_999;

    const MANIFEST_ID: &str = "manifest-7";

    fn v1_record() -> CatalogAuditRecordV1 {
        CatalogAuditRecordV1 {
            version: RECORD_VERSION,
            operation_id: "op-1".to_string(),
            operation_family: "create_catalog".to_string(),
            request_digest: "11".repeat(32),
            actor: "api".to_string(),
            occurred_at_ms: OCCURRED_AT_MS,
            authority_manifest_id: MANIFEST_ID.to_string(),
            logical_sequence: 7,
            decision_audit: None,
        }
    }

    fn v1_payload(record: &CatalogAuditRecordV1) -> Bytes {
        encode_json(record, "v1 audit").unwrap()
    }

    /// A bounded (format 8) audit record, which only ever rides a
    /// `ProjectionIntentV2` envelope.
    fn v2_payload(operation_id: &str, logical_sequence: u64) -> Bytes {
        encode_json(
            &CatalogAuditRecordV2 {
                version: 2,
                operation_id: operation_id.to_string(),
                operation_family: "delete_catalog".to_string(),
                request_digest: "22".repeat(32),
                actor: "api".to_string(),
                occurred_at_ms: OCCURRED_AT_MS,
                logical_commit_id: "33".repeat(32),
                logical_sequence,
            },
            "v2 audit",
        )
        .unwrap()
    }

    fn is_validation(result: &Result<CatalogAuditRow>) -> bool {
        matches!(result, Err(CatalogError::Validation { .. }))
    }

    #[test]
    fn audit_partition_is_the_utc_day_of_the_occurrence() {
        assert_eq!(
            catalog_audit_partition(OCCURRED_AT_MS).unwrap(),
            "dt=2027-01-15/"
        );
        assert_eq!(
            catalog_audit_partition(DAY_START_MS - 1).unwrap(),
            "dt=2027-01-14/",
            "the last millisecond of a day stays in that day"
        );
        assert_eq!(
            catalog_audit_partition(DAY_START_MS).unwrap(),
            "dt=2027-01-15/",
            "the first millisecond of the next day starts a new partition"
        );
        assert_eq!(catalog_audit_partition(0).unwrap(), "dt=1970-01-01/");
        assert_eq!(
            catalog_audit_partition(LAST_PARTITIONABLE_MS).unwrap(),
            "dt=9999-12-31/"
        );
    }

    #[test]
    fn audit_partition_rejects_instants_without_a_four_digit_utc_date() {
        for occurred_at_ms in [-1, i64::MIN, LAST_PARTITIONABLE_MS + 1, i64::MAX] {
            assert!(
                matches!(
                    catalog_audit_partition(occurred_at_ms),
                    Err(CatalogError::Validation { .. })
                ),
                "{occurred_at_ms} must not map to a partition"
            );
        }
    }

    #[test]
    fn audit_decoder_accepts_the_production_record_of_its_intent() {
        let row =
            decode_catalog_audit_row(&v1_payload(&v1_record()), "op-1", 7, MANIFEST_ID).unwrap();
        assert_eq!(
            row,
            CatalogAuditRow {
                record_version: RECORD_VERSION,
                operation_id: "op-1".to_string(),
                operation_family: "create_catalog".to_string(),
                request_digest: "11".repeat(32),
                actor: "api".to_string(),
                occurred_at_ms: OCCURRED_AT_MS,
                logical_sequence: 7,
                authority_manifest_id: Some(MANIFEST_ID.to_string()),
                logical_commit_id: None,
            }
        );
    }

    #[test]
    fn audit_decoder_rejects_junk_and_records_of_another_intent() {
        let decode = |payload: &[u8]| decode_catalog_audit_row(payload, "op-1", 7, MANIFEST_ID);
        assert!(is_validation(&decode(b"junk")));
        assert!(is_validation(&decode(b"{}")));
        let mut unknown_field: serde_json::Value =
            serde_json::from_slice(&v1_payload(&v1_record())).unwrap();
        unknown_field["extra"] = serde_json::json!(true);
        assert!(is_validation(&decode(
            &serde_json::to_vec(&unknown_field).unwrap()
        )));
        assert!(
            is_validation(&decode(&v2_payload("op-1", 7))),
            "a bounded V2 record inside a V1 envelope is malformed"
        );
        let wrong_version = CatalogAuditRecordV1 {
            version: RECORD_VERSION + 1,
            ..v1_record()
        };
        assert!(
            is_validation(&decode(&v1_payload(&wrong_version))),
            "only the production record version is materialized"
        );
        assert!(
            is_validation(&decode_catalog_audit_row(
                &v1_payload(&v1_record()),
                "op-2",
                7,
                MANIFEST_ID
            )),
            "the record must name the intent's operation"
        );
        assert!(
            is_validation(&decode_catalog_audit_row(
                &v1_payload(&v1_record()),
                "op-1",
                8,
                MANIFEST_ID
            )),
            "the record must carry the intent's source sequence"
        );
        assert!(
            is_validation(&decode_catalog_audit_row(
                &v1_payload(&v1_record()),
                "op-1",
                7,
                "manifest-8"
            )),
            "the record must name the intent's source authority manifest"
        );
    }

    #[tokio::test]
    async fn audit_artifact_path_names_the_day_sequence_and_intent() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .unwrap();
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        let predicted = txn.predicted_state_token().unwrap();
        let frozen = FrozenMutation {
            operation_id: "op-fixed".into(),
            family: "delete_catalog",
            digest: "11".repeat(32),
            actor: "api".into(),
            occurred_at_ms: OCCURRED_AT_MS,
            receipt_key: receipt_key("delete_catalog", &"22".repeat(32)),
            request_id: None,
            decision_audit: None,
            caller: None,
            decision_sink: None,
            expected_path: None,
            unattributed_receipts: false,
            command: FrozenCommand::DeleteCatalog {
                name: "catalog".into(),
                force: false,
            },
        };
        stage_commit_records(
            &mut txn,
            &frozen,
            &MutationResponseV1::Deleted,
            &predicted,
            None,
            ReceiptLifetime::default(),
        )
        .await
        .unwrap();
        let outcome = txn.commit().await.unwrap();
        let intent = &outcome.projection_intents()[0];
        assert_eq!(
            catalog_audit_artifact_path(intent).unwrap(),
            format!(
                "control/v1/projections/catalog-audit/dt=2027-01-15/{:020}-op-fixed.parquet",
                predicted.logical_sequence()
            )
        );
        assert!(
            catalog_audit_artifact_path(intent)
                .unwrap()
                .starts_with(CATALOG_AUDIT_PROJECTION_PREFIX)
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod bounded_catalog_tests {
    use super::*;
    use crate::state_store::ArcoStateAdmin;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arco_core::MemoryBackend;

    #[derive(Default)]
    struct RecordingNotifierV2 {
        calls: AtomicUsize,
        intents: Mutex<Vec<ProjectionIntentV2>>,
    }

    impl RecordingNotifierV2 {
        /// Audit records carried by every notified intent, in commit order.
        fn audit_history(&self) -> Vec<serde_json::Value> {
            self.intents
                .lock()
                .unwrap()
                .iter()
                .map(|intent| {
                    assert_eq!(
                        intent.projection_kind(),
                        CATALOG_PARQUET_PROJECTION_CONSUMER_ID
                    );
                    serde_json::from_slice(intent.payload()).expect("V2 audit payload JSON")
                })
                .collect()
        }
    }

    impl CatalogProjectionNotifierV2 for RecordingNotifierV2 {
        fn notify(&self, intent: &ProjectionIntentV2) -> Result<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.intents.lock().unwrap().push(intent.clone());
            Ok(())
        }
    }

    /// Asserts that the bounded authority KV holds no audit row: audit
    /// records are projection-only since retention step 3.
    async fn assert_no_audit_rows(authority: &ControlCatalogAuthority) {
        let page = authority
            .store
            .scan(ScanRequest::new([AUDIT_KEY_TAG]).with_limits(16, 1024 * 1024, 16))
            .await
            .expect("bounded audit key scan");
        assert!(
            page.entries().is_empty(),
            "found {} tag-4 rows in the bounded authority KV",
            page.entries().len()
        );
    }

    fn table_request(name: &str) -> RegisterTableInSchemaRequest {
        RegisterTableInSchemaRequest {
            name: name.to_string(),
            description: Some("initial".to_string()),
            location: Some("s3://synthetic/orders".to_string()),
            format: Some("delta".to_string()),
            table_type: Some("EXTERNAL".to_string()),
            properties: None,
            columns: vec![ColumnDefinition {
                name: "order_id".to_string(),
                data_type: "BIGINT".to_string(),
                is_nullable: false,
                ordinal: 0,
                description: None,
            }],
        }
    }

    #[tokio::test]
    async fn synthetic_bounded_create_catalog_publishes_v2_records_and_notifies_v2() {
        let storage = ScopedStorage::new(
            Arc::new(MemoryBackend::new()),
            "synthetic-tenant",
            "synthetic-workspace",
        )
        .unwrap();
        let notifier = Arc::new(RecordingNotifierV2::default());
        let authority = ControlCatalogAuthority::new_synthetic_bounded(
            storage.clone(),
            StateScope::new("synthetic-tenant", "synthetic-workspace", "catalog"),
            notifier.clone(),
        )
        .unwrap();

        let catalog = authority
            .create_catalog(
                "bounded",
                Some("synthetic authority-8 catalog"),
                WriteOptions::default(),
            )
            .await
            .expect("synthetic bounded create catalog");
        assert_eq!(catalog.name, "bounded");
        assert_eq!(1, notifier.calls.load(Ordering::SeqCst));

        let head: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw("control/v1/domains/catalog/head/current.json")
                .await
                .expect("bounded HEAD"),
        )
        .expect("bounded HEAD JSON");
        assert_eq!(head["format_version"], 8);

        // The receipt is the only commit record in the KV; the audit record
        // rides the projection intent alone.
        assert_no_audit_rows(&authority).await;
        let page = authority
            .store
            .scan(ScanRequest::new([IDEMPOTENCY_KEY_TAG]).with_limits(8, 1024 * 1024, 8))
            .await
            .expect("bounded receipt scan");
        assert_eq!(page.entries().len(), 1);
        let receipt: serde_json::Value =
            serde_json::from_slice(page.entries()[0].value().bytes()).expect("V2 receipt JSON");
        let history = notifier.audit_history();
        assert_eq!(history.len(), 1);
        for record in [&receipt, &history[0]] {
            assert_eq!(record["version"], 2);
            assert_eq!(record["logicalSequence"], 1);
            assert!(
                record["logicalCommitId"]
                    .as_str()
                    .is_some_and(|id| id.len() == 64)
            );
            assert!(record.get("authorityManifestId").is_none());
        }
        assert_eq!(history[0]["operationFamily"], "create_catalog");
    }

    #[tokio::test]
    async fn legacy_worker_cannot_handle_or_ack_synthetic_bounded_catalog() {
        #[derive(Default)]
        struct Handler(AtomicUsize);
        #[async_trait::async_trait]
        impl ProjectionOutboxHandler for Handler {
            async fn process(
                &self,
                _record: &ControlMvpProjectionOutboxRecord,
            ) -> Result<ProjectionOutboxProcessDisposition> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(ProjectionOutboxProcessDisposition::Materialized)
            }
        }
        for config in [
            None,
            Some(crate::ControlMvpReadCacheConfig::default()),
            Some(crate::ControlMvpReadCacheConfig {
                metadata_bytes: 1024 * 1024,
                decoded_bytes: 4 * 1024 * 1024,
            }),
        ] {
            let storage =
                ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
            let notifier = Arc::new(RecordingNotifierV2::default());
            let authority = ControlCatalogAuthority::new_synthetic_bounded(
                storage.clone(),
                StateScope::new("tenant", "workspace", "catalog"),
                notifier.clone(),
            )
            .unwrap()
            .with_synthetic_bounded_read_cache(config)
            .unwrap();
            authority
                .create_catalog("bounded", None, WriteOptions::default())
                .await
                .unwrap();
            assert!(authority.get_catalog("bounded").await.unwrap().is_some());
            assert_eq!(notifier.calls.load(Ordering::SeqCst), 1);
            let before = storage
                .get_raw("control/v1/domains/catalog/head/current.json")
                .await
                .unwrap();
            let worker = ProjectionOutboxWorker::new(storage.clone(), "catalog", "legacy").unwrap();
            let handler = Handler::default();
            assert!(matches!(
                worker.drain(&handler).await,
                Err(CatalogError::UnsupportedAuthorityFormat { .. })
            ));
            assert_eq!(handler.0.load(Ordering::SeqCst), 0);
            assert_eq!(notifier.calls.load(Ordering::SeqCst), 1);
            assert_eq!(
                storage
                    .get_raw("control/v1/domains/catalog/head/current.json")
                    .await
                    .unwrap(),
                before
            );
            let acknowledgements = ControlMvpStateStore::new(
                storage,
                StateScope::new("tenant", "workspace", PROJECTION_OUTBOX_ACK_DOMAIN),
            )
            .unwrap();
            assert!(matches!(
                acknowledgements.current_state_token().await,
                Err(CatalogError::NotFound { .. })
            ));
            if let Some(stats) = authority.synthetic_bounded_read_cache_statistics() {
                assert_eq!(stats.underestimates, 0);
                assert_eq!(stats.active_loads, 0);
            }
        }
    }

    #[tokio::test]
    async fn synthetic_bounded_catalog_preserves_small_state_idempotency_and_v2_history() {
        let storage = ScopedStorage::new(
            Arc::new(MemoryBackend::new()),
            "synthetic-tenant",
            "synthetic-workspace",
        )
        .unwrap();
        let notifier = Arc::new(RecordingNotifierV2::default());
        let authority = ControlCatalogAuthority::new_synthetic_bounded(
            storage,
            StateScope::new("synthetic-tenant", "synthetic-workspace", "catalog"),
            notifier.clone(),
        )
        .unwrap();

        let first = authority
            .create_catalog(
                "alpha",
                Some("first catalog"),
                WriteOptions::with_idempotency("alpha-request"),
            )
            .await
            .expect("first synthetic catalog");
        let replay = authority
            .create_catalog(
                "alpha",
                Some("first catalog"),
                WriteOptions::with_idempotency("alpha-request"),
            )
            .await
            .expect("exact idempotency replay");
        assert_eq!(first.id, replay.id);
        authority
            .create_catalog("beta", None, WriteOptions::default())
            .await
            .expect("second synthetic catalog");
        assert_eq!(
            authority
                .list_catalogs()
                .await
                .expect("bounded catalog oracle")
                .into_iter()
                .map(|catalog| catalog.name)
                .collect::<Vec<_>>(),
            vec!["alpha", "beta"]
        );
        assert!(matches!(
            authority
                .create_catalog("alpha", None, WriteOptions::default())
                .await,
            Err(CatalogError::AlreadyExists { .. })
        ));
        assert!(matches!(
            authority
                .create_catalog(
                    "alpha",
                    Some("changed request"),
                    WriteOptions::with_idempotency("alpha-request"),
                )
                .await,
            Err(CatalogError::PreconditionFailed { .. })
        ));
        assert_eq!(2, notifier.calls.load(Ordering::SeqCst));

        // Zero audit rows in the KV; the history lives in the two intents.
        assert_no_audit_rows(&authority).await;
        let history = notifier.audit_history();
        assert_eq!(history.len(), 2);
        assert_eq!(
            history
                .iter()
                .map(|record| record["logicalSequence"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_ne!(history[0]["logicalCommitId"], history[1]["logicalCommitId"]);
        assert!(history.iter().all(|record| {
            record["version"] == 2
                && record["logicalCommitId"]
                    .as_str()
                    .is_some_and(|id| id.len() == 64)
                && record.get("authorityManifestId").is_none()
        }));
    }

    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "the end-to-end authority-8 lifecycle keeps its ordered oracle assertions together"
    )]
    async fn synthetic_bounded_schema_table_lifecycle_preserves_ids_names_and_v2_history() {
        #[cfg(feature = "test-utils")]
        let _fixed_inputs = arco_core::test_inputs::FixedInputs::scoped();
        let storage = ScopedStorage::new(
            Arc::new(MemoryBackend::new()),
            "synthetic-tenant",
            "synthetic-workspace",
        )
        .unwrap();
        let notifier = Arc::new(RecordingNotifierV2::default());
        let authority = ControlCatalogAuthority::new_synthetic_bounded(
            storage,
            StateScope::new("synthetic-tenant", "synthetic-workspace", "catalog"),
            notifier.clone(),
        )
        .unwrap();

        authority
            .create_catalog(
                "warehouse",
                None,
                WriteOptions::with_idempotency("warehouse"),
            )
            .await
            .expect("create catalog");
        authority
            .create_schema(
                "warehouse",
                "main",
                None,
                WriteOptions::with_idempotency("warehouse-main"),
            )
            .await
            .expect("create schema");
        let original = authority
            .register_table_in_schema(
                "warehouse",
                "main",
                table_request("orders"),
                WriteOptions::with_idempotency("orders-v1"),
            )
            .await
            .expect("register table");
        let updated = authority
            .update_table_in_schema(
                "warehouse",
                "main",
                "orders",
                TablePatch {
                    description: Some(Some("updated".to_string())),
                    ..TablePatch::default()
                },
                WriteOptions::with_idempotency("orders-update"),
            )
            .await
            .expect("update table");
        let renamed = authority
            .rename_table(
                "warehouse",
                "main",
                "orders",
                "orders_renamed",
                WriteOptions::with_idempotency("orders-rename"),
            )
            .await
            .expect("rename table");
        assert_eq!(original.id, updated.id);
        assert_eq!(original.id, renamed.id);
        assert_eq!(renamed.description.as_deref(), Some("updated"));
        assert!(
            authority
                .get_table("warehouse", "main", "orders")
                .await
                .expect("old name lookup")
                .is_none()
        );
        assert_eq!(
            authority
                .get_table("warehouse", "main", "orders_renamed")
                .await
                .expect("renamed lookup")
                .expect("renamed table")
                .id,
            original.id
        );

        authority
            .drop_table(
                "warehouse",
                "main",
                "orders_renamed",
                WriteOptions::with_idempotency("orders-drop"),
            )
            .await
            .expect("drop table");
        assert!(
            authority
                .get_table_by_id(&original.id)
                .await
                .expect("dropped ID lookup")
                .is_none()
        );
        let replacement = authority
            .register_table_in_schema(
                "warehouse",
                "main",
                table_request("orders_renamed"),
                WriteOptions::with_idempotency("orders-v2"),
            )
            .await
            .expect("recreate table name after tombstone");
        assert_ne!(replacement.id, original.id);
        assert_eq!(
            authority
                .get_table("warehouse", "main", "orders_renamed")
                .await
                .expect("replacement name lookup")
                .expect("replacement table")
                .id,
            replacement.id
        );
        assert_eq!(7, notifier.calls.load(Ordering::SeqCst));

        // The lifecycle history is carried by the seven intents; the KV holds
        // receipts only.
        assert_no_audit_rows(&authority).await;
        let history = notifier.audit_history();
        assert_eq!(history.len(), 7);
        assert_eq!(
            history
                .iter()
                .map(|record| record["operationFamily"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec![
                "create_catalog",
                "create_schema",
                "register_table",
                "update_table",
                "rename_table",
                "drop_table",
                "register_table",
            ]
        );
        assert_eq!(
            history
                .iter()
                .map(|record| record["logicalSequence"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            (1..=7).collect::<Vec<_>>()
        );
        assert!(history.iter().all(|record| {
            record["version"] == 2
                && record["requestDigest"]
                    .as_str()
                    .is_some_and(|digest| digest.len() == 64)
                && record["logicalCommitId"]
                    .as_str()
                    .is_some_and(|id| id.len() == 64)
                && record.get("authorityManifestId").is_none()
        }));

        let receipts = authority
            .store
            .scan(ScanRequest::new([IDEMPOTENCY_KEY_TAG]).with_limits(16, 1024 * 1024, 16))
            .await
            .expect("bounded lifecycle receipt scan");
        assert_eq!(receipts.entries().len(), history.len());
        let mut receipt_history = receipts
            .entries()
            .iter()
            .map(|entry| {
                serde_json::from_slice::<serde_json::Value>(entry.value().bytes()).unwrap()
            })
            .map(|record| {
                (
                    record["operationFamily"].as_str().unwrap().to_string(),
                    record["requestDigest"].as_str().unwrap().to_string(),
                    record["logicalCommitId"].as_str().unwrap().to_string(),
                    record["logicalSequence"].as_u64().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let mut audit_history = history
            .iter()
            .map(|record| {
                (
                    record["operationFamily"].as_str().unwrap().to_string(),
                    record["requestDigest"].as_str().unwrap().to_string(),
                    record["logicalCommitId"].as_str().unwrap().to_string(),
                    record["logicalSequence"].as_u64().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        receipt_history.sort();
        audit_history.sort();
        assert_eq!(receipt_history, audit_history);
    }

    #[cfg(feature = "test-utils")]
    #[test]
    fn catalog_sha256_helper_is_included_in_authentication_work() {
        let _ = ControlMvpStateStore::take_test_authentication_work();
        assert_eq!(
            sha256_hex(b"catalog-cost"),
            "339af18fd670608f07d5e4534b487f3851d40d0f0f73faea895c364d3aed7cd4"
        );
        assert_eq!(
            ControlMvpStateStore::take_test_authentication_work(),
            (
                1,
                u64::try_from(b"catalog-cost".len()).expect("literal length")
            )
        );
    }

    #[tokio::test]
    async fn prepared_v2_command_uses_its_frozen_timestamp_for_catalog_rows() {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "frozen-time", "fixture")
            .expect("storage");
        let authority = ControlCatalogAuthority::new_synthetic_bounded(
            storage,
            StateScope::new("frozen-time", "fixture", "catalog"),
            Arc::new(RecordingNotifierV2::default()),
        )
        .expect("authority");
        let mut command = authority
            .prepare_synthetic_bounded_command(
                BoundedCatalogTestCommand::CreateCatalog {
                    id: "01900000-0001-7001-8000-000000000001".to_string(),
                    name: "frozen-time".to_string(),
                },
                WriteOptions::with_idempotency("frozen-time"),
            )
            .expect("prepare command");
        command.0.occurred_at_ms = 42;
        authority
            .execute_prepared_synthetic_bounded_command(command)
            .await
            .expect("execute command");
        let catalog = authority
            .get_catalog("frozen-time")
            .await
            .expect("catalog lookup")
            .expect("catalog exists");
        assert_eq!(catalog.created_at, 42);
        assert_eq!(catalog.updated_at, 42);
    }
}

#[cfg(test)]
mod table_lookup_tests;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod runtime_cache_tests;

/// ADR-045 phase P2 reader formats: version 2 (owned) records and version 3
/// (bound) receipts decode next to the version 1 formats, and nothing new is
/// written before the scope's format-capability marker.
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod adr045_format_tests {
    use super::*;

    use arco_core::{AuthorityScope, MemoryBackend, ReplayBinding};

    /// A version 1 catalog record exactly as format 9 wrote it before P2.
    const V1_CATALOG: &str = r#"{"version":1,"id":"0190d2a0-0000-7000-8000-000000000001","name":"sales","description":null,"properties":null,"storageRoot":null,"createdAt":1,"updatedAt":2}"#;
    const V1_SCHEMA: &str = r#"{"version":1,"id":"0190d2a0-0000-7000-8000-000000000002","catalogId":"0190d2a0-0000-7000-8000-000000000001","name":"raw","description":"d","properties":{"k":"v"},"storageRoot":null,"createdAt":1,"updatedAt":2}"#;
    const V1_TABLE: &str = r#"{"version":1,"id":"0190d2a0-0000-7000-8000-000000000003","schemaId":"0190d2a0-0000-7000-8000-000000000002","name":"events","description":null,"location":"s3://bucket/events","format":"delta","tableType":null,"properties":null,"createdAt":1,"updatedAt":2}"#;
    const V2_CATALOG: &str = r#"{"version":2,"id":"0190d2a0-0000-7000-8000-000000000001","name":"sales","description":null,"properties":null,"storageRoot":null,"createdAt":1,"updatedAt":2,"ownerPrincipalId":"alice"}"#;
    const V2_SCHEMA: &str = r#"{"version":2,"id":"0190d2a0-0000-7000-8000-000000000002","catalogId":"0190d2a0-0000-7000-8000-000000000001","name":"raw","description":null,"properties":null,"storageRoot":null,"createdAt":1,"updatedAt":2,"ownerPrincipalId":"alice"}"#;
    const V2_TABLE: &str = r#"{"version":2,"id":"0190d2a0-0000-7000-8000-000000000003","schemaId":"0190d2a0-0000-7000-8000-000000000002","name":"events","description":null,"location":null,"format":"delta","tableType":null,"properties":null,"createdAt":1,"updatedAt":2,"ownerPrincipalId":"bob"}"#;
    /// A version 1 receipt exactly as format 9 wrote it before P2.
    const V1_RECEIPT: &str = r#"{"version":1,"operationFamily":"delete_catalog","requestDigest":"aa","response":{"kind":"deleted"},"authorityManifestId":"m-1","logicalSequence":3}"#;

    fn scope() -> AuthorityScope {
        AuthorityScope::workspace("tenant", "workspace").unwrap()
    }

    fn binding(principal: &str, family: &str, digest: &str) -> ReplayBinding {
        ReplayBinding::new(&scope(), principal, family, digest).unwrap()
    }

    fn v3_receipt(principal: &str) -> String {
        serde_json::json!({
            "version": 3,
            "operationFamily": "delete_catalog",
            "requestDigest": "aa",
            "response": {"kind": "deleted"},
            "authorityManifestId": "m-1",
            "logicalSequence": 3,
            "binding": binding(principal, "delete_catalog", "aa"),
            "replayableUntilMs": 86_400_001,
        })
        .to_string()
    }

    #[test]
    fn version_1_record_fixtures_decode_as_unowned() {
        let catalog = Catalog::from(decode_catalog(V1_CATALOG.as_bytes()).unwrap());
        assert_eq!(catalog.name, "sales");
        assert_eq!(catalog.owner_principal_id, None);
        let schema = Schema::from(decode_schema(V1_SCHEMA.as_bytes()).unwrap());
        assert_eq!(schema.owner_principal_id, None);
        let table = Table::from(decode_table(V1_TABLE.as_bytes()).unwrap());
        assert_eq!(table.location.as_deref(), Some("s3://bucket/events"));
        assert_eq!(table.owner_principal_id, None);
    }

    #[test]
    fn version_2_record_fixtures_decode_with_their_owner() {
        let catalog = Catalog::from(decode_catalog(V2_CATALOG.as_bytes()).unwrap());
        assert_eq!(catalog.owner_principal_id.as_deref(), Some("alice"));
        let schema = Schema::from(decode_schema(V2_SCHEMA.as_bytes()).unwrap());
        assert_eq!(schema.owner_principal_id.as_deref(), Some("alice"));
        let table = Table::from(decode_table(V2_TABLE.as_bytes()).unwrap());
        assert_eq!(table.owner_principal_id.as_deref(), Some("bob"));
        // The owner survives the record -> Parquet row conversion of the
        // catalog projection.
        let row = CatalogRecord::try_from(&catalog).unwrap();
        assert_eq!(row.owner_principal_id.as_deref(), Some("alice"));
    }

    #[test]
    fn an_owner_that_does_not_match_the_record_version_fails_closed() {
        let owned_v1 = V1_CATALOG.replacen(
            "\"updatedAt\":2",
            "\"updatedAt\":2,\"ownerPrincipalId\":\"alice\"",
            1,
        );
        assert!(matches!(
            decode_catalog(owned_v1.as_bytes()),
            Err(CatalogError::InvariantViolation { .. })
        ));
        let unowned_v2 = V2_SCHEMA.replacen(",\"ownerPrincipalId\":\"alice\"", "", 1);
        assert!(matches!(
            decode_schema(unowned_v2.as_bytes()),
            Err(CatalogError::InvariantViolation { .. })
        ));
        let empty_owner = V2_TABLE.replacen("\"bob\"", "\"\"", 1);
        assert!(matches!(
            decode_table(empty_owner.as_bytes()),
            Err(CatalogError::InvariantViolation { .. })
        ));
        let future = V2_CATALOG.replacen("\"version\":2", "\"version\":3", 1);
        assert!(matches!(
            decode_catalog(future.as_bytes()),
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));
    }

    #[test]
    fn version_1_receipt_fixtures_replay_as_before() {
        let receipt = StoredReceipt::decode(V1_RECEIPT.as_bytes()).unwrap();
        assert!(matches!(receipt, StoredReceipt::Unbound(_)));
        assert!(matches!(
            receipt.clone().replay("delete_catalog", "aa", None),
            Ok(MutationResponseV1::Deleted)
        ));
        assert!(matches!(
            receipt.clone().replay("delete_catalog", "bb", None),
            Err(CatalogError::PreconditionFailed { .. })
        ));
        assert!(matches!(
            receipt.replay("delete_schema", "aa", None),
            Err(CatalogError::PreconditionFailed { .. })
        ));
    }

    #[test]
    fn version_3_receipts_replay_only_for_their_binding() {
        let receipt = StoredReceipt::decode(v3_receipt("alice").as_bytes()).unwrap();
        assert!(matches!(receipt, StoredReceipt::Bound(_)));
        assert!(matches!(
            receipt.clone().replay(
                "delete_catalog",
                "aa",
                Some(&binding("alice", "delete_catalog", "aa"))
            ),
            Ok(MutationResponseV1::Deleted)
        ));
        for request in [
            None,
            Some(binding("bob", "delete_catalog", "aa")),
            Some(
                ReplayBinding::new(
                    &AuthorityScope::workspace("tenant", "other").unwrap(),
                    "alice",
                    "delete_catalog",
                    "aa",
                )
                .unwrap(),
            ),
        ] {
            let error = receipt
                .clone()
                .replay("delete_catalog", "aa", request.as_ref())
                .expect_err("binding mismatch");
            // The same conflict as a different body: no status disclosure.
            assert_eq!(
                error.to_string(),
                idempotency_conflict().to_string(),
                "every mismatch is the same idempotency conflict"
            );
        }
    }

    #[test]
    fn bound_receipts_with_an_incoherent_binding_or_unknown_version_fail_closed() {
        let mut value: serde_json::Value = serde_json::from_str(&v3_receipt("alice")).unwrap();
        value["binding"]["requestDigest"] = "zz".into();
        assert!(matches!(
            StoredReceipt::decode(value.to_string().as_bytes()),
            Err(CatalogError::InvariantViolation { .. })
        ));
        let mut value: serde_json::Value = serde_json::from_str(&v3_receipt("alice")).unwrap();
        value["binding"]["principalId"] = "".into();
        assert!(matches!(
            StoredReceipt::decode(value.to_string().as_bytes()),
            Err(CatalogError::InvariantViolation { .. })
        ));
        let mut value: serde_json::Value = serde_json::from_str(&v3_receipt("alice")).unwrap();
        value["version"] = 4.into();
        assert!(matches!(
            StoredReceipt::decode(value.to_string().as_bytes()),
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));
        // A version 1 receipt never carries a binding.
        let mut value: serde_json::Value = serde_json::from_str(&v3_receipt("alice")).unwrap();
        value["version"] = 1.into();
        assert!(StoredReceipt::decode(value.to_string().as_bytes()).is_err());
    }

    async fn scan_values(
        authority: &ControlCatalogAuthority,
        prefix: Vec<u8>,
    ) -> Vec<serde_json::Value> {
        authority
            .store
            .scan(ScanRequest::new(prefix))
            .await
            .unwrap()
            .entries()
            .iter()
            .map(|entry| serde_json::from_slice(entry.value().bytes()).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn before_the_marker_only_version_1_records_and_receipts_are_written() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let authority = ControlCatalogAuthority::new(
            storage,
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let keyed = |key: &str| WriteOptions::default().with_idempotency_key(key);
        authority
            .create_catalog("sales", None, keyed("0190d2a0-0000-7000-8000-0000000000a1"))
            .await
            .unwrap();
        authority
            .create_schema(
                "sales",
                "raw",
                None,
                keyed("0190d2a0-0000-7000-8000-0000000000a2"),
            )
            .await
            .unwrap();
        let table = authority
            .register_table_in_schema(
                "sales",
                "raw",
                RegisterTableInSchemaRequest {
                    name: "events".into(),
                    description: None,
                    location: None,
                    format: None,
                    table_type: None,
                    properties: None,
                    columns: Vec::new(),
                },
                keyed("0190d2a0-0000-7000-8000-0000000000a3"),
            )
            .await
            .unwrap();
        assert_eq!(table.owner_principal_id, None);

        for kind in [CATALOG_KIND, SCHEMA_KIND, TABLE_KIND] {
            let records = scan_values(&authority, object_prefix(kind)).await;
            assert_eq!(records.len(), 1);
            assert_eq!(records[0]["version"], 1);
            assert!(records[0].get("ownerPrincipalId").is_none());
        }
        let receipts = scan_values(&authority, vec![IDEMPOTENCY_KEY_TAG]).await;
        assert_eq!(receipts.len(), 3);
        for receipt in receipts {
            assert_eq!(receipt["version"], 1);
            assert!(receipt.get("binding").is_none());
            assert!(receipt.get("replayableUntilMs").is_none());
        }
    }
}

/// ADR-045 phase P2 writer behavior on `control/v1`: owners after the marker,
/// bound receipts, the principal actor, the receipt lifetime and the
/// `would_deny` of a create without a principal.
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod adr045_writer_tests {
    use super::*;

    use arco_core::audit::{DecisionAuditKind, DurableAuditSink};
    use arco_core::{AuthorityScope, ControlPlaneScope, MemoryBackend};

    use crate::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
    };
    use crate::authz::ownership::OWNERLESS_CREATE_REASON;

    const KEY_A: &str = "0190d2a0-0000-7000-8000-0000000000b1";
    const KEY_B: &str = "0190d2a0-0000-7000-8000-0000000000b2";
    const KEY_C: &str = "0190d2a0-0000-7000-8000-0000000000b3";

    fn storage() -> ScopedStorage {
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap()
    }

    fn authority(storage: &ScopedStorage) -> ControlCatalogAuthority {
        ControlCatalogAuthority::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap()
    }

    async fn publish_marker(storage: &ScopedStorage) {
        let marker = FormatCapabilityMarkerV1::new(
            &AuthorityScope::workspace("tenant", "workspace").unwrap(),
            MarkerAttestation {
                attested_by: "operator".into(),
                drain_attestation: "drained".into(),
                attested_at_ms: 1,
            },
        )
        .unwrap();
        publish_format_marker(storage, &marker).await.unwrap();
    }

    fn caller(principal: &str) -> CatalogCaller {
        CatalogCaller::new(
            principal,
            ControlPlaneScope::workspace_alias("tenant", "workspace").unwrap(),
            None,
        )
    }

    fn as_(principal: &str, key: &str) -> WriteOptions {
        WriteOptions::default()
            .with_idempotency_key(key)
            .with_caller(caller(principal))
    }

    /// A retry that a receipt admits: one that is not `bound` needs an administrator.
    fn retry_by_alice(bound: bool) -> WriteOptions {
        let options = as_("alice", KEY_A);
        if bound {
            return options;
        }
        options.with_unattributed_receipts()
    }

    fn table_request(name: &str) -> RegisterTableInSchemaRequest {
        RegisterTableInSchemaRequest {
            name: name.into(),
            description: None,
            location: None,
            format: None,
            table_type: None,
            properties: None,
            columns: Vec::new(),
        }
    }

    /// The versioned authority compares locations in the transaction that it
    /// commits, so a concurrent registration cannot pass either.
    #[tokio::test]
    async fn a_table_cannot_overlap_another_one() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let first = authority(&storage);
        let second = authority(&storage);
        first
            .create_catalog("sales", None, WriteOptions::default())
            .await
            .unwrap();
        first
            .create_schema("sales", "raw", None, WriteOptions::default())
            .await
            .unwrap();
        let at = |name: &str, location: &str, format: &str| RegisterTableInSchemaRequest {
            location: Some(location.to_string()),
            format: Some(format.to_string()),
            ..table_request(name)
        };
        let overlap = |error: &CatalogError| {
            matches!(error, CatalogError::RequestFailed { http_status: 409, message }
                if message.contains("overlaps"))
        };
        for round in 0..4 {
            let (folder, part) = (format!("raw/{round}"), format!("s3://any/raw/{round}/part"));
            let (left, right) = (format!("left{round}"), format!("right{round}"));
            let (left, right) = tokio::join!(
                first.register_table_in_schema(
                    "sales",
                    "raw",
                    at(&left, &folder, "delta"),
                    WriteOptions::default()
                ),
                second.register_table_in_schema(
                    "sales",
                    "raw",
                    at(&right, &part, "iceberg"),
                    WriteOptions::default()
                ),
            );
            let errors: Vec<_> = [left.err(), right.err()].into_iter().flatten().collect();
            assert!(
                errors.len() == 1 && errors.iter().all(overlap),
                "{errors:?}"
            );
        }
        first
            .register_table_in_schema(
                "sales",
                "raw",
                at("apart", "s3://elsewhere/raw/0", "parquet"),
                WriteOptions::default(),
            )
            .await
            .unwrap();
        let update = |patch| {
            first.update_table_in_schema("sales", "raw", "apart", patch, WriteOptions::default())
        };
        let format = TablePatch {
            format: Some(Some("delta".to_string())),
            ..TablePatch::default()
        };
        let error = update(format).await.unwrap_err();
        assert!(overlap(&error), "{error:?}");
        let to = |location: &str| TablePatch {
            location: Some(Some(location.to_string())),
            ..TablePatch::default()
        };
        // A table does not move, not even to a free location.
        for location in ["raw/0", "s3://elsewhere/free"] {
            let error = update(to(location)).await.unwrap_err();
            assert!(
                matches!(&error, CatalogError::Validation { message } if message == LOCATION_IS_FIXED),
                "{error:?}"
            );
        }
        update(to("s3://elsewhere/raw/0")).await.unwrap();
    }

    /// The bounded format cannot read every table of a large workspace in one
    /// transaction. A registration says so instead of naming an internal limit.
    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn a_bounded_authority_says_when_it_has_too_many_tables() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new_synthetic_bounded(storage.clone(), scope).unwrap();
        let rows = (0..17 * 256).map(|index| {
            let id = format!("table-{index:08}");
            let record = TableRecordV1 {
                version: RECORD_VERSION,
                id: id.clone(),
                schema_id: "schema".to_string(),
                name: id.clone(),
                description: None,
                location: Some(format!("s3://lake/{id}")),
                format: Some("parquet".to_string()),
                table_type: None,
                properties: None,
                created_at: 0,
                updated_at: 0,
                owner_principal_id: None,
            };
            crate::state_store::SyntheticKvEntry {
                key: object_key(TABLE_KIND, &id),
                generation: 1,
                value: Some(encode_json(&record, "table object").unwrap().to_vec()),
            }
        });
        store
            .install_synthetic_genesis("many-tables", 1, 17 * 256, rows, 0, std::iter::empty())
            .await
            .unwrap();
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        let error = workspace_tables(&mut txn).await.unwrap_err();
        assert!(
            matches!(&error, CatalogError::MaintenanceBackpressure { message }
                if message.contains("too many tables")),
            "{error:?}"
        );
    }

    /// Every stored format is one that [`crate::table_location`] knows.
    #[tokio::test]
    async fn other_file_formats_are_not_stored() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let control = authority(&storage);
        control
            .create_catalog("sales", None, WriteOptions::default())
            .await
            .unwrap();
        control
            .create_schema("sales", "raw", None, WriteOptions::default())
            .await
            .unwrap();
        for format in ["csv", "json", "avro", "orc", "text"] {
            let refused = control
                .register_table_in_schema(
                    "sales",
                    "raw",
                    RegisterTableInSchemaRequest {
                        location: Some(format!("s3://lake/{format}")),
                        format: Some(format.to_string()),
                        ..table_request(format)
                    },
                    WriteOptions::default(),
                )
                .await;
            assert!(
                matches!(&refused, Err(CatalogError::Validation { message })
                    if message.contains("unknown table format")),
                "{refused:?}"
            );
        }
    }

    async fn values(
        authority: &ControlCatalogAuthority,
        prefix: Vec<u8>,
    ) -> Vec<serde_json::Value> {
        authority
            .store
            .scan(ScanRequest::new(prefix))
            .await
            .unwrap()
            .entries()
            .iter()
            .map(|entry| serde_json::from_slice(entry.value().bytes()).unwrap())
            .collect()
    }

    async fn audit_actors(authority: &ControlCatalogAuthority) -> Vec<String> {
        authority
            .store
            .current_projection_outbox()
            .await
            .unwrap()
            .iter()
            .map(|record| audit_payload(record).actor)
            .collect()
    }

    fn audit_payload(record: &ControlMvpProjectionOutboxRecord) -> CatalogAuditRecordV1 {
        let intent: ProjectionIntentV1 = serde_json::from_slice(record.payload()).unwrap();
        decode_json(intent.payload(), "audit").unwrap()
    }

    /// Contract items 2 and 3: after the marker a create records its owner
    /// in the same transaction as the object and its bound receipt.
    #[tokio::test]
    async fn after_the_marker_creates_record_their_owner_atomically() {
        let storage = storage();
        let authority = authority(&storage);
        publish_marker(&storage).await;

        let catalog = authority
            .create_catalog("sales", None, as_("alice", KEY_A))
            .await
            .unwrap();
        let schema = authority
            .create_schema("sales", "raw", None, as_("alice", KEY_B))
            .await
            .unwrap();
        let table = authority
            .register_table_in_schema("sales", "raw", table_request("events"), as_("bob", KEY_C))
            .await
            .unwrap();
        assert_eq!(catalog.owner_principal_id.as_deref(), Some("alice"));
        assert_eq!(schema.owner_principal_id.as_deref(), Some("alice"));
        assert_eq!(table.owner_principal_id.as_deref(), Some("bob"));
        assert_eq!(
            authority
                .get_table("sales", "raw", "events")
                .await
                .unwrap()
                .unwrap()
                .owner_principal_id
                .as_deref(),
            Some("bob")
        );

        for (kind, owner) in [
            (CATALOG_KIND, "alice"),
            (SCHEMA_KIND, "alice"),
            (TABLE_KIND, "bob"),
        ] {
            let records = values(&authority, object_prefix(kind)).await;
            assert_eq!(records.len(), 1);
            assert_eq!(records[0]["version"], 2);
            assert_eq!(records[0]["ownerPrincipalId"], owner);
        }
        // Each receipt is committed by the same transaction as its object:
        // its response is that transaction's owned record, and it is bound
        // to the same principal.
        let receipts = values(&authority, vec![IDEMPOTENCY_KEY_TAG]).await;
        assert_eq!(receipts.len(), 3);
        for receipt in &receipts {
            assert_eq!(receipt["version"], 3);
            let owner = &receipt["response"]["value"]["ownerPrincipalId"];
            assert_eq!(&receipt["binding"]["principalId"], owner);
            assert_eq!(
                receipt["binding"]["scope"],
                serde_json::json!({"tenantId": "tenant", "root": {"kind": "workspace", "workspaceId": "workspace"}})
            );
        }
        // The principal replaces the service actor.
        let mut actors = audit_actors(&authority).await;
        actors.sort();
        assert_eq!(actors, ["alice", "alice", "bob"]);
    }

    #[test]
    fn an_unreadable_receipt_waits_for_the_authorization() {
        let current = || Some("current".to_string());
        let unreadable = || {
            Err(CatalogError::Serialization {
                message: "receipt".into(),
            })
        };
        let refused = || {
            Err(CatalogError::PreconditionFailed {
                message: "another caller".into(),
            })
        };
        let path = |schema: &str| {
            ObjectPath::catalog("sales", Some("catalog".into()))
                .with_schema("raw", Some(schema.to_string()))
        };
        let replay = |table: Option<&str>| {
            Ok(Some(KeyedTableReplay {
                table_id: table.map(str::to_string),
                path: path("recorded"),
            }))
        };
        let existing = |id: &str| TableExpectation::Existing(id.to_string());
        for (probe, authorize, replayed, admitted) in [
            (Ok(None), Some("current"), false, Some(existing("current"))),
            (refused(), Some("current"), false, Some(existing("current"))),
            (unreadable(), Some("current"), false, None),
            (
                replay(Some("dropped")),
                Some("dropped"),
                true,
                Some(existing("dropped")),
            ),
            (replay(None), None, true, Some(TableExpectation::Absent)),
        ] {
            let target = MutationTarget::resolve(path("now"), current(), probe);
            let schema = if replayed { "recorded" } else { "now" };
            assert_eq!(target.path(), &path(schema));
            assert_eq!(target.table_id(), authorize);
            assert_eq!(target.replayed(), replayed);
            assert_eq!(target.admit().ok(), admitted);
        }
    }

    /// A drop receipt names the table it dropped, and where that was, only in the
    /// bound format. The format before the marker stays readable by every older
    /// binary, and answers only a metastore administrator.
    #[tokio::test]
    async fn only_a_bound_drop_receipt_records_the_dropped_table() {
        for marker in [false, true] {
            let storage = storage();
            if marker {
                publish_marker(&storage).await;
            }
            let authority = authority(&storage);
            let options = WriteOptions::default;
            let catalog = authority
                .create_catalog("sales", None, options())
                .await
                .unwrap();
            let schema = authority
                .create_schema("sales", "emea", None, options())
                .await
                .unwrap();
            let table = authority
                .register_table_in_schema(
                    "sales",
                    "emea",
                    RegisterTableInSchemaRequest {
                        name: "orders".into(),
                        description: None,
                        location: None,
                        format: None,
                        table_type: None,
                        properties: None,
                        columns: Vec::new(),
                    },
                    options(),
                )
                .await
                .unwrap();
            let expect = TableExpectation::Existing(table.id.clone());
            let drop = || {
                authority.drop_table_expecting(
                    "sales",
                    "emea",
                    "orders",
                    expect.clone(),
                    as_("alice", KEY_A),
                )
            };
            assert_eq!(drop().await.unwrap().as_deref(), Some(table.id.as_str()));

            let recorded = marker.then(|| table.id.clone());
            let receipts = values(&authority, vec![IDEMPOTENCY_KEY_TAG]).await;
            let receipt = receipts
                .iter()
                .find(|receipt| receipt["operationFamily"] == "drop_table")
                .unwrap();
            let response = recorded.as_ref().map_or_else(
                || serde_json::json!({"kind": "deleted"}),
                |id| {
                    let value = serde_json::json!({
                        "catalogId": catalog.id, "schemaId": schema.id, "id": id,
                    });
                    serde_json::json!({"kind": "tableDroppedFrom", "value": value})
                },
            );
            assert_eq!(receipt["response"], response);

            let probe =
                |options| authority.keyed_drop_replay("sales", "emea", "orders", None, options);
            let own = probe(as_("alice", KEY_A)).await;
            assert_eq!(own.is_ok(), marker);
            let replay = probe(as_("alice", KEY_A).with_unattributed_receipts())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(replay.table_id(), recorded.as_deref());
            let path = if marker {
                ObjectPath::catalog("sales", Some(catalog.id)).with_schema("emea", Some(schema.id))
            } else {
                ObjectPath::unresolved("sales", Some("emea"))
            };
            assert_eq!(replay.path, path);
        }
    }

    /// A receipt answers only the decision it needs, whenever it was
    /// committed: its own table's ID, or the schema when it records no table.
    /// Neither a replay nor a refusal writes.
    #[tokio::test]
    async fn a_receipt_replays_only_for_the_decision_that_covers_it() {
        fn admitted<T: std::fmt::Debug>(result: Result<T>) -> bool {
            match result {
                Ok(_) => true,
                Err(CatalogError::PreconditionFailed { message })
                    if message == "table identity changed after authorization" =>
                {
                    false
                }
                other => panic!("unexpected outcome {other:?}"),
            }
        }

        // The receipt is bound from the start, unbound, or unbound and then
        // replayed after the scope's marker.
        for (bound, upgraded) in [(true, false), (false, false), (false, true)] {
            let storage = storage();
            if bound {
                publish_marker(&storage).await;
            }
            let authority = authority(&storage);
            let options = WriteOptions::default;
            authority
                .create_catalog("sales", None, options())
                .await
                .unwrap();
            authority
                .create_schema("sales", "emea", None, options())
                .await
                .unwrap();
            let register = || {
                authority.register_table_in_schema(
                    "sales",
                    "emea",
                    table_request("orders"),
                    options(),
                )
            };
            let patch = TablePatch {
                description: Some(Some("changed".into())),
                ..Default::default()
            };
            let update = |expect, opts| {
                authority.update_table_expecting(
                    "sales",
                    "emea",
                    "orders",
                    patch.clone(),
                    expect,
                    opts,
                )
            };
            let drop = |expect, opts| {
                authority.drop_table_expecting("sales", "emea", "orders", expect, opts)
            };

            let original_id = register().await.unwrap().id;
            let original = TableExpectation::Existing(original_id.clone());
            let original_with_format = TableExpectation::ExistingWithFormat {
                id: original_id,
                format: TableFormat::Iceberg,
            };
            update(original.clone(), as_("alice", KEY_A)).await.unwrap();
            drop(original.clone(), as_("alice", KEY_A)).await.unwrap();
            let replacement = TableExpectation::Existing(register().await.unwrap().id);
            if upgraded {
                publish_marker(&storage).await;
            }

            // A receipt without a principal answers only a metastore administrator.
            let alice = || retry_by_alice(bound);
            let before = authority.store.current_state_token().await.unwrap();
            if !bound {
                let unchecked = || TableExpectation::Unchecked;
                let conflict = idempotency_conflict().to_string();
                let error = update(unchecked(), as_("alice", KEY_A)).await.unwrap_err();
                assert_eq!(error.to_string(), conflict);
                let error = drop(unchecked(), as_("alice", KEY_A)).await.unwrap_err();
                assert_eq!(error.to_string(), conflict);
            }
            for (expect, update_replays, drop_replays) in [
                (original.clone(), true, bound),
                (replacement, false, false),
                (TableExpectation::Absent, false, !bound),
                (TableExpectation::Unchecked, true, true),
            ] {
                let what = format!("bound={bound} upgraded={upgraded} {expect:?}");
                let updated = update(expect.clone(), alice()).await;
                assert_eq!(admitted(updated), update_replays, "{what} update");
                let dropped = drop(expect, alice()).await;
                assert_eq!(admitted(dropped), drop_replays, "{what} drop");
            }
            let error = drop(original_with_format, alice()).await.unwrap_err();
            assert_eq!(error.to_string(), idempotency_conflict().to_string());
            if bound {
                // A receipt that does not admit the caller stays the key
                // conflict, whatever the caller was authorized for.
                let error = drop(original, as_("bob", KEY_A)).await.unwrap_err();
                assert_eq!(error.to_string(), idempotency_conflict().to_string());
            }
            assert_eq!(
                authority.store.current_state_token().await.unwrap(),
                before,
                "bound={bound} upgraded={upgraded}"
            );
        }
    }

    /// Contract item 2: a caller before the marker still writes only the old
    /// formats.
    #[tokio::test]
    async fn before_the_marker_a_caller_writes_only_old_formats() {
        let storage = storage();
        let authority = authority(&storage);
        let catalog = authority
            .create_catalog("sales", None, as_("alice", KEY_A))
            .await
            .unwrap();
        assert_eq!(catalog.owner_principal_id, None);
        let records = values(&authority, object_prefix(CATALOG_KIND)).await;
        assert_eq!(records[0]["version"], 1);
        assert!(records[0].get("ownerPrincipalId").is_none());
        let receipts = values(&authority, vec![IDEMPOTENCY_KEY_TAG]).await;
        assert_eq!(receipts[0]["version"], 1);
        assert!(receipts[0].get("binding").is_none());
        // A pre-marker receipt does not say whose it is, so it answers only a
        // metastore administrator.
        let conflict = idempotency_conflict().to_string();
        for caller in ["alice", "bob"] {
            let options = as_(caller, KEY_A);
            let refused = authority
                .create_catalog("sales", None, options.clone())
                .await;
            assert_eq!(refused.unwrap_err().to_string(), conflict, "{caller}");
            let replay = authority
                .create_catalog("sales", None, options.with_unattributed_receipts())
                .await
                .unwrap();
            assert_eq!(replay.id, catalog.id, "{caller}");
        }
    }

    /// Contract item 4: after the marker a replay by a different principal,
    /// or without a principal, is `idempotency_conflict`.
    #[tokio::test]
    async fn a_replay_by_a_different_principal_is_an_idempotency_conflict() {
        let storage = storage();
        let authority = authority(&storage);
        publish_marker(&storage).await;
        let created = authority
            .create_catalog("sales", None, as_("alice", KEY_A))
            .await
            .unwrap();
        let replayed = authority
            .create_catalog("sales", None, as_("alice", KEY_A))
            .await
            .unwrap();
        assert_eq!(replayed.id, created.id);

        let conflict = idempotency_conflict().to_string();
        let by_bob = authority
            .create_catalog("sales", None, as_("bob", KEY_A))
            .await
            .unwrap_err();
        assert_eq!(by_bob.to_string(), conflict);
        let anonymous = authority
            .create_catalog(
                "sales",
                None,
                WriteOptions::default().with_idempotency_key(KEY_A),
            )
            .await
            .unwrap_err();
        assert_eq!(anonymous.to_string(), conflict);
        // A different body under the same key is the same conflict, so a
        // mismatch never tells the caller that the original committed.
        let different_body = authority
            .create_catalog("other", None, as_("bob", KEY_A))
            .await
            .unwrap_err();
        assert_eq!(different_body.to_string(), conflict);
    }

    /// A create without a principal stays unowned after the marker and records
    /// a best-effort `would_deny`.
    #[tokio::test]
    async fn a_create_without_a_principal_stays_unowned_and_records_would_deny() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        let authority = authority(&storage);
        publish_marker(&storage).await;
        let sink = Arc::new(DurableAuditSink::new(backend));
        let catalog = authority
            .create_catalog(
                "sales",
                None,
                WriteOptions::default()
                    .with_request_id("req-1")
                    .with_decision_sink(DecisionSink::new(sink.clone())),
            )
            .await
            .unwrap();
        assert_eq!(catalog.owner_principal_id, None);
        let records = values(&authority, object_prefix(CATALOG_KIND)).await;
        assert_eq!(records[0]["version"], 1);

        sink.flush_best_effort().await;
        let decisions = sink
            .read_records(&AuthorityScope::workspace("tenant", "workspace").unwrap())
            .await
            .unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0].kind(), &DecisionAuditKind::WouldDeny);
        assert_eq!(decisions[0].fields().reason, OWNERLESS_CREATE_REASON);
        assert_eq!(decisions[0].fields().operation, "create_catalog");
        assert_eq!(
            decisions[0].fields().securable,
            format!("CATALOG:{}", catalog.id)
        );
        assert_eq!(decisions[0].fields().request_id, "req-1");
    }

    #[tokio::test]
    async fn the_receipt_lifetime_is_recorded_and_never_below_the_retry_window() {
        assert!(ReceiptLifetime::from_millis(CATALOG_RECEIPT_RETENTION_MS - 1).is_err());
        let two_days = ReceiptLifetime::from_millis(2 * CATALOG_RECEIPT_RETENTION_MS).unwrap();
        let storage = storage();
        let authority = authority(&storage).with_receipt_lifetime(two_days);
        publish_marker(&storage).await;
        authority
            .create_catalog("sales", None, as_("alice", KEY_A))
            .await
            .unwrap();
        let receipt: IdempotencyReceiptV3 = decode_json(
            authority
                .store
                .scan(ScanRequest::new([IDEMPOTENCY_KEY_TAG]))
                .await
                .unwrap()
                .entries()[0]
                .value()
                .bytes(),
            "receipt",
        )
        .unwrap();
        let audit = audit_payload(&authority.store.current_projection_outbox().await.unwrap()[0]);
        assert_eq!(
            receipt.replayable_until_ms,
            audit.occurred_at_ms + 2 * CATALOG_RECEIPT_RETENTION_MS
        );
    }

    #[tokio::test]
    async fn a_caller_for_another_scope_is_refused_before_any_write() {
        let storage = storage();
        let authority = authority(&storage);
        let foreign = CatalogCaller::new(
            "alice",
            ControlPlaneScope::workspace_alias("tenant", "other").unwrap(),
            None,
        );
        let error = authority
            .create_catalog("sales", None, WriteOptions::default().with_caller(foreign))
            .await
            .unwrap_err();
        assert!(matches!(error, CatalogError::InvariantViolation { .. }));
        assert!(
            values(&authority, object_prefix(CATALOG_KIND))
                .await
                .is_empty()
        );
    }
}

/// ADR-045 phase P2 review fixes on `control/v1`: the production activation
/// check on the real mutation path, owned (new-format) records refused
/// without a marker, and validated decoding inside mutation transactions.
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod adr045_gate_tests {
    use super::*;

    use arco_core::{AuthorityScope, MemoryBackend};

    use crate::authz::formats::{
        FORMAT_MARKER_PATH, FormatCapabilities, MarkerAttestation, publish_format_marker,
    };

    fn storage(workspace: &str) -> ScopedStorage {
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", workspace).unwrap()
    }

    fn authority(storage: &ScopedStorage) -> ControlCatalogAuthority {
        ControlCatalogAuthority::new(
            storage.clone(),
            StateScope::new("tenant", storage.workspace_id(), "catalog"),
        )
        .unwrap()
    }

    fn marker(workspace: &str, minimum: FormatCapabilities) -> FormatCapabilityMarkerV1 {
        let mut marker = FormatCapabilityMarkerV1::new(
            &AuthorityScope::workspace("tenant", workspace).unwrap(),
            MarkerAttestation {
                attested_by: "operator".into(),
                drain_attestation: "drained".into(),
                attested_at_ms: 1,
            },
        )
        .unwrap();
        marker.minimum = minimum;
        marker
    }

    async fn catalog_count(authority: &ControlCatalogAuthority) -> usize {
        authority
            .store
            .scan(ScanRequest::new(object_prefix(CATALOG_KIND)))
            .await
            .unwrap()
            .entries()
            .len()
    }

    /// Writes raw object and index rows, as a future binary or a corrupt
    /// writer would leave them.
    async fn put_raw_record(
        authority: &ControlCatalogAuthority,
        kind: u8,
        parent: Option<&str>,
        id: &str,
        name: &str,
        record: serde_json::Value,
    ) {
        let mut txn = authority
            .store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.put(&object_key(kind, id), Bytes::from(record.to_string()))
            .await
            .unwrap();
        txn.put(
            &name_index_key(kind, parent, name),
            Bytes::copy_from_slice(id.as_bytes()),
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();
    }

    fn catalog_json(id: &str, name: &str, version: u32, owner: Option<&str>) -> serde_json::Value {
        let mut value = serde_json::json!({
            "version": version, "id": id, "name": name, "description": null,
            "properties": null, "storageRoot": null, "createdAt": 1, "updatedAt": 1
        });
        if let Some(owner) = owner {
            value["ownerPrincipalId"] = owner.into();
        }
        value
    }

    fn rename(to: &str) -> CatalogPatch {
        CatalogPatch {
            new_name: Some(to.to_string()),
            ..CatalogPatch::default()
        }
    }

    /// Blocker 1: a marker whose writer minimum is above this binary's
    /// writer level refuses every mutation in that scope before anything is
    /// written, while the scope can still be read.
    #[tokio::test]
    async fn a_marker_requiring_a_higher_writer_level_refuses_mutations() {
        let storage = storage("workspace");
        let authority = authority(&storage);
        authority
            .create_catalog("before", None, WriteOptions::default())
            .await
            .unwrap();
        publish_format_marker(
            &storage,
            &marker(
                "workspace",
                crate::authz::formats::minimums_above_this_writer(),
            ),
        )
        .await
        .unwrap();
        let error = authority
            .create_catalog("after", None, WriteOptions::default())
            .await
            .unwrap_err();
        assert!(
            matches!(&error, CatalogError::UnsupportedAuthorityFormat { message }
                if message.contains("format_writer_capability_insufficient")),
            "{error}"
        );
        assert!(
            authority
                .delete_catalog("before", false, WriteOptions::default())
                .await
                .is_err()
        );
        assert_eq!(catalog_count(&authority).await, 1);
        // Serving reads still passes the reader check.
        let read = CatalogAuthority::ControlV1(Box::new(authority.clone()));
        assert!(
            read.format_gate(FormatAccess::Read)
                .await
                .unwrap()
                .is_active()
        );
        assert!(read.format_gate(FormatAccess::Write).await.is_err());
        assert!(authority.get_catalog("before").await.unwrap().is_some());
    }

    /// Blocker 1: an invalid marker, a newer marker, and a marker bound to
    /// another scope all fail closed on the mutation path.
    #[tokio::test]
    async fn invalid_newer_and_foreign_markers_refuse_mutations() {
        // Invalid bytes at the marker path.
        let invalid = storage("workspace");
        invalid
            .put_raw(
                FORMAT_MARKER_PATH,
                Bytes::from_static(b"{\"version\":1}"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        // A marker that needs a newer reader than this binary.
        let newer = storage("workspace");
        publish_format_marker(&newer, &marker("workspace", FormatCapabilities::new(2, 2)))
            .await
            .unwrap();
        // A marker for another scope, copied into this one.
        let foreign = storage("workspace");
        let other = storage("other");
        publish_format_marker(&other, &marker("other", FormatCapabilities::new(1, 0)))
            .await
            .unwrap();
        foreign
            .put_raw(
                FORMAT_MARKER_PATH,
                other.get_raw(FORMAT_MARKER_PATH).await.unwrap(),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();

        for (case, storage, code) in [
            ("invalid", invalid, "format_marker_invalid"),
            ("newer", newer, "format_reader_capability_insufficient"),
            ("foreign", foreign, "format_marker_scope_mismatch"),
        ] {
            let authority = authority(&storage);
            let error = authority
                .create_catalog("sales", None, WriteOptions::default())
                .await
                .unwrap_err();
            assert!(error.to_string().contains(code), "{case}: {error}");
            assert_eq!(catalog_count(&authority).await, 0, "{case}");
            let serving = CatalogAuthority::ControlV1(Box::new(authority));
            assert!(
                serving.format_gate(FormatAccess::Read).await.is_err(),
                "{case}"
            );
        }
    }

    /// Blocker 2: an owned (version 2) record is rewritten only with a
    /// new-format permit. Without a marker it is never rewritten; with an
    /// active marker and this binary's writer level 1, it is rewritten with
    /// its owner.
    #[tokio::test]
    async fn owned_records_are_rewritten_only_after_the_marker() {
        let storage = storage("workspace");
        let authority = authority(&storage);
        let id = "0190d2a0-0000-7000-8000-0000000000e1";
        put_raw_record(
            &authority,
            CATALOG_KIND,
            None,
            id,
            "owned",
            catalog_json(id, "owned", 2, Some("alice")),
        )
        .await;
        let error = authority
            .patch_catalog("owned", rename("renamed"), WriteOptions::default())
            .await
            .unwrap_err();
        assert!(
            matches!(&error, CatalogError::UnsupportedAuthorityFormat { message }
                if message.contains("owned catalog record")),
            "{error}"
        );
        assert!(authority.get_catalog("renamed").await.unwrap().is_none());

        // A marker whose minimums this binary meets (reader 1, writer 0); this
        // binary writes level 1, so it holds a new-format permit.
        publish_format_marker(
            &storage,
            &marker("workspace", FormatCapabilities::new(1, 0)),
        )
        .await
        .unwrap();
        let renamed = authority
            .patch_catalog("owned", rename("renamed"), WriteOptions::default())
            .await
            .unwrap();
        assert_eq!(renamed.owner_principal_id.as_deref(), Some("alice"));
    }

    /// Blocker 3: mutation reads decode through the version and owner checks,
    /// so a future-version or inconsistent record is never read as current
    /// or rewritten.
    #[tokio::test]
    async fn mutation_reads_refuse_future_and_inconsistent_records() {
        let storage = storage("workspace");
        let authority = authority(&storage);
        let future = "0190d2a0-0000-7000-8000-0000000000f1";
        put_raw_record(
            &authority,
            CATALOG_KIND,
            None,
            future,
            "future",
            catalog_json(future, "future", 3, None),
        )
        .await;
        let inconsistent = "0190d2a0-0000-7000-8000-0000000000f2";
        put_raw_record(
            &authority,
            CATALOG_KIND,
            None,
            inconsistent,
            "inconsistent",
            catalog_json(inconsistent, "inconsistent", 1, Some("alice")),
        )
        .await;

        let error = authority
            .patch_catalog("future", rename("next"), WriteOptions::default())
            .await
            .unwrap_err();
        assert!(
            matches!(error, CatalogError::UnsupportedAuthorityFormat { .. }),
            "{error}"
        );
        let error = authority
            .patch_catalog("inconsistent", rename("next"), WriteOptions::default())
            .await
            .unwrap_err();
        assert!(
            matches!(error, CatalogError::InvariantViolation { .. }),
            "{error}"
        );
        let error = authority
            .delete_catalog("future", true, WriteOptions::default())
            .await
            .unwrap_err();
        assert!(
            matches!(error, CatalogError::UnsupportedAuthorityFormat { .. }),
            "{error}"
        );

        // A scan inside a mutation (dropping a catalog checks its schemas)
        // refuses a future-version child instead of deleting around it.
        let parent = authority
            .create_catalog("parent", None, WriteOptions::default())
            .await
            .unwrap();
        let child = "0190d2a0-0000-7000-8000-0000000000f3";
        put_raw_record(
            &authority,
            SCHEMA_KIND,
            Some(&parent.id),
            child,
            "child",
            serde_json::json!({
                "version": 3, "id": child, "catalogId": parent.id, "name": "child",
                "description": null, "properties": null, "storageRoot": null,
                "createdAt": 1, "updatedAt": 1
            }),
        )
        .await;
        let error = authority
            .delete_catalog("parent", true, WriteOptions::default())
            .await
            .unwrap_err();
        assert!(
            matches!(error, CatalogError::UnsupportedAuthorityFormat { .. }),
            "{error}"
        );
        assert!(authority.get_catalog("parent").await.is_ok());
    }

    /// P2a review round 2 (non-blocking): a scan inside a mutation refuses a
    /// child whose owner does not match its version, instead of deleting
    /// around it.
    #[tokio::test]
    async fn mutation_scans_refuse_an_inconsistent_child() {
        let storage = storage("workspace");
        let authority = authority(&storage);
        let parent = authority
            .create_catalog("parent", None, WriteOptions::default())
            .await
            .unwrap();
        let child = "0190d2a0-0000-7000-8000-0000000000f4";
        put_raw_record(
            &authority,
            SCHEMA_KIND,
            Some(&parent.id),
            child,
            "child",
            serde_json::json!({
                "version": 1, "id": child, "catalogId": parent.id, "name": "child",
                "description": null, "properties": null, "storageRoot": null,
                "createdAt": 1, "updatedAt": 1, "ownerPrincipalId": "alice"
            }),
        )
        .await;
        let error = authority
            .delete_catalog("parent", true, WriteOptions::default())
            .await
            .unwrap_err();
        assert!(
            matches!(error, CatalogError::InvariantViolation { .. }),
            "{error}"
        );
        assert!(authority.get_catalog("parent").await.is_ok());
    }

    /// Non-blocking review item: the bounded authority-8 loader decodes only
    /// version 2 receipts.
    #[test]
    fn bounded_receipts_decode_only_version_2() {
        let receipt = serde_json::json!({
            "version": 2,
            "operationFamily": "delete_catalog",
            "requestDigest": "aa",
            "response": {"kind": "deleted"},
            "logicalCommitId": "commit-1",
            "logicalSequence": 1
        });
        let decoded = decode_receipt_v2(receipt.to_string().as_bytes()).unwrap();
        assert_eq!(decoded.version, 2);
        assert_eq!(decoded.logical_commit_id, "commit-1");
        for version in [1, 3] {
            let mut other = receipt.clone();
            other["version"] = version.into();
            assert!(matches!(
                decode_receipt_v2(other.to_string().as_bytes()),
                Err(CatalogError::UnsupportedAuthorityFormat { .. })
            ));
        }
        let mut bound = receipt;
        bound["binding"] = serde_json::json!({});
        assert!(decode_receipt_v2(bound.to_string().as_bytes()).is_err());
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod conflict_retry_observability_tests {
    use std::io;
    use std::sync::{Arc, Mutex};

    use tracing_subscriber::fmt::MakeWriter;

    use super::*;

    #[derive(Clone)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    struct CaptureWriter(Arc<Mutex<Vec<u8>>>);

    impl io::Write for CaptureWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Capture {
        type Writer = CaptureWriter;

        fn make_writer(&'a self) -> Self::Writer {
            CaptureWriter(Arc::clone(&self.0))
        }
    }

    fn captured(run: impl FnOnce()) -> String {
        let logs = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_target(false)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(Capture(Arc::clone(&logs)))
            .finish();
        tracing::subscriber::with_default(subscriber, run);
        let bytes = logs.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn exhaustion_records_attempts_elapsed_and_budget() {
        let started = Instant::now()
            .checked_sub(Duration::from_millis(1_700))
            .unwrap();
        let rendered =
            captured(|| record_conflict_exhausted("control_v1", 3, started, RETRY_BUDGET));
        assert!(rendered.contains("WARN"), "{rendered}");
        assert!(rendered.contains("attempts=3"), "{rendered}");
        assert!(rendered.contains("budget_ms=1500"), "{rendered}");
        assert!(rendered.contains("path=\"control_v1\""), "{rendered}");
        let elapsed = rendered
            .split("elapsed_ms=")
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_else(|| panic!("no elapsed_ms in {rendered}"));
        assert!((1_700..2_700).contains(&elapsed), "{rendered}");
    }

    #[test]
    fn exhaustion_is_a_distinct_error_that_keeps_the_established_message() {
        let started = Instant::now();
        let control = conflict_budget_exhausted("control_v1", 2, started, RETRY_BUDGET, None);
        assert!(
            matches!(&control, CatalogError::ConflictBudgetExhausted { message }
                if message == "control catalog conflict retry budget exhausted after 1.5 seconds"),
            "{control:?}"
        );
        let bounded =
            conflict_budget_exhausted("bounded_v2", 2, started, RETRY_BUDGET, Some("head moved"));
        assert!(
            matches!(&bounded, CatalogError::ConflictBudgetExhausted { message }
                if message == "bounded catalog conflict retry budget exhausted after 1.5 seconds: head moved"),
            "{bounded:?}"
        );
    }

    #[test]
    fn building_the_exhaustion_error_also_records_the_attempts() {
        let rendered = captured(|| {
            let _ = conflict_budget_exhausted("control_v1", 2, Instant::now(), RETRY_BUDGET, None);
        });
        assert!(rendered.contains("attempts=2"), "{rendered}");
        assert!(rendered.contains("path=\"control_v1\""), "{rendered}");
    }

    #[test]
    fn the_configured_budget_is_what_the_log_and_the_message_report() {
        let three = Duration::from_secs(3);
        let rendered = captured(|| {
            let _ = conflict_budget_exhausted("control_v1", 4, Instant::now(), three, None);
        });
        assert!(rendered.contains("budget_ms=3000"), "{rendered}");
        let error = conflict_budget_exhausted("control_v1", 4, Instant::now(), three, None);
        assert!(
            matches!(&error, CatalogError::ConflictBudgetExhausted { message }
                if message == "control catalog conflict retry budget exhausted after 3.0 seconds"),
            "{error:?}"
        );
    }

    #[test]
    fn bindings_keep_the_established_budget_unless_one_is_set() {
        assert_eq!(
            CatalogAuthorityBindings::default().conflict_budget(),
            Duration::from_millis(1_500)
        );
        let bindings = CatalogAuthorityBindings::default()
            .with_conflict_budget(Duration::from_secs(3))
            .unwrap();
        assert_eq!(bindings.conflict_budget(), Duration::from_secs(3));
    }

    #[test]
    fn a_budget_of_zero_or_beyond_the_cap_is_refused() {
        for budget in [
            Duration::ZERO,
            MAX_CONFLICT_BUDGET + Duration::from_millis(1),
        ] {
            let error = CatalogAuthorityBindings::default()
                .with_conflict_budget(budget)
                .unwrap_err();
            assert!(
                matches!(error, CatalogError::Validation { .. }),
                "{error:?}"
            );
        }
        assert!(
            CatalogAuthorityBindings::default()
                .with_conflict_budget(MAX_CONFLICT_BUDGET)
                .is_ok()
        );
    }

    #[test]
    fn a_first_attempt_success_is_silent() {
        let rendered = captured(|| record_conflict_recovered("control_v1", 1, Instant::now()));
        assert!(rendered.is_empty(), "{rendered}");
    }

    #[test]
    fn a_retried_success_records_how_many_attempts_it_took() {
        let rendered = captured(|| record_conflict_recovered("bounded_v2", 2, Instant::now()));
        assert!(rendered.contains("DEBUG"), "{rendered}");
        assert!(rendered.contains("attempts=2"), "{rendered}");
        assert!(rendered.contains("path=\"bounded_v2\""), "{rendered}");
    }
}
