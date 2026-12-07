//! Multi-table transaction records for ICE-7 atomic commits.
//!
//! This module implements the transaction record storage that serves as the
//! atomic commit point for multi-table Iceberg transactions.
//!
//! # Protocol Overview
//!
//! The transaction protocol follows a prepare-commit-finalize pattern:
//!
//! 1. **Create**: Write `TransactionRecord` with `status=Preparing` (idempotency anchor)
//! 2. **Prepare**: Write metadata files and CAS pointers with `pending` state
//! 3. **Commit**: CAS transaction record to `Committed` (atomic visibility gate)
//! 4. **Finalize**: Best-effort clear `pending` from pointers
//!
//! # Atomic Visibility
//!
//! The `Committed` status on the transaction record is the single source of truth
//! for multi-table visibility. Readers use "effective pointer resolution" to check:
//! - If pointer has `pending` field pointing to a `Committed` transaction → use pending metadata
//! - Otherwise → use current metadata
//!
//! # Crash Recovery
//!
//! | Failure Point | Tables State | Visibility | Recovery |
//! |---------------|--------------|------------|----------|
//! | Before any prepare | No pending, tx=Preparing | None visible | Tx times out |
//! | After N prepares | N pending, tx=Preparing | None visible | Stale pending cleared |
//! | After commit | All pending, tx=Committed | All visible | Finalizer clears pending |
//!
//! # Storage Path
//!
//! Transaction records are stored at: `_catalog/iceberg_transactions/{tx_id}.json`
//!
//! See ADR-029 for the full design specification.

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};

use arco_catalog::authz::formats::{NewFormatPermit, PermittedBinding};

use crate::error::{IcebergError, IcebergResult};
use crate::paths::iceberg_transaction_record_path;
use crate::types::ObjectVersion;

/// Status of a multi-table transaction.
///
/// The state machine is:
/// ```text
/// (none) --create--> Preparing --commit--> Committed
///                        |
///                        +--abort--> Aborted
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TransactionStatus {
    /// Transaction is being prepared - pointers may have `pending` state.
    ///
    /// Tables in this state are NOT visible to readers.
    Preparing,

    /// Transaction committed successfully - all tables are atomically visible.
    ///
    /// Tables with `pending` pointing to this transaction should be treated
    /// as having the pending metadata as current.
    Committed,

    /// Transaction was aborted - pending state should be cleaned up.
    ///
    /// Tables with `pending` pointing to this transaction should ignore
    /// the pending state and use current metadata.
    Aborted,
}

/// A single table's entry in a multi-table transaction.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TransactionTableEntry {
    /// The table UUID.
    pub table_uuid: Uuid,

    /// Namespace name (for debugging/logging).
    pub namespace: String,

    /// Table name (for debugging/logging).
    pub table_name: String,

    /// Pointer version at prepare time (for conflict detection).
    pub base_pointer_version: String,

    /// New metadata location written during prepare.
    pub new_metadata_location: String,

    /// New snapshot ID (if any snapshot was added).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_snapshot_id: Option<i64>,

    /// New last sequence number.
    pub new_last_sequence_number: i64,
}

/// Durable record for a multi-table transaction.
///
/// The transaction record serves as the atomic commit point. When its status
/// changes from `Preparing` to `Committed`, all tables in the transaction
/// become atomically visible.
///
/// Path: `_catalog/iceberg_transactions/{tx_id}.json`
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionRecord {
    /// Transaction ID (same as Idempotency-Key, must be `UUIDv7`).
    pub tx_id: String,

    /// SHA256 hash of the RFC 8785 canonical array of pre-stopgap typed table
    /// changes, using legacy action spelling and excluding unmodeled metadata fields.
    ///
    /// Used for idempotency conflict detection: same `tx_id` with different
    /// `request_hash` returns 409 Conflict.
    pub request_hash: String,

    /// Current transaction status.
    pub status: TransactionStatus,

    /// Tables included in this transaction.
    pub tables: Vec<TransactionTableEntry>,

    /// When the transaction was created.
    pub started_at: DateTime<Utc>,

    /// When the transaction was committed (only set for Committed status).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub committed_at: Option<DateTime<Utc>>,

    /// When the transaction was aborted (only set for Aborted status).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aborted_at: Option<DateTime<Utc>>,

    /// Abort reason (only set for Aborted status).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub abort_reason: Option<String>,

    /// Caller binding (ADR-045 section 7.1).
    ///
    /// Written only after the scope's format-capability marker. A record
    /// without a binding was written before the marker and replays as before.
    /// A bound record answers a replay only for the same scope, principal,
    /// operation family and request hash.
    ///
    /// Private: a binding is set only through [`Self::bind`], from a
    /// [`PermittedBinding`], and the store writes a bound record only with a
    /// new-format permit for the binding's scope (ADR-045 section 14.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<arco_core::ReplayBinding>,

    /// The new-format permit this process holds for writing `binding`; never
    /// persisted. A record decoded from storage has none: its binding is
    /// only kept by an in-place rewrite.
    #[serde(skip)]
    binding_permit: Option<Box<NewFormatPermit>>,
}

fn unpermitted_binding() -> IcebergError {
    IcebergError::from(arco_catalog::CatalogError::UnsupportedAuthorityFormat {
        message:
            "a bound transaction record is introduced only with a new-format permit for its store's scope, and otherwise only rewritten in place"
                .into(),
    })
}

impl TransactionRecord {
    /// Creates a new transaction record in `Preparing` status.
    #[must_use]
    pub fn new_preparing(tx_id: String, request_hash: String) -> Self {
        Self {
            tx_id,
            request_hash,
            status: TransactionStatus::Preparing,
            tables: Vec::new(),
            started_at: Utc::now(),
            committed_at: None,
            aborted_at: None,
            abort_reason: None,
            binding: None,
            binding_permit: None,
        }
    }

    /// The caller binding, if the record is bound.
    #[must_use]
    pub const fn binding(&self) -> Option<&arco_core::ReplayBinding> {
        self.binding.as_ref()
    }

    /// Binds the record to a caller. Only a [`PermittedBinding`] can do this:
    /// the binding is new-format state (ADR-045 section 14.3).
    #[must_use]
    pub fn bind(mut self, binding: PermittedBinding) -> Self {
        let (binding, permit) = binding.into_parts();
        self.binding_permit = Some(Box::new(permit));
        self.binding = Some(binding);
        self
    }

    /// Whether this record carries a binding introduced in this process
    /// with a permit for `scope`, which must also be the binding's scope.
    fn binding_introduced_for(&self, scope: &arco_core::AuthorityScope) -> bool {
        match (&self.binding, &self.binding_permit) {
            (Some(binding), Some(permit)) => permit.covers(scope) && binding.scope.is(scope),
            _ => false,
        }
    }

    /// Replay admission for this record (ADR-045 section 7.1).
    ///
    /// An unbound record admits every replay, as before the marker. A bound
    /// record admits only `request`, the binding the replaying request would
    /// write; `None` (no principal) never matches.
    ///
    /// # Errors
    ///
    /// Returns the binding mismatch. Callers report it exactly like a reused
    /// key with a different request.
    pub fn admit_replay(
        &self,
        request: Option<&arco_core::ReplayBinding>,
    ) -> Result<(), arco_core::ReplayBindingMismatch> {
        self.binding
            .as_ref()
            .map_or(Ok(()), |binding| binding.admits(request))
    }

    /// Adds a table entry to the transaction.
    #[must_use]
    pub fn with_table(mut self, entry: TransactionTableEntry) -> Self {
        self.tables.push(entry);
        self
    }

    /// Adds multiple table entries to the transaction.
    #[must_use]
    pub fn with_tables(mut self, entries: impl IntoIterator<Item = TransactionTableEntry>) -> Self {
        self.tables.extend(entries);
        self
    }

    /// Returns a new record with status set to `Committed`.
    #[must_use]
    pub fn commit(mut self) -> Self {
        debug_assert_eq!(
            self.status,
            TransactionStatus::Preparing,
            "can only commit from Preparing"
        );
        self.status = TransactionStatus::Committed;
        self.committed_at = Some(Utc::now());
        self.aborted_at = None;
        self.abort_reason = None;
        self
    }

    /// Returns a new record with status set to `Aborted`.
    #[must_use]
    pub fn abort(mut self, reason: impl Into<String>) -> Self {
        debug_assert_eq!(
            self.status,
            TransactionStatus::Preparing,
            "can only abort from Preparing"
        );
        self.status = TransactionStatus::Aborted;
        self.aborted_at = Some(Utc::now());
        self.abort_reason = Some(reason.into());
        self.committed_at = None;
        self
    }

    /// Returns whether this transaction is stale (preparing for too long).
    #[must_use]
    pub fn is_stale(&self, timeout: Duration) -> bool {
        self.status == TransactionStatus::Preparing && self.started_at + timeout < Utc::now()
    }

    /// Returns the storage path for a transaction record.
    #[must_use]
    pub fn storage_path(tx_id: &str) -> String {
        iceberg_transaction_record_path(tx_id)
    }

    /// Checks if this transaction includes a specific table.
    #[must_use]
    pub fn includes_table(&self, table_uuid: &Uuid) -> bool {
        self.tables.iter().any(|t| &t.table_uuid == table_uuid)
    }

    /// Gets the entry for a specific table, if present.
    #[must_use]
    pub fn get_table_entry(&self, table_uuid: &Uuid) -> Option<&TransactionTableEntry> {
        self.tables.iter().find(|t| &t.table_uuid == table_uuid)
    }
}

// ============================================================================
// TransactionStore - Storage operations for transaction records
// ============================================================================

/// Result of attempting to create a transaction record.
#[derive(Debug, Clone)]
pub enum CreateTransactionResult {
    /// Successfully created the transaction (first create).
    Success {
        /// Version of the written record.
        version: ObjectVersion,
    },
    /// Transaction record already exists.
    Exists {
        /// The existing record (boxed to reduce enum size).
        record: Box<TransactionRecord>,
        /// Version of the existing record.
        version: ObjectVersion,
    },
}

/// Result of a CAS operation on a transaction record.
#[derive(Debug, Clone)]
pub enum TransactionCasResult {
    /// CAS succeeded.
    Success {
        /// New version after the write.
        version: ObjectVersion,
    },
    /// CAS failed due to version mismatch.
    Conflict {
        /// Current version that caused the conflict.
        current_version: ObjectVersion,
    },
}

/// Trait for transaction record storage operations.
#[async_trait]
pub trait TransactionStore: Send + Sync {
    /// Creates a new transaction record (fails if already exists).
    ///
    /// Returns `CreateTransactionResult::Success` if this is the first create.
    /// Returns `CreateTransactionResult::Exists` if the record already exists.
    async fn create(&self, record: &TransactionRecord) -> IcebergResult<CreateTransactionResult>;

    /// Loads an existing transaction record.
    async fn load(&self, tx_id: &str) -> IcebergResult<Option<(TransactionRecord, ObjectVersion)>>;

    /// Updates a transaction record with CAS (for status transitions).
    async fn compare_and_swap(
        &self,
        record: &TransactionRecord,
        expected_version: &ObjectVersion,
    ) -> IcebergResult<TransactionCasResult>;
}

/// Implementation of `TransactionStore` using `StorageBackend`.
pub struct TransactionStoreImpl<S> {
    storage: Arc<S>,
    /// The scope of the storage the store writes into, taken from its
    /// [`ScopedStorage`] handle. A store without one refuses every write of a
    /// bound record.
    scope: Option<arco_core::AuthorityScope>,
}

impl<S: StorageBackend> TransactionStoreImpl<S> {
    /// Creates a transaction store over a backend whose scope it does not
    /// know: it reads every record, and refuses every write of a bound one.
    #[must_use]
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            scope: None,
        }
    }

    /// Checks a caller-built replacement for the record at
    /// `expected_version` against the stored predecessor (ADR-045 section
    /// 14.3). The store owns this check, so a caller cannot introduce,
    /// replace or erase a binding by supplying a different record:
    ///
    /// - neither record is bound: allowed;
    /// - the predecessor is unbound and the replacement introduces a binding
    ///   with a permit for this store's scope: allowed;
    /// - both carry the same binding: allowed only with a permit for this
    ///   store's scope, for the owning request's own transitions out of
    ///   `Preparing` with the same request hash (the permit-free rewrite of
    ///   a bound record is [`Self::abort_stale_preparing`]);
    /// - anything else (an erased or changed binding, or any bound write in
    ///   a store without a scope): refused.
    fn admit_replacement(
        &self,
        predecessor: &TransactionRecord,
        replacement: &TransactionRecord,
    ) -> IcebergResult<()> {
        if predecessor.binding.is_none() && replacement.binding.is_none() {
            return Ok(());
        }
        let Some(scope) = &self.scope else {
            return Err(unpermitted_binding());
        };
        let allowed = match (&predecessor.binding, &replacement.binding) {
            (None, Some(_)) => replacement.binding_introduced_for(scope),
            (Some(before), Some(after)) => {
                before == after
                    && replacement.binding_introduced_for(scope)
                    && predecessor.status == TransactionStatus::Preparing
                    && predecessor.tx_id == replacement.tx_id
                    && predecessor.request_hash == replacement.request_hash
            }
            _ => false,
        };
        if allowed {
            Ok(())
        } else {
            Err(unpermitted_binding())
        }
    }

    /// Loads the record at exactly `expected_version`, or the version it is
    /// at now: empty when it is missing, as the backend's own conditional
    /// write reports it.
    async fn load_at(
        &self,
        tx_id: &str,
        expected_version: &ObjectVersion,
    ) -> IcebergResult<Result<TransactionRecord, ObjectVersion>> {
        Ok(match self.load(tx_id).await? {
            Some((record, version)) if &version == expected_version => Ok(record),
            Some((_, version)) => Err(version),
            None => Err(ObjectVersion::new(String::new())),
        })
    }

    /// Aborts a stale `Preparing` transaction, the one permit-free rewrite
    /// of a bound record (ADR-045 section 14.3).
    ///
    /// The store loads the record at `expected_version`, requires it to be
    /// `Preparing` and stale under `timeout`, and builds the replacement
    /// itself by changing only the status and the abort bookkeeping, so the
    /// binding, tables, metadata locations and request hash stay byte for
    /// byte. A bound record is aborted only in a store whose scope is the
    /// binding's. Nothing about the record is returned to the caller.
    ///
    /// # Errors
    ///
    /// Returns an error when the record is not stale and `Preparing`, for a
    /// bound record outside its own scope, and on storage failures.
    pub async fn abort_stale_preparing(
        &self,
        tx_id: &str,
        expected_version: &ObjectVersion,
        timeout: Duration,
        reason: &str,
    ) -> IcebergResult<TransactionCasResult> {
        let predecessor = match self.load_at(tx_id, expected_version).await? {
            Ok(predecessor) => predecessor,
            Err(current_version) => return Ok(TransactionCasResult::Conflict { current_version }),
        };
        if !predecessor.is_stale(timeout) {
            return Err(IcebergError::Conflict {
                message: "only a stale preparing transaction is aborted".to_string(),
                error_type: "CommitFailedException",
            });
        }
        if let Some(binding) = &predecessor.binding
            && !self
                .scope
                .as_ref()
                .is_some_and(|scope| binding.scope.is(scope))
        {
            return Err(unpermitted_binding());
        }
        let aborted = predecessor.abort(reason);
        self.put_cas(&aborted, expected_version).await
    }

    async fn put_cas(
        &self,
        record: &TransactionRecord,
        expected_version: &ObjectVersion,
    ) -> IcebergResult<TransactionCasResult> {
        let path = TransactionRecord::storage_path(&record.tx_id);
        let bytes = serde_json::to_vec(record).map_err(|e| IcebergError::Internal {
            message: format!("Failed to serialize transaction record: {e}"),
        })?;
        let precondition = WritePrecondition::MatchesVersion(expected_version.as_str().to_string());
        match self
            .storage
            .put(&path, Bytes::from(bytes), precondition)
            .await
        {
            Ok(WriteResult::Success { version }) => Ok(TransactionCasResult::Success {
                version: ObjectVersion::new(version),
            }),
            Ok(WriteResult::PreconditionFailed { current_version }) => {
                Ok(TransactionCasResult::Conflict {
                    current_version: ObjectVersion::new(current_version),
                })
            }
            Err(e) => Err(IcebergError::Internal {
                message: format!("Failed to CAS transaction record: {e}"),
            }),
        }
    }
}

impl TransactionStoreImpl<arco_core::ScopedStorage> {
    /// Creates a transaction store over scoped storage. Its scope, the only
    /// scope a binding may be introduced or rewritten in, is the storage's.
    #[must_use]
    pub fn scoped(storage: Arc<arco_core::ScopedStorage>) -> Self {
        let scope = Some(storage.scope().clone());
        Self { storage, scope }
    }
}

#[async_trait]
impl<S: StorageBackend> TransactionStore for TransactionStoreImpl<S> {
    async fn create(&self, record: &TransactionRecord) -> IcebergResult<CreateTransactionResult> {
        // A create introduces whatever binding the record carries.
        if record.binding.is_some()
            && !self
                .scope
                .as_ref()
                .is_some_and(|scope| record.binding_introduced_for(scope))
        {
            return Err(unpermitted_binding());
        }
        let path = TransactionRecord::storage_path(&record.tx_id);
        let bytes = serde_json::to_vec(record).map_err(|e| IcebergError::Internal {
            message: format!("Failed to serialize transaction record: {e}"),
        })?;

        match self
            .storage
            .put(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)
            .await
        {
            Ok(WriteResult::Success { version }) => Ok(CreateTransactionResult::Success {
                version: ObjectVersion::new(version),
            }),
            Ok(WriteResult::PreconditionFailed { current_version }) => {
                // Record exists - load it to return
                let existing = self.load(&record.tx_id).await?;
                match existing {
                    Some((existing_record, _)) => Ok(CreateTransactionResult::Exists {
                        record: Box::new(existing_record),
                        version: ObjectVersion::new(current_version),
                    }),
                    None => Err(IcebergError::Internal {
                        message: "Transaction record disappeared during create".to_string(),
                    }),
                }
            }
            Err(e) => Err(IcebergError::Internal {
                message: format!("Failed to create transaction record: {e}"),
            }),
        }
    }

    async fn load(&self, tx_id: &str) -> IcebergResult<Option<(TransactionRecord, ObjectVersion)>> {
        let path = TransactionRecord::storage_path(tx_id);

        let meta = self
            .storage
            .head(&path)
            .await
            .map_err(|e| IcebergError::Internal {
                message: format!("Failed to check transaction record existence: {e}"),
            })?;

        let Some(meta) = meta else {
            return Ok(None);
        };

        let bytes = match self.storage.get(&path).await {
            Ok(bytes) => bytes,
            // Deleted after the HEAD above: the record is missing, which a
            // version-matched write reports as a conflict at the empty
            // version, as the backend's own conditional write does.
            Err(arco_core::Error::NotFound(_)) => return Ok(None),
            Err(e) => {
                return Err(IcebergError::Internal {
                    message: format!("Failed to read transaction record: {e}"),
                });
            }
        };

        let record: TransactionRecord =
            serde_json::from_slice(&bytes).map_err(|e| IcebergError::Internal {
                message: format!("Failed to parse transaction record: {e}"),
            })?;

        Ok(Some((record, ObjectVersion::new(meta.version))))
    }

    async fn compare_and_swap(
        &self,
        record: &TransactionRecord,
        expected_version: &ObjectVersion,
    ) -> IcebergResult<TransactionCasResult> {
        let predecessor = match self.load_at(&record.tx_id, expected_version).await? {
            Ok(predecessor) => predecessor,
            Err(current_version) => return Ok(TransactionCasResult::Conflict { current_version }),
        };
        self.admit_replacement(&predecessor, record)?;
        self.put_cas(record, expected_version).await
    }
}

/// Default timeout for considering a preparing transaction as stale.
pub const DEFAULT_TRANSACTION_TIMEOUT: Duration = Duration::minutes(15);

/// Maximum number of tables allowed in a single transaction.
pub const MAX_TABLES_PER_TRANSACTION: usize = 10;

#[cfg(test)]
mod tests {
    use super::*;

    /// A named edit of a stored record's JSON.
    type Mutation = fn(&mut serde_json::Value);
    use arco_core::storage::MemoryBackend;

    fn make_tx_id() -> String {
        // Generate a valid UUIDv7-like string for testing
        "01941234-5678-7def-8abc-123456789abc".to_string()
    }

    /// A transaction record exactly as written before ADR-045 P2.
    const PRE_P2_RECORD: &str = r#"{"tx_id":"01941234-5678-7def-8abc-123456789abc","request_hash":"hash123","status":"COMMITTED","tables":[],"started_at":"2026-11-01T00:00:00Z","committed_at":"2026-11-01T00:00:01Z"}"#;

    fn alice_binding() -> arco_core::ReplayBinding {
        arco_core::ReplayBinding::new(
            &arco_core::AuthorityScope::workspace("acme", "analytics").expect("scope"),
            "alice",
            "iceberg_multi_table_commit",
            "hash123",
        )
        .expect("binding")
    }

    #[test]
    fn pre_p2_transaction_records_decode_unbound_and_replay_as_before() {
        let record: TransactionRecord = serde_json::from_str(PRE_P2_RECORD).expect("decode");
        assert_eq!(record.binding(), None);
        assert_eq!(record.admit_replay(None), Ok(()));
        let json = serde_json::to_value(&record).expect("encode");
        assert!(
            json.get("binding").is_none(),
            "unbound records keep the old shape"
        );
    }

    #[test]
    fn bound_transaction_records_replay_only_for_their_binding() {
        let mut value: serde_json::Value = serde_json::from_str(PRE_P2_RECORD).expect("fixture");
        value["binding"] = serde_json::to_value(alice_binding()).expect("binding");
        let record: TransactionRecord = serde_json::from_value(value).expect("decode");
        assert_eq!(record.admit_replay(Some(&alice_binding())), Ok(()));
        assert_eq!(
            record.admit_replay(None),
            Err(arco_core::ReplayBindingMismatch::Principal)
        );
        let mut bob = alice_binding();
        bob.principal_id = "bob".into();
        assert_eq!(
            record.admit_replay(Some(&bob)),
            Err(arco_core::ReplayBindingMismatch::Principal)
        );
    }

    /// A bound, stale `Preparing` record as a writer-level binary wrote it,
    /// at `scope`'s storage, with its version.
    async fn bound_stale_record(
        storage: &arco_core::ScopedStorage,
        stale: bool,
    ) -> (serde_json::Value, String, ObjectVersion) {
        let mut value = serde_json::to_value(
            TransactionRecord::new_preparing(Uuid::now_v7().to_string(), "hash123".into())
                .with_table(TransactionTableEntry {
                    table_uuid: Uuid::new_v4(),
                    namespace: "sales".into(),
                    table_name: "orders".into(),
                    base_pointer_version: "v1".into(),
                    new_metadata_location: "gs://bucket/metadata/alice.json".into(),
                    new_snapshot_id: Some(1),
                    new_last_sequence_number: 1,
                }),
        )
        .expect("encode");
        value["binding"] = serde_json::to_value(alice_binding()).expect("binding");
        if stale {
            value["started_at"] =
                serde_json::to_value(Utc::now() - Duration::hours(1)).expect("started_at");
        }
        let path = TransactionRecord::storage_path(value["tx_id"].as_str().expect("tx_id"));
        let WriteResult::Success { version } = storage
            .put_raw(
                &path,
                Bytes::from(serde_json::to_vec(&value).expect("bytes")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("a writer-level binary wrote it")
        else {
            panic!("written");
        };
        (value, path, ObjectVersion::new(version))
    }

    /// ADR-045 P2a review round 5 (blocker 1): the store, not the caller,
    /// owns the binding of a bound record. Through the generic CAS, without
    /// a permit, a replacement cannot replace or erase the binding, change
    /// the tables, metadata locations, request hash or status, or even abort
    /// it; a bound record decoded from storage is never created; and an
    /// unbound record cannot gain a binding. Every refusal leaves the stored
    /// bytes unchanged.
    #[tokio::test]
    async fn caller_built_replacements_never_change_a_binding_without_a_permit() {
        let storage = Arc::new(
            arco_core::ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "analytics")
                .expect("scope"),
        );
        let store = TransactionStoreImpl::scoped(Arc::clone(&storage));
        let (value, path, version) = bound_stale_record(&storage, true).await;
        let before = storage.get_raw(&path).await.expect("bytes");
        let mutations: [(&str, Mutation); 7] = [
            ("replace the binding", |v| {
                v["binding"]["principalId"] = "bob".into();
            }),
            ("erase the binding", |v| {
                v.as_object_mut().expect("object").remove("binding");
            }),
            ("change the tables", |v| {
                v["tables"] = serde_json::json!([]);
            }),
            ("change a metadata location", |v| {
                v["tables"][0]["new_metadata_location"] = "gs://bucket/metadata/bob.json".into();
            }),
            ("change the request hash", |v| {
                v["request_hash"] = "other".into();
            }),
            ("commit it", |v| {
                v["status"] = "COMMITTED".into();
            }),
            ("abort it outside the store", |v| {
                v["status"] = "ABORTED".into();
                v["abort_reason"] = "caller".into();
            }),
        ];
        for (what, mutate) in mutations {
            let mut replacement = value.clone();
            mutate(&mut replacement);
            let replacement: TransactionRecord =
                serde_json::from_value(replacement).expect("decode");
            assert!(
                store
                    .compare_and_swap(&replacement, &version)
                    .await
                    .is_err(),
                "{what}"
            );
            assert_eq!(
                storage.get_raw(&path).await.expect("bytes"),
                before,
                "{what}"
            );
        }
        let decoded: TransactionRecord = serde_json::from_value(value.clone()).expect("decode");
        assert!(
            store.create(&decoded).await.is_err(),
            "create a decoded binding"
        );

        // An unbound record cannot gain a binding without a permit.
        let unbound =
            TransactionRecord::new_preparing(Uuid::now_v7().to_string(), "hash123".into());
        let CreateTransactionResult::Success {
            version: unbound_version,
        } = store.create(&unbound).await.expect("create unbound")
        else {
            panic!("created");
        };
        let mut gains = serde_json::to_value(&unbound).expect("encode");
        gains["binding"] = serde_json::to_value(alice_binding()).expect("binding");
        let gains: TransactionRecord = serde_json::from_value(gains).expect("decode");
        assert!(
            store
                .compare_and_swap(&gains, &unbound_version)
                .await
                .is_err()
        );
        let (stored, _) = store
            .load(&unbound.tx_id)
            .await
            .expect("load")
            .expect("record");
        assert_eq!(stored.binding(), None);
    }

    /// ADR-045 P2a review round 5 (blockers 1 and 2): the one permit-free
    /// rewrite of a bound record is the store's own stale abort. It needs a
    /// stale `Preparing` record, changes only the status and abort
    /// bookkeeping, and runs only in a store whose scope (from its storage
    /// handle) is the binding's; an unscoped store refuses it.
    #[tokio::test]
    async fn only_the_store_aborts_a_stale_bound_record_keeping_everything_else() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = Arc::new(
            arco_core::ScopedStorage::new(backend.clone(), "acme", "analytics").expect("scope"),
        );
        let store = TransactionStoreImpl::scoped(Arc::clone(&storage));
        let (fresh, _, fresh_version) = bound_stale_record(&storage, false).await;
        assert!(
            store
                .abort_stale_preparing(
                    fresh["tx_id"].as_str().expect("tx_id"),
                    &fresh_version,
                    DEFAULT_TRANSACTION_TIMEOUT,
                    "stale",
                )
                .await
                .is_err(),
            "a transaction that is not stale is never aborted"
        );

        let (value, path, version) = bound_stale_record(&storage, true).await;
        let tx_id = value["tx_id"].as_str().expect("tx_id");
        let unscoped = TransactionStoreImpl::new(Arc::clone(&storage));
        assert!(
            unscoped
                .abort_stale_preparing(tx_id, &version, DEFAULT_TRANSACTION_TIMEOUT, "stale")
                .await
                .is_err(),
            "a store without a scope refuses every bound write"
        );
        assert!(matches!(
            store
                .abort_stale_preparing(tx_id, &version, DEFAULT_TRANSACTION_TIMEOUT, "stale")
                .await
                .expect("abort"),
            TransactionCasResult::Success { .. }
        ));
        let stored: serde_json::Value =
            serde_json::from_slice(&storage.get_raw(&path).await.expect("bytes")).expect("json");
        assert_eq!(stored["status"], "ABORTED");
        for field in ["binding", "tables", "request_hash", "tx_id", "started_at"] {
            assert_eq!(stored[field], value[field], "{field} is kept");
        }
    }

    #[test]
    fn test_transaction_record_serialization_roundtrip() {
        let record = TransactionRecord::new_preparing(make_tx_id(), "hash123".to_string())
            .with_table(TransactionTableEntry {
                table_uuid: Uuid::new_v4(),
                namespace: "sales".to_string(),
                table_name: "orders".to_string(),
                base_pointer_version: "v1".to_string(),
                new_metadata_location: "gs://bucket/metadata/00001.json".to_string(),
                new_snapshot_id: Some(12345),
                new_last_sequence_number: 1,
            });

        let json = serde_json::to_string_pretty(&record).expect("serialization");
        let parsed: TransactionRecord = serde_json::from_str(&json).expect("deserialization");

        assert_eq!(record.tx_id, parsed.tx_id);
        assert_eq!(record.request_hash, parsed.request_hash);
        assert_eq!(record.status, parsed.status);
        assert_eq!(record.tables.len(), parsed.tables.len());
    }

    #[test]
    fn test_transaction_status_transitions() {
        let record = TransactionRecord::new_preparing(make_tx_id(), "hash".to_string());
        assert_eq!(record.status, TransactionStatus::Preparing);
        assert!(record.committed_at.is_none());
        assert!(record.aborted_at.is_none());

        // Test commit transition
        let committed = record.clone().commit();
        assert_eq!(committed.status, TransactionStatus::Committed);
        assert!(committed.committed_at.is_some());
        assert!(committed.aborted_at.is_none());

        // Test abort transition
        let aborted = record.abort("test failure");
        assert_eq!(aborted.status, TransactionStatus::Aborted);
        assert!(aborted.aborted_at.is_some());
        assert!(aborted.committed_at.is_none());
        assert_eq!(aborted.abort_reason, Some("test failure".to_string()));
    }

    #[test]
    fn test_transaction_staleness() {
        let mut record = TransactionRecord::new_preparing(make_tx_id(), "hash".to_string());
        let timeout = Duration::minutes(10);

        // Fresh transaction is not stale
        assert!(!record.is_stale(timeout));

        // Old transaction is stale
        record.started_at = Utc::now() - Duration::minutes(15);
        assert!(record.is_stale(timeout));

        // Committed transaction is never stale (status check)
        let committed = record.commit();
        assert!(!committed.is_stale(timeout));
    }

    #[test]
    fn test_transaction_table_lookup() {
        let uuid1 = Uuid::new_v4();
        let uuid2 = Uuid::new_v4();
        let uuid3 = Uuid::new_v4();

        let record = TransactionRecord::new_preparing(make_tx_id(), "hash".to_string())
            .with_table(TransactionTableEntry {
                table_uuid: uuid1,
                namespace: "ns1".to_string(),
                table_name: "table1".to_string(),
                base_pointer_version: "v1".to_string(),
                new_metadata_location: "loc1".to_string(),
                new_snapshot_id: None,
                new_last_sequence_number: 1,
            })
            .with_table(TransactionTableEntry {
                table_uuid: uuid2,
                namespace: "ns2".to_string(),
                table_name: "table2".to_string(),
                base_pointer_version: "v2".to_string(),
                new_metadata_location: "loc2".to_string(),
                new_snapshot_id: Some(100),
                new_last_sequence_number: 2,
            });

        assert!(record.includes_table(&uuid1));
        assert!(record.includes_table(&uuid2));
        assert!(!record.includes_table(&uuid3));

        let entry = record.get_table_entry(&uuid2).expect("entry exists");
        assert_eq!(entry.table_name, "table2");
        assert_eq!(entry.new_snapshot_id, Some(100));
    }

    #[test]
    fn test_storage_path() {
        let tx_id = "01941234-5678-7def-8abc-123456789abc";
        let path = TransactionRecord::storage_path(tx_id);
        assert_eq!(
            path,
            "_catalog/iceberg_transactions/01941234-5678-7def-8abc-123456789abc.json"
        );
    }

    #[tokio::test]
    async fn test_transaction_store_create() {
        let storage = Arc::new(MemoryBackend::new());
        let store = TransactionStoreImpl::new(storage);

        let record = TransactionRecord::new_preparing(make_tx_id(), "hash".to_string());

        // First create succeeds
        let result = store.create(&record).await.expect("create");
        assert!(matches!(result, CreateTransactionResult::Success { .. }));

        // Second create returns existing
        let result = store.create(&record).await.expect("create");
        assert!(matches!(result, CreateTransactionResult::Exists { .. }));
    }

    #[tokio::test]
    async fn test_transaction_store_load() {
        let storage = Arc::new(MemoryBackend::new());
        let store = TransactionStoreImpl::new(storage);

        let tx_id = make_tx_id();

        // Load non-existent returns None
        let result = store.load(&tx_id).await.expect("load");
        assert!(result.is_none());

        // Create and load
        let record = TransactionRecord::new_preparing(tx_id.clone(), "hash".to_string());
        store.create(&record).await.expect("create");

        let (loaded, _version) = store.load(&tx_id).await.expect("load").expect("exists");
        assert_eq!(loaded.tx_id, tx_id);
        assert_eq!(loaded.status, TransactionStatus::Preparing);
    }

    #[tokio::test]
    async fn test_transaction_store_cas() {
        let storage = Arc::new(MemoryBackend::new());
        let store = TransactionStoreImpl::new(storage);

        let tx_id = make_tx_id();
        let record = TransactionRecord::new_preparing(tx_id.clone(), "hash".to_string());

        // Create
        let result = store.create(&record).await.expect("create");
        let CreateTransactionResult::Success { version } = result else {
            panic!("expected success");
        };

        // CAS to commit
        let committed = record.commit();
        let result = store
            .compare_and_swap(&committed, &version)
            .await
            .expect("cas");
        assert!(matches!(result, TransactionCasResult::Success { .. }));

        // Verify committed
        let (loaded, _) = store.load(&tx_id).await.expect("load").expect("exists");
        assert_eq!(loaded.status, TransactionStatus::Committed);
        assert!(loaded.committed_at.is_some());

        // CAS with stale version fails
        let result = store
            .compare_and_swap(&committed, &version)
            .await
            .expect("cas");
        assert!(matches!(result, TransactionCasResult::Conflict { .. }));
    }

    /// Memory storage that deletes one armed object just before the next
    /// `GET` of it, as a concurrent delete between a `HEAD` and the `GET`
    /// that follows it would.
    #[derive(Debug, Default)]
    struct VanishingBackend {
        inner: MemoryBackend,
        armed: std::sync::Mutex<Option<String>>,
    }

    impl VanishingBackend {
        fn vanish_before_next_get(&self, path: &str) {
            *self.armed.lock().expect("lock") = Some(path.to_string());
        }
    }

    #[async_trait]
    impl StorageBackend for VanishingBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            let armed = {
                let mut armed = self.armed.lock().expect("lock");
                if armed.as_deref() == Some(path) {
                    armed.take()
                } else {
                    None
                }
            };
            if armed.is_some() {
                self.inner.delete(path).await?;
            }
            self.inner.get(path).await
        }

        async fn get_range(
            &self,
            path: &str,
            range: std::ops::Range<u64>,
        ) -> arco_core::Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(
            &self,
            prefix: &str,
        ) -> arco_core::Result<Vec<arco_core::storage::ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn list_page(
            &self,
            prefix: &str,
            start_after: Option<&str>,
            limit: usize,
        ) -> arco_core::Result<arco_core::storage::ListPage> {
            self.inner.list_page(prefix, start_after, limit).await
        }

        async fn head(
            &self,
            path: &str,
        ) -> arco_core::Result<Option<arco_core::storage::ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(
            &self,
            path: &str,
            expiry: std::time::Duration,
        ) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    /// ADR-045 P2a review round 7 (blocker 4): a record deleted between the
    /// store's `HEAD` and its `GET` is a missing record, so both the generic
    /// CAS and the store's stale abort report the conflict at the empty
    /// version, as the backend's own conditional write does, and never an
    /// internal error.
    #[tokio::test]
    async fn a_record_deleted_between_head_and_get_is_a_conflict() {
        let backend = Arc::new(VanishingBackend::default());
        let store = TransactionStoreImpl::new(Arc::clone(&backend));
        let mut record =
            TransactionRecord::new_preparing(Uuid::now_v7().to_string(), "hash".into());
        record.started_at = Utc::now() - Duration::hours(1);
        let path = TransactionRecord::storage_path(&record.tx_id);
        for abort in [false, true] {
            let CreateTransactionResult::Success { version } =
                store.create(&record).await.expect("create")
            else {
                panic!("created");
            };
            backend.vanish_before_next_get(&path);
            let result = if abort {
                store
                    .abort_stale_preparing(&record.tx_id, &version, Duration::minutes(15), "stale")
                    .await
            } else {
                store
                    .compare_and_swap(&record.clone().commit(), &version)
                    .await
            }
            .expect("a conflict, not an error");
            let TransactionCasResult::Conflict { current_version } = result else {
                panic!("conflict, got {result:?}");
            };
            assert_eq!(current_version, ObjectVersion::new(String::new()));
        }
    }

    /// ADR-045 P2a review round 6 (blocker 4): a version-matched write that
    /// loses its race reports the winner's version, as the backend's own
    /// conditional write did before the store checked replacements, both
    /// through the generic CAS and the store's stale abort; a missing record
    /// reports the backend's empty version.
    #[tokio::test]
    async fn a_stale_cas_reports_the_winners_version() {
        let storage = Arc::new(MemoryBackend::new());
        let store = TransactionStoreImpl::new(storage);
        let mut record =
            TransactionRecord::new_preparing(Uuid::now_v7().to_string(), "hash".into());
        record.started_at = Utc::now() - Duration::hours(1);
        let CreateTransactionResult::Success { version: created } =
            store.create(&record).await.expect("create")
        else {
            panic!("created");
        };
        let TransactionCasResult::Success { version: winner } = store
            .compare_and_swap(&record.clone().commit(), &created)
            .await
            .expect("cas")
        else {
            panic!("the winner commits");
        };
        assert_ne!(winner, created);
        let losers = [
            store
                .compare_and_swap(&record.clone().commit(), &created)
                .await
                .expect("cas"),
            store
                .abort_stale_preparing(&record.tx_id, &created, Duration::minutes(15), "stale")
                .await
                .expect("abort"),
        ];
        for result in losers {
            let TransactionCasResult::Conflict { current_version } = result else {
                panic!("conflict, got {result:?}");
            };
            assert_eq!(current_version, winner);
        }

        let missing = TransactionRecord::new_preparing(Uuid::now_v7().to_string(), "hash".into());
        let result = store
            .compare_and_swap(&missing.commit(), &created)
            .await
            .expect("cas");
        let TransactionCasResult::Conflict { current_version } = result else {
            panic!("conflict, got {result:?}");
        };
        assert_eq!(current_version, ObjectVersion::new(String::new()));
    }
}
