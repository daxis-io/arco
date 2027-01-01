//! Iceberg table commit flow implementation.
//!
//! See design doc Section 5 for the complete 12-step flow.

use bytes::Bytes;
use chrono::{Duration, Utc};
use iceberg::TableRequirement;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};

use crate::error::{IcebergError, IcebergErrorResponse, IcebergResult};
use crate::events::{CommittedReceipt, PendingReceipt};
use crate::governance::TableLocationGovernance;
use crate::idempotency::{
    ClaimResult, FinalizeResult, IdempotencyMarker, IdempotencyStatus, IdempotencyStore,
    IdempotencyStoreImpl,
};
use crate::metrics;
use crate::paths::{iceberg_idempotency_table_prefix, resolve_metadata_path};
use crate::pointer::{
    CasResult, EffectivePointer, IcebergTablePointer, PointerStore, PointerStoreImpl,
    PublicationReceiptRef, SnapshotRef, SnapshotRefType, UpdateSource,
    resolve_effective_metadata_location,
};
use crate::transactions::{
    DEFAULT_TRANSACTION_TIMEOUT, TransactionCasResult, TransactionStatus, TransactionStore,
    TransactionStoreImpl,
};
use crate::types::commit::{
    CommitTableRequest, CommitTableResponse, SnapshotRefType as UpdateSnapshotRefType, TableUpdate,
    UpdateRequirement,
};
use crate::types::{
    CommitKey, MetadataLogEntry, ObjectVersion, SnapshotLogEntry, SnapshotRefMetadata,
    TableMetadata, TableUuid,
};

pub(crate) fn decode_commit_metadata(bytes: &[u8]) -> serde_json::Result<TableMetadata> {
    serde_json::from_slice(bytes).or_else(|strict_error| {
        let (object, trailing) = bytes.split_at(bytes.trim_ascii_end().len());
        let Some(prefix) = object.strip_suffix(b"}") else {
            return Err(strict_error);
        };
        // Keep the original fields so Serde still detects duplicate keys on retry.
        let mut normalized = prefix.to_vec();
        normalized.extend_from_slice(br#","properties":{}}"#);
        normalized.extend_from_slice(trailing);
        let metadata = serde_json::from_slice(&normalized).map_err(|_| strict_error)?;
        // Only the new compatibility path requires upstream semantic validation.
        serde_json::from_slice::<iceberg::spec::TableMetadata>(&normalized)?;
        Ok(metadata)
    })
}

/// Validates update requirements against current table metadata.
///
/// # Errors
///
/// Returns `IcebergError::Conflict` if any requirement is not met.
pub fn validate_requirements(
    metadata: &TableMetadata,
    requirements: &[UpdateRequirement],
) -> IcebergResult<()> {
    for requirement in requirements {
        validate_requirement(metadata, requirement)?;
    }
    Ok(())
}

pub(crate) fn validate_commit_requirements(
    metadata: &TableMetadata,
    bytes: &[u8],
    requirements: &[UpdateRequirement],
) -> IcebergResult<()> {
    if requirements.is_empty() {
        return Ok(());
    }
    let upstream = match requirement_metadata(metadata, bytes) {
        Ok(upstream) => upstream,
        Err(reason) => {
            metrics::record_commit_requirement_fallback(reason);
            return validate_requirements(metadata, requirements);
        }
    };
    for requirement in requirements {
        let upstream_requirement = match requirement {
            UpdateRequirement::AssertTableUuid { uuid } => {
                TableRequirement::UuidMatch { uuid: *uuid }
            }
            UpdateRequirement::AssertRefSnapshotId {
                ref_name,
                snapshot_id,
            } => TableRequirement::RefSnapshotIdMatch {
                r#ref: ref_name.clone(),
                snapshot_id: *snapshot_id,
            },
            UpdateRequirement::AssertCurrentSchemaId { current_schema_id } => {
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: *current_schema_id,
                }
            }
            UpdateRequirement::AssertLastAssignedFieldId {
                last_assigned_field_id,
            } => TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id: *last_assigned_field_id,
            },
            UpdateRequirement::AssertDefaultSpecId { default_spec_id } => {
                TableRequirement::DefaultSpecIdMatch {
                    default_spec_id: *default_spec_id,
                }
            }
            UpdateRequirement::AssertDefaultSortOrderId {
                default_sort_order_id,
            } => TableRequirement::DefaultSortOrderIdMatch {
                default_sort_order_id: i64::from(*default_sort_order_id),
            },
            UpdateRequirement::AssertLastAssignedPartitionId {
                last_assigned_partition_id,
            } => TableRequirement::LastAssignedPartitionIdMatch {
                last_assigned_partition_id: *last_assigned_partition_id,
            },
        };
        if let Err(error) = upstream_requirement.check(Some(&upstream)) {
            // Reuse the REST conflict wording. An upstream rejection is final.
            validate_requirement(metadata, requirement)?;
            return Err(IcebergError::commit_conflict(error.to_string()));
        }
    }
    Ok(())
}

fn requirement_metadata(
    metadata: &TableMetadata,
    bytes: &[u8],
) -> Result<iceberg::spec::TableMetadata, &'static str> {
    match metadata.format_version {
        // Upstream v1 decoding rebuilds refs and can discard stored branch and tag IDs.
        1 => return Err("v1"),
        2 | 3 => {}
        _ => return Err("unsupported_format"),
    }
    // Upstream treats -1 as no snapshot. Arco's implicit main ref still uses -1.
    if metadata.current_snapshot_id == Some(-1) {
        return Err("snapshot_sentinel");
    }
    // The writer admits more than the frozen corpus, such as arbitrary field types in add-schema.
    // Retire the remaining fallback after these heads and their rollback readers are qualified.
    serde_json::from_slice(bytes).map_err(|_| {
        if metadata.schemas.is_empty() {
            "schemaless"
        } else if metadata.format_version == 3 && !metadata.extra.contains_key("next-row-id") {
            "v3_missing_next_row_id"
        } else if metadata
            .snapshots
            .iter()
            .any(|snapshot| !snapshot.summary.contains_key("operation"))
        {
            "snapshot_missing_operation"
        } else {
            "other_decode_rejection"
        }
    })
}

fn validate_requirement(
    metadata: &TableMetadata,
    requirement: &UpdateRequirement,
) -> IcebergResult<()> {
    match requirement {
        UpdateRequirement::AssertTableUuid { uuid } => {
            if metadata.table_uuid.as_uuid() != uuid {
                return Err(IcebergError::commit_conflict(format!(
                    "Table UUID mismatch: expected {}, found {}",
                    uuid,
                    metadata.table_uuid.as_uuid()
                )));
            }
        }
        UpdateRequirement::AssertRefSnapshotId {
            ref_name,
            snapshot_id,
        } => {
            let current_snapshot_id =
                metadata
                    .refs
                    .get(ref_name)
                    .map(|r| r.snapshot_id)
                    .or_else(|| {
                        if ref_name == "main" {
                            metadata.current_snapshot_id
                        } else {
                            None
                        }
                    });

            if current_snapshot_id != *snapshot_id {
                return Err(IcebergError::commit_conflict(format!(
                    "Ref '{ref_name}' snapshot mismatch: expected {snapshot_id:?}, found {current_snapshot_id:?}",
                )));
            }
        }
        UpdateRequirement::AssertCurrentSchemaId { current_schema_id } => {
            if metadata.current_schema_id != *current_schema_id {
                return Err(IcebergError::commit_conflict(format!(
                    "Current schema ID mismatch: expected {}, found {}",
                    current_schema_id, metadata.current_schema_id
                )));
            }
        }
        UpdateRequirement::AssertLastAssignedFieldId {
            last_assigned_field_id,
        } => {
            if metadata.last_column_id != *last_assigned_field_id {
                return Err(IcebergError::commit_conflict(format!(
                    "Last assigned field ID mismatch: expected {}, found {}",
                    last_assigned_field_id, metadata.last_column_id
                )));
            }
        }
        UpdateRequirement::AssertDefaultSpecId { default_spec_id } => {
            if metadata.default_spec_id != *default_spec_id {
                return Err(IcebergError::commit_conflict(format!(
                    "Default spec ID mismatch: expected {}, found {}",
                    default_spec_id, metadata.default_spec_id
                )));
            }
        }
        UpdateRequirement::AssertDefaultSortOrderId {
            default_sort_order_id,
        } => {
            if metadata.default_sort_order_id != *default_sort_order_id {
                return Err(IcebergError::commit_conflict(format!(
                    "Default sort order ID mismatch: expected {}, found {}",
                    default_sort_order_id, metadata.default_sort_order_id
                )));
            }
        }
        UpdateRequirement::AssertLastAssignedPartitionId {
            last_assigned_partition_id,
        } => {
            if metadata.last_partition_id != *last_assigned_partition_id {
                return Err(IcebergError::commit_conflict(format!(
                    "Last assigned partition ID mismatch: expected {}, found {}",
                    last_assigned_partition_id, metadata.last_partition_id
                )));
            }
        }
    }
    Ok(())
}

const IN_PROGRESS_TIMEOUT: Duration = Duration::minutes(10);
const MAX_TAKEOVER_ATTEMPTS: usize = 3;
/// Bound on the marker writes that record a live commit as `Committed`. Each
/// retry follows a concurrent change of the same marker: a stale takeover's
/// marker CAS, then that takeover's own finalize, or the marker's removal by
/// idempotency GC, after which the next write creates it again. This is a
/// separate concern from [`MAX_TAKEOVER_ATTEMPTS`], which bounds whole commit
/// attempts.
const MAX_COMMITTED_MARKER_FINALIZE_ATTEMPTS: usize = 4;
/// Bound on a stale takeover's pointer fence attempts. A takeover fences
/// again only after its fence lost to another pointer write while it still
/// owned the key, so every retry follows a pointer write by another writer.
const MAX_TAKEOVER_FENCE_ATTEMPTS: usize = 3;
const COMMIT_ENDPOINT: &str = "/v1/{prefix}/namespaces/{namespace}/tables/{table}";
const COMMIT_METHOD: &str = "POST";

enum PendingHandleAction {
    Retry,
    RetryAfter { seconds: u32 },
}

/// Only the writer that changes Open to Publishing can submit a pointer CAS.
/// A crash in Publishing without exact evidence is deliberately unresolved.
#[derive(serde::Serialize, serde::Deserialize)]
enum PermitState {
    Open,
    Publishing,
    Retired,
}

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Attempt {
    event_id: ulid::Ulid,
    base: String,
    target: String,
    started_at: chrono::DateTime<Utc>,
}

impl Attempt {
    fn from_marker(marker: &IdempotencyMarker) -> Self {
        Self {
            event_id: marker.event_id,
            base: marker.base_metadata_location.clone(),
            target: marker.metadata_location.clone(),
            started_at: marker.started_at,
        }
    }

    fn restore(self, marker: &mut IdempotencyMarker) {
        marker.event_id = self.event_id;
        marker.base_metadata_location = self.base;
        marker.metadata_location = self.target;
        marker.started_at = self.started_at;
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct PublicationPermit {
    table_uuid: Uuid,
    idempotency_key_hash: String,
    request_hash: String,
    attempt: Attempt,
    // A root must explicitly store null. A missing link is not a root.
    #[serde(deserialize_with = "serde::Deserialize::deserialize")]
    previous: Option<Attempt>,
    state: PermitState,
}

impl PublicationPermit {
    fn new(marker: &IdempotencyMarker, previous: Option<&IdempotencyMarker>) -> Self {
        Self {
            table_uuid: marker.table_uuid,
            idempotency_key_hash: marker.idempotency_key_hash.clone(),
            request_hash: marker.request_hash.clone(),
            attempt: Attempt::from_marker(marker),
            previous: previous.map(Attempt::from_marker),
            state: PermitState::Open,
        }
    }

    fn matches(&self, marker: &IdempotencyMarker) -> bool {
        self.table_uuid == marker.table_uuid
            && self.idempotency_key_hash == marker.idempotency_key_hash
            && self.request_hash == marker.request_hash
            && self.attempt.event_id == marker.event_id
            && self.attempt.base == marker.base_metadata_location
            && self.attempt.target == marker.metadata_location
    }

    fn path(table: Uuid, event: ulid::Ulid) -> String {
        // Permits are idempotency state. Only .json files are GC markers.
        let prefix = iceberg_idempotency_table_prefix(&table);
        format!("{prefix}publication/v1/{event}.permit")
    }
}

const MAX_SELECTED_RECEIPTS: usize = 32;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicationReceipt {
    table_uuid: Uuid,
    idempotency_key_hash: String,
    request_hash: String,
    attempt: Attempt,
    metadata_sha256: String,
    // An explicit null ends selected coverage at this base.
    #[serde(deserialize_with = "serde::Deserialize::deserialize")]
    previous: Option<PublicationReceiptRef>,
    source: UpdateSource,
}

impl PublicationReceipt {
    fn path(table: Uuid, event: ulid::Ulid) -> String {
        let prefix = iceberg_idempotency_table_prefix(&table);
        format!("{prefix}publication/v1/{event}.receipt")
    }
}

fn sha256(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Inputs for settling an in-progress idempotency marker for this request:
/// recording its attempt's commit if that landed, or taking the marker over
/// once it is stale.
struct StaleTakeoverContext<'a> {
    table_uuid: Uuid,
    namespace: &'a str,
    table: &'a str,
    /// The pointer this attempt loaded, and its version.
    pointer: &'a IcebergTablePointer,
    pointer_version: &'a ObjectVersion,
    base_metadata: &'a TableMetadata,
    /// The stale attempt and the marker version to use for finalization.
    /// After takeover this is the version of the replacement marker.
    existing_marker: &'a IdempotencyMarker,
    marker_version: &'a ObjectVersion,
    idempotency_key_hash: &'a str,
    source: UpdateSource,
    tenant: &'a str,
    workspace: &'a str,
}

/// How a stale-marker takeover ended.
enum StaleTakeoverResult {
    /// This attempt owns the marker and fenced the pointer. It commits with
    /// this marker and against the fenced pointer version.
    Acquired {
        marker: Box<IdempotencyMarker>,
        marker_version: ObjectVersion,
        pointer_version: ObjectVersion,
        permit_version: String,
    },
    /// The superseded attempt had already landed; the key now records it.
    Reconciled(CommitTableResponse),
    /// Another attempt won the marker first; start the commit over.
    Retry,
}

/// What a stale takeover's pointer fence established.
enum FenceOutcome {
    /// The fence landed. Attempts holding the earlier pointer version can no
    /// longer publish, and the takeover commits against this version.
    Fenced(ObjectVersion),
    /// The superseded attempt landed before the fence; the key now records it.
    Reconciled(CommitTableResponse),
}

/// How a stale takeover settled a fence that lost to another pointer write.
enum FenceConflict {
    /// The superseded attempt landed before the fence; the key now records it.
    Reconciled(CommitTableResponse),
    /// The superseded attempt is still revocable. Fence this version and
    /// retire its grant before committing or caching a conflict.
    Refence(Box<IcebergTablePointer>, ObjectVersion),
}

/// How the metadata log of a metadata file lists an attempt's metadata
/// location (#526).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LoggedAttempt {
    /// The log does not list the location.
    Unlisted,
    /// The log lists the location exactly, and no later entry names a
    /// metadata file of an attempt under the same idempotency key.
    Covered,
    /// The log lists the location exactly, and a later entry names a
    /// metadata file of an attempt under the same idempotency key: that
    /// attempt committed on top of it.
    CoveredByKeyAttempt,
}

/// Where the table's history shows an attempt's landed commit.
enum LandedCommit {
    /// The pointer names the attempt's metadata location. Its committed
    /// receipt takes the previous location and the snapshot from the pointer.
    Current {
        previous_metadata_location: Option<String>,
        snapshot_id: Option<i64>,
    },
    /// The metadata log of the metadata file the pointer names lists the
    /// attempt's location: newer commits cover it (#526). Its committed
    /// receipt takes the previous location from the attempt's marker and the
    /// snapshot from the attempt's metadata file.
    Covered,
}

/// Error returned from commit operations that may carry cached failure state.
#[derive(Debug)]
pub enum CommitError {
    /// Standard Iceberg error response.
    Iceberg(IcebergError),
    /// Cached error response from a failed idempotency marker.
    CachedFailure {
        /// Cached HTTP status for the failed commit.
        status: u16,
        /// Cached error payload for the failed commit.
        payload: IcebergErrorResponse,
    },
    /// Temporary failure - retry after the specified seconds.
    RetryAfter {
        /// Suggested retry delay in seconds.
        seconds: u32,
    },
}

impl From<IcebergError> for CommitError {
    fn from(err: IcebergError) -> Self {
        Self::Iceberg(err)
    }
}

/// Commit flow implementation for the Iceberg REST write path.
pub struct CommitService<S> {
    storage: Arc<S>,
    in_progress_timeout: Duration,
    selected_publication_receipts: bool,
    governance: TableLocationGovernance,
    tx_store: TransactionStoreImpl<S>,
}

impl CommitService<arco_core::ScopedStorage> {
    /// Creates a commit service over one request's scoped storage.
    ///
    /// Governance is always enforced: this service is the authoritative
    /// single-table write path and is reached from more than one route, so
    /// #358 enforcement has to be a property of the service itself. The
    /// governance and the transaction store's scope (ADR-045 section 14.3)
    /// both come from `storage`, so they cannot disagree with the storage the
    /// service writes.
    #[must_use]
    pub fn new(storage: Arc<arco_core::ScopedStorage>) -> Self {
        let governance =
            TableLocationGovernance::new((*storage).clone(), storage.workspace_id().to_string());
        let tx_store = TransactionStoreImpl::scoped(Arc::clone(&storage));
        Self {
            storage,
            in_progress_timeout: IN_PROGRESS_TIMEOUT,
            selected_publication_receipts: false,
            governance,
            tx_store,
        }
    }

    pub(crate) fn with_selected_publication_receipts(mut self, enabled: bool) -> Self {
        self.selected_publication_receipts = enabled;
        self
    }
}

impl<S: StorageBackend> CommitService<S> {
    /// Executes the 12-step commit flow for `commit_table`.
    ///
    /// # Errors
    ///
    /// Returns a `CommitError` when commit preconditions fail or when storage
    /// operations cannot be completed.
    #[allow(clippy::too_many_lines)]
    #[allow(clippy::too_many_arguments)]
    pub async fn commit_table(
        &self,
        table_uuid: Uuid,
        namespace: &str,
        table: &str,
        request: CommitTableRequest,
        request_hash: String,
        idempotency_key: String,
        source: UpdateSource,
        tenant: &str,
        workspace: &str,
    ) -> Result<CommitTableResponse, CommitError> {
        let pointer_store = PointerStoreImpl::new(Arc::clone(&self.storage))
            .require_coherent_read(self.selected_publication_receipts);
        let idempotency_store = IdempotencyStoreImpl::new(Arc::clone(&self.storage));
        let idempotency_key_hash = IdempotencyMarker::hash_key(&idempotency_key);

        // Aborting a stale pending transaction rewrites a record in the
        // request's own storage scope.
        let tx_store = &self.tx_store;

        for _ in 0..MAX_TAKEOVER_ATTEMPTS {
            let (pointer, mut pointer_version) = pointer_store
                .load(&table_uuid)
                .await?
                .ok_or_else(|| IcebergError::table_not_found(namespace, table))?;
            pointer
                .validate_version()
                .map_err(|err| IcebergError::Internal {
                    message: err.to_string(),
                })?;

            // Replays resolve visibility without finalizing or aborting a transaction.
            let preexisting = idempotency_store
                .load(&table_uuid, &idempotency_key_hash)
                .await?;
            if preexisting.is_none()
                && let Some(action) = self
                    .handle_pending_transaction(
                        &pointer_store,
                        &table_uuid,
                        &pointer,
                        &pointer_version,
                        tx_store,
                    )
                    .await?
            {
                match action {
                    PendingHandleAction::Retry => continue,
                    PendingHandleAction::RetryAfter { seconds } => {
                        return Err(CommitError::RetryAfter { seconds });
                    }
                }
            }
            let (base_metadata, base_bytes) = self
                .load_metadata(&pointer.current_metadata_location, tenant, workspace)
                .await?;

            // Step 4: Claim idempotency marker
            let new_metadata_location = build_metadata_location(
                &base_metadata.location,
                base_metadata.last_sequence_number + 1,
                &idempotency_key_hash,
            )?;
            let mut marker = IdempotencyMarker::new_in_progress(
                idempotency_key.clone(),
                table_uuid,
                request_hash.clone(),
                pointer.current_metadata_location.clone(),
                new_metadata_location.clone(),
            );

            // Read before attempting a create so an unresolved retry is read-only.
            let mut permit = PublicationPermit::new(&marker, None);
            let mut permit_version = String::new();
            let (mut marker_version, existing_marker) =
                if let Some((existing, version)) = preexisting {
                    (version, Some(existing))
                } else {
                    permit_version = self
                        .write_permit(&permit, WritePrecondition::DoesNotExist)
                        .await?;
                    match idempotency_store.claim(&marker).await? {
                        ClaimResult::Success { version } => (version, None),
                        ClaimResult::Exists { marker, version } => (version, Some(*marker)),
                    }
                };

            if let Some(existing) = existing_marker {
                if existing.table_uuid != table_uuid
                    || existing.idempotency_key_hash != idempotency_key_hash
                {
                    return Err(self.retry());
                }
                // Same idempotency key but different payload - deterministic conflict.
                if existing.request_hash != request_hash {
                    return Err(IcebergError::idempotency_key_conflict().into());
                }

                match existing.status {
                    IdempotencyStatus::Committed => {
                        return self
                            .response_from_marker(&existing, tenant, workspace)
                            .await;
                    }
                    IdempotencyStatus::Failed => {
                        let status = existing.error_http_status.unwrap_or(409);
                        let payload = existing.error_payload.unwrap_or_else(|| {
                            IcebergErrorResponse::from(&IcebergError::idempotency_key_conflict())
                        });
                        return Err(CommitError::CachedFailure { status, payload });
                    }
                    IdempotencyStatus::InProgress => {
                        let in_progress = StaleTakeoverContext {
                            table_uuid,
                            namespace,
                            table,
                            pointer: &pointer,
                            pointer_version: &pointer_version,
                            base_metadata: &base_metadata,
                            existing_marker: &existing,
                            marker_version: &marker_version,
                            idempotency_key_hash: &idempotency_key_hash,
                            source: source.clone(),
                            tenant,
                            workspace,
                        };
                        let (current, _) = pointer_store
                            .load(&table_uuid)
                            .await?
                            .ok_or_else(|| IcebergError::table_not_found(namespace, table))?;
                        if self.selected_publication_receipts
                            && pointer.pending.is_none()
                            && current.pending.is_none()
                            && let Some(response) = self
                                .replay_selected_publication(&in_progress, &current)
                                .await?
                        {
                            return Ok(response);
                        }
                        if let Some(response) = self
                            .reconcile_in_progress_marker(&in_progress, &current)
                            .await?
                        {
                            return Ok(response);
                        }

                        match self.take_over_stale_marker(in_progress).await? {
                            StaleTakeoverResult::Acquired {
                                marker: takeover_marker,
                                marker_version: takeover_marker_version,
                                pointer_version: fenced_pointer_version,
                                permit_version: takeover_permit_version,
                            } => {
                                permit_version = takeover_permit_version;
                                permit = PublicationPermit::new(&takeover_marker, Some(&existing));
                                marker = *takeover_marker;
                                marker_version = takeover_marker_version;
                                pointer_version = fenced_pointer_version;
                            }
                            StaleTakeoverResult::Reconciled(response) => return Ok(response),
                            StaleTakeoverResult::Retry => continue,
                        }
                    }
                }
            }

            // Step 5: Validate update requirements
            let validation =
                validate_commit_requirements(&base_metadata, &base_bytes, &request.requirements);
            drop(base_bytes);
            if let Err(err) = validation {
                self.finalize_failed_marker(&idempotency_store, &marker, &marker_version, &err)
                    .await?;
                return Err(err.into());
            }

            // Step 6: Compute new metadata state
            let mut new_metadata = base_metadata.clone();
            if let Err(err) = apply_updates(&mut new_metadata, &request.updates) {
                self.finalize_failed_marker(&idempotency_store, &marker, &marker_version, &err)
                    .await?;
                return Err(err.into());
            }
            finalize_metadata(
                &mut new_metadata,
                &base_metadata,
                &pointer,
                base_metadata.last_sequence_number + 1,
            );

            // Step 6b (#358): the guardrails that run at the route only reject
            // `set-location` and the reserved `arco.` namespace, so a
            // `set-properties` update carrying `write.data.path`,
            // `write.metadata.path`, or `write.object-storage.path` would
            // otherwise redirect data and metadata writes to an
            // attacker-controlled or foreign bucket. Validate the *effective*
            // property map — after updates are applied, before any metadata,
            // pointer, or catalog mutation.
            let paths = match self
                .governance
                .validate_effective_properties(&new_metadata.properties)
                .await
            {
                Ok(()) => self.governance.require_paths_in_table(
                    &base_metadata.location,
                    &base_metadata.properties,
                    &new_metadata.properties,
                ),
                Err(err) => Err(err),
            };
            if let Err(err) = paths {
                self.finalize_failed_marker(&idempotency_store, &marker, &marker_version, &err)
                    .await?;
                return Err(err.into());
            }

            // Step 7: Write new metadata file
            let metadata_path =
                resolve_metadata_path(&marker.metadata_location, tenant, workspace)?;
            let metadata_bytes =
                serde_json::to_vec(&new_metadata).map_err(|e| IcebergError::Internal {
                    message: format!("Failed to serialize table metadata: {e}"),
                })?;
            let metadata_digest = (self.selected_publication_receipts && permit.previous.is_none())
                .then(|| sha256(&metadata_bytes));
            match self
                .storage
                .put(
                    &metadata_path,
                    Bytes::from(metadata_bytes),
                    WritePrecondition::DoesNotExist,
                )
                .await
            {
                Ok(WriteResult::Success { .. }) => {}
                Ok(WriteResult::PreconditionFailed { .. }) => {
                    metrics::record_cas_conflict(COMMIT_ENDPOINT, COMMIT_METHOD, "metadata_write");
                    let err = IcebergError::commit_conflict(
                        "Metadata file already exists for this commit",
                    );
                    self.finalize_failed_marker(&idempotency_store, &marker, &marker_version, &err)
                        .await?;
                    return Err(err.into());
                }
                Err(e) => {
                    return Err(IcebergError::Internal {
                        message: format!("Failed to write metadata file: {e}"),
                    }
                    .into());
                }
            }

            let commit_key = CommitKey::from_metadata_location(&marker.metadata_location);

            // Step 8: Write pending receipt (best effort)
            let _ = self
                .write_pending_receipt(
                    &marker,
                    &commit_key,
                    new_metadata.current_snapshot_id,
                    source.clone(),
                )
                .await;

            // Step 9: Pointer CAS
            let mut new_pointer = pointer_from_metadata(&pointer, &new_metadata, &marker, &source)?;
            if let Some(digest) = metadata_digest {
                new_pointer.selected_publication = Some(
                    self.stage_publication_receipt(&pointer, &permit, digest, &source)
                        .await?,
                );
            }
            permit.state = PermitState::Publishing;
            self.write_permit(&permit, WritePrecondition::MatchesVersion(permit_version))
                .await?;
            match pointer_store
                .compare_and_swap(&table_uuid, &pointer_version, &new_pointer)
                .await?
            {
                CasResult::Success { .. } => {}
                CasResult::Conflict { .. } => {
                    metrics::record_cas_conflict(COMMIT_ENDPOINT, COMMIT_METHOD, "pointer_cas");
                    let err = IcebergError::commit_conflict(
                        "Table pointer was updated by another writer",
                    );
                    self.finalize_failed_marker(&idempotency_store, &marker, &marker_version, &err)
                        .await?;
                    return Err(err.into());
                }
            }

            // Step 10: Write committed receipt (best effort). Its previous
            // location is the one this pointer CAS replaced, as in the
            // receipts the reconciles write for a landed commit.
            let metadata_location = marker.metadata_location.clone();
            let _ = self
                .write_committed_receipt(
                    &marker,
                    &metadata_location,
                    new_pointer.previous_metadata_location.clone(),
                    new_metadata
                        .current_snapshot_id
                        .filter(|id| new_pointer.selected_publication.is_none() || *id != -1),
                    source.clone(),
                    new_pointer
                        .selected_publication
                        .as_ref()
                        .map(|_| new_metadata.last_updated_ms),
                )
                .await;

            // Step 11: Finalize idempotency marker
            let finalized = marker.finalize_committed(metadata_location.clone());
            self.finalize_committed_marker(&idempotency_store, &finalized, &marker_version)
                .await?;

            // Step 12: Return response
            let metadata_value =
                serde_json::to_value(&new_metadata).map_err(|e| IcebergError::Internal {
                    message: format!("Failed to serialize metadata response: {e}"),
                })?;
            return Ok(CommitTableResponse {
                metadata_location,
                metadata: metadata_value,
            });
        }

        Err(CommitError::RetryAfter {
            seconds: self.retry_after_seconds(),
        })
    }

    fn retry_after_seconds(&self) -> u32 {
        let seconds = self.in_progress_timeout.num_seconds().max(0);
        u32::try_from(seconds).unwrap_or(u32::MAX)
    }

    #[allow(clippy::cognitive_complexity)]
    async fn handle_pending_transaction(
        &self,
        pointer_store: &PointerStoreImpl<S>,
        table_uuid: &Uuid,
        pointer: &IcebergTablePointer,
        pointer_version: &ObjectVersion,
        tx_store: &TransactionStoreImpl<S>,
    ) -> Result<Option<PendingHandleAction>, CommitError> {
        let Some(pending) = &pointer.pending else {
            return Ok(None);
        };

        let tx_result = tx_store.load(&pending.tx_id).await?;

        if let Some((tx_record, tx_version)) = tx_result {
            match tx_record.status {
                TransactionStatus::Committed => {
                    tracing::info!(
                        tx_id = %pending.tx_id,
                        table_uuid = %table_uuid,
                        "Finalizing committed transaction pending state"
                    );
                    let finalized_pointer = pointer.clone().finalize_pending();
                    let _ = pointer_store
                        .compare_and_swap(table_uuid, pointer_version, &finalized_pointer)
                        .await?;
                    Ok(Some(PendingHandleAction::Retry))
                }
                TransactionStatus::Preparing => {
                    if tx_record.is_stale(DEFAULT_TRANSACTION_TIMEOUT) {
                        tracing::warn!(
                            tx_id = %pending.tx_id,
                            table_uuid = %table_uuid,
                            started_at = %tx_record.started_at,
                            "Aborting stale multi-table transaction"
                        );
                        // The store builds the abort from the record it holds,
                        // keeping any binding byte for byte (ADR-045 section
                        // 14.3).
                        if let TransactionCasResult::Success { .. } = tx_store
                            .abort_stale_preparing(
                                &pending.tx_id,
                                &tx_version,
                                DEFAULT_TRANSACTION_TIMEOUT,
                                "Stale transaction aborted by single-table commit",
                            )
                            .await?
                        {
                            let cleared_pointer = IcebergTablePointer {
                                pending: None,
                                ..pointer.clone()
                            };
                            let _ = pointer_store
                                .compare_and_swap(table_uuid, pointer_version, &cleared_pointer)
                                .await;
                        }
                        Ok(Some(PendingHandleAction::Retry))
                    } else {
                        tracing::info!(
                            tx_id = %pending.tx_id,
                            table_uuid = %table_uuid,
                            "Table has active multi-table transaction in progress"
                        );
                        Ok(Some(PendingHandleAction::RetryAfter { seconds: 30 }))
                    }
                }
                TransactionStatus::Aborted => {
                    tracing::info!(
                        tx_id = %pending.tx_id,
                        table_uuid = %table_uuid,
                        "Clearing pending state from aborted transaction"
                    );
                    let cleared_pointer = IcebergTablePointer {
                        pending: None,
                        ..pointer.clone()
                    };
                    let _ = pointer_store
                        .compare_and_swap(table_uuid, pointer_version, &cleared_pointer)
                        .await;
                    Ok(Some(PendingHandleAction::Retry))
                }
            }
        } else {
            tracing::warn!(
                tx_id = %pending.tx_id,
                table_uuid = %table_uuid,
                "Clearing orphaned pending state (transaction record not found)"
            );
            let cleared_pointer = IcebergTablePointer {
                pending: None,
                ..pointer.clone()
            };
            let _ = pointer_store
                .compare_and_swap(table_uuid, pointer_version, &cleared_pointer)
                .await;
            Ok(Some(PendingHandleAction::Retry))
        }
    }

    async fn load_metadata(
        &self,
        location: &str,
        tenant: &str,
        workspace: &str,
    ) -> IcebergResult<(TableMetadata, Bytes)> {
        let path = resolve_metadata_path(location, tenant, workspace)?;
        let bytes = self
            .storage
            .get(&path)
            .await
            .map_err(|err| IcebergError::Internal {
                message: err.to_string(),
            })?;
        let metadata = decode_commit_metadata(&bytes).map_err(|err| IcebergError::Internal {
            message: format!("Failed to parse table metadata: {err}"),
        })?;
        Ok((metadata, bytes))
    }

    async fn response_from_marker(
        &self,
        marker: &IdempotencyMarker,
        tenant: &str,
        workspace: &str,
    ) -> Result<CommitTableResponse, CommitError> {
        let location = marker
            .response_metadata_location
            .as_deref()
            .unwrap_or(&marker.metadata_location);
        self.response_from_location(location, tenant, workspace)
            .await
    }

    async fn response_from_location(
        &self,
        location: &str,
        tenant: &str,
        workspace: &str,
    ) -> Result<CommitTableResponse, CommitError> {
        let path = resolve_metadata_path(location, tenant, workspace)?;
        let bytes = self
            .storage
            .get(&path)
            .await
            .map_err(|err| IcebergError::Internal {
                message: err.to_string(),
            })?;
        let metadata: serde_json::Value =
            serde_json::from_slice(&bytes).map_err(|err| IcebergError::Internal {
                message: format!("Failed to parse metadata response: {err}"),
            })?;
        Ok(CommitTableResponse {
            metadata_location: location.to_string(),
            metadata,
        })
    }

    async fn stage_publication_receipt(
        &self,
        pointer: &IcebergTablePointer,
        permit: &PublicationPermit,
        metadata_sha256: String,
        source: &UpdateSource,
    ) -> Result<PublicationReceiptRef, CommitError> {
        if pointer.table_uuid != permit.table_uuid
            || pointer.pending.is_some()
            || pointer.current_metadata_location != permit.attempt.base
        {
            return Err(self.retry());
        }
        let receipt = PublicationReceipt {
            table_uuid: permit.table_uuid,
            idempotency_key_hash: permit.idempotency_key_hash.clone(),
            request_hash: permit.request_hash.clone(),
            attempt: permit.attempt.clone(),
            metadata_sha256,
            previous: pointer.selected_publication.clone(),
            source: source.clone(),
        };
        let bytes = serde_json::to_vec(&receipt).map_err(|_| self.retry())?;
        let reference = PublicationReceiptRef {
            event_id: receipt.attempt.event_id,
            sha256: sha256(&bytes),
        };
        let path = PublicationReceipt::path(receipt.table_uuid, reference.event_id);
        match self
            .storage
            .put(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)
            .await
        {
            Ok(WriteResult::Success { .. }) => Ok(reference),
            _ => Err(self.retry()),
        }
    }

    /// Follow only the digest-linked suffix selected by a coherent pointer read.
    /// Exhausting coverage leaves the existing history and takeover rules in force.
    async fn replay_selected_publication(
        &self,
        context: &StaleTakeoverContext<'_>,
        pointer: &IcebergTablePointer,
    ) -> Result<Option<CommitTableResponse>, CommitError> {
        let marker = context.existing_marker;
        pointer.validate_version().map_err(|_| self.retry())?;
        let mut next = pointer.selected_publication.clone();
        let mut target = pointer.current_metadata_location.clone();
        let mut seen = HashSet::new();
        for _ in 0..MAX_SELECTED_RECEIPTS {
            let Some(reference) = next else { break };
            if pointer.table_uuid != marker.table_uuid || !seen.insert(reference.event_id) {
                return Err(self.retry());
            }
            let path = PublicationReceipt::path(marker.table_uuid, reference.event_id);
            let (bytes, _) = self
                .storage
                .get_bounded_with_meta(&path, usize::MAX)
                .await
                .map_err(|_| self.retry())?;
            if sha256(&bytes) != reference.sha256 {
                return Err(self.retry());
            }
            let receipt: PublicationReceipt =
                serde_json::from_slice(&bytes).map_err(|_| self.retry())?;
            if receipt.table_uuid != marker.table_uuid
                || receipt.attempt.event_id != reference.event_id
                || receipt.attempt.target != target
                || receipt.attempt.base == target
                || (seen.len() == 1
                    && pointer.previous_metadata_location.as_deref()
                        != Some(receipt.attempt.base.as_str()))
            {
                return Err(self.retry());
            }
            if receipt.attempt.event_id == marker.event_id
                || target == marker.metadata_location
                || receipt.idempotency_key_hash == marker.idempotency_key_hash
            {
                if receipt.idempotency_key_hash != marker.idempotency_key_hash
                    || receipt.request_hash != marker.request_hash
                    || receipt.attempt != Attempt::from_marker(marker)
                {
                    return Err(self.retry());
                }
                return self
                    .finalize_selected_publication(context, &receipt)
                    .await
                    .map(Some);
            }
            target = receipt.attempt.base;
            next = receipt.previous;
        }
        Ok(None)
    }

    async fn finalize_selected_publication(
        &self,
        context: &StaleTakeoverContext<'_>,
        receipt: &PublicationReceipt,
    ) -> Result<CommitTableResponse, CommitError> {
        let marker = context.existing_marker;
        let permit_path = PublicationPermit::path(marker.table_uuid, marker.event_id);
        let (bytes, _) = self
            .storage
            .get_bounded_with_meta(&permit_path, usize::MAX)
            .await
            .map_err(|_| self.retry())?;
        let permit: PublicationPermit = serde_json::from_slice(&bytes).map_err(|_| self.retry())?;
        if !permit.matches(marker)
            || permit.attempt != receipt.attempt
            || permit.previous.is_some()
            || !matches!(permit.state, PermitState::Publishing)
        {
            return Err(self.retry());
        }
        let location = &receipt.attempt.target;
        let path = resolve_metadata_path(location, context.tenant, context.workspace)?;
        let bytes = self.storage.get(&path).await.map_err(|_| self.retry())?;
        if sha256(&bytes) != receipt.metadata_sha256 {
            return Err(self.retry());
        }
        let metadata: serde_json::Value =
            serde_json::from_slice(&bytes).map_err(|_| self.retry())?;

        let marker_path =
            IdempotencyMarker::storage_path(&marker.table_uuid, &marker.idempotency_key_hash);
        let (bytes, meta) = self
            .storage
            .get_bounded_with_meta(&marker_path, usize::MAX)
            .await
            .map_err(|_| self.retry())?;
        let current: IdempotencyMarker =
            serde_json::from_slice(&bytes).map_err(|_| self.retry())?;
        if current.status != IdempotencyStatus::InProgress
            || !permit.matches(&current)
            || Attempt::from_marker(&current) != receipt.attempt
        {
            return Err(self.retry());
        }

        let finalized = current.finalize_committed(location.clone());
        let store = IdempotencyStoreImpl::new(Arc::clone(&self.storage));
        if !matches!(
            store
                .finalize(&finalized, &ObjectVersion::new(meta.version))
                .await?,
            FinalizeResult::Success { .. }
        ) {
            return Err(self.retry());
        }
        let _ = self
            .write_committed_receipt(
                &finalized,
                location,
                Some(receipt.attempt.base.clone()),
                metadata
                    .get("current-snapshot-id")
                    .and_then(serde_json::Value::as_i64)
                    .filter(|id| *id != -1),
                receipt.source.clone(),
                metadata
                    .get("last-updated-ms")
                    .and_then(serde_json::Value::as_i64),
            )
            .await;
        Ok(CommitTableResponse {
            metadata_location: location.clone(),
            metadata,
        })
    }

    async fn write_pending_receipt(
        &self,
        marker: &IdempotencyMarker,
        commit_key: &CommitKey,
        snapshot_id: Option<i64>,
        source: UpdateSource,
    ) -> IcebergResult<()> {
        let receipt = PendingReceipt {
            table_uuid: marker.table_uuid,
            commit_key: commit_key.clone(),
            event_id: marker.event_id,
            metadata_location: marker.metadata_location.clone(),
            base_metadata_location: marker.base_metadata_location.clone(),
            snapshot_id,
            source,
            started_at: marker.started_at,
        };
        let path = PendingReceipt::storage_path(Utc::now().date_naive(), commit_key);
        let bytes = serde_json::to_vec(&receipt).map_err(|e| IcebergError::Internal {
            message: format!("Failed to serialize pending receipt: {e}"),
        })?;
        let _ = self
            .storage
            .put(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)
            .await;
        Ok(())
    }

    async fn write_committed_receipt(
        &self,
        marker: &IdempotencyMarker,
        metadata_location: &str,
        previous_metadata_location: Option<String>,
        snapshot_id: Option<i64>,
        source: UpdateSource,
        published_at_ms: Option<i64>,
    ) -> IcebergResult<()> {
        let receipt = CommittedReceipt {
            table_uuid: marker.table_uuid,
            commit_key: CommitKey::from_metadata_location(metadata_location),
            event_id: marker.event_id,
            metadata_location: metadata_location.to_string(),
            snapshot_id,
            previous_metadata_location,
            source,
            committed_at: published_at_ms
                .and_then(chrono::DateTime::from_timestamp_millis)
                .unwrap_or_else(Utc::now),
        };
        let path =
            CommittedReceipt::storage_path(receipt.committed_at.date_naive(), &receipt.commit_key);
        let bytes = serde_json::to_vec(&receipt).map_err(|e| IcebergError::Internal {
            message: format!("Failed to serialize committed receipt: {e}"),
        })?;
        let _ = self
            .storage
            .put(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)
            .await;
        Ok(())
    }

    async fn finalize_failed_marker(
        &self,
        store: &IdempotencyStoreImpl<S>,
        marker: &IdempotencyMarker,
        marker_version: &ObjectVersion,
        err: &IcebergError,
    ) -> Result<(), CommitError> {
        if !err.status_code().is_client_error() {
            return Ok(());
        }
        let error_payload = IcebergErrorResponse::from(err);
        let failed = marker
            .clone()
            .finalize_failed(err.status_code().as_u16(), error_payload);
        match store.finalize(&failed, marker_version).await? {
            FinalizeResult::Success { .. } => Ok(()),
            FinalizeResult::Conflict { .. } => Err(CommitError::RetryAfter {
                seconds: self.retry_after_seconds(),
            }),
        }
    }

    fn retry(&self) -> CommitError {
        CommitError::RetryAfter {
            seconds: self.retry_after_seconds(),
        }
    }

    // The marker remains readable by v1 clients. A separate, one-way CAS
    // decides whether an attempt can submit its pointer write. Losing this
    // record loses availability, never authority to apply the request again.
    async fn write_permit(
        &self,
        permit: &PublicationPermit,
        condition: WritePrecondition,
    ) -> Result<String, CommitError> {
        let bytes = serde_json::to_vec(permit).map_err(|_| self.retry())?;
        match self
            .storage
            .put(
                &PublicationPermit::path(permit.table_uuid, permit.attempt.event_id),
                Bytes::from(bytes),
                condition,
            )
            .await
        {
            Ok(WriteResult::Success { version }) => Ok(version),
            Ok(WriteResult::PreconditionFailed { .. }) | Err(_) => Err(self.retry()),
        }
    }

    async fn load_permit(
        &self,
        marker: &IdempotencyMarker,
    ) -> Result<(PublicationPermit, String), CommitError> {
        let path = PublicationPermit::path(marker.table_uuid, marker.event_id);
        // Each event has a unique object. Open can only change to one of
        // two terminal states, so a racing change invalidates the earlier CAS.
        let version = self
            .storage
            .head(&path)
            .await
            .ok()
            .flatten()
            .ok_or_else(|| self.retry())?
            .version;
        let bytes = self.storage.get(&path).await.map_err(|_| self.retry())?;
        let permit: PublicationPermit = serde_json::from_slice(&bytes).map_err(|_| self.retry())?;
        if !permit.matches(marker) {
            return Err(self.retry());
        }
        Ok((permit, version))
    }

    /// Inspect the exact marker-owned locations, newest first. A takeover
    /// that dies before fencing leaves its predecessor eligible to publish.
    /// The link only identifies that attempt. Only retiring its open permit
    /// after a successful fence excludes a later pointer CAS.
    async fn reconcile_in_progress_marker(
        &self,
        context: &StaleTakeoverContext<'_>,
        current: &IcebergTablePointer,
    ) -> Result<Option<CommitTableResponse>, CommitError> {
        let effective = resolve_effective_metadata_location(current, &self.tx_store).await?;
        let mut attempt = context.existing_marker.clone();
        let mut metadata = None;
        let mut seen = HashSet::new();
        loop {
            if !seen.insert(attempt.event_id) {
                return Err(self.retry());
            }
            let landed = if effective.metadata_location == attempt.metadata_location {
                Some(LandedCommit::Current {
                    previous_metadata_location: effective_previous(current, &effective)
                        .map(str::to_owned),
                    snapshot_id: effective.snapshot_id,
                })
            } else {
                if metadata.is_none() {
                    metadata = Some(
                        self.metadata_for_log_check(
                            &effective.metadata_location,
                            context.pointer,
                            context.base_metadata,
                            context.tenant,
                            context.workspace,
                        )
                        .await?,
                    );
                }
                let head = metadata.as_deref().ok_or_else(|| self.retry())?;
                match logged_attempt(
                    head,
                    &attempt.metadata_location,
                    context.idempotency_key_hash,
                ) {
                    LoggedAttempt::Covered
                        if !names_attempt_for_key(
                            &effective.metadata_location,
                            context.idempotency_key_hash,
                        ) =>
                    {
                        Some(LandedCommit::Covered)
                    }
                    LoggedAttempt::Unlisted => None,
                    _ => return Err(self.retry()),
                }
            };
            if let Some(landed) = landed {
                // The marker itself is authoritative for legacy replays. For a
                // predecessor, verify its identity and grant before recording it.
                if seen.len() > 1
                    && !matches!(
                        self.load_permit(&attempt).await?.0.state,
                        PermitState::Publishing
                    )
                {
                    return Err(self.retry());
                }
                let store = IdempotencyStoreImpl::new(Arc::clone(&self.storage));
                return self
                    .record_landed_commit(
                        &store,
                        &attempt,
                        context.marker_version,
                        landed,
                        context.source.clone(),
                        context.tenant,
                        context.workspace,
                    )
                    .await
                    .map(Some);
            }
            let (permit, _) = self.load_permit(&attempt).await?;
            match permit.state {
                PermitState::Publishing => return Err(self.retry()),
                PermitState::Retired => break,
                PermitState::Open => {}
            }
            let Some(previous) = permit.previous else {
                break;
            };
            previous.restore(&mut attempt);
        }
        if current.pending.is_some() || context.pointer.pending.is_some() {
            return Err(self.retry());
        }
        self.check_takeover_history(
            context.existing_marker,
            current,
            &effective,
            metadata.as_deref().ok_or_else(|| self.retry())?,
            context.tenant,
            context.workspace,
        )
        .await?;
        Ok(None)
    }

    /// Close oldest first. A retired permit then also proves that all of
    /// its predecessors were retired. A competing publisher wins or loses
    /// this same CAS, even on stores that reuse pointer versions on restore.
    async fn retire_attempts(&self, marker: &IdempotencyMarker) -> Result<(), CommitError> {
        let mut open = Vec::new();
        let mut attempt = marker.clone();
        let mut seen = HashSet::new();
        loop {
            if !seen.insert(attempt.event_id) {
                return Err(self.retry());
            }
            let (permit, version) = self.load_permit(&attempt).await?;
            match permit.state {
                PermitState::Publishing => return Err(self.retry()),
                PermitState::Retired => break,
                PermitState::Open => {}
            }
            let previous = permit.previous.clone();
            open.push((permit, version));
            let Some(previous) = previous else { break };
            previous.restore(&mut attempt);
        }
        for (mut permit, version) in open.into_iter().rev() {
            permit.state = PermitState::Retired;
            self.write_permit(&permit, WritePrecondition::MatchesVersion(version))
                .await?;
        }
        Ok(())
    }

    /// A permit covers one claim chain only. Refuse a gap in that chain's
    /// visible history, even if the old metadata file is readable. Legacy
    /// claims without a permit can return 503 indefinitely: an orphan and a
    /// published attempt followed by pointer restoration are indistinguishable.
    async fn check_takeover_history(
        &self,
        marker: &IdempotencyMarker,
        pointer: &IcebergTablePointer,
        effective: &EffectivePointer,
        metadata: &TableMetadata,
        tenant: &str,
        workspace: &str,
    ) -> Result<(), CommitError> {
        let base = marker.base_metadata_location.as_str();
        let previous = effective_previous(pointer, effective);
        let key = &marker.idempotency_key_hash;
        let log_mentions_key = |file: &TableMetadata| {
            file.metadata_log
                .iter()
                .any(|entry| names_attempt_for_key(&entry.metadata_file, key))
        };
        if metadata.table_uuid.as_uuid() != &marker.table_uuid
            || names_attempt_for_key(&effective.metadata_location, key)
            || previous.is_some_and(|location| names_attempt_for_key(location, key))
            || log_mentions_key(metadata)
        {
            return Err(self.retry());
        }

        let predecessor;
        let base_metadata = if effective.metadata_location == base {
            metadata
        } else {
            let Some(last) = metadata.metadata_log.last() else {
                return Err(self.retry());
            };
            if previous != Some(base) || last.metadata_file != base {
                return Err(self.retry());
            }
            // Read only the pointer-anchored predecessor, never walk the log.
            (predecessor, _) = self
                .load_metadata(base, tenant, workspace)
                .await
                .map_err(|_| self.retry())?;
            if last.timestamp_ms != predecessor.last_updated_ms {
                return Err(self.retry());
            }
            if predecessor.table_uuid != metadata.table_uuid
                || predecessor.last_sequence_number >= metadata.last_sequence_number
                || log_mentions_key(&predecessor)
            {
                return Err(self.retry());
            }
            &predecessor
        };

        // A pruned base could hide a previous incarnation of this key
        // removed by legacy cleanup. Sequence gaps only veto recovery.
        if usize::try_from(base_metadata.last_sequence_number)
            .map_or(true, |n| n > base_metadata.metadata_log.len())
        {
            return Err(self.retry());
        }
        Ok(())
    }

    /// Takes over a stale in-progress marker for this attempt (#360).
    ///
    /// The marker CAS comes before the pointer fence. An attempt the fence
    /// shuts out has therefore already lost the marker, so it cannot cache a
    /// failure with its stale marker version either.
    async fn take_over_stale_marker(
        &self,
        context: StaleTakeoverContext<'_>,
    ) -> Result<StaleTakeoverResult, CommitError> {
        if !context.existing_marker.is_stale(self.in_progress_timeout) {
            return Err(CommitError::RetryAfter {
                seconds: self.retry_after_seconds(),
            });
        }

        let event_id = ulid::Ulid::new();
        let metadata_location = build_takeover_metadata_location(
            &context.base_metadata.location,
            context.base_metadata.last_sequence_number + 1,
            context.idempotency_key_hash,
            &event_id,
        )?;
        let marker = IdempotencyMarker {
            started_at: Utc::now(),
            event_id,
            base_metadata_location: context.pointer.current_metadata_location.clone(),
            metadata_location,
            ..context.existing_marker.clone()
        };
        let idempotency_store = IdempotencyStoreImpl::new(Arc::clone(&self.storage));
        // Persist A's exact identity before T1 can replace its marker.
        let permit_version = self
            .write_permit(
                &PublicationPermit::new(&marker, Some(context.existing_marker)),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        let marker_version = match idempotency_store
            .finalize(&marker, context.marker_version)
            .await?
        {
            FinalizeResult::Success { version } => version,
            // Another attempt won the marker; retry from the start.
            FinalizeResult::Conflict { .. } => return Ok(StaleTakeoverResult::Retry),
        };

        let outcome = self
            .fence_stale_takeover(
                StaleTakeoverContext {
                    marker_version: &marker_version,
                    ..context
                },
                &marker,
            )
            .await?;
        Ok(match outcome {
            FenceOutcome::Fenced(pointer_version) => StaleTakeoverResult::Acquired {
                marker: Box::new(marker),
                marker_version,
                pointer_version,
                permit_version,
            },
            FenceOutcome::Reconciled(response) => StaleTakeoverResult::Reconciled(response),
        })
    }

    /// Fences the table pointer for a takeover that just won the marker.
    ///
    /// The takeover rewrites the pointer it loaded, at the version it loaded,
    /// changing only `updated_at`. Every attempt still holding that version,
    /// the superseded one included, then loses its pointer CAS, and the
    /// takeover commits against the fenced version. The rewrite must change
    /// the stored bytes: where a store derives the version token from the
    /// content, an identical rewrite would leave the old token valid and
    /// fence nothing.
    ///
    /// The pointer can move between the takeover's load and its fence, and an
    /// earlier attempt can then hold a version the fence never reached. An
    /// earlier attempt's own fence can land first, if that attempt stalled
    /// between its marker CAS and its fence. A commit can land first too,
    /// after which a superseded attempt may load the newer pointer and only
    /// then claim the key. So after a lost fence the takeover fences again
    /// from the reloaded pointer while it still owns the key (see
    /// [`Self::reconcile_fence_conflict`]). After fencing, it must still retire
    /// earlier permissions. A restored pointer can reuse an old version.
    async fn fence_stale_takeover(
        &self,
        context: StaleTakeoverContext<'_>,
        takeover_marker: &IdempotencyMarker,
    ) -> Result<FenceOutcome, CommitError> {
        let pointer_store = PointerStoreImpl::new(Arc::clone(&self.storage))
            .require_coherent_read(self.selected_publication_receipts);
        let mut base = context.pointer.clone();
        let mut base_version = context.pointer_version.clone();
        for _ in 0..MAX_TAKEOVER_FENCE_ATTEMPTS {
            let mut fenced_pointer = base.clone();
            // Strictly later than the stored stamp, even if this clock is behind.
            fenced_pointer.updated_at = Utc::now().max(base.updated_at + Duration::nanoseconds(1));
            match pointer_store
                .compare_and_swap(&context.table_uuid, &base_version, &fenced_pointer)
                .await?
            {
                CasResult::Success { new_version } => {
                    self.retire_attempts(context.existing_marker).await?;
                    if keeps_table_state(context.pointer, &base) {
                        return Ok(FenceOutcome::Fenced(new_version));
                    }
                    // The takeover would have lost its commit CAS. Only now
                    // is it safe to cache that conflict for the key.
                    let store = IdempotencyStoreImpl::new(Arc::clone(&self.storage));
                    let err = IcebergError::commit_conflict(
                        "Table pointer was updated by another writer",
                    );
                    self.finalize_failed_marker(
                        &store,
                        takeover_marker,
                        context.marker_version,
                        &err,
                    )
                    .await?;
                    return Err(err.into());
                }
                CasResult::Conflict { .. } => {
                    metrics::record_cas_conflict(COMMIT_ENDPOINT, COMMIT_METHOD, "takeover_fence");
                    match self
                        .reconcile_fence_conflict(&pointer_store, &context, takeover_marker)
                        .await?
                    {
                        FenceConflict::Reconciled(response) => {
                            return Ok(FenceOutcome::Reconciled(response));
                        }
                        FenceConflict::Refence(pointer, version) => {
                            base = *pointer;
                            base_version = version;
                        }
                    }
                }
            }
        }
        // Other pointer writes kept winning. This takeover holds no fenced
        // version, so it cannot commit, and it caches no verdict: an earlier
        // attempt may still hold the current version and land under the key.
        Err(CommitError::RetryAfter {
            seconds: self.retry_after_seconds(),
        })
    }

    /// Resolve the same exact publications and outstanding permissions as a
    /// fresh retry before deciding whether it is safe to try another fence.
    async fn reconcile_fence_conflict(
        &self,
        pointer_store: &PointerStoreImpl<S>,
        context: &StaleTakeoverContext<'_>,
        takeover_marker: &IdempotencyMarker,
    ) -> Result<FenceConflict, CommitError> {
        let idempotency_store = IdempotencyStoreImpl::new(Arc::clone(&self.storage));
        let (current_pointer, current_version) = pointer_store
            .load(&context.table_uuid)
            .await?
            .ok_or_else(|| IcebergError::table_not_found(context.namespace, context.table))?;
        if let Some(response) = self
            .reconcile_in_progress_marker(context, &current_pointer)
            .await?
        {
            return Ok(FenceConflict::Reconciled(response));
        }
        if !Self::still_owns_marker(&idempotency_store, takeover_marker).await? {
            return Err(CommitError::RetryAfter {
                seconds: self.retry_after_seconds(),
            });
        }
        tracing::info!(
            table_uuid = %context.table_uuid,
            table_state_kept = keeps_table_state(context.pointer, &current_pointer),
            "Stale takeover lost its pointer fence; fencing the reloaded pointer"
        );
        Ok(FenceConflict::Refence(
            Box::new(current_pointer),
            current_version,
        ))
    }

    /// Records the landed commit of the attempt `marker` describes as
    /// `Committed` for its idempotency key, and returns its committed
    /// response (#360, #526).
    ///
    /// `marker` is the key's marker as this attempt's claim read it (for a
    /// takeover, the marker its CAS then replaced), so its metadata location
    /// is marker-owned provenance, never derived from the key hash; `landed`
    /// says where the table's history shows that location. The response is
    /// read from the metadata file there, so the proof is that provenance
    /// plus readable metadata. A failed read records nothing.
    /// `marker_version` is the version the caller holds for the key's marker.
    /// If the marker has moved on, a `Committed` marker is kept, another
    /// request's marker is left alone and a removed marker is created again
    /// (see [`Self::finalize_committed_marker`]).
    #[allow(clippy::too_many_arguments)]
    async fn record_landed_commit(
        &self,
        store: &IdempotencyStoreImpl<S>,
        marker: &IdempotencyMarker,
        marker_version: &ObjectVersion,
        landed: LandedCommit,
        source: UpdateSource,
        tenant: &str,
        workspace: &str,
    ) -> Result<CommitTableResponse, CommitError> {
        let response = self
            .response_from_location(&marker.metadata_location, tenant, workspace)
            .await?;
        let finalized = marker
            .clone()
            .finalize_committed(response.metadata_location.clone());
        self.finalize_committed_marker(store, &finalized, marker_version)
            .await?;
        let (previous_metadata_location, snapshot_id) = match landed {
            LandedCommit::Current {
                previous_metadata_location,
                snapshot_id,
            } => (previous_metadata_location, snapshot_id),
            // The attempt's pointer CAS replaced the pointer it loaded, whose
            // location its marker records as the base.
            LandedCommit::Covered => (
                Some(marker.base_metadata_location.clone()),
                response
                    .metadata
                    .get("current-snapshot-id")
                    .and_then(serde_json::Value::as_i64),
            ),
        };
        let _ = self
            .write_committed_receipt(
                &finalized,
                &response.metadata_location,
                previous_metadata_location,
                snapshot_id,
                source,
                None,
            )
            .await;
        Ok(response)
    }

    /// The metadata file at `location`, whose metadata log a reconcile checks
    /// (#526).
    ///
    /// `base_metadata` is the metadata file `loaded_pointer` names, which the
    /// caller already read. It is reused when `location` names the same file;
    /// otherwise that one file is read, and a read error fails the reconcile.
    /// Earlier metadata files are not walked.
    async fn metadata_for_log_check<'a>(
        &self,
        location: &str,
        loaded_pointer: &IcebergTablePointer,
        base_metadata: &'a TableMetadata,
        tenant: &str,
        workspace: &str,
    ) -> Result<Cow<'a, TableMetadata>, CommitError> {
        if location == loaded_pointer.current_metadata_location {
            return Ok(Cow::Borrowed(base_metadata));
        }
        Ok(Cow::Owned(
            self.load_metadata(location, tenant, workspace).await?.0,
        ))
    }

    /// Whether the key's marker is still `takeover_marker`'s in-progress
    /// attempt, rather than a later takeover's or a verdict.
    async fn still_owns_marker(
        store: &IdempotencyStoreImpl<S>,
        takeover_marker: &IdempotencyMarker,
    ) -> Result<bool, CommitError> {
        let current = store
            .load(
                &takeover_marker.table_uuid,
                &takeover_marker.idempotency_key_hash,
            )
            .await?;
        Ok(current.is_some_and(|(marker, _)| {
            marker.status == IdempotencyStatus::InProgress
                && marker.event_id == takeover_marker.event_id
        }))
    }

    /// Records `marker` as `Committed`, starting from `marker_version`.
    ///
    /// Call this only once the commit `marker` names is proven live: after
    /// this attempt's own pointer CAS succeeded (step 11), or from a
    /// reconcile that found the location in the table's history, before a
    /// takeover's marker CAS or after its lost fence. The history shows it
    /// when the pointer names the location, or when the metadata log of the
    /// metadata file the pointer names lists it (#526). The marker may have
    /// moved on since `marker_version` was read: a stale takeover replaces it
    /// with its own in-progress attempt and may then cache a failure. Neither
    /// verdict can stand for a request whose commit landed, so a conflict
    /// reloads the marker and retries at its current version (#360). A marker
    /// that is already `Committed` is kept, and one that records a different
    /// request is left alone. A marker that is gone, as after idempotency GC
    /// removed it, is created again, create-only, so that replays keep
    /// returning the commit instead of applying the request again (#526).
    async fn finalize_committed_marker(
        &self,
        store: &IdempotencyStoreImpl<S>,
        marker: &IdempotencyMarker,
        marker_version: &ObjectVersion,
    ) -> Result<(), CommitError> {
        // `None` once the marker is gone: the next write creates it.
        let mut expected = Some(marker_version.clone());
        for _ in 0..MAX_COMMITTED_MARKER_FINALIZE_ATTEMPTS {
            let current = match expected.take() {
                Some(version) => match store.finalize(marker, &version).await? {
                    FinalizeResult::Success { .. } => return Ok(()),
                    FinalizeResult::Conflict { .. } => {
                        store
                            .load(&marker.table_uuid, &marker.idempotency_key_hash)
                            .await?
                    }
                },
                None => match store.claim(marker).await? {
                    ClaimResult::Success { .. } => return Ok(()),
                    ClaimResult::Exists {
                        marker: existing,
                        version,
                    } => Some((*existing, version)),
                },
            };
            let Some((current, current_version)) = current else {
                tracing::warn!(
                    table_uuid = %marker.table_uuid,
                    metadata_location = %marker.metadata_location,
                    "Idempotency marker of a landed commit is gone; creating it again"
                );
                continue;
            };
            if current.status == IdempotencyStatus::Committed {
                return Ok(());
            }
            if current.request_hash != marker.request_hash {
                break;
            }
            expected = Some(current_version);
        }
        Err(CommitError::RetryAfter {
            seconds: self.retry_after_seconds(),
        })
    }
}

fn build_metadata_location(
    table_location: &str,
    sequence_number: i64,
    idempotency_key_hash: &str,
) -> IcebergResult<String> {
    let base = table_location.trim_end_matches('/');
    if base.is_empty() {
        return Err(IcebergError::Internal {
            message: "Table location is empty".to_string(),
        });
    }
    Ok(format!(
        "{base}/metadata/{sequence_number}-{idempotency_key_hash}.metadata.json"
    ))
}

fn build_takeover_metadata_location(
    table_location: &str,
    sequence_number: i64,
    idempotency_key_hash: &str,
    event_id: &ulid::Ulid,
) -> IcebergResult<String> {
    let base = table_location.trim_end_matches('/');
    if base.is_empty() {
        return Err(IcebergError::Internal {
            message: "Table location is empty".to_string(),
        });
    }
    Ok(format!(
        "{base}/metadata/{sequence_number}-{idempotency_key_hash}-{event_id}.metadata.json"
    ))
}

/// Whether `current` holds the table state of `loaded`: every field but
/// `updated_at` matches, as after a fence. No commit landed in between,
/// because every commit publishes a metadata location that is new.
fn keeps_table_state(loaded: &IcebergTablePointer, current: &IcebergTablePointer) -> bool {
    IcebergTablePointer {
        updated_at: loaded.updated_at,
        ..current.clone()
    } == *loaded
}

/// A committed pending update has replaced the raw current location, even
/// before the coordinator finalizes the pointer.
fn effective_previous<'a>(
    pointer: &'a IcebergTablePointer,
    effective: &EffectivePointer,
) -> Option<&'a str> {
    if effective.is_pending {
        Some(&pointer.current_metadata_location)
    } else {
        pointer.previous_metadata_location.as_deref()
    }
}

/// How the metadata log of `metadata` lists `location`, the metadata location
/// of an attempt under the idempotency key hashed to `idempotency_key_hash`
/// (#526).
///
/// The log lists locations oldest first, so an entry after `location` that
/// carries the key's hash (see [`names_attempt_for_key`]) is a later commit
/// under the key on top of the attempt's commit. Like the key-hash check of
/// the pointer, it proves no commit; it only says that some attempt under the
/// key landed later.
fn logged_attempt(
    metadata: &TableMetadata,
    location: &str,
    idempotency_key_hash: &str,
) -> LoggedAttempt {
    let mut entries = metadata
        .metadata_log
        .iter()
        .map(|entry| entry.metadata_file.as_str());
    if !entries.any(|file| file == location) {
        return LoggedAttempt::Unlisted;
    }
    // `any` stopped at the exact entry, so the rest of the log follows it.
    if entries.any(|file| names_attempt_for_key(file, idempotency_key_hash)) {
        LoggedAttempt::CoveredByKeyAttempt
    } else {
        LoggedAttempt::Covered
    }
}

/// Whether `location` names a metadata file that an attempt under the
/// idempotency key hashed to `idempotency_key_hash` writes:
/// `{seq}-{key_hash}.metadata.json` for the attempt that claimed the key (see
/// [`build_metadata_location`]), or `{seq}-{key_hash}-{event_id}.metadata.json`
/// for a takeover (see [`build_takeover_metadata_location`]).
fn names_attempt_for_key(location: &str, idempotency_key_hash: &str) -> bool {
    if idempotency_key_hash.is_empty() {
        return false;
    }
    let file_name = location.rsplit_once('/').map_or(location, |(_, name)| name);
    let Some((sequence, rest)) = file_name
        .strip_suffix(".metadata.json")
        .and_then(|stem| stem.split_once('-'))
    else {
        return false;
    };
    !sequence.is_empty()
        && sequence.bytes().all(|byte| byte.is_ascii_digit())
        && rest
            .strip_prefix(idempotency_key_hash)
            .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('-'))
}

pub(crate) fn apply_updates(
    metadata: &mut TableMetadata,
    updates: &[TableUpdate],
) -> IcebergResult<()> {
    let mut last_added = LastAdded::default();
    for update in updates {
        apply_update(metadata, update, &mut last_added)?;
    }
    Ok(())
}

/// The `-1` id that `set-current-schema`, `set-default-spec` and
/// `set-default-sort-order` use to name the schema, spec or sort order added
/// earlier in the same commit (Iceberg REST spec). `PyIceberg` and the Java
/// client send it when they evolve a schema.
const LAST_ADDED_ID: i32 = -1;

/// Ids of the schema, partition spec and sort order most recently added in
/// the commit being applied.
#[derive(Debug, Default)]
struct LastAdded {
    schema: Option<i32>,
    partition_spec: Option<i32>,
    sort_order: Option<i32>,
}

fn resolve_last_added(id: i32, last_added: Option<i32>, kind: &str) -> IcebergResult<i32> {
    if id != LAST_ADDED_ID {
        return Ok(id);
    }
    last_added.ok_or_else(|| IcebergError::BadRequest {
        message: format!("Cannot set the last added {kind}: no {kind} was added in this commit"),
        error_type: "BadRequestException",
    })
}

#[allow(clippy::too_many_lines)]
fn apply_update(
    metadata: &mut TableMetadata,
    update: &TableUpdate,
    last_added: &mut LastAdded,
) -> IcebergResult<()> {
    match update {
        TableUpdate::AssignUuid { uuid } => {
            metadata.table_uuid = TableUuid::new(*uuid);
        }
        TableUpdate::UpgradeFormatVersion { format_version } => {
            // Interim fix; removed when Arco adopts iceberg-rust's metadata layer. See ADR-047.
            if *format_version >= 3 {
                return Err(IcebergError::BadRequest {
                    message:
                        "Upgrading to Iceberg v3 or higher requires row-lineage support (ADR-047)"
                            .to_string(),
                    error_type: "BadRequestException",
                });
            }
            if *format_version < metadata.format_version {
                return Err(IcebergError::BadRequest {
                    message: "format-version cannot be downgraded".to_string(),
                    error_type: "BadRequestException",
                });
            }
            metadata.format_version = *format_version;
        }
        TableUpdate::AddSchema {
            schema,
            last_column_id,
        } => {
            metadata.schemas.push(schema.clone());
            last_added.schema = Some(schema.schema_id);
            let max_field_id = schema.fields.iter().map(|f| f.id).max();
            if let Some(max_field_id) = max_field_id
                && max_field_id > metadata.last_column_id
            {
                metadata.last_column_id = max_field_id;
            }
            if let Some(last_column_id) = last_column_id {
                if *last_column_id < metadata.last_column_id {
                    return Err(IcebergError::BadRequest {
                        message: "last-column-id cannot move backwards".to_string(),
                        error_type: "BadRequestException",
                    });
                }
                metadata.last_column_id = *last_column_id;
            }
        }
        TableUpdate::SetCurrentSchema { schema_id } => {
            let schema_id = resolve_last_added(*schema_id, last_added.schema, "schema")?;
            let exists = metadata
                .schemas
                .iter()
                .any(|schema| schema.schema_id == schema_id);
            if !exists {
                return Err(IcebergError::BadRequest {
                    message: format!("Schema {schema_id} does not exist"),
                    error_type: "BadRequestException",
                });
            }
            metadata.current_schema_id = schema_id;
        }
        TableUpdate::AddPartitionSpec { spec } => {
            let max_field_id = spec.fields.iter().map(|f| f.field_id).max();
            if let Some(max_field_id) = max_field_id
                && max_field_id > metadata.last_partition_id
            {
                metadata.last_partition_id = max_field_id;
            }
            metadata.partition_specs.push(spec.clone());
            last_added.partition_spec = Some(spec.spec_id);
        }
        TableUpdate::SetDefaultSpec { spec_id } => {
            let spec_id =
                resolve_last_added(*spec_id, last_added.partition_spec, "partition spec")?;
            let exists = metadata
                .partition_specs
                .iter()
                .any(|spec| spec.spec_id == spec_id);
            if !exists {
                return Err(IcebergError::BadRequest {
                    message: format!("Partition spec {spec_id} does not exist"),
                    error_type: "BadRequestException",
                });
            }
            metadata.default_spec_id = spec_id;
        }
        TableUpdate::AddSortOrder { sort_order } => {
            metadata.sort_orders.push(sort_order.clone());
            last_added.sort_order = Some(sort_order.order_id);
        }
        TableUpdate::SetDefaultSortOrder { sort_order_id } => {
            let sort_order_id =
                resolve_last_added(*sort_order_id, last_added.sort_order, "sort order")?;
            let exists = metadata
                .sort_orders
                .iter()
                .any(|order| order.order_id == sort_order_id);
            if !exists {
                return Err(IcebergError::BadRequest {
                    message: format!("Sort order {sort_order_id} does not exist"),
                    error_type: "BadRequestException",
                });
            }
            metadata.default_sort_order_id = sort_order_id;
        }
        TableUpdate::AddSnapshot { snapshot } => {
            // Interim fix; removed when Arco adopts iceberg-rust's metadata layer. See ADR-047.
            if metadata.format_version >= 3 {
                return Err(IcebergError::BadRequest {
                    message: "Adding snapshots to Iceberg v3 or higher requires row-lineage support (ADR-047)"
                        .to_string(),
                    error_type: "BadRequestException",
                });
            }
            metadata.last_sequence_number =
                metadata.last_sequence_number.max(snapshot.sequence_number);
            metadata.snapshots.push(snapshot.clone());
        }
        TableUpdate::SetSnapshotRef {
            ref_name,
            ref_type,
            snapshot_id,
            max_ref_age_ms,
            max_snapshot_age_ms,
            min_snapshots_to_keep,
            extra,
        } => {
            let exists = metadata
                .snapshots
                .iter()
                .any(|snapshot| snapshot.snapshot_id == *snapshot_id);
            if !exists {
                return Err(IcebergError::BadRequest {
                    message: format!("Snapshot {snapshot_id} does not exist"),
                    error_type: "BadRequestException",
                });
            }
            let ref_type = match ref_type {
                UpdateSnapshotRefType::Branch => "branch",
                UpdateSnapshotRefType::Tag => "tag",
            };
            // Interim fix; removed when Arco adopts iceberg-rust's metadata layer. See ADR-047.
            let mut attributes = metadata
                .refs
                .get(ref_name)
                .filter(|r| r.ref_type == ref_type)
                .map(|r| r.extra.clone())
                .unwrap_or_default();
            attributes.extend(extra.clone());
            for (key, value) in [
                (
                    "max-ref-age-ms",
                    max_ref_age_ms.map(serde_json::Value::from),
                ),
                (
                    "max-snapshot-age-ms",
                    max_snapshot_age_ms.map(serde_json::Value::from),
                ),
                (
                    "min-snapshots-to-keep",
                    min_snapshots_to_keep.map(serde_json::Value::from),
                ),
            ] {
                if let Some(value) = value {
                    attributes.insert(key.to_string(), value);
                }
            }
            metadata.refs.insert(
                ref_name.clone(),
                SnapshotRefMetadata {
                    snapshot_id: *snapshot_id,
                    ref_type: ref_type.to_string(),
                    extra: attributes,
                },
            );
            if ref_name == "main" {
                metadata.current_snapshot_id = Some(*snapshot_id);
                metadata.snapshot_log.push(SnapshotLogEntry {
                    extra: serde_json::Map::new(),
                    snapshot_id: *snapshot_id,
                    timestamp_ms: Utc::now().timestamp_millis(),
                });
            }
        }
        TableUpdate::RemoveSnapshotRef { ref_name } => {
            metadata.refs.remove(ref_name);
            if ref_name == "main" {
                metadata.current_snapshot_id = None;
            }
        }
        TableUpdate::RemoveSnapshots { snapshot_ids } => {
            let ids: HashSet<i64> = snapshot_ids.iter().copied().collect();
            metadata
                .snapshots
                .retain(|snap| !ids.contains(&snap.snapshot_id));
            prune_snapshot_log_after_snapshot_removal(metadata);
            metadata.refs.retain(|_, r| !ids.contains(&r.snapshot_id));
            if metadata
                .current_snapshot_id
                .is_some_and(|id| ids.contains(&id))
            {
                metadata.current_snapshot_id = None;
            }
        }
        TableUpdate::SetLocation { .. } => {
            return Err(IcebergError::BadRequest {
                message: "SetLocation is not permitted".to_string(),
                error_type: "BadRequestException",
            });
        }
        TableUpdate::SetProperties { updates } => {
            for (key, value) in updates {
                metadata.properties.insert(key.clone(), value.clone());
            }
        }
        TableUpdate::RemoveProperties { removals } => {
            for key in removals {
                metadata.properties.remove(key);
            }
        }
    }

    Ok(())
}

pub(crate) fn prune_snapshot_log_after_snapshot_removal(metadata: &mut TableMetadata) {
    let retained_snapshot_ids: HashSet<_> = metadata
        .snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .collect();
    let mut pruned_snapshot_log = Vec::with_capacity(metadata.snapshot_log.len());

    for entry in &metadata.snapshot_log {
        if retained_snapshot_ids.contains(&entry.snapshot_id) {
            pruned_snapshot_log.push(entry.clone());
        } else {
            pruned_snapshot_log.clear();
        }
    }

    metadata.snapshot_log = pruned_snapshot_log;
}

fn finalize_metadata(
    metadata: &mut TableMetadata,
    base_metadata: &TableMetadata,
    pointer: &IcebergTablePointer,
    next_sequence: i64,
) {
    let previous = pointer.current_metadata_location.clone();
    if metadata
        .metadata_log
        .last()
        .is_none_or(|entry| entry.metadata_file != previous)
    {
        metadata.metadata_log.push(MetadataLogEntry {
            extra: serde_json::Map::new(),
            metadata_file: previous,
            timestamp_ms: base_metadata.last_updated_ms,
        });
    }

    metadata.last_sequence_number = metadata.last_sequence_number.max(next_sequence);
    metadata.last_updated_ms = Utc::now().timestamp_millis();
}

fn pointer_from_metadata(
    pointer: &IcebergTablePointer,
    metadata: &TableMetadata,
    marker: &IdempotencyMarker,
    source: &UpdateSource,
) -> IcebergResult<IcebergTablePointer> {
    let refs = metadata
        .refs
        .iter()
        .map(|(name, r)| {
            let ref_type = match r.ref_type.as_str() {
                "branch" => SnapshotRefType::Branch,
                "tag" => SnapshotRefType::Tag,
                other => {
                    return Err(IcebergError::Internal {
                        message: format!("Unsupported snapshot ref type: {other}"),
                    });
                }
            };
            Ok((
                name.clone(),
                SnapshotRef {
                    snapshot_id: r.snapshot_id,
                    ref_type,
                    max_ref_age_ms: None,
                    max_snapshot_age_ms: None,
                    min_snapshots_to_keep: None,
                },
            ))
        })
        .collect::<IcebergResult<HashMap<_, _>>>()?;

    Ok(IcebergTablePointer {
        version: pointer.version,
        table_uuid: pointer.table_uuid,
        current_metadata_location: marker.metadata_location.clone(),
        current_snapshot_id: metadata.current_snapshot_id,
        refs,
        last_sequence_number: metadata.last_sequence_number,
        previous_metadata_location: Some(pointer.current_metadata_location.clone()),
        updated_at: Utc::now(),
        updated_by: source.clone(),
        pending: None,
        selected_publication: None,
    })
}

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::iter_on_single_items)]
mod tests {
    use super::*;
    use crate::types::{SnapshotRefMetadata, TableUuid};
    use std::collections::HashMap;
    use uuid::Uuid;

    #[test]
    fn commit_metadata_defaults_only_omitted_properties() {
        use serde_json::{Value, json};

        let mut metadata: Value = serde_json::from_slice(include_bytes!(
            "../tests/fixtures/metadata-corpus/create-unpartitioned.metadata.json"
        ))
        .unwrap();
        for invalid in [
            Value::Null,
            json!("owner"),
            json!([]),
            json!(true),
            json!({"owner": 42}),
            json!({"owner": null}),
            json!({"owner": {}}),
            json!({"owner": []}),
        ] {
            metadata["properties"] = invalid.clone();
            let bytes = serde_json::to_vec(&metadata).unwrap();
            assert!(decode_commit_metadata(&bytes).is_err(), "{invalid}");
        }

        metadata.as_object_mut().unwrap().remove("properties");
        let omitted = metadata.to_string();
        assert!(serde_json::from_str::<TableMetadata>(&omitted).is_err());
        let decoded = decode_commit_metadata(omitted.as_bytes()).unwrap();
        assert!(decoded.properties.is_empty());
        assert_eq!(
            serde_json::to_value(decoded).unwrap()["properties"],
            json!({})
        );

        let prefix = omitted.strip_suffix('}').unwrap();
        for invalid in [
            format!("{prefix},\"location\":\"warehouse/table\"}}"),
            format!("{omitted}\x0c"),
        ] {
            assert!(
                decode_commit_metadata(invalid.as_bytes()).is_err(),
                "{invalid:?}"
            );
        }
        metadata.as_object_mut().unwrap().remove("metadata-log");
        assert!(decode_commit_metadata(metadata.to_string().as_bytes()).is_err());
    }

    #[test]
    fn compatible_v2_and_v3_commit_requirements_follow_upstream_in_both_directions() {
        use serde_json::{Value, json};

        let mut raw: Value = serde_json::from_slice(include_bytes!(
            "../tests/fixtures/metadata-corpus/commit-branch-and-tag.metadata.json"
        ))
        .unwrap();
        for version in [2, 3] {
            raw["format-version"] = json!(version);
            if version == 3 {
                raw["next-row-id"] = json!(0);
            }
            let bytes = serde_json::to_vec(&raw).unwrap();
            let mut local = decode_commit_metadata(&bytes).unwrap();
            let uuid = *local.table_uuid.as_uuid();
            let other_uuid = Uuid::nil();
            // Deliberately disagree with the selected bytes so a local-only evaluator fails.
            local.table_uuid = TableUuid::new(other_uuid);
            local.refs.remove("audit");
            local.current_schema_id = 10;
            local.last_column_id = 20;
            local.default_spec_id = 30;
            local.default_sort_order_id = 40;
            local.last_partition_id = 50;

            for (kind, field, matching, stale) in [
                ("assert-table-uuid", "uuid", json!(uuid), json!(other_uuid)),
                (
                    "assert-ref-snapshot-id",
                    "snapshot-id",
                    json!(1),
                    Value::Null,
                ),
                (
                    "assert-current-schema-id",
                    "current-schema-id",
                    json!(0),
                    json!(10),
                ),
                (
                    "assert-last-assigned-field-id",
                    "last-assigned-field-id",
                    json!(6),
                    json!(20),
                ),
                (
                    "assert-default-spec-id",
                    "default-spec-id",
                    json!(0),
                    json!(30),
                ),
                (
                    "assert-default-sort-order-id",
                    "default-sort-order-id",
                    json!(1),
                    json!(40),
                ),
                (
                    "assert-last-assigned-partition-id",
                    "last-assigned-partition-id",
                    json!(0),
                    json!(50),
                ),
            ] {
                let make_requirement = |value| {
                    let mut wire = json!({"type": kind});
                    if kind == "assert-ref-snapshot-id" {
                        wire["ref"] = json!("audit");
                    }
                    wire[field] = value;
                    serde_json::from_value::<UpdateRequirement>(wire).unwrap()
                };
                let matching = [make_requirement(matching)];
                let stale = [make_requirement(stale)];
                assert!(validate_requirements(&local, &matching).is_err(), "{kind}");
                assert!(validate_requirements(&local, &stale).is_ok(), "{kind}");
                assert!(
                    validate_commit_requirements(&local, &bytes, &matching).is_ok(),
                    "v{version} {kind}"
                );
                assert!(
                    matches!(
                        validate_commit_requirements(&local, &bytes, &stale),
                        Err(IcebergError::Conflict {
                            error_type: "CommitFailedException",
                            ..
                        })
                    ),
                    "v{version} {kind}"
                );
            }
        }
    }

    #[test]
    fn commit_requirements_classify_known_legacy_heads() {
        let v1 = include_bytes!(
            "../tests/fixtures/metadata-corpus/commit-v1-append-and-branch.metadata.json"
        );
        let audit = UpdateRequirement::AssertRefSnapshotId {
            ref_name: "audit".to_string(),
            snapshot_id: Some(3),
        };
        let upstream: iceberg::spec::TableMetadata = serde_json::from_slice(v1).unwrap();
        assert!(
            TableRequirement::RefSnapshotIdMatch {
                r#ref: "audit".to_string(),
                snapshot_id: Some(3),
            }
            .check(Some(&upstream))
            .is_err()
        );
        let local = decode_commit_metadata(v1).unwrap();
        assert!(validate_commit_requirements(&local, v1, &[audit]).is_ok());

        for (bytes, reason) in [
            (v1.as_slice(), "v1"),
            (
                include_bytes!(
                    "../tests/fixtures/metadata-corpus/register-schemaless.metadata.json"
                )
                .as_slice(),
                "schemaless",
            ),
            (
                include_bytes!("../tests/fixtures/metadata-corpus/register-v3.metadata.json")
                    .as_slice(),
                "v3_missing_next_row_id",
            ),
            (
                include_bytes!(
                    "../tests/fixtures/metadata-corpus/commit-upgrade-to-v3.metadata.json"
                )
                .as_slice(),
                "v3_missing_next_row_id",
            ),
            (
                include_bytes!(
                    "../tests/fixtures/metadata-corpus/commit-empty-summary.metadata.json"
                )
                .as_slice(),
                "snapshot_missing_operation",
            ),
        ] {
            let local = decode_commit_metadata(bytes).unwrap();
            assert_eq!(requirement_metadata(&local, bytes).unwrap_err(), reason);
            let matching = UpdateRequirement::AssertTableUuid {
                uuid: *local.table_uuid.as_uuid(),
            };
            let stale = UpdateRequirement::AssertTableUuid { uuid: Uuid::nil() };
            assert!(
                validate_commit_requirements(&local, bytes, &[matching]).is_ok(),
                "{reason}"
            );
            assert!(
                validate_commit_requirements(&local, bytes, &[stale]).is_err(),
                "{reason}"
            );
        }
    }

    #[test]
    fn commit_requirements_classify_other_heads_written_by_arco() {
        let mut local = decode_commit_metadata(include_bytes!(
            "../tests/fixtures/metadata-corpus/create-unpartitioned.metadata.json"
        ))
        .unwrap();
        let update = serde_json::from_value(serde_json::json!({
            "action": "add-schema",
            "schema": {"schema-id": 1, "type": "struct", "fields": [
                {"id": 3, "name": "example", "required": false, "type": "unknown-type"}
            ]}
        }))
        .unwrap();
        apply_updates(&mut local, &[update]).unwrap();
        let bytes = serde_json::to_vec(&local).unwrap();
        let local = decode_commit_metadata(&bytes).unwrap();
        assert_eq!(
            requirement_metadata(&local, &bytes).unwrap_err(),
            "other_decode_rejection"
        );
        assert!(validate_commit_requirements(&local, &bytes, &[]).is_ok());
        let requirement = UpdateRequirement::AssertLastAssignedFieldId {
            last_assigned_field_id: 3,
        };
        assert!(validate_commit_requirements(&local, &bytes, &[requirement]).is_ok());
    }

    #[test]
    fn commit_requirements_keep_main_sentinel_conflict_on_upstream_readable_v2() {
        use serde_json::{Value, json};

        let mut raw: Value = serde_json::from_slice(include_bytes!(
            "../tests/fixtures/metadata-corpus/create-unpartitioned.metadata.json"
        ))
        .expect("frozen metadata");
        raw["current-snapshot-id"] = json!(-1);
        let bytes = serde_json::to_vec(&raw).expect("metadata bytes");
        let metadata = decode_commit_metadata(&bytes).expect("Arco metadata");
        assert_eq!(
            requirement_metadata(&metadata, &bytes).unwrap_err(),
            "snapshot_sentinel"
        );
        let upstream: iceberg::spec::TableMetadata =
            serde_json::from_slice(&bytes).expect("upstream reads the same metadata");
        TableRequirement::RefSnapshotIdMatch {
            r#ref: "main".to_string(),
            snapshot_id: None,
        }
        .check(Some(&upstream))
        .expect("upstream normalizes the sentinel to no current snapshot");

        let requirement = UpdateRequirement::AssertRefSnapshotId {
            ref_name: "main".to_string(),
            snapshot_id: None,
        };
        let error = validate_commit_requirements(&metadata, &bytes, &[requirement])
            .expect_err("Arco still compares against the stored sentinel");
        assert!(matches!(
            error,
            IcebergError::Conflict {
                message,
                error_type: "CommitFailedException",
            } if message == "Ref 'main' snapshot mismatch: expected None, found Some(-1)"
        ));
    }

    fn test_metadata() -> TableMetadata {
        TableMetadata {
            extra: serde_json::Map::new(),
            format_version: 2,
            table_uuid: TableUuid::new(
                Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").expect("valid uuid"),
            ),
            location: "gs://bucket/table".to_string(),
            last_sequence_number: 5,
            last_updated_ms: 1_234_567_890_000,
            last_column_id: 10,
            current_schema_id: 0,
            schemas: vec![],
            current_snapshot_id: Some(100),
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            properties: HashMap::new(),
            default_spec_id: 0,
            partition_specs: vec![],
            last_partition_id: 1000,
            refs: [(
                "main".to_string(),
                SnapshotRefMetadata {
                    extra: serde_json::Map::new(),
                    snapshot_id: 100,
                    ref_type: "branch".to_string(),
                },
            )]
            .into_iter()
            .collect(),
            default_sort_order_id: 0,
            sort_orders: vec![],
        }
    }

    fn schema_with_fields(schema_id: i32, field_ids: &[i32]) -> crate::types::Schema {
        serde_json::from_value(serde_json::json!({
            "schema-id": schema_id,
            "type": "struct",
            "fields": field_ids
                .iter()
                .map(|id| serde_json::json!({
                    "id": id,
                    "name": format!("c{id}"),
                    "required": false,
                    "type": "string"
                }))
                .collect::<Vec<_>>()
        }))
        .expect("schema json")
    }

    #[test]
    fn set_current_schema_last_added_selects_schema_added_in_same_commit() {
        let mut metadata = test_metadata();
        metadata.schemas = vec![schema_with_fields(0, &[1])];
        let updates = vec![
            TableUpdate::AddSchema {
                schema: schema_with_fields(1, &[1, 2]),
                last_column_id: Some(11),
            },
            TableUpdate::SetCurrentSchema { schema_id: -1 },
        ];

        apply_updates(&mut metadata, &updates).expect("apply");

        assert_eq!(metadata.current_schema_id, 1);
        assert_eq!(metadata.schemas.len(), 2);
        assert_eq!(metadata.last_column_id, 11);
    }

    #[test]
    fn set_current_schema_last_added_without_added_schema_is_rejected() {
        let mut metadata = test_metadata();
        metadata.schemas = vec![schema_with_fields(0, &[1])];
        let updates = vec![TableUpdate::SetCurrentSchema { schema_id: -1 }];

        let error = apply_updates(&mut metadata, &updates).expect_err("no schema added");

        assert!(
            error
                .to_string()
                .contains("no schema was added in this commit"),
            "{error}"
        );
        assert_eq!(metadata.current_schema_id, 0);
    }

    #[test]
    fn set_default_spec_and_sort_order_last_added_select_entries_added_in_same_commit() {
        let mut metadata = test_metadata();
        let spec: crate::types::PartitionSpec = serde_json::from_value(serde_json::json!({
            "spec-id": 3,
            "future-spec-field": [1, 2],
            "fields": [
                {"field-id": 1001, "source-id": 1, "name": "c1_bucket", "transform": "bucket[4]"}
            ]
        }))
        .expect("spec json");
        let sort_order: crate::types::SortOrder = serde_json::from_value(serde_json::json!({
            "order-id": 2,
            "future-order-field": {"enabled": true},
            "fields": [
                {"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}
            ]
        }))
        .expect("sort order json");
        let updates = vec![
            TableUpdate::AddPartitionSpec { spec },
            TableUpdate::SetDefaultSpec { spec_id: -1 },
            TableUpdate::AddSortOrder { sort_order },
            TableUpdate::SetDefaultSortOrder { sort_order_id: -1 },
        ];

        apply_updates(&mut metadata, &updates).expect("apply");

        assert_eq!(metadata.default_spec_id, 3);
        assert_eq!(metadata.default_sort_order_id, 2);
        assert_eq!(metadata.last_partition_id, 1001);
        let stored = serde_json::to_value(&metadata).expect("metadata json");
        assert_eq!(
            stored["partition-specs"][0]["future-spec-field"],
            serde_json::json!([1, 2])
        );
        assert_eq!(
            stored["sort-orders"][0]["future-order-field"],
            serde_json::json!({"enabled": true})
        );
    }

    #[test]
    fn set_default_spec_last_added_without_added_spec_is_rejected() {
        let mut metadata = test_metadata();
        let updates = vec![TableUpdate::SetDefaultSpec { spec_id: -1 }];

        let error = apply_updates(&mut metadata, &updates).expect_err("no spec added");

        assert!(
            error
                .to_string()
                .contains("no partition spec was added in this commit"),
            "{error}"
        );
    }

    #[test]
    fn test_validate_table_uuid_success() {
        let metadata = test_metadata();
        let requirements = vec![UpdateRequirement::AssertTableUuid {
            uuid: Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").expect("valid uuid"),
        }];
        assert!(validate_requirements(&metadata, &requirements).is_ok());
    }

    #[test]
    fn test_validate_table_uuid_failure() {
        let metadata = test_metadata();
        let requirements = vec![UpdateRequirement::AssertTableUuid {
            uuid: Uuid::new_v4(),
        }];
        assert!(validate_requirements(&metadata, &requirements).is_err());
    }

    #[test]
    fn test_validate_ref_snapshot_id_success() {
        let metadata = test_metadata();
        let requirements = vec![UpdateRequirement::AssertRefSnapshotId {
            ref_name: "main".to_string(),
            snapshot_id: Some(100),
        }];
        assert!(validate_requirements(&metadata, &requirements).is_ok());
    }

    #[test]
    fn test_validate_ref_snapshot_id_failure() {
        let metadata = test_metadata();
        let requirements = vec![UpdateRequirement::AssertRefSnapshotId {
            ref_name: "main".to_string(),
            snapshot_id: Some(999),
        }];
        assert!(validate_requirements(&metadata, &requirements).is_err());
    }

    #[test]
    fn test_validate_ref_snapshot_id_fallback_current_snapshot() {
        let mut metadata = test_metadata();
        metadata.refs.clear();
        metadata.current_snapshot_id = Some(100);
        let requirements = vec![UpdateRequirement::AssertRefSnapshotId {
            ref_name: "main".to_string(),
            snapshot_id: Some(100),
        }];
        assert!(validate_requirements(&metadata, &requirements).is_ok());
    }

    #[test]
    fn test_validate_missing_ref() {
        let metadata = test_metadata();
        let requirements = vec![UpdateRequirement::AssertRefSnapshotId {
            ref_name: "missing".to_string(),
            snapshot_id: None, // Expecting ref to not exist
        }];
        assert!(validate_requirements(&metadata, &requirements).is_ok());
    }

    #[test]
    fn test_validate_current_schema_id_success() {
        let metadata = test_metadata();
        let requirements = vec![UpdateRequirement::AssertCurrentSchemaId {
            current_schema_id: 0,
        }];
        assert!(validate_requirements(&metadata, &requirements).is_ok());
    }

    #[test]
    fn test_validate_current_schema_id_failure() {
        let metadata = test_metadata();
        let requirements = vec![UpdateRequirement::AssertCurrentSchemaId {
            current_schema_id: 5,
        }];
        assert!(validate_requirements(&metadata, &requirements).is_err());
    }

    #[test]
    fn test_validate_last_assigned_field_id_success() {
        let metadata = test_metadata();
        let requirements = vec![UpdateRequirement::AssertLastAssignedFieldId {
            last_assigned_field_id: 10,
        }];
        assert!(validate_requirements(&metadata, &requirements).is_ok());
    }

    #[test]
    fn test_validate_default_spec_id_success() {
        let metadata = test_metadata();
        let requirements = vec![UpdateRequirement::AssertDefaultSpecId { default_spec_id: 0 }];
        assert!(validate_requirements(&metadata, &requirements).is_ok());
    }

    #[test]
    fn test_validate_default_sort_order_id_success() {
        let metadata = test_metadata();
        let requirements = vec![UpdateRequirement::AssertDefaultSortOrderId {
            default_sort_order_id: 0,
        }];
        assert!(validate_requirements(&metadata, &requirements).is_ok());
    }

    #[test]
    fn test_validate_last_assigned_partition_id_success() {
        let metadata = test_metadata();
        let requirements = vec![UpdateRequirement::AssertLastAssignedPartitionId {
            last_assigned_partition_id: 1000,
        }];
        assert!(validate_requirements(&metadata, &requirements).is_ok());
    }

    #[test]
    fn test_validate_multiple_requirements() {
        let metadata = test_metadata();
        let requirements = vec![
            UpdateRequirement::AssertTableUuid {
                uuid: Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").expect("valid uuid"),
            },
            UpdateRequirement::AssertRefSnapshotId {
                ref_name: "main".to_string(),
                snapshot_id: Some(100),
            },
            UpdateRequirement::AssertCurrentSchemaId {
                current_schema_id: 0,
            },
        ];
        assert!(validate_requirements(&metadata, &requirements).is_ok());
    }

    #[test]
    fn test_validate_multiple_requirements_one_fails() {
        let metadata = test_metadata();
        let requirements = vec![
            UpdateRequirement::AssertTableUuid {
                uuid: Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").expect("valid uuid"),
            },
            UpdateRequirement::AssertRefSnapshotId {
                ref_name: "main".to_string(),
                snapshot_id: Some(999), // This one fails
            },
        ];
        assert!(validate_requirements(&metadata, &requirements).is_err());
    }

    #[test]
    fn test_names_attempt_for_key_matches_only_that_keys_attempt_locations() {
        let key_hash = IdempotencyMarker::hash_key("0190f5d0-0000-7000-8000-000000000001");
        let other_hash = IdempotencyMarker::hash_key("0190f5d0-0000-7000-8000-000000000002");
        let claimed =
            build_metadata_location("gs://bucket/table/", 7, &key_hash).expect("location");
        let taken_over =
            build_takeover_metadata_location("gs://bucket/table", 7, &key_hash, &ulid::Ulid::new())
                .expect("location");
        assert!(names_attempt_for_key(&claimed, &key_hash));
        assert!(names_attempt_for_key(&taken_over, &key_hash));
        assert!(!names_attempt_for_key(&claimed, &other_hash));
        assert!(!names_attempt_for_key(&taken_over, &other_hash));
        assert!(!names_attempt_for_key(&claimed, ""));
        for unrelated in [
            "gs://bucket/table/metadata/00000.metadata.json".to_string(),
            // A multi-table transaction's metadata file.
            format!(
                "gs://bucket/table/metadata/00007-{}-{}.metadata.json",
                ulid::Ulid::new(),
                Uuid::nil()
            ),
            format!("gs://bucket/table/metadata/7-{key_hash}0.metadata.json"),
            format!("gs://bucket/table/metadata/v7-{key_hash}.metadata.json"),
            format!("gs://bucket/table/metadata/7-{key_hash}.json"),
        ] {
            assert!(
                !names_attempt_for_key(&unrelated, &key_hash),
                "{unrelated} must not match"
            );
        }
    }

    #[test]
    fn test_logged_attempt_matches_only_exact_entries() {
        let key_hash = IdempotencyMarker::hash_key("0190f5d0-0000-7000-8000-000000000001");
        let claimed = build_metadata_location("gs://bucket/table", 7, &key_hash).expect("location");
        let mut metadata = test_metadata();
        metadata.metadata_log = vec![
            MetadataLogEntry {
                extra: serde_json::Map::new(),
                metadata_file: "gs://bucket/table/metadata/00000.metadata.json".to_string(),
                timestamp_ms: 1,
            },
            MetadataLogEntry {
                extra: serde_json::Map::new(),
                metadata_file: claimed.clone(),
                timestamp_ms: 2,
            },
        ];
        assert_eq!(
            logged_attempt(&metadata, &claimed, &key_hash),
            LoggedAttempt::Covered
        );
        let taken_over =
            build_takeover_metadata_location("gs://bucket/table", 7, &key_hash, &ulid::Ulid::new())
                .expect("location");
        for unlisted in [
            // Another attempt under the same key: same key hash, other file.
            taken_over,
            build_metadata_location("gs://bucket/table", 8, &key_hash).expect("location"),
            format!("{claimed}/"),
            claimed.to_uppercase(),
            "gs://bucket/table/metadata/00001.metadata.json".to_string(),
        ] {
            assert!(
                logged_attempt(&metadata, &unlisted, &key_hash) == LoggedAttempt::Unlisted,
                "{unlisted} must not match"
            );
        }
        metadata.metadata_log.clear();
        assert_eq!(
            logged_attempt(&metadata, &claimed, &key_hash),
            LoggedAttempt::Unlisted
        );
    }

    #[test]
    fn test_logged_attempt_counts_only_key_attempts_after_the_location() {
        let key_hash = IdempotencyMarker::hash_key("0190f5d0-0000-7000-8000-000000000001");
        let other_hash = IdempotencyMarker::hash_key("0190f5d0-0000-7000-8000-000000000002");
        let base = "gs://bucket/table/metadata/00000.metadata.json".to_string();
        let claimed = build_metadata_location("gs://bucket/table", 1, &key_hash).expect("location");
        let later =
            build_takeover_metadata_location("gs://bucket/table", 2, &key_hash, &ulid::Ulid::new())
                .expect("location");
        let other = build_metadata_location("gs://bucket/table", 2, &other_hash).expect("location");
        let with_log = |files: &[&String]| {
            let mut metadata = test_metadata();
            metadata.metadata_log = files
                .iter()
                .map(|file| MetadataLogEntry {
                    extra: serde_json::Map::new(),
                    metadata_file: (*file).clone(),
                    timestamp_ms: 0,
                })
                .collect();
            metadata
        };

        for (log, location, expected) in [
            (vec![&base, &later], &claimed, LoggedAttempt::Unlisted),
            (vec![&base, &claimed], &claimed, LoggedAttempt::Covered),
            // A commit under another key on top proves nothing about K.
            (
                vec![&base, &claimed, &other],
                &claimed,
                LoggedAttempt::Covered,
            ),
            (
                vec![&base, &claimed, &other, &later],
                &claimed,
                LoggedAttempt::CoveredByKeyAttempt,
            ),
            // An attempt under K before the location is not on top of it.
            (
                vec![&base, &claimed, &later],
                &later,
                LoggedAttempt::Covered,
            ),
        ] {
            assert_eq!(
                logged_attempt(&with_log(&log), location, &key_hash),
                expected,
                "{location} in {log:?}"
            );
        }
    }

    #[test]
    fn test_keeps_table_state_ignores_only_updated_at() {
        let loaded = IcebergTablePointer::new(
            Uuid::new_v4(),
            "gs://bucket/table/metadata/00000.metadata.json".to_string(),
        );
        let fenced = IcebergTablePointer {
            updated_at: loaded.updated_at + Duration::seconds(1),
            ..loaded.clone()
        };
        assert!(keeps_table_state(&loaded, &fenced));
        let committed = IcebergTablePointer {
            current_metadata_location: "gs://bucket/table/metadata/1-k.metadata.json".to_string(),
            previous_metadata_location: Some(loaded.current_metadata_location.clone()),
            ..fenced.clone()
        };
        assert!(!keeps_table_state(&loaded, &committed));
        let pending_cleared = IcebergTablePointer {
            version: 2,
            ..fenced
        };
        assert!(!keeps_table_state(&loaded, &pending_cleared));
    }
}
