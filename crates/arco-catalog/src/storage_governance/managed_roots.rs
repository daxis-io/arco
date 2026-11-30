//! Managed storage root metadata.

use arco_core::{ControlPlaneScope, ScopedStorage};
use chrono::Utc;

use crate::error::{CatalogError, Result};
use crate::idempotency::validate_uuidv7;
use crate::metastore::events::{
    LifecycleState, ManagedRootRecord, MetastoreEvent, MetastoreMutation,
};
use crate::metastore::ledger::MetastoreLedger;
use crate::metastore::publish::publish_storage_governance_projection;

use super::path_normalization::GovernedPath;

/// Governed managed storage root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedRoot {
    /// Stable root ID.
    pub root_id: String,
    /// Root name.
    pub name: String,
    /// Bound workspace ID.
    pub workspace_id: String,
    /// Canonical path authority.
    pub path: GovernedPath,
    /// Owner principal ID.
    pub owner: String,
    /// Lifecycle state.
    pub lifecycle_state: LifecycleState,
}

impl ManagedRoot {
    /// Creates an active managed root.
    ///
    /// # Errors
    ///
    /// Returns an error when the URL cannot be canonicalized.
    pub fn new(
        root_id: impl Into<String>,
        name: impl Into<String>,
        workspace_id: impl Into<String>,
        url: &str,
        owner: impl Into<String>,
    ) -> Result<Self> {
        Ok(Self {
            root_id: root_id.into(),
            name: name.into(),
            workspace_id: workspace_id.into(),
            path: GovernedPath::parse(url)?,
            owner: owner.into(),
            lifecycle_state: LifecycleState::Active,
        })
    }
}

/// Orders managed-root revocation after a deployment's accepted publications.
#[async_trait::async_trait]
pub trait ManagedRootRevocationGuard: Send + Sync + 'static {
    /// Closes publication admission and confirms accepted writes have drained.
    ///
    /// # Errors
    /// Returns a conflict while writes are draining or an error when their outcome is uncertain.
    async fn prepare_revocation(&self, storage: &ScopedStorage, root_id: &str) -> Result<()>;
}

/// Revokes a workspace's managed root after authorization by the caller.
///
/// # Errors
/// Returns an error for invalid or missing roots, unfinished publication, or an unconfirmed
/// catalog mutation. Retrying an authorized revoke recovers the existing tombstone.
pub async fn revoke_managed_root(
    storage: &ScopedStorage,
    root_id: &str,
    guard: Option<&dyn ManagedRootRevocationGuard>,
) -> Result<ManagedRootRecord> {
    validate_managed_root_id(root_id)?;
    publish_storage_governance_projection(storage).await?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let (mut metastore, sequence) = ledger.governance_mutation_view().await?;
    let mut record = metastore
        .managed_roots
        .remove(root_id)
        .filter(|record| record.workspace_id == storage.workspace_id())
        .ok_or_else(|| CatalogError::RequestFailed {
            http_status: 404,
            message: "managed_root_not_found".into(),
        })?;
    if record.lifecycle_state != LifecycleState::Deleted {
        if let Some(guard) = guard {
            guard.prepare_revocation(storage, root_id).await?;
        }
        record.lifecycle_state = LifecycleState::Deleted;
        record.updated_at_ms = Utc::now().timestamp_millis();
        write_managed_root(storage, sequence, &record).await?;
    }
    Ok(record)
}

/// Validates the stable identifier accepted by managed-root admin operations.
///
/// # Errors
/// Returns a validation error unless the identifier is a canonical `UUIDv7`.
pub fn validate_managed_root_id(root_id: &str) -> Result<()> {
    validate_uuidv7(root_id)
        .map(|_| ())
        .map_err(|_| CatalogError::Validation {
            message: "managed root ID must be a canonical UUIDv7".into(),
        })
}

/// Appends a validated managed-root record and publishes its governance projection.
///
/// # Errors
/// Returns an error on scope mismatch, sequence contention, or publication failure.
pub async fn write_managed_root(
    storage: &ScopedStorage,
    sequence: u64,
    record: &ManagedRootRecord,
) -> Result<()> {
    let scope = ControlPlaneScope::workspace_alias(storage.tenant_id(), storage.workspace_id())?;
    let event = MetastoreEvent::new_scoped(
        &scope,
        ulid::Ulid::new().to_string(),
        sequence,
        MetastoreMutation::ManagedRootUpserted(record.clone()),
    );
    MetastoreLedger::new(storage.clone())?
        .append_event(&event)
        .await
        .map_err(|error| match error {
            CatalogError::PreconditionFailed { message } => CatalogError::CasFailed { message },
            error => error,
        })?;
    publish_storage_governance_projection(storage).await
}
