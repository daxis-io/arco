//! Deployment-owned catalog allocation, retained in an independent backend.
//!
//! The operator must fence all writers while provisioning or enrolling a root.
//! Runtime clients receive only the checked backend; provider credentials must
//! independently deny them writes to the registry and local identity claim.

use std::{
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};

use arco_core::storage::{ClassifiedBytes, ListPage, ObjectMeta, PutPreparation, StorageBackend};
use arco_core::{
    CatalogPaths, ControlPlaneScope, Error, Result, ScopedStorage, WritePrecondition, WriteResult,
};
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Tier1Writer;

/// Scope-relative allocation record in the independent registry backend.
pub const ALLOCATION_RECORD: &str = "admin/catalog-storage-allocation.json";
/// Scope-relative claim in the catalog backend, owned by the provisioner.
pub const IDENTITY_CLAIM: &str = "manifests/storage-identity.json";
/// Maximum size of an allocation record or identity claim.
pub const MAX_RECORD_BYTES: usize = 4096;
// Inspect this authority even when the optional indexed reader is disabled.
const INDEXED_HEAD: &str = "indexed/head";
const RESTORED_WORKSPACE_VERSION: u32 = 4;
const ADVANCE_CAS_ATTEMPTS: usize = 3;

/// One explicit operation, retained unchanged across retries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogAllocation {
    /// Tenant owning the catalog.
    pub tenant: String,
    /// Workspace compatibility root owning the catalog.
    pub workspace: String,
    /// Exact configured catalog bucket reference; never inferred from storage.
    pub storage_bucket: String,
    /// Non-recycled allocation and provisioning operation identity.
    pub operation_id: Uuid,
    /// Enroll existing validated state instead of provisioning an unused root.
    pub adopt_existing: bool,
}

// Preserve the exact v1 workspace allocation encoding; v2 binds a metastore
// independently of the workspace context that requested provisioning.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum AllocationIdentity {
    Workspace(CatalogAllocation),
    Metastore {
        tenant: String,
        metastore: String,
        storage_bucket: String,
        operation_id: Uuid,
    },
}

impl AllocationIdentity {
    const fn version(&self) -> u32 {
        match self {
            Self::Workspace(_) => 1,
            Self::Metastore { .. } => 2,
        }
    }

    #[cfg(feature = "experimental-indexed-capture")]
    const fn operation_id(&self) -> Uuid {
        match self {
            Self::Workspace(allocation) => allocation.operation_id,
            Self::Metastore { operation_id, .. } => *operation_id,
        }
    }

    fn adopt_existing(&self) -> bool {
        matches!(self, Self::Workspace(allocation) if allocation.adopt_existing)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum AllocationLayout {
    IndexedFramedV3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorizationStamp {
    generation: std::num::NonZeroU64,
    restore_operation_id: Uuid,
}

impl AuthorizationStamp {
    fn deserialize_present<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Option<Self>, D::Error> {
        Self::deserialize(deserializer).map(Some)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u32,
    allocation: AllocationIdentity,
    ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    layout: Option<AllocationLayout>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "AuthorizationStamp::deserialize_present"
    )]
    authorization: Option<AuthorizationStamp>,
}

impl Record {
    fn claim_version(&self) -> u32 {
        if self.layout.is_some() {
            3
        } else {
            self.allocation.version()
        }
    }
}

fn refusal() -> Error {
    Error::storage("catalog allocation requires recovery; refusing storage access")
}

// Offline provisioning and startup retain a source chain for operator diagnosis.
// Live checked-backend operations keep their existing refusal behavior.
fn failure(stage: &str, source: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::storage_with_source(
        format!("catalog allocation requires recovery during {stage}; refusing storage access"),
        source,
    )
}

fn encode(record: &Record) -> Result<Bytes> {
    let bytes = serde_json::to_vec(record).map_err(|_| refusal())?;
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(refusal());
    }
    Ok(Bytes::from(bytes))
}

fn decode(bytes: &[u8]) -> Result<Record> {
    if bytes.is_empty() || bytes.len() > MAX_RECORD_BYTES {
        return Err(refusal());
    }
    let record: Record = serde_json::from_slice(bytes).map_err(|_| refusal())?;
    match record.authorization {
        Some(stamp)
            if record.version == RESTORED_WORKSPACE_VERSION
                && record.ready
                && record.layout.is_none()
                && matches!(record.allocation, AllocationIdentity::Workspace(_))
                && !stamp.restore_operation_id.is_nil() =>
        {
            verify_wire(bytes, &record)?;
        }
        None if record.version == record.claim_version()
            && (record.layout.is_none()
                || (cfg!(feature = "experimental-indexed-capture")
                    && matches!(record.allocation, AllocationIdentity::Metastore { .. }))) => {}
        _ => return Err(refusal()),
    }
    Ok(record)
}

fn verify_wire(bytes: &[u8], record: &Record) -> Result<()> {
    let wire: serde_json::Value = serde_json::from_slice(bytes).map_err(|_| refusal())?;
    if wire != serde_json::to_value(record).map_err(|_| refusal())? {
        return Err(refusal());
    }
    Ok(())
}

/// Verifies a ready workspace allocation and its matching local identity claim.
///
/// Metastore library records are not deployment evidence for this workspace verifier.
/// The returned value identifies the allocation only and cannot authorize saved answers.
///
/// The caller must obtain both bodies from the configured authority buckets
/// and verify that the returned allocation matches its expected scope and operation.
///
/// # Errors
///
/// Rejects unsupported, malformed, nonmatching, or pending evidence.
pub fn verify_ready_claim(allocation: &[u8], claim: &[u8]) -> Result<CatalogAllocation> {
    let ready = decode(allocation)?;
    let claimed = decode(claim)?;
    let AllocationIdentity::Workspace(workspace) = &ready.allocation else {
        return Err(refusal());
    };
    if !ready.ready || !matches_claim(&ready, &claimed) || workspace.operation_id.is_nil() {
        return Err(refusal());
    }

    // The producer binds the exact operation ID spelling, as well as the bucket reference.
    verify_wire(allocation, &ready)?;
    verify_wire(claim, &claimed)?;
    Ok(workspace.clone())
}

fn matches_claim(ready: &Record, claim: &Record) -> bool {
    !claim.ready
        && claim.version == ready.claim_version()
        && claim.allocation == ready.allocation
        && claim.layout == ready.layout
        && claim.authorization.is_none()
}

async fn read(storage: &ScopedStorage, path: &str) -> Result<(Record, String)> {
    // Snapshot-capable adapters (including S3) bind bytes and version in one
    // response. Keep every check fresh without three serial requests per record.
    let (bytes, meta) = match storage.get_bounded_with_meta(path, MAX_RECORD_BYTES).await {
        Ok(snapshot) => snapshot,
        Err(Error::UnsupportedOperation {
            operation: "get_bounded_with_meta",
        }) => {
            // Preserve compatibility for adapters without snapshot reads. A
            // permission, transport, or size error must never select this path.
            let meta = storage.head_raw(path).await?.ok_or_else(refusal)?;
            if meta.size == 0 || meta.size > MAX_RECORD_BYTES as u64 {
                return Err(refusal());
            }
            let bytes = storage.get_range(path, 0..meta.size).await?;
            let after = storage.head_raw(path).await?.ok_or_else(refusal)?;
            if after.version != meta.version {
                return Err(refusal());
            }
            (bytes, meta)
        }
        // Missing authority evidence is not absence of the caller's data object.
        Err(Error::NotFound(_)) => return Err(refusal()),
        Err(error) => return Err(error),
    };
    if meta.size == 0 || meta.size > MAX_RECORD_BYTES as u64 || bytes.len() as u64 != meta.size {
        return Err(refusal());
    }
    Ok((decode(&bytes)?, meta.version))
}

/// A provisioner bound to separate registry and catalog clients for one scope.
///
/// Separate handles cannot prove independent physical storage. The deployment
/// must retain the registry outside the catalog's failure boundary and restrict
/// registry writes to this offline owner. This type never replaces an allocation.
pub struct CatalogStorageProvisioner {
    registry: ScopedStorage,
    catalog: ScopedStorage,
    allocation: AllocationIdentity,
    layout: Option<AllocationLayout>,
    #[cfg(feature = "experimental-indexed-capture")]
    verifier: std::sync::OnceLock<arco_indexed_state::Authority>,
}

impl CatalogStorageProvisioner {
    /// Binds an explicit allocation to operator-configured storage clients.
    ///
    /// # Errors
    /// Rejects invalid scope, empty bucket, nil operation ID, or identical handles.
    pub fn new(
        registry: Arc<dyn StorageBackend>,
        catalog: Arc<dyn StorageBackend>,
        allocation: CatalogAllocation,
    ) -> Result<Self> {
        if Arc::ptr_eq(&registry, &catalog)
            || allocation.storage_bucket.trim().is_empty()
            || allocation.operation_id.is_nil()
        {
            return Err(refusal());
        }
        let registry = ScopedStorage::new(registry, &allocation.tenant, &allocation.workspace)?;
        let catalog = ScopedStorage::new(catalog, &allocation.tenant, &allocation.workspace)?;
        Ok(Self {
            registry,
            catalog,
            allocation: AllocationIdentity::Workspace(allocation),
            layout: None,
            #[cfg(feature = "experimental-indexed-capture")]
            verifier: std::sync::OnceLock::new(),
        })
    }

    /// Binds a fresh catalog allocation to the exact tenant/metastore root.
    ///
    /// The workspace in `scope` is request context, not allocation identity.
    /// Retry with the same bucket and non-recycled operation ID. Existing roots
    /// cannot be adopted through this entry point. Uses the existing Tier-1
    /// bootstrap; indexed layout selection remains a separate admission gate.
    /// Version-2 records fail closed in workspace-only readers.
    ///
    /// # Errors
    /// Rejects empty buckets, nil operation IDs or identical storage handles.
    pub fn new_metastore(
        registry: Arc<dyn StorageBackend>,
        catalog: Arc<dyn StorageBackend>,
        scope: &ControlPlaneScope,
        storage_bucket: impl Into<String>,
        operation_id: Uuid,
    ) -> Result<Self> {
        let storage_bucket = storage_bucket.into();
        if Arc::ptr_eq(&registry, &catalog)
            || storage_bucket.trim().is_empty()
            || operation_id.is_nil()
        {
            return Err(refusal());
        }
        Ok(Self {
            registry: ScopedStorage::new_metastore_scoped(registry, scope)?,
            catalog: ScopedStorage::new_metastore_scoped(catalog, scope)?,
            allocation: AllocationIdentity::Metastore {
                tenant: scope.tenant_id().into(),
                metastore: scope.metastore_id().into(),
                storage_bucket,
                operation_id,
            },
            layout: None,
            #[cfg(feature = "experimental-indexed-capture")]
            verifier: std::sync::OnceLock::new(),
        })
    }

    /// Reserves a fresh metastore for the opt-in framed indexed journal layout.
    /// Uses the same fenced allocation owner and operation identity as enrollment.
    /// This supplies a checked raw backend, not production catalog dispatch or tokens.
    ///
    /// # Errors
    /// Rejects invalid allocation arguments; provisioning rejects existing state.
    #[cfg(feature = "experimental-indexed-capture")]
    pub fn new_indexed_metastore(
        registry: Arc<dyn StorageBackend>,
        catalog: Arc<dyn StorageBackend>,
        scope: &ControlPlaneScope,
        storage_bucket: impl Into<String>,
        operation_id: Uuid,
    ) -> Result<Self> {
        let mut owner =
            Self::new_metastore(registry, catalog, scope, storage_bucket, operation_id)?;
        owner.layout = Some(AllocationLayout::IndexedFramedV3);
        Ok(owner)
    }

    /// Identity that every indexed HEAD of this allocation must name. The record has
    /// no incarnation, because storage replacement is not supported yet.
    #[cfg(feature = "experimental-indexed-capture")]
    const fn indexed_allocation(&self) -> arco_indexed_state::Allocation {
        arco_indexed_state::Allocation::new(
            self.allocation.operation_id(),
            arco_indexed_state::FIRST_INCARNATION,
        )
    }

    #[cfg(feature = "experimental-indexed-capture")]
    fn indexed_authority(&self) -> &arco_indexed_state::Authority {
        self.verifier.get_or_init(|| {
            arco_indexed_state::Authority::new(self.catalog.clone(), self.indexed_allocation())
        })
    }

    /// Records every permission advance at the physical HEAD read, before
    /// checking any packed history. The callback only records a position and
    /// must not read storage or reenter the provisioner.
    ///
    /// # Errors
    /// Refuses a non-indexed allocation or an already used verifier.
    #[cfg(feature = "experimental-indexed-capture")]
    pub fn observe_indexed_permissions(
        &self,
        observe: impl Fn(&crate::metastore::ledger::MetastoreLedgerWatermark) -> bool
        + Send
        + Sync
        + 'static,
    ) -> Result<()> {
        if self.layout != Some(AllocationLayout::IndexedFramedV3) {
            return Err(refusal());
        }
        self.indexed_authority()
            .observe_permission_reads(move |position| {
                observe(&crate::metastore::ledger::MetastoreLedgerWatermark {
                    sequence: position.sequence,
                    event_id: position.event_id.clone(),
                })
            })
            .map_err(|error| Error::storage(error.to_string()))
    }

    async fn verify_indexed_layout(&self) -> Result<()> {
        let control_head =
            crate::state_store::control_mvp::ControlMvpPaths::new("catalog").current_pointer();
        let (root, bootstrap, control) = tokio::join!(
            self.catalog.head_raw(CatalogPaths::ROOT_MANIFEST),
            self.catalog.head_raw(CatalogPaths::BOOTSTRAP),
            self.catalog.head_raw(&control_head),
        );
        if root?.is_some() || bootstrap?.is_some() || control?.is_some() {
            return Err(refusal());
        }
        Ok(())
    }

    async fn verify_indexed_head(&self, max_bytes: usize) -> Result<IndexedHeadSnapshot> {
        self.verify_indexed_layout().await?;
        self.read_verified_indexed_head(max_bytes).await
    }

    #[cfg(feature = "experimental-indexed-capture")]
    async fn read_verified_indexed_head(&self, max_bytes: usize) -> Result<IndexedHeadSnapshot> {
        // The physical check bypasses cached pages but remembers every observed HEAD.
        let verified = self
            .indexed_authority()
            .verified_head_with_root_location(max_bytes)
            .await
            .map_err(|e| Error::storage(e.to_string()))?;
        Ok(IndexedHeadSnapshot {
            snapshot: (verified.bytes, verified.meta),
            inline_root: verified.root_inline,
        })
    }

    #[cfg(not(feature = "experimental-indexed-capture"))]
    #[allow(clippy::unused_self)]
    fn read_verified_indexed_head(
        &self,
        _max_bytes: usize,
    ) -> std::future::Ready<Result<IndexedHeadSnapshot>> {
        std::future::ready(Err(refusal()))
    }

    #[cfg(feature = "experimental-indexed-capture")]
    fn check_proposed_indexed_head(&self, bytes: &Bytes) -> Result<()> {
        self.indexed_authority()
            .check_proposed_head(bytes)
            .map_err(|e| Error::storage(e.to_string()))
    }

    #[cfg(not(feature = "experimental-indexed-capture"))]
    #[allow(clippy::unused_self)]
    fn check_proposed_indexed_head(&self, _bytes: &Bytes) -> Result<()> {
        Err(refusal())
    }

    /// Provisions or enrolls one root under the deployment's exclusive fence.
    ///
    /// The caller must close serving, maintenance, and restore writers before
    /// this operation. Retry with the same allocation after uncertain outcomes.
    /// A ready allocation is validated, never reinitialized.
    ///
    /// # Errors
    /// Refuses conflicting operations, incomplete enrollment, or missing ready state.
    // Keep the ordered, resumable enrollment protocol together; stage context
    // accounts for much of the length without adding storage operations.
    #[allow(clippy::too_many_lines)]
    pub async fn provision(&self) -> Result<()> {
        let pending = Record {
            version: if self.layout.is_some() {
                3
            } else {
                self.allocation.version()
            },
            allocation: self.allocation.clone(),
            ready: false,
            layout: self.layout,
            authorization: None,
        };
        if self
            .registry
            .head_raw(ALLOCATION_RECORD)
            .await
            .map_err(|error| failure("inspect_allocation", error))?
            .is_none()
        {
            if self
                .catalog
                .head_raw(IDENTITY_CLAIM)
                .await
                .map_err(|error| failure("inspect_identity_claim", error))?
                .is_some()
            {
                return Err(failure(
                    "inspect_identity_claim",
                    Error::storage("claim exists without an allocation"),
                ));
            }
            if self.allocation.adopt_existing() {
                Tier1Writer::new(self.catalog.clone())
                    .read_manifest()
                    .await
                    .map_err(|error| failure("validate_existing_catalog", error))?;
            } else if self
                .catalog
                .head_raw(CatalogPaths::ROOT_MANIFEST)
                .await
                .map_err(|error| failure("inspect_catalog_root", error))?
                .is_some()
                || self
                    .catalog
                    .head_raw(CatalogPaths::BOOTSTRAP)
                    .await
                    .map_err(|error| failure("inspect_catalog_bootstrap", error))?
                    .is_some()
            {
                return Err(failure(
                    "inspect_unused_catalog",
                    Error::storage("catalog state already exists"),
                ));
            }
            if self.catalog.head_raw(INDEXED_HEAD).await?.is_some() {
                return Err(failure("inspect_unused_indexed_root", refusal()));
            }
            if self.layout.is_some()
                && self
                    .catalog
                    .head_raw(
                        &crate::state_store::control_mvp::ControlMvpPaths::new("catalog")
                            .current_pointer(),
                    )
                    .await?
                    .is_some()
            {
                return Err(failure("inspect_unused_control_root", refusal()));
            }
            self.registry
                .put_raw(
                    ALLOCATION_RECORD,
                    encode(&pending).map_err(|error| failure("reserve_allocation", error))?,
                    WritePrecondition::DoesNotExist,
                )
                .await
                .map_err(|error| failure("reserve_allocation", error))?;
        }
        let (record, version) = read(&self.registry, ALLOCATION_RECORD)
            .await
            .map_err(|error| failure("read_allocation", error))?;
        if record.allocation != self.allocation || record.layout != self.layout {
            return Err(failure(
                "validate_allocation",
                Error::storage("allocation differs from the configured operation"),
            ));
        }
        if record.ready {
            return self.validate_ready(&record).await;
        }
        // A pending adoption never grants permission to recreate the original history.
        if self.allocation.adopt_existing() {
            Tier1Writer::new(self.catalog.clone())
                .read_manifest()
                .await
                .map_err(|error| failure("validate_pending_adoption", error))?;
        }
        // The claim binds the operation, not completion; only the external record opens serving.
        self.catalog
            .put_raw(
                IDENTITY_CLAIM,
                encode(&pending).map_err(|error| failure("write_identity_claim", error))?,
                WritePrecondition::DoesNotExist,
            )
            .await
            .map_err(|error| failure("write_identity_claim", error))?;
        let (claim, _) = read(&self.catalog, IDENTITY_CLAIM)
            .await
            .map_err(|error| failure("read_identity_claim", error))?;
        if claim != pending {
            return Err(failure(
                "validate_identity_claim",
                Error::storage("claim differs from the pending allocation"),
            ));
        }
        if self.layout.is_some() {
            #[cfg(feature = "experimental-indexed-capture")]
            if self
                .catalog
                .head_raw(arco_indexed_state::HEAD)
                .await?
                .is_none()
            {
                self.indexed_authority()
                    .initialize_empty()
                    .await
                    .map_err(|e| {
                        failure("initialize_indexed_catalog", Error::storage(e.to_string()))
                    })?;
            }
            // A HEAD that was already here belongs to this claim only if it names
            // this allocation. Another one in the same scope is left untouched.
            self.verify_indexed_head(usize::MAX)
                .await
                .map_err(|error| failure("validate_pending_indexed_head", error))?;
        } else {
            Tier1Writer::new(self.catalog.clone())
                .initialize()
                .await
                .map_err(|error| failure("initialize_catalog", error))?;
        }
        let ready = Record {
            ready: true,
            ..pending
        };
        match self
            .registry
            .put_raw(
                ALLOCATION_RECORD,
                encode(&ready).map_err(|error| failure("publish_ready_allocation", error))?,
                WritePrecondition::MatchesVersion(version),
            )
            .await
            .map_err(|error| failure("publish_ready_allocation", error))?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => {
                let (current, _) = read(&self.registry, ALLOCATION_RECORD)
                    .await
                    .map_err(|error| failure("reconcile_ready_allocation", error))?;
                if current != ready {
                    return Err(failure(
                        "reconcile_ready_allocation",
                        Error::storage("allocation does not match the completed operation"),
                    ));
                }
                self.validate_ready(&current).await
            }
        }
    }

    /// Confirms an authorization generation advance for a restored workspace allocation.
    ///
    /// Drain serving and writers before restoring. Already-authorized storage calls
    /// must settle or become impossible to complete. Keep the independent registry
    /// outside the restore. The caller selects and validates the recovery point.
    /// This checks the original claim, bootstrap and manifests.
    /// An unstamped workspace record uses predecessor zero for its first advance
    /// and provides no retained-answer authority. Retry with the same UUID and
    /// predecessor while fenced, and reopen only after confirmation. Use a fresh
    /// UUID and the explicit current predecessor for each new physical restore.
    ///
    /// # Errors
    /// Refuses invalid, unsupported, stale, superseded or unconfirmed advances.
    pub async fn advance_authorization(
        &self,
        restore_operation_id: Uuid,
        from_generation: u64,
    ) -> Result<u64> {
        let generation = from_generation
            .checked_add(1)
            .and_then(std::num::NonZeroU64::new)
            .filter(|_| {
                !restore_operation_id.is_nil()
                    && matches!(self.allocation, AllocationIdentity::Workspace(_))
            })
            .ok_or_else(refusal)?;
        let predecessor = read(&self.registry, ALLOCATION_RECORD)
            .await
            .map_err(|error| failure("read_restore_allocation", error))?;
        self.validate_ready(&predecessor.0).await?;

        let successor = Record {
            version: RESTORED_WORKSPACE_VERSION,
            authorization: Some(AuthorizationStamp {
                generation,
                restore_operation_id,
            }),
            ..predecessor.0.clone()
        };
        let bytes = encode(&successor)?;
        let mut write_error = None;
        for attempt in 0..=ADVANCE_CAS_ATTEMPTS {
            let (current, version) = read(&self.registry, ALLOCATION_RECORD)
                .await
                .map_err(|error| failure("reconcile_restore_advance", error))?;
            if version.is_empty() {
                return Err(refusal());
            }
            if current == successor {
                return Ok(generation.get());
            }
            if current != predecessor.0
                || version != predecessor.1
                || current
                    .authorization
                    .map_or(0, |stamp| stamp.generation.get())
                    != from_generation
                || current
                    .authorization
                    .is_some_and(|stamp| stamp.restore_operation_id == restore_operation_id)
            {
                return Err(failure(
                    "reconcile_restore_advance",
                    Error::storage("authorization predecessor or restore operation differs"),
                ));
            }
            if attempt == ADVANCE_CAS_ATTEMPTS {
                break;
            }

            // Even a conflict with an unchanged version may have a write in flight.
            write_error = self
                .registry
                .put_raw(
                    ALLOCATION_RECORD,
                    bytes.clone(),
                    WritePrecondition::MatchesVersion(version),
                )
                .await
                .err();
        }
        Err(failure(
            "reconcile_restore_advance",
            write_error
                .unwrap_or_else(|| Error::storage("authorization advance remains unconfirmed")),
        ))
    }

    async fn validate_ready(&self, record: &Record) -> Result<()> {
        if !record.ready || record.allocation != self.allocation || record.layout != self.layout {
            return Err(failure(
                "validate_ready_allocation",
                Error::storage("allocation is pending or differs from the configured operation"),
            ));
        }
        let (claim, _) = read(&self.catalog, IDENTITY_CLAIM)
            .await
            .map_err(|error| failure("read_ready_identity_claim", error))?;
        if !matches_claim(record, &claim) {
            return Err(failure(
                "validate_ready_identity_claim",
                Error::storage("claim differs from the ready allocation"),
            ));
        }
        if self.layout.is_some() {
            return self.verify_indexed_head(usize::MAX).await.map(|_| ());
        }
        if self
            .catalog
            .get_range(CatalogPaths::BOOTSTRAP, 0..32)
            .await
            .map_err(|error| failure("read_ready_bootstrap", error))?
            .as_ref()
            != b"\"initialized\""
        {
            return Err(failure(
                "validate_ready_bootstrap",
                Error::storage("catalog bootstrap is not initialized"),
            ));
        }
        Tier1Writer::new(self.catalog.clone())
            .read_manifest()
            .await
            .map_err(|error| failure("validate_ready_catalog", error))?;
        Ok(())
    }

    /// Opens an allocated root without granting runtime allocation authority.
    ///
    /// Each backend operation rechecks the external record and local claim.
    /// The returned backend accepts only this exact authority root's fully scoped keys.
    /// Keep raw operator clients out of the serving process.
    ///
    /// # Errors
    /// Refuses missing, pending, conflicting, or incomplete allocation state.
    pub async fn open(self) -> Result<Arc<dyn StorageBackend>> {
        Ok(Arc::new(self.open_checked().await?))
    }

    async fn open_checked(self) -> Result<CheckedCatalogBackend> {
        let (record, _) = read(&self.registry, ALLOCATION_RECORD)
            .await
            .map_err(|error| failure("read_ready_allocation", error))?;
        self.validate_ready(&record).await?;
        Ok(CheckedCatalogBackend {
            owner: self,
            expected: record,
            verified_inline_head: None,
            #[cfg(feature = "experimental-indexed-capture")]
            defer_catalog_roots: false,
        })
    }

    /// Opens the experimental schema command on a ready indexed allocation.
    ///
    /// The embedder supplies trusted caller identity and a fresh metastore
    /// authorizer for every attempt. This opens no HTTP routes.
    ///
    /// # Errors
    /// Rejects legacy, pending, mixed or unavailable allocations.
    #[cfg(feature = "experimental-indexed-capture")]
    pub async fn open_indexed_schema_writer(
        self,
    ) -> crate::Result<crate::catalog_authority::IndexedSchemaWriter> {
        let allocation = self.indexed_allocation();
        let (_, storage, reads) = self.open_indexed_root(false).await?;
        Ok(crate::catalog_authority::IndexedSchemaWriter::new(
            storage,
            Some(reads),
            allocation,
        ))
    }

    /// Opens the experimental catalog commands on a ready indexed allocation.
    ///
    /// The embedder supplies trusted caller identity and a fresh metastore
    /// authorizer for every attempt.
    ///
    /// # Errors
    /// Rejects legacy, pending, mixed or unavailable allocations.
    #[cfg(feature = "experimental-indexed-capture")]
    pub async fn open_indexed_catalog(
        self,
    ) -> crate::Result<crate::catalog_authority::IndexedCatalog> {
        let allocation = self.indexed_allocation();
        let data = Arc::clone(self.catalog.backend());
        let (scope, storage, reads) = self.open_indexed_root(true).await?;
        // The only ledger whose position HEAD may name is in the same bucket.
        let workspace = ScopedStorage::new(data, scope.tenant_id(), scope.workspace_id())?;
        let ledger =
            crate::metastore::ledger::MetastoreLedger::new(workspace)?.published_by_caller();
        Ok(crate::catalog_authority::IndexedCatalog::new(
            scope, storage, reads, allocation, ledger,
        ))
    }

    #[cfg(feature = "experimental-indexed-capture")]
    async fn open_indexed_root(
        self,
        defer_catalog_roots: bool,
    ) -> crate::Result<(ControlPlaneScope, ScopedStorage, IndexedReads)> {
        let AllocationIdentity::Metastore {
            tenant, metastore, ..
        } = &self.allocation
        else {
            return Err(refusal().into());
        };
        if self.layout != Some(AllocationLayout::IndexedFramedV3) {
            return Err(refusal().into());
        }
        let scope = ControlPlaneScope::new(tenant, self.catalog.workspace_id(), metastore)?;
        let mut checked = self.open_checked().await?;
        checked.verified_inline_head = Some(Mutex::default());
        checked.defer_catalog_roots = defer_catalog_roots;
        // These handles never escape the command adapters. Their HEAD reads
        // always witness the selection. The adapter checks the external binding
        // once per attempt and all writes still have independent preflight.
        let checked = Arc::new(checked);
        let reads = IndexedReads {
            pages: arco_core::ScopedAuthorityStore::new(checked.owner.catalog.clone().into()),
            checked: checked.clone(),
        };
        let storage = ScopedStorage::new_metastore_scoped(checked, &scope)?;
        Ok((scope, storage, reads))
    }
}

/// Private to the two command adapters. No process-wide admission cache.
#[cfg(feature = "experimental-indexed-capture")]
#[derive(Clone)]
pub(crate) struct IndexedReads {
    pub(crate) pages: arco_core::ScopedAuthorityStore,
    checked: Arc<CheckedCatalogBackend>,
}

#[cfg(feature = "experimental-indexed-capture")]
impl IndexedReads {
    pub(crate) async fn binding(&self) -> Result<()> {
        let checked = &self.checked;
        let (record, claim) = tokio::join!(
            read(&checked.owner.registry, ALLOCATION_RECORD),
            read(&checked.owner.catalog, IDENTITY_CLAIM),
        );
        let (record, _) = record?;
        if record != checked.expected
            || claim?.0
                != (Record {
                    ready: false,
                    ..record
                })
        {
            return Err(refusal());
        }
        Ok(())
    }

    pub(crate) async fn layout(&self) -> Result<()> {
        self.checked.owner.verify_indexed_layout().await
    }

    pub(crate) async fn validate(&self) -> Result<()> {
        let (binding, layout) = tokio::join!(self.binding(), self.layout());
        binding?;
        layout
    }
}

struct IndexedHeadSnapshot {
    snapshot: (Bytes, ObjectMeta),
    inline_root: bool,
}

struct CheckedCatalogBackend {
    owner: CatalogStorageProvisioner,
    expected: Record,
    // A bounded optimization for the schema writer. General checked clients
    // retain full HEAD verification before every storage operation.
    verified_inline_head: Option<Mutex<Option<String>>>,
    // Only the catalog command adapter authenticates packed roots after
    // metastore-level authorization. All mutation checks remain eager.
    #[cfg(feature = "experimental-indexed-capture")]
    defer_catalog_roots: bool,
}

impl CheckedCatalogBackend {
    /// Path inside the root. A listing prefix may end with a separator.
    fn relative<'a>(&self, path: &'a str) -> Result<&'a str> {
        path.strip_prefix(self.owner.catalog.scope().prefix().as_str())
            .and_then(|path| path.strip_prefix('/'))
            .filter(|path| !path.split('/').any(|part| part == "." || part == ".."))
            .ok_or_else(refusal)
    }

    /// Path of one object inside the root. Object stores drop empty segments, so a
    /// path with one would name an object that the rules below do not recognize.
    fn object<'a>(&self, path: &'a str) -> Result<&'a str> {
        self.relative(path)
            .ok()
            .filter(|path| !path.split('/').any(str::is_empty))
            .ok_or_else(refusal)
    }

    /// Admits an operation that does not return what the check verified.
    ///
    /// The indexed HEAD is refused here, because it could be another one by the time
    /// of the operation. It is read as a verified snapshot with
    /// `get_bounded_with_meta` and changed only from an exact verified version.
    async fn check(&self, path: &str, mutation: bool) -> Result<()> {
        let relative = self.object(path)?;
        if self.is_indexed_head(relative) {
            return Err(refusal());
        }
        self.check_with_head_snapshot(relative, mutation, None, None)
            .await
            .map(|_| ())
    }

    async fn check_listing(&self, prefix: &str) -> Result<()> {
        self.check_with_head_snapshot(self.relative(prefix)?, false, None, None)
            .await
            .map(|_| ())
    }

    /// Whether `path` is the indexed HEAD of the metastore whose permission ledger
    /// this workspace root has. It is the only key outside the root that a client may
    /// ask about, and only with `head`: before each change the ledger must know whether
    /// that metastore has an indexed root (`MetastoreLedger::require_publication`).
    fn is_paired_indexed_head(&self, path: &str) -> Result<bool> {
        let AllocationIdentity::Workspace(allocation) = &self.owner.allocation else {
            return Ok(false);
        };
        let scope = ControlPlaneScope::workspace_alias(&allocation.tenant, &allocation.workspace)?;
        let metastore =
            ScopedStorage::new_metastore_scoped(Arc::clone(self.owner.catalog.backend()), &scope)?;
        Ok(path == format!("{}/{INDEXED_HEAD}", metastore.scope().prefix()))
    }

    fn is_indexed_head(&self, relative: &str) -> bool {
        self.owner.layout.is_some() && relative == INDEXED_HEAD
    }

    async fn check_with_head_snapshot(
        &self,
        relative: &str,
        mutation: bool,
        max_bytes: Option<usize>,
        precondition: Option<&WritePrecondition>,
    ) -> Result<Option<(Bytes, ObjectMeta)>> {
        if mutation && matches!(relative, IDENTITY_CLAIM | CatalogPaths::BOOTSTRAP) {
            return Err(refusal());
        }
        // Only the private command handles split external checks from a
        // physical pin. General clients, maintenance uploads and conditional
        // writes always take the full path below.
        #[cfg(feature = "experimental-indexed-capture")]
        if let Some(cache) = &self.verified_inline_head
            && relative == INDEXED_HEAD
            && !mutation
            && let Some(limit) = max_bytes
        {
            let owner = self.owner.indexed_authority();
            let head = if self.defer_catalog_roots {
                owner.witnessed_head_with_root_location(limit).await
            } else {
                owner.verified_head_with_root_location(limit).await
            }
            .map_err(|e| Error::storage(e.to_string()))?;
            if let Ok(mut latest) = cache.lock() {
                *latest = head.root_inline.then(|| head.meta.version.clone());
            }
            return Ok(Some((head.bytes, head.meta)));
        }
        let (current, _) = read(&self.owner.registry, ALLOCATION_RECORD).await?;
        if current != self.expected {
            return Err(refusal());
        }
        if self.owner.layout.is_some() {
            // The claim and legacy markers are independent reads of the same root.
            // Check both before using or publishing the indexed HEAD.
            let (claim, layout) = tokio::join!(
                read(&self.owner.catalog, IDENTITY_CLAIM),
                self.owner.verify_indexed_layout(),
            );
            let (claim, _) = claim?;
            if claim
                != (Record {
                    ready: false,
                    ..current
                })
            {
                return Err(refusal());
            }
            let requested_head = if relative == INDEXED_HEAD {
                max_bytes
            } else {
                None
            };
            layout?;
            let inline_head_cas =
                relative == INDEXED_HEAD && self.matches_inline_head(precondition);
            if inline_head_cas {
                // The backend still applies the exact version precondition. A
                // changed or missing HEAD therefore cannot select this candidate.
                return Ok(None);
            }
            let verified = self
                .owner
                .read_verified_indexed_head(requested_head.unwrap_or(usize::MAX))
                .await?;
            if mutation
                && !relative.starts_with("indexed/")
                && !relative.starts_with("retention/")
                && !relative.starts_with("locks/")
            {
                return Err(refusal());
            }
            if requested_head.is_none() {
                return Ok(None);
            }
            if let Some(cache) = &self.verified_inline_head
                && let Ok(mut latest) = cache.lock()
            {
                *latest = verified
                    .inline_root
                    .then(|| verified.snapshot.1.version.clone());
            }
            return Ok(Some(verified.snapshot));
        }
        // Keep registry validation first, then overlap independent local reads.
        // Joining (rather than spawning or short-circuiting) keeps cancellation
        // scoped to this operation and preserves error precedence below.
        let (claim, bootstrap, root) = tokio::join!(
            read(&self.owner.catalog, IDENTITY_CLAIM),
            self.owner.catalog.get_range(CatalogPaths::BOOTSTRAP, 0..32),
            self.owner.catalog.head_raw(CatalogPaths::ROOT_MANIFEST),
        );
        let (claim, _) = claim?;
        if !matches_claim(&current, &claim) {
            return Err(refusal());
        }
        if bootstrap?.as_ref() != b"\"initialized\"" || root?.is_none() {
            return Err(refusal());
        }
        Ok(None)
    }

    fn matches_inline_head(&self, precondition: Option<&WritePrecondition>) -> bool {
        let Some(WritePrecondition::MatchesVersion(version)) = precondition else {
            return false;
        };
        self.verified_inline_head
            .as_ref()
            .and_then(|latest| latest.lock().ok())
            .is_some_and(|latest| latest.as_deref() == Some(version.as_str()))
    }
}

#[async_trait]
impl StorageBackend for CheckedCatalogBackend {
    fn verifies_put_body(&self) -> bool {
        self.owner.catalog.backend().verifies_put_body()
    }
    async fn get(&self, path: &str) -> Result<Bytes> {
        self.check(path, false).await?;
        self.owner.catalog.backend().get(path).await
    }
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        if let Some(snapshot) = self
            .check_with_head_snapshot(self.object(path)?, false, Some(max_bytes), None)
            .await?
        {
            return Ok(snapshot);
        }
        self.owner
            .catalog
            .backend()
            .get_bounded_with_meta(path, max_bytes)
            .await
    }
    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.check(path, false).await?;
        self.owner.catalog.backend().get_range(path, range).await
    }
    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> Result<ClassifiedBytes> {
        self.check(path, false).await?;
        self.owner
            .catalog
            .backend()
            .get_range_with_ownership(path, range)
            .await
    }
    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.prepare_put(path, data, precondition)
            .await?
            .submit()
            .await
    }

    async fn prepare_put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<PutPreparation<'_>> {
        let relative = self.object(path)?;
        let verified = self
            .check_with_head_snapshot(relative, true, Some(usize::MAX), Some(&precondition))
            .await?;
        if self.is_indexed_head(relative) {
            self.owner.check_proposed_indexed_head(&data)?;
        }
        if let Some((_, meta)) = verified {
            match &precondition {
                WritePrecondition::MatchesVersion(version) if *version == meta.version => {}
                WritePrecondition::None => return Err(refusal()),
                _ => {
                    return Ok(PutPreparation::PreconditionFailed {
                        current_version: meta.version,
                    });
                }
            }
        }
        self.owner
            .catalog
            .backend()
            .prepare_put(path, data, precondition)
            .await
    }
    async fn delete(&self, path: &str) -> Result<()> {
        self.check(path, true).await?;
        self.owner.catalog.backend().delete(path).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.check_listing(prefix).await?;
        self.owner.catalog.backend().list(prefix).await
    }
    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ListPage> {
        self.check_listing(prefix).await?;
        self.owner
            .catalog
            .backend()
            .list_page(prefix, start_after, limit)
            .await
    }
    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        if self.is_paired_indexed_head(path)? {
            // The allocation and this root are verified as for every other operation.
            self.check_with_head_snapshot(INDEXED_HEAD, false, None, None)
                .await?;
        } else {
            self.check(path, false).await?;
        }
        self.owner.catalog.backend().head(path).await
    }
    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.check(path, false).await?;
        self.owner.catalog.backend().signed_url(path, expiry).await
    }
}
