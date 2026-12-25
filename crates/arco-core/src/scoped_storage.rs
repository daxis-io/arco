//! Scope-rooted storage over a typed [`AuthorityScope`].
//!
//! This module enforces the documented storage layout for multi-tenant,
//! multi-workspace catalog operations. Every path is prefixed with the
//! typed-authority root the storage was constructed for.
//!
//! ```text
//! tenant={t}/metastore={m}/    metastore / catalog authority root
//! tenant={t}/workspace={w}/    workspace / execution root
//! ```
//!
//! Tenant identity has a typed root value but cannot be constructed through this
//! legacy storage API. Identity storage stays disabled until its separate
//! mutation API and cross-root authorization contracts are implemented.
//!
//! The key=value path format provides:
//! - Operational ergonomics (grep-friendly: `tenant=acme` is self-documenting)
//! - Consistent with Hive partition conventions
//! - Easy extraction of scope from any path
//!
//! # Security
//!
//! This module enforces strict path isolation:
//! - All paths are prefixed with the authority-root scope
//! - Path traversal attempts (`..`) are rejected
//! - Scope IDs are validated at construction

use bytes::Bytes;
use std::ops::Range;
use std::sync::{Arc, Weak};
use std::time::Duration;

use crate::authority_root::AuthorityScope;
use crate::catalog_paths::{CatalogDomain, CatalogPaths};
use crate::control_plane_scope::ControlPlaneScope;
use crate::error::{Error, Result};
use crate::storage::{ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use async_trait::async_trait;

/// A scoped storage wrapper.
#[derive(Clone)]
pub struct ScopedStorage {
    backend: Arc<dyn StorageBackend>,
    scope: AuthorityScope,
    storage_prefix: Option<Arc<String>>,
    // Metastore roots retain the caller's execution context for legacy consumers.
    // Durable paths and event validation use `scope`, not this workspace context.
    workspace_context: String,
}

/// Opaque process-local identity of one backend instance and physical authority root.
///
/// Two identities are equal only when they name the same backend instance, typed
/// authority scope and deployment key prefix, as [`ScopedStorage::same_root`]
/// does. The backend is held weakly: an identity does not keep a backend alive,
/// and while the identity exists the backend's address cannot be reused by
/// another instance. It proves no authorization and is never persisted.
#[derive(Clone)]
pub struct ScopedRootIdentity {
    backend: Weak<dyn StorageBackend>,
    scope: AuthorityScope,
    storage_prefix: Option<Arc<String>>,
}

impl ScopedRootIdentity {
    /// Returns whether the backend instance still exists.
    #[must_use]
    pub fn is_live(&self) -> bool {
        self.backend.strong_count() > 0
    }
}

impl PartialEq for ScopedRootIdentity {
    fn eq(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.backend, &other.backend)
            && self.scope == other.scope
            && self.storage_prefix == other.storage_prefix
    }
}

impl Eq for ScopedRootIdentity {}

/// Metadata about an object relative to the scoped storage root.
#[derive(Debug, Clone)]
pub struct ScopedObjectMeta {
    /// Object path relative to the scope root (no `tenant=…` authority prefix).
    pub path: ScopedPath,
    /// Object size in bytes.
    pub size: u64,
    /// Object version token for CAS operations.
    pub version: String,
    /// Last modification timestamp, if provided by the backend.
    pub last_modified: Option<chrono::DateTime<chrono::Utc>>,
    /// Entity tag for cache validation.
    pub etag: Option<String>,
}

/// One bounded page of metadata relative to the scoped storage root.
#[derive(Debug, Clone)]
pub struct ScopedListPage {
    /// Objects in strictly increasing scope-relative path order.
    pub objects: Vec<ScopedObjectMeta>,
    /// Exclusive scope-relative path cursor for the next page.
    pub next_start_after: Option<String>,
}

fn scoped_list_boundary(prefix: &str) -> String {
    if prefix.is_empty() || prefix.ends_with('/') {
        prefix.to_string()
    } else {
        format!("{prefix}/")
    }
}

impl ScopedStorage {
    /// Reads a scope-relative range with the backend's ownership statement.
    ///
    /// # Errors
    /// Returns path-validation, not-found, invalid-range, or backend errors.
    pub async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> Result<crate::storage::ClassifiedBytes> {
        Self::validate_path(path)?;
        self.backend
            .get_range_with_ownership(&self.scoped_path(path), range)
            .await
    }

    /// Creates workspace-scoped storage.
    ///
    /// # Errors
    ///
    /// Returns an error if `tenant_id` or `workspace_id` is invalid.
    pub fn new(
        backend: Arc<dyn StorageBackend>,
        tenant_id: impl Into<String>,
        workspace_id: impl Into<String>,
    ) -> Result<Self> {
        let workspace_context = workspace_id.into();
        Ok(Self {
            backend,
            scope: AuthorityScope::workspace(tenant_id, workspace_context.clone())?,
            storage_prefix: None,
            workspace_context,
        })
    }

    /// Places this authority scope below a deployment-owned object key prefix.
    ///
    /// # Errors
    ///
    /// Returns an error for unsafe or ambiguous prefixes.
    pub fn with_storage_prefix(mut self, prefix: &str) -> Result<Self> {
        Self::validate_path(prefix)?;
        if prefix.split('/').any(str::is_empty) {
            return Err(Error::InvalidInput(
                "storage prefix must have nonempty relative segments".to_string(),
            ));
        }
        self.storage_prefix = Some(Arc::new(format!("{prefix}/")));
        Ok(self)
    }

    /// Creates metastore-scoped storage from a validated scope.
    ///
    /// Retains the scope's workspace as execution context for [`Self::workspace_id`].
    /// The workspace does not affect the metastore authority root or storage paths.
    ///
    /// # Errors
    ///
    /// This constructor currently returns `Ok` for every validated [`ControlPlaneScope`].
    /// It returns a `Result` to match [`Self::new`] and leave room for future backend
    /// scope checks without changing the API.
    pub fn new_metastore_scoped(
        backend: Arc<dyn StorageBackend>,
        scope: &ControlPlaneScope,
    ) -> Result<Self> {
        Ok(Self {
            backend,
            scope: AuthorityScope::from_metastore_scope(scope),
            storage_prefix: None,
            workspace_context: scope.workspace_id().to_string(),
        })
    }

    /// Builds scoped storage from a pre-validated authority scope.
    ///
    /// Crate-internal: only arco-core typed capabilities may construct
    /// a root-scoped storage through this path.
    ///
    /// # Errors
    ///
    /// This constructor currently returns `Ok` for every validated [`AuthorityScope`].
    /// It returns a `Result` to match [`Self::new`] and leave room for future authority
    /// scope checks without changing the API.
    #[expect(clippy::unnecessary_wraps)]
    pub(crate) fn from_authority_scope(
        backend: Arc<dyn StorageBackend>,
        scope: &AuthorityScope,
        workspace_context: impl Into<String>,
    ) -> Result<Self> {
        Ok(Self {
            backend,
            scope: scope.clone(),
            storage_prefix: None,
            workspace_context: workspace_context.into(),
        })
    }

    /// Validates a relative path for traversal and encoding attacks.
    ///
    /// This is the canonical path validator used by scoped APIs to reject
    /// absolute paths, `.`/`..` segments, percent-encoding tricks, and control
    /// characters before path-prefixing is applied.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidInput` when the path is unsafe.
    pub fn validate_path(path: &str) -> Result<()> {
        if path.starts_with('/') || path.starts_with('\\') {
            return Err(Error::InvalidInput(format!(
                "absolute paths not allowed: {path}"
            )));
        }

        if path.contains('\\') {
            return Err(Error::InvalidInput(format!(
                "backslashes not allowed in paths: {path}"
            )));
        }

        if path.contains('%') {
            return Err(Error::InvalidInput(format!(
                "percent-encoding not allowed in paths: {path}"
            )));
        }

        if path.contains('\n') || path.contains('\r') || path.contains('\0') {
            return Err(Error::InvalidInput(format!(
                "control characters not allowed in paths: {path}"
            )));
        }

        for segment in path.split('/') {
            if segment == "." || segment == ".." {
                return Err(Error::InvalidInput(format!(
                    "path traversal not allowed: {path}"
                )));
            }
        }

        Ok(())
    }

    /// Returns the typed authority scope.
    #[must_use]
    pub fn scope(&self) -> &AuthorityScope {
        &self.scope
    }

    /// Returns the tenant ID.
    #[must_use]
    pub fn tenant_id(&self) -> &str {
        self.scope.tenant_id()
    }

    /// Returns the workspace ID for legacy consumers.
    ///
    /// Workspace-rooted storage returns its workspace ID. Metastore-rooted storage
    /// returns the execution workspace supplied to [`Self::new_metastore_scoped`].
    /// This is request provenance, not the durable authority identity. Use
    /// [`Self::scope`] and its root-specific accessors for authority validation.
    #[must_use]
    pub fn workspace_id(&self) -> &str {
        &self.workspace_context
    }

    /// Returns the backend for advanced operations.
    #[must_use]
    pub fn backend(&self) -> &Arc<dyn StorageBackend> {
        &self.backend
    }

    /// Checks whether two wrappers use the same backend instance and physical authority root.
    #[must_use]
    pub fn same_root(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.backend, &other.backend)
            && self.scope == other.scope
            && self.storage_prefix == other.storage_prefix
    }

    /// Returns the process-local identity of this backend instance and authority root.
    #[must_use]
    pub fn root_identity(&self) -> ScopedRootIdentity {
        ScopedRootIdentity {
            backend: Arc::downgrade(&self.backend),
            scope: self.scope.clone(),
            storage_prefix: self.storage_prefix.clone(),
        }
    }

    // === Path Construction ===

    fn scope_prefix(&self) -> String {
        let scope = self.scope.prefix();
        if let Some(prefix) = &self.storage_prefix {
            format!("{prefix}{scope}")
        } else {
            scope
        }
    }

    fn scoped_path(&self, path: &str) -> String {
        format!("{}/{}", self.scope_prefix(), path)
    }

    // =========================================================================
    // LEGACY PATH HELPERS (deprecated per ADR-003)
    //
    // These methods use old domain naming conventions (core, execution, governance).
    // Use the canonical methods below (manifest, lock, snapshot_dir, etc.) instead.
    //
    // Compatibility timeline:
    // - v0.1.x: Deprecated with warnings
    // - v0.2.x: Retained for source compatibility; do not use in new code
    // =========================================================================

    /// Path to the root catalog manifest.
    ///
    /// Legacy path for whole-manifest and external readers; domain-scoped
    /// readers may read the relevant domain pointer directly.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `manifest_root()` instead. See ADR-003 for canonical domain naming."
    )]
    pub fn root_manifest_path(&self) -> String {
        self.scoped_path("manifests/root.manifest.json")
    }

    /// Path to the core domain manifest.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `manifest(CatalogDomain::Catalog)` instead. See ADR-003 for canonical domain naming."
    )]
    pub fn core_manifest_path(&self) -> String {
        self.scoped_path("manifests/core.manifest.json")
    }

    /// Path to the execution domain manifest.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `manifest(CatalogDomain::Executions)` instead. See ADR-003 for canonical domain naming."
    )]
    pub fn execution_manifest_path(&self) -> String {
        self.scoped_path("manifests/execution.manifest.json")
    }

    /// Path to the distributed lock file for core catalog operations.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `lock(CatalogDomain::Catalog)` instead. See ADR-003 for canonical domain naming."
    )]
    pub fn core_lock_path(&self) -> String {
        self.scoped_path("locks/core.lock")
    }

    /// Path to a catalog snapshot directory.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `snapshot_dir(CatalogDomain::Catalog, version)` instead. See ADR-003/ADR-005 for canonical paths."
    )]
    pub fn core_snapshot_path(&self, version: u64) -> String {
        self.scoped_path(&format!("core/snapshots/v{version}/"))
    }

    /// Path to a specific commit record.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `commit(CatalogDomain::Catalog, commit_id)` instead. See ADR-003/ADR-005 for canonical paths."
    )]
    pub fn core_commit_path(&self, commit_id: &str) -> String {
        self.scoped_path(&format!("core/commits/{commit_id}.json"))
    }

    // === Ledger Paths (Tier 2 Input - Append-Only Events) ===

    /// Path to event log partition (domain/date).
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `ledger_dir(CatalogDomain)` or `ledger_event(CatalogDomain, event_id)` instead. See ADR-005 for canonical paths."
    )]
    pub fn ledger_path(&self, domain: &str, date: &str) -> String {
        self.scoped_path(&format!("ledger/{domain}/{date}/"))
    }

    // === State Paths (Tier 2 Output - Compacted Parquet) ===

    /// Path to compacted state table.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `state_dir(CatalogDomain)` or `state_snapshot(CatalogDomain, version, ulid)` instead. See ADR-005 for canonical paths."
    )]
    pub fn state_path(&self, domain: &str, table: &str) -> String {
        self.scoped_path(&format!("state/{domain}/{table}/"))
    }

    // === Lineage Domain ===

    /// Path to lineage domain manifest.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `manifest(CatalogDomain::Lineage)` instead. See ADR-003 for canonical domain naming."
    )]
    pub fn lineage_manifest_path(&self) -> String {
        self.scoped_path("manifests/lineage.manifest.json")
    }

    /// Path to governance domain manifest.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `manifest(CatalogDomain::Search)` instead. 'governance' is now 'search'. See ADR-003."
    )]
    pub fn governance_manifest_path(&self) -> String {
        self.scoped_path("manifests/governance.manifest.json")
    }

    /// Path to lineage edges state.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `state_dir(CatalogDomain::Lineage)` instead. See ADR-005 for canonical paths."
    )]
    pub fn lineage_edges_path(&self) -> String {
        self.scoped_path("state/lineage/edges/")
    }

    // === Governance Domain ===

    /// Path to governance tags table.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `state_dir(CatalogDomain::Search)` instead. 'governance' is now 'search'. See ADR-003."
    )]
    pub fn governance_tags_path(&self) -> String {
        self.scoped_path("governance/tags.parquet")
    }

    /// Path to governance owners table.
    #[must_use]
    #[deprecated(
        since = "0.1.0",
        note = "Use `state_dir(CatalogDomain::Search)` instead. 'governance' is now 'search'. See ADR-003."
    )]
    pub fn governance_owners_path(&self) -> String {
        self.scoped_path("governance/owners.parquet")
    }

    // =========================================================================
    // Canonical Path Methods (per ADR-003, ADR-005)
    //
    // These methods use CatalogPaths for consistency. Use these over the
    // legacy methods above when writing new code.
    // =========================================================================

    /// Path to the root manifest (canonical).
    ///
    /// Whole-manifest and external readers use this as the stable entry point;
    /// domain-scoped readers may read the relevant domain pointer directly.
    #[must_use]
    pub fn manifest_root(&self) -> String {
        self.scoped_path(CatalogPaths::ROOT_MANIFEST)
    }

    /// Path to a domain manifest (canonical).
    #[must_use]
    pub fn manifest(&self, domain: CatalogDomain) -> String {
        self.scoped_path(&CatalogPaths::domain_manifest(domain))
    }

    /// Path to a domain manifest pointer (canonical).
    #[must_use]
    pub fn manifest_pointer(&self, domain: CatalogDomain) -> String {
        self.scoped_path(&CatalogPaths::domain_manifest_pointer(domain))
    }

    /// Path to an immutable domain manifest snapshot (canonical).
    #[must_use]
    pub fn manifest_snapshot(&self, domain: CatalogDomain, manifest_id: &str) -> String {
        self.scoped_path(&CatalogPaths::domain_manifest_snapshot(domain, manifest_id))
    }

    /// Path to a domain lock file (canonical).
    #[must_use]
    pub fn lock(&self, domain: CatalogDomain) -> String {
        self.scoped_path(&CatalogPaths::domain_lock(domain))
    }

    /// Path to a commit record (canonical).
    #[must_use]
    pub fn commit(&self, domain: CatalogDomain, commit_id: &str) -> String {
        self.scoped_path(&CatalogPaths::commit(domain, commit_id))
    }

    /// Path to a Tier-1 snapshot directory (canonical).
    #[must_use]
    pub fn snapshot_dir(&self, domain: CatalogDomain, version: u64) -> String {
        self.scoped_path(&CatalogPaths::snapshot_dir(domain, version))
    }

    /// Path to a Tier-1 snapshot file (canonical).
    #[must_use]
    pub fn snapshot_file(&self, domain: CatalogDomain, version: u64, filename: &str) -> String {
        self.scoped_path(&CatalogPaths::snapshot_file(domain, version, filename))
    }

    /// Path to a Tier-2 ledger event (canonical).
    #[must_use]
    pub fn ledger_event(&self, domain: CatalogDomain, event_id: &str) -> String {
        self.scoped_path(&CatalogPaths::ledger_event(domain, event_id))
    }

    /// Path to a Tier-2 ledger directory (canonical).
    #[must_use]
    pub fn ledger_dir(&self, domain: CatalogDomain) -> String {
        self.scoped_path(&CatalogPaths::ledger_dir(domain))
    }

    /// Path to a Tier-2 state snapshot (canonical).
    #[must_use]
    pub fn state_snapshot(&self, domain: CatalogDomain, version: u64, ulid: &str) -> String {
        self.scoped_path(&CatalogPaths::state_snapshot(domain, version, ulid))
    }

    /// Path to a Tier-2 state directory (canonical).
    #[must_use]
    pub fn state_dir(&self, domain: CatalogDomain) -> String {
        self.scoped_path(&CatalogPaths::state_dir(domain))
    }

    // === High-Level Operations ===

    /// Gets the core manifest.
    ///
    /// # Errors
    ///
    /// Returns an error if the manifest is not found or a storage error occurs.
    #[deprecated(
        since = "0.1.0",
        note = "Use canonical methods with CatalogDomain::Catalog. See ADR-003."
    )]
    #[allow(deprecated)]
    pub async fn get_core_manifest(&self) -> Result<Bytes> {
        self.backend.get(&self.core_manifest_path()).await
    }

    /// Puts the core manifest with precondition.
    ///
    /// # Errors
    ///
    /// Returns an error if a storage error occurs.
    #[deprecated(
        since = "0.1.0",
        note = "Use canonical methods with CatalogDomain::Catalog. See ADR-003."
    )]
    #[allow(deprecated)]
    pub async fn put_core_manifest(
        &self,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.backend
            .put(&self.core_manifest_path(), data, precondition)
            .await
    }

    /// Gets the core manifest metadata.
    ///
    /// # Errors
    ///
    /// Returns an error if a storage error occurs.
    #[deprecated(
        since = "0.1.0",
        note = "Use canonical methods with CatalogDomain::Catalog. See ADR-003."
    )]
    #[allow(deprecated)]
    pub async fn head_core_manifest(&self) -> Result<Option<ObjectMeta>> {
        self.backend.head(&self.core_manifest_path()).await
    }

    // === Raw Operations (for paths not covered by helpers) ===

    /// Reads data at a scope-relative path.
    ///
    /// # Errors
    ///
    /// Returns an error if the path contains traversal sequences or the object is not found.
    pub async fn get_raw(&self, path: &str) -> Result<Bytes> {
        Self::validate_path(path)?;
        self.backend.get(&self.scoped_path(path)).await
    }

    /// Reads a bounded scope-relative object with metadata bound to its bytes.
    ///
    /// # Errors
    /// Returns path-validation, not-found, size-bound, or storage errors.
    pub async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        Self::validate_path(path)?;
        self.backend
            .get_bounded_with_meta(&self.scoped_path(path), max_bytes)
            .await
    }

    /// Reads a complete bounded object with its conditional range identity.
    /// # Errors
    /// Returns path-validation, not-found, size-bound, or storage errors.
    pub async fn get_bounded_for_conditional_range(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        Self::validate_path(path)?;
        self.backend
            .get_bounded_for_conditional_range(&self.scoped_path(path), max_bytes)
            .await
    }

    /// Reads an exact range conditioned on metadata from a prior bounded read.
    /// # Errors
    /// Returns path-validation, object identity, range, or backend errors.
    pub async fn get_range_if_match(
        &self,
        path: &str,
        range: Range<u64>,
        expected: &ObjectMeta,
    ) -> Result<Bytes> {
        Self::validate_path(path)?;
        self.backend
            .get_range_if_match(&self.scoped_path(path), range, expected)
            .await
    }

    /// Writes data at a scope-relative path.
    ///
    /// # Errors
    ///
    /// Returns an error if the path contains traversal sequences.
    pub async fn put_raw(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        Self::validate_path(path)?;
        self.backend
            .put(&self.scoped_path(path), data, precondition)
            .await
    }

    /// Deletes data at a scope-relative path.
    ///
    /// # Errors
    ///
    /// Returns an error if the path contains traversal sequences.
    pub async fn delete(&self, path: &str) -> Result<()> {
        Self::validate_path(path)?;
        self.backend.delete(&self.scoped_path(path)).await
    }

    pub(crate) fn delete_memory_if_versions_match(
        &self,
        path: &str,
        version: &str,
        lease: (&str, &str),
        witnesses: &[(&str, Option<&str>)],
    ) -> Result<bool> {
        let backend: &dyn std::any::Any = self.backend.as_ref();
        let backend = backend
            .downcast_ref::<crate::storage::MemoryBackend>()
            .ok_or_else(|| Error::UnsupportedOperation {
                operation: "exact fenced deletion requires MemoryBackend",
            })?;
        Self::validate_path(path)?;
        let witnesses = witnesses
            .iter()
            .map(|(path, version)| {
                Self::validate_path(path)?;
                Ok((self.scoped_path(path), *version))
            })
            .collect::<Result<Vec<_>>>()?;
        backend.delete_if_versions_match(
            &self.scoped_path(path),
            version,
            (&self.scoped_path(lease.0), lease.1),
            &witnesses,
        )
    }

    /// Lists objects at a scope-relative path prefix.
    ///
    /// Returns relative paths (without the scope prefix).
    ///
    /// # Errors
    ///
    /// Returns an error if the prefix contains traversal sequences.
    pub async fn list(&self, prefix: &str) -> Result<Vec<ScopedPath>> {
        Self::validate_path(prefix)?;
        let full_prefix = self.scoped_path(prefix);
        let scope_prefix = format!("{}/", self.scope_prefix());
        let boundary_prefix = scoped_list_boundary(&full_prefix);

        let metas = self.backend.list(&full_prefix).await?;

        Ok(metas
            .into_iter()
            .filter(|m| {
                prefix.is_empty() || m.path == full_prefix || m.path.starts_with(&boundary_prefix)
            })
            .filter_map(|m| {
                m.path
                    .strip_prefix(&scope_prefix)
                    .map(|p| ScopedPath(p.to_string()))
            })
            .collect())
    }

    /// Lists objects and returns metadata at a scope-relative prefix.
    ///
    /// Returned paths are relative to the scope and may be safely passed back to
    /// other `ScopedStorage` methods (e.g., `get_raw`).
    ///
    /// # Errors
    ///
    /// Returns an error if the prefix contains traversal sequences or listing fails.
    pub async fn list_meta(&self, prefix: &str) -> Result<Vec<ScopedObjectMeta>> {
        Self::validate_path(prefix)?;
        let full_prefix = self.scoped_path(prefix);
        let scope_prefix = format!("{}/", self.scope_prefix());
        let boundary_prefix = scoped_list_boundary(&full_prefix);

        let metas = self.backend.list(&full_prefix).await?;
        Ok(metas
            .into_iter()
            .filter(|m| {
                prefix.is_empty() || m.path == full_prefix || m.path.starts_with(&boundary_prefix)
            })
            .filter_map(|m| {
                m.path
                    .strip_prefix(&scope_prefix)
                    .map(|relative| ScopedObjectMeta {
                        path: ScopedPath(relative.to_string()),
                        size: m.size,
                        version: m.version,
                        last_modified: m.last_modified,
                        etag: m.etag,
                    })
            })
            .collect())
    }

    /// Lists one bounded metadata page at a scope-relative prefix.
    ///
    /// `start_after` is an exclusive scope-relative path cursor returned by the
    /// previous page. The bound is delegated to the backend; this method never
    /// falls back to [`Self::list_meta`].
    ///
    /// # Errors
    ///
    /// Returns an error when a path is unsafe, the cursor is outside `prefix`,
    /// or the backend cannot provide bounded ordered listing.
    pub async fn list_page_meta(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ScopedListPage> {
        Self::validate_path(prefix)?;
        if let Some(start_after) = start_after {
            Self::validate_path(start_after)?;
            let boundary = scoped_list_boundary(prefix);
            if !prefix.is_empty() && start_after != prefix && !start_after.starts_with(&boundary) {
                return Err(Error::InvalidInput(format!(
                    "list cursor '{start_after}' is outside prefix '{prefix}'"
                )));
            }
        }

        let full_prefix = self.scoped_path(prefix);
        let scope_prefix = format!("{}/", self.scope_prefix());
        let boundary_prefix = scoped_list_boundary(&full_prefix);
        let full_start_after = start_after.map(|path| self.scoped_path(path));
        let page = self
            .backend
            .list_page(&full_prefix, full_start_after.as_deref(), limit)
            .await?;

        let mut objects = Vec::with_capacity(page.objects.len());
        for meta in page.objects {
            if !prefix.is_empty()
                && meta.path != full_prefix
                && !meta.path.starts_with(&boundary_prefix)
            {
                return Err(Error::storage(format!(
                    "bounded list returned path '{}' outside prefix '{full_prefix}'",
                    meta.path
                )));
            }
            let relative =
                meta.path
                    .strip_prefix(&scope_prefix)
                    .ok_or_else(|| Error::TenantIsolation {
                        message: format!(
                            "bounded list returned path '{}' outside scope '{}'",
                            meta.path,
                            self.scope_prefix()
                        ),
                    })?;
            objects.push(ScopedObjectMeta {
                path: ScopedPath(relative.to_string()),
                size: meta.size,
                version: meta.version,
                last_modified: meta.last_modified,
                etag: meta.etag,
            });
        }
        let next_start_after = page
            .next_start_after
            .map(|cursor| {
                cursor
                    .strip_prefix(&scope_prefix)
                    .map(ToString::to_string)
                    .ok_or_else(|| Error::TenantIsolation {
                        message: format!(
                            "bounded list cursor '{cursor}' is outside scope '{}'",
                            self.scope_prefix()
                        ),
                    })
            })
            .transpose()?;

        Ok(ScopedListPage {
            objects,
            next_start_after,
        })
    }

    /// Gets metadata at a scope-relative path.
    ///
    /// # Errors
    ///
    /// Returns an error if the path contains traversal sequences.
    pub async fn head_raw(&self, path: &str) -> Result<Option<ObjectMeta>> {
        Self::validate_path(path)?;
        self.backend.head(&self.scoped_path(path)).await
    }

    /// Generates signed URL for a scope-relative path.
    ///
    /// # Errors
    ///
    /// Returns an error if the path contains traversal sequences.
    pub async fn signed_url_raw(&self, path: &str, expiry: Duration) -> Result<String> {
        Self::validate_path(path)?;
        self.backend
            .signed_url(&self.scoped_path(path), expiry)
            .await
    }
}

/// A path relative to a scope, for display in list results.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedPath(String);

impl ScopedPath {
    /// Returns the path as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ScopedPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

// Allow scoped storage to satisfy StorageBackend for components that expect it.
#[async_trait]
impl StorageBackend for ScopedStorage {
    fn verifies_put_body(&self) -> bool {
        self.backend.verifies_put_body()
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        Self::get_bounded_with_meta(self, path, max_bytes).await
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> Result<crate::storage::ClassifiedBytes> {
        Self::get_range_with_ownership(self, path, range).await
    }

    async fn get(&self, path: &str) -> Result<Bytes> {
        self.get_raw(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        Self::validate_path(path)?;
        self.backend.get_range(&self.scoped_path(path), range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.put_raw(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        Self::validate_path(path)?;
        self.backend.delete(&self.scoped_path(path)).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let metas = self.list_meta(prefix).await?;
        Ok(metas
            .into_iter()
            .map(|meta| ObjectMeta {
                path: meta.path.to_string(),
                size: meta.size,
                version: meta.version,
                last_modified: meta.last_modified,
                etag: meta.etag,
            })
            .collect())
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ListPage> {
        let page = self.list_page_meta(prefix, start_after, limit).await?;
        Ok(ListPage {
            objects: page
                .objects
                .into_iter()
                .map(|meta| ObjectMeta {
                    path: meta.path.to_string(),
                    size: meta.size,
                    version: meta.version,
                    last_modified: meta.last_modified,
                    etag: meta.etag,
                })
                .collect(),
            next_start_after: page.next_start_after,
        })
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.head_raw(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.signed_url_raw(path, expiry).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MemoryBackend;

    // =========================================================================
    // Legacy Path Tests (backwards compatibility during migration)
    // These tests verify deprecated methods still work correctly.
    // =========================================================================

    #[test]
    #[allow(deprecated)]
    fn test_legacy_core_paths() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        // Legacy paths still work (for backwards compatibility during migration)
        assert_eq!(
            storage.root_manifest_path(),
            "tenant=acme/workspace=production/manifests/root.manifest.json"
        );
        assert_eq!(
            storage.core_manifest_path(),
            "tenant=acme/workspace=production/manifests/core.manifest.json"
        );
        assert_eq!(
            storage.execution_manifest_path(),
            "tenant=acme/workspace=production/manifests/execution.manifest.json"
        );
        assert_eq!(
            storage.core_lock_path(),
            "tenant=acme/workspace=production/locks/core.lock"
        );
        assert_eq!(
            storage.core_snapshot_path(42),
            "tenant=acme/workspace=production/core/snapshots/v42/"
        );
        assert_eq!(
            storage.core_commit_path("commit_abc123"),
            "tenant=acme/workspace=production/core/commits/commit_abc123.json"
        );
    }

    #[test]
    #[allow(deprecated)]
    fn test_legacy_ledger_paths() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        assert_eq!(
            storage.ledger_path("execution", "2025-01-15"),
            "tenant=acme/workspace=production/ledger/execution/2025-01-15/"
        );
        assert_eq!(
            storage.ledger_path("quality", "2025-01-15"),
            "tenant=acme/workspace=production/ledger/quality/2025-01-15/"
        );
        assert_eq!(
            storage.ledger_path("lineage", "2025-01-15"),
            "tenant=acme/workspace=production/ledger/lineage/2025-01-15/"
        );
    }

    #[test]
    #[allow(deprecated)]
    fn test_legacy_state_paths() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        assert_eq!(
            storage.state_path("execution", "materializations"),
            "tenant=acme/workspace=production/state/execution/materializations/"
        );
        assert_eq!(
            storage.state_path("lineage", "edges"),
            "tenant=acme/workspace=production/state/lineage/edges/"
        );
    }

    #[test]
    #[allow(deprecated)]
    fn test_legacy_governance_paths() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        assert_eq!(
            storage.governance_tags_path(),
            "tenant=acme/workspace=production/governance/tags.parquet"
        );
        assert_eq!(
            storage.governance_owners_path(),
            "tenant=acme/workspace=production/governance/owners.parquet"
        );
    }

    #[tokio::test]
    async fn test_tenant_workspace_isolation() {
        let backend = Arc::new(MemoryBackend::new());

        // Same tenant, different workspaces
        let prod = ScopedStorage::new(backend.clone(), "acme", "production").unwrap();
        let staging = ScopedStorage::new(backend.clone(), "acme", "staging").unwrap();

        prod.put_raw(
            "test.txt",
            Bytes::from("prod-data"),
            WritePrecondition::None,
        )
        .await
        .expect("put should succeed");
        staging
            .put_raw(
                "test.txt",
                Bytes::from("staging-data"),
                WritePrecondition::None,
            )
            .await
            .expect("put should succeed");

        // Each workspace sees only their own data
        let prod_data = prod.get_raw("test.txt").await.expect("get should succeed");
        let staging_data = staging
            .get_raw("test.txt")
            .await
            .expect("get should succeed");

        assert_eq!(prod_data, Bytes::from("prod-data"));
        assert_eq!(staging_data, Bytes::from("staging-data"));
    }

    #[tokio::test]
    async fn test_different_tenants_isolation() {
        let backend = Arc::new(MemoryBackend::new());

        let acme = ScopedStorage::new(backend.clone(), "acme", "production").unwrap();
        let globex = ScopedStorage::new(backend.clone(), "globex", "production").unwrap();

        acme.put_raw(
            "test.txt",
            Bytes::from("acme-data"),
            WritePrecondition::None,
        )
        .await
        .expect("put should succeed");
        globex
            .put_raw(
                "test.txt",
                Bytes::from("globex-data"),
                WritePrecondition::None,
            )
            .await
            .expect("put should succeed");

        let acme_data = acme.get_raw("test.txt").await.expect("get should succeed");
        let globex_data = globex
            .get_raw("test.txt")
            .await
            .expect("get should succeed");

        assert_eq!(acme_data, Bytes::from("acme-data"));
        assert_eq!(globex_data, Bytes::from("globex-data"));
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_legacy_catalog_path_operations() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        // Write to core manifest path (legacy method, testing backwards compatibility)
        let manifest_data = Bytes::from(r#"{"version": 1}"#);
        storage
            .put_core_manifest(manifest_data.clone(), WritePrecondition::None)
            .await
            .expect("put should succeed");

        // Read back
        let retrieved = storage
            .get_core_manifest()
            .await
            .expect("get should succeed");
        assert_eq!(retrieved, manifest_data);
    }

    // =========================================================================
    // ISOLATION BOUNDARY TESTS - Critical for multi-tenant security
    // =========================================================================

    #[tokio::test]
    async fn test_path_traversal_prevention() {
        // CRITICAL: ScopedStorage must reject path traversal attacks.
        // Attempts to escape the scope boundary via ".." must fail.

        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        // Attempt to write outside scope via path traversal
        let traversal_paths = [
            "../other_workspace/secret.txt",
            "../../other_tenant/data.txt",
            "manifests/../../../escape.txt",
            "ledger/execution/..%2F..%2Fsecret.txt", // URL-encoded
            "ledger/execution/%2e%2e/%2e%2e/secret.txt",
            "ledger/../../../etc/passwd",
        ];

        for path in &traversal_paths {
            let result = storage
                .put_raw(path, Bytes::from("attack"), WritePrecondition::None)
                .await;
            assert!(result.is_err(), "path traversal must be rejected: {path}");
        }

        // Similarly for reads
        for path in &traversal_paths {
            let result = storage.get_raw(path).await;
            assert!(
                result.is_err(),
                "path traversal read must be rejected: {path}"
            );
        }
    }

    #[tokio::test]
    async fn test_list_isolation_boundary() {
        // INVARIANT: list operations must be scoped to tenant+workspace.
        // One scope cannot enumerate another scope's files.

        let backend = Arc::new(MemoryBackend::new());

        let acme_prod = ScopedStorage::new(backend.clone(), "acme", "production").unwrap();
        let acme_staging = ScopedStorage::new(backend.clone(), "acme", "staging").unwrap();
        let globex_prod = ScopedStorage::new(backend.clone(), "globex", "production").unwrap();

        // Write files to each scope
        acme_prod
            .put_raw(
                "secret1.txt",
                Bytes::from("acme-prod"),
                WritePrecondition::None,
            )
            .await
            .expect("put");
        acme_staging
            .put_raw(
                "secret2.txt",
                Bytes::from("acme-staging"),
                WritePrecondition::None,
            )
            .await
            .expect("put");
        globex_prod
            .put_raw(
                "secret3.txt",
                Bytes::from("globex-prod"),
                WritePrecondition::None,
            )
            .await
            .expect("put");

        // Each scope should only see its own files
        let acme_prod_files = acme_prod.list("").await.expect("list");
        let acme_staging_files = acme_staging.list("").await.expect("list");
        let globex_prod_files = globex_prod.list("").await.expect("list");

        assert_eq!(acme_prod_files.len(), 1, "acme/prod sees only its file");
        assert_eq!(
            acme_staging_files.len(),
            1,
            "acme/staging sees only its file"
        );
        assert_eq!(globex_prod_files.len(), 1, "globex/prod sees only its file");

        // Verify correct files visible
        assert!(acme_prod_files[0].as_str().contains("secret1.txt"));
        assert!(acme_staging_files[0].as_str().contains("secret2.txt"));
        assert!(globex_prod_files[0].as_str().contains("secret3.txt"));
    }

    #[tokio::test]
    async fn test_list_excludes_same_scope_sibling_prefixes() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        storage
            .put_raw(
                "state/orchestration/manifests/current.json",
                Bytes::from("current"),
                WritePrecondition::None,
            )
            .await
            .expect("put current manifest");
        storage
            .put_raw(
                "state/orchestration/manifests/deeper/next.json",
                Bytes::from("next"),
                WritePrecondition::None,
            )
            .await
            .expect("put nested manifest");
        storage
            .put_raw(
                "state/orchestration/manifests_backup/stale.json",
                Bytes::from("stale"),
                WritePrecondition::None,
            )
            .await
            .expect("put sibling manifest backup");

        let listed = storage
            .list("state/orchestration/manifests")
            .await
            .expect("list manifests");
        assert_eq!(listed.len(), 2);
        assert!(
            listed
                .iter()
                .any(|p| p.as_str() == "state/orchestration/manifests/current.json")
        );
        assert!(
            listed
                .iter()
                .any(|p| p.as_str() == "state/orchestration/manifests/deeper/next.json")
        );
        assert!(
            listed
                .iter()
                .all(|p| !p.as_str().contains("manifests_backup")),
            "same-scope sibling prefixes must not leak through scoped listing"
        );

        let listed_meta = storage
            .list_meta("state/orchestration/manifests")
            .await
            .expect("list manifest metadata");
        assert_eq!(listed_meta.len(), 2);
        assert!(
            listed_meta
                .iter()
                .all(|m| !m.path.as_str().contains("manifests_backup")),
            "same-scope sibling metadata must not leak through scoped listing"
        );
    }

    #[tokio::test]
    async fn test_list_page_meta_keeps_cursor_scope_relative() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();
        for index in 0..3 {
            storage
                .put_raw(
                    &format!("ledger/catalog/evt-{index:02}.json"),
                    Bytes::from_static(b"event"),
                    WritePrecondition::None,
                )
                .await
                .expect("seed scoped page");
        }

        let first = storage
            .list_page_meta("ledger/catalog/", None, 2)
            .await
            .expect("first scoped page");
        let paths: Vec<&str> = first
            .objects
            .iter()
            .map(|meta| meta.path.as_str())
            .collect();
        assert_eq!(
            paths,
            ["ledger/catalog/evt-00.json", "ledger/catalog/evt-01.json"]
        );
        assert_eq!(
            first.next_start_after.as_deref(),
            Some("ledger/catalog/evt-01.json")
        );

        let second = storage
            .list_page_meta("ledger/catalog/", first.next_start_after.as_deref(), 2)
            .await
            .expect("second scoped page");
        assert_eq!(second.objects.len(), 1);
        assert_eq!(
            second.objects.first().map(|meta| meta.path.as_str()),
            Some("ledger/catalog/evt-02.json")
        );
        assert!(second.next_start_after.is_none());
    }

    #[tokio::test]
    async fn test_list_page_meta_rejects_cursor_outside_prefix() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        let error = storage
            .list_page_meta("ledger/catalog/", Some("ledger/lineage/evt-00.json"), 2)
            .await
            .expect_err("cursor outside prefix must fail");

        assert!(error.to_string().contains("outside prefix"));
    }

    #[tokio::test]
    async fn test_cross_scope_read_fails() {
        // INVARIANT: ScopedStorage instances cannot read each other's data
        // even if the underlying paths are known.

        let backend = Arc::new(MemoryBackend::new());

        let acme = ScopedStorage::new(backend.clone(), "acme", "production").unwrap();
        let globex = ScopedStorage::new(backend.clone(), "globex", "production").unwrap();

        // Write data under acme scope
        acme.put_raw(
            "secret.txt",
            Bytes::from("acme-secret"),
            WritePrecondition::None,
        )
        .await
        .expect("put");

        // Verify acme can read its own data
        let acme_data = acme.get_raw("secret.txt").await.expect("should succeed");
        assert_eq!(acme_data, Bytes::from("acme-secret"));

        // Globex cannot read acme's data using the same relative path
        let globex_result = globex.get_raw("secret.txt").await;
        assert!(globex_result.is_err(), "cross-scope read must fail");
    }

    #[tokio::test]
    async fn test_cross_scope_delete_fails() {
        // INVARIANT: ScopedStorage cannot delete files in other scopes.

        let backend = Arc::new(MemoryBackend::new());

        let acme = ScopedStorage::new(backend.clone(), "acme", "production").unwrap();
        let globex = ScopedStorage::new(backend.clone(), "globex", "production").unwrap();

        // Write data under acme scope
        acme.put_raw(
            "important.txt",
            Bytes::from("critical-data"),
            WritePrecondition::None,
        )
        .await
        .expect("put");

        // Globex tries to delete acme's file using same relative path
        // This is a no-op since globex's path doesn't exist
        let _ = globex.delete("important.txt").await;

        // Verify acme's data is still intact
        let acme_data = acme
            .get_raw("important.txt")
            .await
            .expect("should still exist");
        assert_eq!(acme_data, Bytes::from("critical-data"));
    }

    #[test]
    fn test_empty_tenant_id_returns_error() {
        let backend = Arc::new(MemoryBackend::new());
        assert!(ScopedStorage::new(backend, "", "workspace").is_err());
    }

    #[test]
    fn test_tenant_with_slash_returns_error() {
        let backend = Arc::new(MemoryBackend::new());
        assert!(ScopedStorage::new(backend, "tenant/evil", "workspace").is_err());
    }

    #[test]
    fn test_tenant_with_dots_returns_error() {
        let backend = Arc::new(MemoryBackend::new());
        assert!(ScopedStorage::new(backend, "tenant..name", "workspace").is_err());
    }

    #[test]
    fn test_tenant_with_space_returns_error() {
        let backend = Arc::new(MemoryBackend::new());
        assert!(ScopedStorage::new(backend, "tenant name", "workspace").is_err());
    }

    #[test]
    fn test_tenant_with_newline_returns_error() {
        let backend = Arc::new(MemoryBackend::new());
        assert!(ScopedStorage::new(backend, "tenant\nname", "workspace").is_err());
    }

    #[tokio::test]
    async fn test_valid_relative_paths() {
        // Normal paths should work fine
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        storage
            .put_raw("file.txt", Bytes::from("data"), WritePrecondition::None)
            .await
            .expect("put");

        let data = storage.get_raw("file.txt").await.expect("get");
        assert_eq!(data, Bytes::from("data"));
    }

    #[test]
    fn from_authority_scope_preserves_scope_and_context() {
        let backend = Arc::new(MemoryBackend::new());
        let scope = AuthorityScope::tenant_identity("acme").unwrap();
        let storage = ScopedStorage::from_authority_scope(backend, &scope, "ctx").unwrap();
        assert_eq!(storage.scope().prefix(), "tenant=acme/identity");
        assert_eq!(storage.tenant_id(), "acme");
        assert_eq!(storage.workspace_id(), "ctx");
    }

    // =========================================================================
    // Canonical Path Tests (ADR-003, ADR-005)
    // =========================================================================

    #[test]
    fn test_canonical_manifest_paths() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        assert_eq!(
            storage.manifest_root(),
            "tenant=acme/workspace=production/manifests/root.manifest.json"
        );
        assert_eq!(
            storage.manifest(CatalogDomain::Catalog),
            "tenant=acme/workspace=production/manifests/catalog.manifest.json"
        );
        assert_eq!(
            storage.manifest(CatalogDomain::Lineage),
            "tenant=acme/workspace=production/manifests/lineage.manifest.json"
        );
        assert_eq!(
            storage.manifest(CatalogDomain::Executions),
            "tenant=acme/workspace=production/manifests/executions.manifest.json"
        );
        assert_eq!(
            storage.manifest(CatalogDomain::Search),
            "tenant=acme/workspace=production/manifests/search.manifest.json"
        );
    }

    #[test]
    fn test_canonical_lock_paths() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        assert_eq!(
            storage.lock(CatalogDomain::Catalog),
            "tenant=acme/workspace=production/locks/catalog.lock.json"
        );
        assert_eq!(
            storage.lock(CatalogDomain::Lineage),
            "tenant=acme/workspace=production/locks/lineage.lock.json"
        );
    }

    #[test]
    fn test_canonical_snapshot_paths() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        assert_eq!(
            storage.snapshot_dir(CatalogDomain::Catalog, 42),
            "tenant=acme/workspace=production/snapshots/catalog/v42/"
        );
        assert_eq!(
            storage.snapshot_file(CatalogDomain::Catalog, 42, "namespaces.parquet"),
            "tenant=acme/workspace=production/snapshots/catalog/v42/namespaces.parquet"
        );
    }

    #[test]
    fn test_canonical_ledger_paths() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        assert_eq!(
            storage.ledger_dir(CatalogDomain::Executions),
            "tenant=acme/workspace=production/ledger/executions/"
        );
        assert_eq!(
            storage.ledger_event(CatalogDomain::Executions, "01ARZ3NDEK"),
            "tenant=acme/workspace=production/ledger/executions/01ARZ3NDEK.json"
        );
    }

    #[test]
    fn test_canonical_state_paths() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();

        assert_eq!(
            storage.state_dir(CatalogDomain::Executions),
            "tenant=acme/workspace=production/state/executions/"
        );
        assert_eq!(
            storage.state_snapshot(CatalogDomain::Executions, 1, "01ARZ3NDEK"),
            "tenant=acme/workspace=production/state/executions/snapshot_v1_01ARZ3NDEK.parquet"
        );
    }
}
