//! Shared state and configuration for Unity Catalog facade handlers.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::RwLock;
use std::time::Duration;

use arco_catalog::CatalogAuthorityBindings;
use arco_catalog::authz::compiler::CompiledPermissionSet;
use arco_catalog::metastore::publish::PublishedStorageGovernanceCache;
pub use arco_catalog::storage_governance::managed_roots::ManagedRootRevocationGuard;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::context::UnityCatalogRequestContext;
use crate::error::{UnityCatalogError, UnityCatalogResult};
use crate::event_streams::EventStreamBindings;
use crate::permissions::CompiledPermissionSource;
use crate::routes::event_streams::EventStreamBatcher;
use arco_core::audit::AuditEmitter;
use arco_core::storage::StorageBackend;
use arco_core::{ControlPlaneScope, Error, Result};

/// An operator-approved bounded inventory of whole-table reads in one workspace.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GovernedCatalogReadConfig {
    /// Exact authenticated tenant ID.
    pub tenant_id: String,
    /// Exact authenticated workspace ID.
    pub workspace_id: String,
    /// Stable IDs of tables approved for whole-table delivery.
    pub table_ids: Vec<String>,
    /// Subset explicitly approved for raw Delta snapshot preview.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delta_preview_table_ids: Vec<String>,
}

impl GovernedCatalogReadConfig {
    /// Validates the exact scope and bounded table inventory.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid scope, inventory size, or table ID.
    pub fn validate(&self) -> Result<()> {
        ControlPlaneScope::workspace_alias(&self.tenant_id, &self.workspace_id)?;
        if self.table_ids.is_empty() || self.table_ids.len() > 64 {
            return Err(Error::InvalidInput(
                "governed catalog read requires between 1 and 64 table IDs".to_string(),
            ));
        }
        let mut unique = std::collections::BTreeSet::new();
        for id in &self.table_ids {
            if !Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == *id) || !unique.insert(id)
            {
                return Err(Error::InvalidInput(
                    "governed catalog read requires distinct canonical table UUIDs".to_string(),
                ));
            }
        }
        let mut preview = std::collections::BTreeSet::new();
        for id in &self.delta_preview_table_ids {
            if !unique.contains(id) || !preview.insert(id) {
                return Err(Error::InvalidInput(
                    "Delta preview requires distinct IDs from the governed table allowlist".into(),
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn require_scope(&self, ctx: &UnityCatalogRequestContext) -> UnityCatalogResult<()> {
        if ctx.tenant != self.tenant_id || ctx.workspace != self.workspace_id {
            return Err(catalog_read_denied());
        }
        Ok(())
    }

    pub(crate) fn admits(&self, table_id: &str) -> bool {
        self.table_ids.iter().any(|id| id == table_id)
    }

    pub(crate) fn require_table(
        &self,
        ctx: &UnityCatalogRequestContext,
        table_id: &str,
    ) -> UnityCatalogResult<()> {
        self.require_scope(ctx)?;
        if !self.admits(table_id) {
            return Err(catalog_read_denied());
        }
        Ok(())
    }
}

fn catalog_read_denied() -> UnityCatalogError {
    UnityCatalogError::Forbidden {
        message: "governed_catalog_access_denied".to_string(),
    }
}

/// Operator-approved activity tables keyed by `tenant/workspace`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ActivityTableBindings(pub(crate) BTreeMap<String, Uuid>);

impl ActivityTableBindings {
    /// Looks up the table bound to the exact authenticated scope.
    #[must_use]
    pub fn resolve(&self, tenant: &str, workspace: &str) -> Option<Uuid> {
        self.0.get(&format!("{tenant}/{workspace}")).copied()
    }
}

/// Server-side configuration for the Unity Catalog facade.
#[derive(Debug, Clone, Default)]
pub struct UnityCatalogConfig {
    /// Optional request timeout for handlers.
    pub request_timeout: Option<Duration>,
    /// Optional concurrency limit for handlers.
    pub concurrency_limit: Option<usize>,
    /// Whether the bounded Arco-native table-read extension is mounted.
    pub table_reads_enabled: bool,
    /// Canonical configured backend root for table reads, if safely mappable.
    pub table_read_storage_root: Option<String>,
    /// Approved event streams, including the existing Logfood table bindings.
    pub event_streams: Arc<EventStreamBindings>,
    /// Approved hourly usage table destinations.
    pub usage_bindings: Arc<crate::UsageBindings>,
    /// Whether the verified JWT ingress serves the native activity extension.
    pub activity_events_enabled: bool,
}

/// Shared state for Unity Catalog facade handlers.
#[derive(Clone)]
pub struct UnityCatalogState {
    /// The storage backend for reading/writing UC facade state.
    pub storage: Arc<dyn StorageBackend>,
    /// Server-side configuration.
    pub config: UnityCatalogConfig,
    /// Optional statically supplied compiled permission view.
    ///
    /// Used by harnesses that pin an exact view. Production wiring supplies
    /// [`Self::permission_source`] instead, which resolves a scope-correct view
    /// per request; when both are present the source wins.
    pub compiled_permissions: Option<Arc<RwLock<Arc<CompiledPermissionSet>>>>,
    /// Authoritative per-scope compiled permission source.
    ///
    /// This is what the production server wires: without it (and without a
    /// static view) every authorized route denies closed with
    /// `permissions_unavailable`.
    pub permission_source: Option<Arc<dyn CompiledPermissionSource>>,
    /// Published storage-governance projection cache for credential decisions.
    pub storage_governance_cache: Arc<PublishedStorageGovernanceCache>,
    /// Optional security audit event emitter.
    pub audit_emitter: Option<AuditEmitter>,
    /// Optional decision sink for the best-effort shadow records of catalog
    /// writes, such as the `would_deny` of a create without a principal
    /// (ADR-045 sections 4.1 and 15.3).
    pub decision_sink: Option<arco_catalog::write_options::DecisionSink>,
    /// Exact-root catalog authority bindings; unlisted roots remain legacy.
    pub catalog_authority_bindings: Arc<CatalogAuthorityBindings>,
    /// Arco-owned analytical storage for allocated Delta tables.
    pub managed_delta_storage: Option<arco_catalog::managed_delta::ManagedDeltaStorage>,
    pub(crate) s3_table_read: Option<crate::s3_table_read::S3TableReadVending>,
    pub(crate) event_stream_batcher: Arc<EventStreamBatcher>,
    /// Optional publication guard for managed-root revocation.
    pub(crate) managed_root_revocation: Option<Arc<dyn ManagedRootRevocationGuard>>,
}

impl UnityCatalogState {
    /// Creates new Unity Catalog state with the given storage backend.
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>) -> Self {
        Self {
            storage,
            config: UnityCatalogConfig::default(),
            compiled_permissions: None,
            permission_source: None,
            storage_governance_cache: Arc::new(PublishedStorageGovernanceCache::default()),
            audit_emitter: None,
            decision_sink: None,
            catalog_authority_bindings: Arc::new(CatalogAuthorityBindings::default()),
            managed_delta_storage: None,
            s3_table_read: None,
            event_stream_batcher: Arc::new(EventStreamBatcher::default()),
            managed_root_revocation: None,
        }
    }

    /// Creates Unity Catalog state with explicit configuration.
    #[must_use]
    pub fn with_config(storage: Arc<dyn StorageBackend>, config: UnityCatalogConfig) -> Self {
        Self {
            storage,
            config,
            compiled_permissions: None,
            permission_source: None,
            storage_governance_cache: Arc::new(PublishedStorageGovernanceCache::default()),
            audit_emitter: None,
            decision_sink: None,
            catalog_authority_bindings: Arc::new(CatalogAuthorityBindings::default()),
            managed_delta_storage: None,
            s3_table_read: None,
            event_stream_batcher: Arc::new(EventStreamBatcher::default()),
            managed_root_revocation: None,
        }
    }

    /// Installs the operator-approved S3 table-read binding and issuer.
    #[must_use]
    pub fn with_s3_table_read(
        mut self,
        vending: Option<crate::s3_table_read::S3TableReadVending>,
    ) -> Self {
        self.s3_table_read = vending;
        self
    }

    /// Sets the deployment's approved analytical storage.
    #[must_use]
    pub fn with_managed_delta_storage(
        mut self,
        storage: Option<arco_catalog::managed_delta::ManagedDeltaStorage>,
    ) -> Self {
        self.managed_delta_storage = storage;
        self
    }

    /// Installs the managed-root revocation guard for this deployment.
    #[must_use]
    pub fn with_managed_root_revocation(
        mut self,
        guard: Arc<dyn ManagedRootRevocationGuard>,
    ) -> Self {
        self.managed_root_revocation = Some(guard);
        self
    }

    /// Adds a compiled permission view for UC compatibility routes.
    #[must_use]
    pub fn with_compiled_permissions(mut self, permissions: CompiledPermissionSet) -> Self {
        self.compiled_permissions = Some(Arc::new(RwLock::new(Arc::new(permissions))));
        self
    }

    /// Wires the authoritative per-scope compiled permission source.
    ///
    /// Required for a deployed server: without it, authorization has no
    /// permission view to evaluate and fails closed for every principal,
    /// including administrators.
    #[must_use]
    pub fn with_permission_source(mut self, source: Arc<dyn CompiledPermissionSource>) -> Self {
        self.permission_source = Some(source);
        self
    }

    /// Adds an audit emitter for UC security decisions.
    #[must_use]
    pub fn with_audit_emitter(mut self, audit_emitter: AuditEmitter) -> Self {
        self.audit_emitter = Some(audit_emitter);
        self
    }

    /// Adds the decision sink for the shadow records of catalog writes.
    #[must_use]
    pub fn with_decision_sink(mut self, sink: arco_catalog::write_options::DecisionSink) -> Self {
        self.decision_sink = Some(sink);
        self
    }

    /// Installs validated exact-root catalog authority bindings.
    #[must_use]
    pub fn with_catalog_authority_bindings(
        mut self,
        bindings: Arc<CatalogAuthorityBindings>,
    ) -> Self {
        self.catalog_authority_bindings = bindings;
        self
    }
}
