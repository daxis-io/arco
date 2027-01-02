//! Shared state and configuration for Iceberg REST handlers.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use arco_catalog::authz::compiler::{CompiledPermissionRow, CompiledPermissionSet};
use arco_catalog::authz::object_access::{CallerView, CatalogAccess, METASTORE_OBJECT_TYPE};
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::{CatalogAuthorityBindings, SyncCompactor};
use arco_core::ScopedStorage;
use arco_core::audit::AuditEmitter;
use arco_core::storage::StorageBackend;

use crate::context::IcebergRequestContext;
use crate::error::{IcebergError, IcebergResult};
use crate::types::{AccessDelegation, StorageCredential, TableIdent};

/// Server-side configuration for the Iceberg REST API.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)]
pub struct IcebergConfig {
    /// Catalog prefix advertised in `/v1/config`.
    pub prefix: String,
    /// Namespace separator advertised in `/v1/config` (URL-encoded).
    pub namespace_separator: String,
    /// Idempotency key lifetime in ISO 8601 duration format.
    pub idempotency_key_lifetime: Option<String>,
    /// Enable write endpoints in `/v1/config`.
    pub allow_write: bool,
    /// Enable namespace create/delete endpoints.
    pub allow_namespace_crud: bool,
    /// Enable table create/drop/register endpoints.
    pub allow_table_crud: bool,
    /// Enable multi-table atomic transactions (ICE-7).
    pub allow_multi_table_transactions: bool,
    /// Optional request timeout for handlers.
    pub request_timeout: Option<Duration>,
    /// Optional concurrency limit for handlers.
    pub concurrency_limit: Option<usize>,
}

impl Default for IcebergConfig {
    fn default() -> Self {
        Self {
            prefix: "arco".to_string(),
            namespace_separator: "%1F".to_string(),
            idempotency_key_lifetime: Some("PT1H".to_string()),
            allow_write: false,
            allow_namespace_crud: false,
            allow_table_crud: false,
            allow_multi_table_transactions: false,
            request_timeout: None,
            concurrency_limit: None,
        }
    }
}

/// Factory for creating per-tenant `SyncCompactor` instances.
pub trait SyncCompactorFactory: Send + Sync + 'static {
    /// Creates a `SyncCompactor` for the given scoped storage.
    fn create_compactor(&self, storage: ScopedStorage) -> Arc<dyn SyncCompactor>;
}

/// Factory that creates local `Tier1Compactor` instances.
///
/// Use this for testing or single-node deployments where sync compaction
/// can be performed locally rather than via a remote service.
pub struct Tier1CompactorFactory;

impl SyncCompactorFactory for Tier1CompactorFactory {
    fn create_compactor(&self, storage: ScopedStorage) -> Arc<dyn SyncCompactor> {
        Arc::new(arco_catalog::Tier1Compactor::new(storage))
    }
}

/// Factory that shares a single `SyncCompactor` instance across all tenants.
///
/// Use this with remote compactor services where tenant scoping is handled
/// by the service rather than by per-tenant client instances.
pub struct SharedCompactorFactory {
    compactor: Arc<dyn SyncCompactor>,
}

impl SharedCompactorFactory {
    /// Creates a factory that shares the given compactor.
    #[must_use]
    pub fn new(compactor: Arc<dyn SyncCompactor>) -> Self {
        Self { compactor }
    }
}

impl SyncCompactorFactory for SharedCompactorFactory {
    fn create_compactor(&self, _storage: ScopedStorage) -> Arc<dyn SyncCompactor> {
        Arc::clone(&self.compactor)
    }
}

impl IcebergConfig {
    /// Returns the decoded namespace separator.
    #[must_use]
    pub fn namespace_separator_decoded(&self) -> String {
        decode_percent(&self.namespace_separator)
    }
}

/// Decides which catalog objects the authenticated principal may use.
///
/// The hosting server supplies it, so these routes share the server's grants
/// and rules. Without one every catalog request is refused.
#[async_trait]
pub trait ObjectAuthorizer: Send + Sync + 'static {
    /// Requires `access` for a change, before it has any effect. `operation`
    /// labels the refusal.
    async fn require(
        &self,
        ctx: &IcebergRequestContext,
        access: &CatalogAccess,
        operation: &'static str,
    ) -> IcebergResult<()>;

    /// Refuses a request without a principal as [`Self::require`] would, before
    /// anything is read. An authorizer that needs no principal admits it.
    ///
    /// # Errors
    ///
    /// Returns the refusal of a request without a principal.
    fn require_principal(
        &self,
        _ctx: &IcebergRequestContext,
        _operation: &'static str,
    ) -> IcebergResult<()> {
        Ok(())
    }

    /// The view that table reads and listings are filtered by. It is resolved
    /// before any table is looked up.
    async fn read_view(&self, ctx: &IcebergRequestContext) -> IcebergResult<CallerView>;
}

/// The authorizer of a state that was given none.
struct RefuseAll;

fn authorization_not_configured() -> IcebergError {
    IcebergError::Forbidden {
        message: "authorization_not_configured".to_string(),
    }
}

#[async_trait]
impl ObjectAuthorizer for RefuseAll {
    async fn require(
        &self,
        _ctx: &IcebergRequestContext,
        _access: &CatalogAccess,
        _operation: &'static str,
    ) -> IcebergResult<()> {
        Err(authorization_not_configured())
    }

    fn require_principal(
        &self,
        _ctx: &IcebergRequestContext,
        _operation: &'static str,
    ) -> IcebergResult<()> {
        Err(authorization_not_configured())
    }

    async fn read_view(&self, _ctx: &IcebergRequestContext) -> IcebergResult<CallerView> {
        Err(authorization_not_configured())
    }
}

/// Allows every request.
///
/// Only for an embedder that authorizes requests before they reach the router,
/// and for tests of other behavior. The Arco API server never uses it.
pub struct UnrestrictedAccess;

#[async_trait]
impl ObjectAuthorizer for UnrestrictedAccess {
    async fn require(
        &self,
        _ctx: &IcebergRequestContext,
        _access: &CatalogAccess,
        _operation: &'static str,
    ) -> IcebergResult<()> {
        Ok(())
    }

    async fn read_view(&self, ctx: &IcebergRequestContext) -> IcebergResult<CallerView> {
        const EMBEDDER: &str = "embedder";
        let metastore = "metastore";
        let row = CompiledPermissionRow {
            principal_id: EMBEDDER.to_string(),
            object_id: metastore.to_string(),
            object_type: METASTORE_OBJECT_TYPE.to_string(),
            privilege: Privilege::Manage,
            source: EMBEDDER.to_string(),
            source_grant_id: None,
            source_principal_id: EMBEDDER.to_string(),
            source_object_id: metastore.to_string(),
            inheritance_path: metastore.to_string(),
            grant_option: false,
            group_snapshot_version: EMBEDDER.to_string(),
        };
        let permissions = CompiledPermissionSet::new(EMBEDDER, EMBEDDER, true, vec![row]);
        Ok(CallerView::new(
            Arc::new(permissions),
            EMBEDDER,
            metastore,
            &ctx.request_id,
        ))
    }
}

/// Shared state for Iceberg REST handlers.
#[derive(Clone)]
pub struct IcebergState {
    pub(crate) selected_publication_receipts: bool,
    /// The storage backend for reading pointers and metadata.
    pub storage: Arc<dyn StorageBackend>,
    /// Server-side configuration.
    pub config: IcebergConfig,
    /// Optional credential provider for vended credentials.
    pub credential_provider: Option<Arc<dyn CredentialProvider>>,
    /// Optional factory for creating per-tenant compactors.
    pub compactor_factory: Option<Arc<dyn SyncCompactorFactory>>,
    pub(crate) object_authorizer: Arc<dyn ObjectAuthorizer>,
    /// Optional audit emitter for security event logging.
    pub audit_emitter: Option<AuditEmitter>,
    /// Optional decision sink for the best-effort shadow records of catalog
    /// writes, such as the `would_deny` of a create without a principal
    /// (ADR-045 sections 4.1 and 15.3).
    pub decision_sink: Option<arco_catalog::write_options::DecisionSink>,
    /// Exact-root catalog authority bindings; unlisted roots remain legacy.
    pub catalog_authority_bindings: Arc<CatalogAuthorityBindings>,
}

impl IcebergState {
    /// Creates new Iceberg state with the given storage backend.
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>) -> Self {
        Self {
            selected_publication_receipts: false,
            storage,
            config: IcebergConfig::default(),
            credential_provider: None,
            compactor_factory: None,
            object_authorizer: Arc::new(RefuseAll),
            audit_emitter: None,
            decision_sink: None,
            catalog_authority_bindings: Arc::new(CatalogAuthorityBindings::default()),
        }
    }

    /// Creates Iceberg state with explicit configuration.
    #[must_use]
    pub fn with_config(storage: Arc<dyn StorageBackend>, config: IcebergConfig) -> Self {
        Self {
            selected_publication_receipts: false,
            storage,
            config,
            credential_provider: None,
            compactor_factory: None,
            object_authorizer: Arc::new(RefuseAll),
            audit_emitter: None,
            decision_sink: None,
            catalog_authority_bindings: Arc::new(CatalogAuthorityBindings::default()),
        }
    }

    /// Enables the internal single-table selected-publication receipt mode.
    #[must_use]
    pub fn with_selected_publication_receipts(mut self) -> Self {
        self.selected_publication_receipts = true;
        self
    }

    /// Attaches a credential provider.
    #[must_use]
    pub fn with_credentials(mut self, provider: Arc<dyn CredentialProvider>) -> Self {
        self.credential_provider = Some(provider);
        self
    }

    /// Attaches a compactor factory for namespace CRUD operations.
    #[must_use]
    pub fn with_compactor_factory(mut self, factory: Arc<dyn SyncCompactorFactory>) -> Self {
        self.compactor_factory = Some(factory);
        self
    }

    /// Sets who decides catalog access. Until this is called every catalog
    /// request is refused.
    #[must_use]
    pub fn with_object_authorizer(mut self, authorizer: Arc<dyn ObjectAuthorizer>) -> Self {
        self.object_authorizer = authorizer;
        self
    }

    /// Attaches an audit emitter for security event logging.
    #[must_use]
    pub fn with_audit_emitter(mut self, emitter: AuditEmitter) -> Self {
        self.audit_emitter = Some(emitter);
        self
    }

    /// Attaches the decision sink for the shadow records of catalog writes.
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

    /// Returns a reference to the audit emitter, if configured.
    #[must_use]
    pub fn audit(&self) -> Option<&AuditEmitter> {
        self.audit_emitter.as_ref()
    }

    /// Returns true when credential vending is enabled.
    #[must_use]
    pub fn credentials_enabled(&self) -> bool {
        self.credential_provider.is_some()
    }

    /// Creates a compactor for the given scoped storage.
    ///
    /// # Errors
    ///
    /// Returns `IcebergError::Internal` if no compactor factory is configured.
    pub fn create_compactor(
        &self,
        storage: &ScopedStorage,
    ) -> IcebergResult<Arc<dyn SyncCompactor>> {
        self.compactor_factory
            .as_ref()
            .map(|f| f.create_compactor(storage.clone()))
            .ok_or_else(|| IcebergError::Internal {
                message: "Catalog CRUD operations require a compactor factory".to_string(),
            })
    }
}

/// Information about a table for credential vending.
#[derive(Debug, Clone)]
pub struct TableInfo {
    /// Fully qualified table identifier.
    pub ident: TableIdent,
    /// Table UUID (Arco ID).
    pub table_id: String,
    /// Table storage location.
    pub location: Option<String>,
}

/// Credential vending request.
#[derive(Debug, Clone)]
pub struct CredentialRequest {
    /// Table info for which credentials are requested.
    pub table: TableInfo,
    /// Delegation mode requested by the client.
    pub delegation: AccessDelegation,
}

/// Provider for storage credentials.
#[async_trait]
pub trait CredentialProvider: Send + Sync + 'static {
    /// Returns storage credentials for a table.
    async fn vended_credentials(
        &self,
        request: CredentialRequest,
    ) -> IcebergResult<Vec<StorageCredential>>;
}

fn decode_percent(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars();

    while let Some(ch) = chars.next() {
        if ch == '%' {
            let hi = chars.next();
            let lo = chars.next();
            if let (Some(hi), Some(lo)) = (hi, lo) {
                if let (Some(hi), Some(lo)) = (hi.to_digit(16), lo.to_digit(16)) {
                    // Safe: combining two 4-bit values always fits in u8
                    #[allow(clippy::cast_possible_truncation)]
                    let byte = ((hi << 4) | lo) as u8;
                    out.push(byte as char);
                    continue;
                }
                out.push('%');
                out.push(hi);
                out.push(lo);
                continue;
            }
        }
        out.push(ch);
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_namespace_separator_decoding() {
        let config = IcebergConfig::default();
        let decoded = config.namespace_separator_decoded();
        assert_eq!(decoded.as_bytes(), &[0x1F]);
    }

    #[test]
    fn test_decode_percent_passthrough() {
        let decoded = decode_percent("..");
        assert_eq!(decoded, "..");
    }
}
