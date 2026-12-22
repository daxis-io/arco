//! Object-level authorization for native table routes.
//!
//! Native table DDL and table reads authorize against the same compiled
//! permission view and table model as the Unity Catalog facade, through
//! `AppState::catalog_permissions` and [`arco_uc::catalog_access`]. The native
//! API addresses schemas as namespaces of the implicit [`NATIVE_CATALOG`]
//! catalog, so a native namespace `ns` is the schema securable `default.ns`.

use std::sync::Arc;

use arco_catalog::authz::compiler::CompiledPermissionSet;
use arco_catalog::{CatalogAuthority, CatalogError};
use arco_core::ControlPlaneScope;
use arco_uc::catalog_access::{CatalogAccess, TableVisibility};

use crate::context::RequestContext;
use crate::error::ApiError;
use crate::server::AppState;

/// Catalog that native namespaces belong to.
pub const NATIVE_CATALOG: &str = "default";

/// Authorizes `access` for the request principal, fail-closed.
///
/// Returns `403` with a stable `{operation}:{reason}` message when the request
/// has no principal, the scope's permission view is unavailable, stale, or not
/// admitted, or any requirement is unmet. This runs before any durable effect.
pub async fn require(
    state: &AppState,
    ctx: &RequestContext,
    access: &CatalogAccess,
    operation: &str,
) -> Result<(), ApiError> {
    let denied = |reason: &str| ApiError::forbidden(format!("{operation}:{reason}"));
    let Some(principal) = ctx.user_id.as_deref().filter(|id| !id.is_empty()) else {
        return Err(denied("unauthenticated_principal"));
    };
    let scope = scope_of(ctx)?;
    let Some(permissions) = arco_uc::permissions::resolve_admitted_permissions(
        state.catalog_permissions.as_ref(),
        "native_catalog",
        &ctx.tenant,
        &ctx.workspace,
        &ctx.request_id,
    )
    .await
    else {
        return Err(denied("permissions_unavailable"));
    };
    access
        .evaluate(
            &permissions,
            principal,
            scope.metastore_id(),
            &ctx.request_id,
        )
        .map_err(|denial| denied(&denial.reason()))
}

/// The permission view a table read or listing is evaluated on.
///
/// Built before any object is consulted, so the response does not depend on
/// whether the object exists. A missing principal is `403`; a view that is
/// unavailable or not fresh is `503`.
pub struct TableReadView {
    permissions: Arc<CompiledPermissionSet>,
    principal: String,
    metastore_id: String,
    request_id: String,
}

impl TableReadView {
    /// Resolves the read view for the request scope.
    pub async fn resolve(state: &AppState, ctx: &RequestContext) -> Result<Self, ApiError> {
        let Some(principal) = ctx.user_id.as_deref().filter(|id| !id.is_empty()) else {
            return Err(ApiError::forbidden(
                "table_read_denied:unauthenticated_principal",
            ));
        };
        let scope = scope_of(ctx)?;
        let permissions = arco_uc::permissions::resolve_admitted_permissions(
            state.catalog_permissions.as_ref(),
            "native_catalog",
            &ctx.tenant,
            &ctx.workspace,
            &ctx.request_id,
        )
        .await;
        match permissions {
            Some(permissions) if permissions.fresh => Ok(Self {
                permissions,
                principal: principal.to_string(),
                metastore_id: scope.metastore_id().to_string(),
                request_id: ctx.request_id.clone(),
            }),
            _ => Err(ApiError::table_authorization_unavailable()),
        }
    }

    fn visibility(&self) -> TableVisibility<'_> {
        TableVisibility::new(
            &self.permissions,
            &self.principal,
            &self.metastore_id,
            &self.request_id,
        )
    }

    /// Whether the caller may list tables in the schema.
    #[must_use]
    pub fn may_list(&self, catalog: &str, schema: &str) -> bool {
        self.visibility().may_list(catalog, schema)
    }

    /// Whether the caller may see the table on a point read or listing.
    #[must_use]
    pub fn table_visible(&self, catalog: &str, schema: &str, table_id: &str) -> bool {
        self.visibility().table_visible(catalog, schema, table_id)
    }
}

/// Returns the access required to update or drop a table addressed by name.
///
/// A resolvable table is authorized by its stable ID. A table that does not
/// resolve (absent, or already dropped by an earlier attempt of an idempotent
/// retry) is authorized at its schema, so the authority's not-found or replay
/// outcome is only reachable by a principal that could manage the schema.
pub async fn table_access(
    reader: &CatalogAuthority,
    catalog: &str,
    schema: &str,
    table: &str,
) -> Result<CatalogAccess, ApiError> {
    let resolved = if catalog == NATIVE_CATALOG {
        reader.get_native_table(schema, table).await
    } else {
        reader.get_table(catalog, schema, table).await
    };
    let resolved = match resolved {
        Ok(resolved) => resolved,
        Err(CatalogError::NotFound { .. }) => None,
        Err(error) => return Err(ApiError::from(error)),
    };
    Ok(resolved.map_or_else(
        || CatalogAccess::manage_schema(catalog, schema),
        |resolved| CatalogAccess::manage_table(catalog, schema, &resolved.id),
    ))
}

/// The not-found answer for a listing whose schema is hidden. It matches the
/// authority's own not-found for an absent schema.
pub fn schema_not_found(catalog: &str, schema: &str) -> ApiError {
    ApiError::from(CatalogError::NotFound {
        entity: "schema".to_string(),
        name: format!("{catalog}.{schema}"),
    })
}

fn scope_of(ctx: &RequestContext) -> Result<ControlPlaneScope, ApiError> {
    ControlPlaneScope::workspace_alias(&ctx.tenant, &ctx.workspace)
        .map_err(|error| ApiError::bad_request(error.to_string()))
}
