//! Object-level authorization for native catalog routes.
//!
//! Native DDL, lineage writes, and browser URL minting authorize against the
//! same compiled permission view as the Unity Catalog facade and the managed
//! Delta routes (`AppState::catalog_permissions`), using the shared
//! requirement model in [`arco_uc::catalog_access`]. The native API addresses
//! schemas as namespaces of the implicit [`NATIVE_CATALOG`] catalog, so a
//! native namespace `ns` is the schema securable `default.ns`.

use arco_catalog::{CatalogAuthority, CatalogError};
use arco_core::ControlPlaneScope;
use arco_uc::catalog_access::CatalogAccess;

use crate::context::RequestContext;
use crate::error::ApiError;
use crate::server::AppState;

/// Catalog that native namespaces belong to.
pub const NATIVE_CATALOG: &str = "default";

/// Authorizes `access` for the request principal, fail-closed.
///
/// Returns `403` with a stable `{operation}:{reason}` message when the request
/// has no principal, the scope's permission view is unavailable, stale, or not
/// admitted, or any requirement is unmet.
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
    let scope = ControlPlaneScope::workspace_alias(&ctx.tenant, &ctx.workspace)
        .map_err(|error| ApiError::bad_request(error.to_string()))?;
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
