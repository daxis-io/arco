//! Exact-root catalog authority resolution for native API routes.

use std::sync::Arc;

use arco_catalog::authz::formats::{FormatAccess, load_format_gate};
use arco_catalog::{
    CatalogAuthority, CatalogAuthorityKind, StateScope, SyncCompactor, Tier1Compactor,
};
use arco_core::ScopedStorage;

use crate::context::RequestContext;
use crate::error::ApiError;
use crate::server::AppState;

/// Resolves the request's catalog authority for a write.
///
/// The production activation check (ADR-045 section 14.3) runs first: a scope
/// whose format-capability marker is invalid, bound to another scope, or
/// above this binary's reader or writer level is refused.
pub(super) async fn resolve(
    state: &AppState,
    ctx: &RequestContext,
) -> Result<CatalogAuthority, ApiError> {
    // The gate runs before any constructor that can write: the legacy
    // authority initializes its writer and publishes manifests.
    require_format_writes(state, ctx).await?;
    resolve_unchecked(state, ctx).await
}

async fn resolve_unchecked(
    state: &AppState,
    ctx: &RequestContext,
) -> Result<CatalogAuthority, ApiError> {
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    match state
        .catalog_authority_bindings()
        .resolve(&ctx.tenant, &ctx.workspace)
    {
        CatalogAuthorityKind::Legacy => {
            let compactor = state
                .sync_compactor()
                .unwrap_or_else(|| Arc::new(Tier1Compactor::new(storage.clone())));
            CatalogAuthority::legacy(storage, compactor)
                .await
                .map_err(ApiError::from)
        }
        CatalogAuthorityKind::ControlV1 => CatalogAuthority::control_v1_bound(
            storage,
            StateScope::new(&ctx.tenant, &ctx.workspace, "catalog"),
            state.catalog_authority_bindings().as_ref(),
        )
        .map_err(ApiError::from),
    }
}

/// Resolves the request's catalog authority for a read, after the production
/// activation check for reads (ADR-045 section 14.3).
pub(super) async fn resolve_read(
    state: &AppState,
    ctx: &RequestContext,
) -> Result<CatalogAuthority, ApiError> {
    resolve_read_with(state, ctx, CatalogAuthority::legacy_existing).await
}

/// Resolves the catalog authority of a handler that only reads the catalog.
///
/// Runs the same activation check as [`resolve_read`]. A legacy authority may
/// reuse a decoded snapshot that another request loaded, after reading the
/// current pointer and manifest. Handlers that go on to write use
/// [`resolve_read`].
pub(super) async fn resolve_shared_read(
    state: &AppState,
    ctx: &RequestContext,
) -> Result<CatalogAuthority, ApiError> {
    resolve_read_with(state, ctx, CatalogAuthority::legacy_existing_shared).await
}

async fn resolve_read_with(
    state: &AppState,
    ctx: &RequestContext,
    legacy: fn(ScopedStorage, Arc<dyn SyncCompactor>) -> CatalogAuthority,
) -> Result<CatalogAuthority, ApiError> {
    let authority = resolve_read_unchecked(state, ctx, legacy)?;
    authority
        .format_gate(FormatAccess::Read)
        .await
        .map_err(ApiError::from)?;
    Ok(authority)
}

/// Refuses a write in a scope whose format-capability marker this binary
/// cannot write (ADR-045 section 14.3), for write paths that resolve the
/// authority for reading, such as Delta staging and commits.
pub(super) async fn require_format_writes(
    state: &AppState,
    ctx: &RequestContext,
) -> Result<(), ApiError> {
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    load_format_gate(&storage, FormatAccess::Write)
        .await
        .map_err(ApiError::from)?;
    Ok(())
}

fn resolve_read_unchecked(
    state: &AppState,
    ctx: &RequestContext,
    legacy: fn(ScopedStorage, Arc<dyn SyncCompactor>) -> CatalogAuthority,
) -> Result<CatalogAuthority, ApiError> {
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    match state
        .catalog_authority_bindings()
        .resolve(&ctx.tenant, &ctx.workspace)
    {
        CatalogAuthorityKind::Legacy => {
            let compactor = state
                .sync_compactor()
                .unwrap_or_else(|| Arc::new(Tier1Compactor::new(storage.clone())));
            Ok(legacy(storage, compactor))
        }
        CatalogAuthorityKind::ControlV1 => CatalogAuthority::control_v1_bound(
            storage,
            StateScope::new(&ctx.tenant, &ctx.workspace, "catalog"),
            state.catalog_authority_bindings().as_ref(),
        )
        .map_err(ApiError::from),
    }
}

pub(super) fn reject_table_commit_for_control_v1(
    state: &AppState,
    ctx: &RequestContext,
) -> Result<(), ApiError> {
    if state
        .catalog_authority_bindings()
        .resolve(&ctx.tenant, &ctx.workspace)
        == CatalogAuthorityKind::ControlV1
    {
        return Err(ApiError::catalog_table_commit_disabled());
    }
    Ok(())
}
