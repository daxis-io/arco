//! Exact-root catalog authority resolution for native API routes.

use std::sync::Arc;

use arco_catalog::authz::formats::{FormatAccess, load_format_gate};
use arco_catalog::{CatalogAuthority, CatalogAuthorityKind, StateScope, Tier1Compactor};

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
    let authority = resolve_read_unchecked(state, ctx)?;
    authority
        .format_gate(FormatAccess::Read)
        .await
        .map_err(ApiError::from)?;
    Ok(authority)
}

/// A selected Delta publication does not consult a permission source.
///
/// Its caller checked the receipt. Pair that with the same read activation
/// check in one bounded marker read on capable backends.
pub(super) async fn resolve_delta_resume(
    state: &AppState,
    ctx: &RequestContext,
) -> Result<CatalogAuthority, ApiError> {
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    arco_catalog::authz::formats::load_legacy_format_gate(&storage, FormatAccess::Read)
        .await
        .map_err(ApiError::from)?;
    resolve_read_unchecked(state, ctx)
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
            Ok(CatalogAuthority::legacy_existing(storage, compactor))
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
