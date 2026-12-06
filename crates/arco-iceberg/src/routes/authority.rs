//! Exact-root catalog authority resolution for Iceberg routes.

use std::sync::Arc;

use arco_catalog::authz::formats::{FormatAccess, load_format_gate};
use arco_catalog::{CatalogAuthority, CatalogAuthorityKind, StateScope, Tier1Compactor};

use crate::context::IcebergRequestContext;
use crate::error::{IcebergError, IcebergResult};
use crate::state::IcebergState;

pub(super) fn is_control_v1(state: &IcebergState, ctx: &IcebergRequestContext) -> bool {
    state
        .catalog_authority_bindings
        .resolve(&ctx.tenant, &ctx.workspace)
        == CatalogAuthorityKind::ControlV1
}

/// Resolves the request's catalog authority for a read, after the production
/// activation check for reads (ADR-045 section 14.3).
pub(super) async fn read(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
) -> IcebergResult<CatalogAuthority> {
    require_format_access(state, ctx, FormatAccess::Read).await?;
    read_unchecked(state, ctx)
}

/// Resolves the catalog authority of a handler that reads the catalog and
/// then writes (a commit, drop, register or property update), after the
/// production activation check for writes (ADR-045 section 14.3).
pub(super) async fn read_for_write(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
) -> IcebergResult<CatalogAuthority> {
    require_format_access(state, ctx, FormatAccess::Write).await?;
    read_unchecked(state, ctx)
}

/// Refuses a request in a scope whose format-capability marker this binary
/// cannot serve for `access`: an invalid marker, a marker bound to another
/// scope, or one above this binary's levels (ADR-045 section 14.3).
async fn require_format_access(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
    access: FormatAccess,
) -> IcebergResult<()> {
    let storage = ctx.scoped_storage(Arc::clone(&state.storage))?;
    load_format_gate(&storage, access)
        .await
        .map_err(IcebergError::from)?;
    Ok(())
}

fn read_unchecked(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
) -> IcebergResult<CatalogAuthority> {
    let storage = ctx.scoped_storage(Arc::clone(&state.storage))?;
    if is_control_v1(state, ctx) {
        return CatalogAuthority::control_v1_bound(
            storage,
            StateScope::new(&ctx.tenant, &ctx.workspace, "catalog"),
            state.catalog_authority_bindings.as_ref(),
        )
        .map_err(IcebergError::from);
    }
    Ok(CatalogAuthority::legacy_existing(
        storage.clone(),
        Arc::new(Tier1Compactor::new(storage)),
    ))
}

pub(super) async fn write(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
) -> IcebergResult<CatalogAuthority> {
    require_format_access(state, ctx, FormatAccess::Write).await?;
    let storage = ctx.scoped_storage(Arc::clone(&state.storage))?;
    if is_control_v1(state, ctx) {
        return CatalogAuthority::control_v1_bound(
            storage,
            StateScope::new(&ctx.tenant, &ctx.workspace, "catalog"),
            state.catalog_authority_bindings.as_ref(),
        )
        .map_err(IcebergError::from);
    }
    let compactor = state.create_compactor(&storage)?;
    CatalogAuthority::legacy(storage, compactor)
        .await
        .map_err(IcebergError::from)
}

pub(super) fn reject_table_commit_for_control_v1(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
) -> IcebergResult<()> {
    if is_control_v1(state, ctx) {
        return Err(IcebergError::ServiceUnavailable {
            message: "catalog_authority_table_commit_disabled: Iceberg metadata commits are not enabled for the control/v1 catalog-DDL pilot"
                .to_string(),
            retry_after_seconds: Some(5),
        });
    }
    Ok(())
}
