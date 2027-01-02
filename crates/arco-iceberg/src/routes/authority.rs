//! Exact-root catalog authority resolution for Iceberg routes.

use std::sync::Arc;

use arco_catalog::authz::formats::{FormatAccess, load_legacy_format_gate};
use arco_catalog::authz::object_access::{CallerView, CatalogAccess, ObjectPath};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::{CatalogAuthority, CatalogAuthorityKind, StateScope, Tier1Compactor};

use crate::context::IcebergRequestContext;
use crate::error::{IcebergError, IcebergResult};
use crate::state::IcebergState;

/// Write options for an Iceberg catalog mutation.
///
/// They carry the request's verified principal as the catalog caller
/// (ADR-045 phase P2): the write records it as actor and, after the scope's
/// format-capability marker, as the owner of a create, and binds the receipt.
/// They change no allow or deny decision: [`require`] makes it first.
pub(super) fn write_options(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
) -> arco_catalog::write_options::WriteOptions {
    let mut options = arco_catalog::write_options::WriteOptions::default()
        .with_actor(format!("iceberg-api:{}", ctx.tenant))
        .with_request_id(&ctx.request_id);
    if let Some(caller) = caller(ctx) {
        options = options.with_caller(caller);
    }
    if let Some(sink) = state.decision_sink.clone() {
        options = options.with_decision_sink(sink);
    }
    options
}

/// The verified caller of the request, when the hosting server injected a
/// principal.
pub(super) fn caller(
    ctx: &IcebergRequestContext,
) -> Option<arco_catalog::authz::enforce::CatalogCaller> {
    arco_catalog::authz::ownership::workspace_request_caller(
        &ctx.tenant,
        &ctx.workspace,
        ctx.user_id.as_deref(),
        &ctx.request_id,
    )
}

/// The catalog whose schemas are the Iceberg namespaces.
pub(super) const NATIVE_CATALOG: &str = "default";

/// Resolves the catalog of the Iceberg namespaces, and the schema of one, to
/// the stable IDs that a request is authorized on. A change binds the same path,
/// with [`WriteOptions::with_expected_path`].
///
/// [`WriteOptions::with_expected_path`]: arco_catalog::write_options::WriteOptions::with_expected_path
pub(super) async fn resolve_path(
    catalog: &CatalogAuthority,
    namespace: Option<&str>,
) -> IcebergResult<ObjectPath> {
    catalog
        .resolve_path(NATIVE_CATALOG, namespace)
        .await
        .map_err(IcebergError::from)
}

/// Requires `access` for a change by the request's principal.
pub(super) async fn require(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
    access: &CatalogAccess,
    operation: &'static str,
) -> IcebergResult<()> {
    state
        .object_authorizer
        .require(ctx, access, operation)
        .await
}

/// Requires `MODIFY` on the table a commit is for. An absent table is decided
/// at its schema, so only a principal that manages the schema learns that it
/// is absent.
pub(super) async fn require_commit(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
    schema: &ObjectPath,
    table_id: Option<&str>,
) -> IcebergResult<()> {
    let access = table_id.map_or_else(
        || CatalogAccess::manage_schema(schema),
        |id| CatalogAccess::commit_table(schema, id),
    );
    require(state, ctx, &access, "commit_table_denied").await
}

/// The view that this request's table reads are filtered by.
pub(super) async fn read_view(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
) -> IcebergResult<CallerView> {
    state.object_authorizer.read_view(ctx).await
}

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
    load_legacy_format_gate(&storage, access)
        .await
        .map_err(IcebergError::from)?;
    // Iceberg uses its own table commit service and has no indexed identity
    // pin. Guard both disclosure and publication at authority resolution.
    MetastoreLedger::new(storage)?
        .require_legacy_bootstrap()
        .await
        .map_err(|_| IcebergError::ServiceUnavailable {
            message: "scope_not_ready".into(),
            retry_after_seconds: Some(5),
        })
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

#[cfg(test)]
mod tests {
    use super::*;
    use arco_catalog::metastore::ledger::bootstrap::BOOTSTRAP_RECEIPT_PATH;
    use arco_core::storage::{MemoryBackend, WritePrecondition};
    use bytes::Bytes;

    #[tokio::test]
    async fn tenant_bound_bootstrap_blocks_iceberg_disclosure_and_publication() {
        let state = IcebergState::new(Arc::new(MemoryBackend::new()))
            .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess));
        let ctx = IcebergRequestContext {
            tenant: "acme".into(),
            workspace: "analytics".into(),
            request_id: "test".into(),
            idempotency_key: None,
            user_id: Some("owner".into()),
        };
        let storage = ctx
            .scoped_storage(Arc::clone(&state.storage))
            .expect("scope");
        read(&state, &ctx).await.expect("legacy scope");
        storage
            .put_raw(
                BOOTSTRAP_RECEIPT_PATH,
                Bytes::from_static(br#"{"version":2,"phase":"committed","indexed_identity":{}}"#),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("receipt");
        for result in [
            read(&state, &ctx).await,
            read_for_write(&state, &ctx).await,
            write(&state, &ctx).await,
        ] {
            assert!(matches!(
                result,
                Err(IcebergError::ServiceUnavailable { message, .. }) if message == "scope_not_ready"
            ));
        }
    }
}
