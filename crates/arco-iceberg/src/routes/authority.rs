//! Exact-root catalog authority resolution for Iceberg routes.

use std::sync::Arc;

use arco_catalog::authz::formats::{FormatAccess, load_legacy_format_gate};
use arco_catalog::authz::object_access::{CallerView, CatalogAccess, ObjectPath};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::write_options::WriteOptions;
use arco_catalog::writer::Table;
use arco_catalog::{
    CatalogAuthority, CatalogAuthorityKind, RecordedCreate, StateScope, Tier1Compactor,
};

use crate::context::IcebergRequestContext;
use crate::error::{IcebergError, IcebergResult};
use crate::state::IcebergState;

/// Write options for an Iceberg catalog mutation.
///
/// They carry the request's verified principal as the catalog caller
/// (ADR-045 phase P2): the write records it as actor and, after the scope's
/// format-capability marker, as the owner of a create, and binds the receipt.
/// They change no allow or deny decision: [`require`] makes it first.
pub(super) fn write_options(state: &IcebergState, ctx: &IcebergRequestContext) -> WriteOptions {
    let mut options = WriteOptions::default()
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

/// Refuses a change without a principal before the catalog is read, so that the
/// answer does not depend on the state of the workspace.
pub(super) fn require_principal(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
    operation: &'static str,
) -> IcebergResult<()> {
    state.object_authorizer.require_principal(ctx, operation)
}

/// Lets a metastore administrator retry with a receipt that does not name its
/// principal or its object. Everyone else is refused it (ADR-045 section 7.5).
pub(super) async fn with_receipt_access(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
    options: WriteOptions,
) -> WriteOptions {
    if ctx.idempotency_key.is_none() || !is_control_v1(state, ctx) {
        return options;
    }
    match read_view(state, ctx).await {
        Ok(view) if view.is_administrator() => options.with_unattributed_receipts(),
        _ => options,
    }
}

/// Requires that the caller may read the table that an earlier attempt of its
/// create or registration made, before the answer shows it (ADR-045 section 7.3).
pub(super) async fn require_replay_read(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
    schema: &ObjectPath,
    table: &Table,
) -> IcebergResult<()> {
    let view = read_view(state, ctx).await?;
    if view.tables().table_loadable(schema, table) {
        return Ok(());
    }
    Err(read_access_required())
}

/// What a retry of a finished create or registration is told instead of a refusal
/// that depends on whether the table still exists.
#[derive(Default)]
pub(super) struct ReplayDenial(Option<IcebergError>);

impl ReplayDenial {
    /// Decides on the recorded table ID, whether or not the table still exists.
    pub(super) async fn of(
        state: &IcebergState,
        ctx: &IcebergRequestContext,
        schema: &ObjectPath,
        recorded: Option<&RecordedCreate>,
    ) -> IcebergResult<Self> {
        let Some(recorded) = recorded.filter(|recorded| recorded.committed) else {
            return Ok(Self(None));
        };
        let view = read_view(state, ctx).await?;
        let readable = view.tables().table_id_loadable(schema, &recorded.id);
        Ok(Self((!readable).then(read_access_required)))
    }

    /// Replaces the refusal of a step by the one for a caller without read access. A
    /// server error stays: the retry can still have a publication to finish, and its
    /// client has to send it again.
    pub(super) fn instead_of<T>(&mut self, outcome: IcebergResult<T>) -> IcebergResult<T> {
        match outcome {
            Err(error) if !error.status_code().is_server_error() => {
                Err(self.0.take().unwrap_or(error))
            }
            outcome => outcome,
        }
    }
}

/// Requires that the caller may see the namespace that an earlier attempt of its
/// create made, whether or not it still exists.
pub(super) async fn require_recorded_namespace_read(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
    path: &ObjectPath,
    namespace: &str,
    recorded: Option<RecordedCreate>,
) -> IcebergResult<()> {
    let Some(recorded) = recorded.filter(|recorded| recorded.committed) else {
        return Ok(());
    };
    let schema = path.clone().with_schema(namespace, Some(recorded.id));
    let view = read_view(state, ctx).await?;
    if view.tables().schema_visible(&schema) {
        return Ok(());
    }
    Err(read_access_required())
}

fn read_access_required() -> IcebergError {
    IcebergError::Forbidden {
        message: "completed_read_access_required".to_string(),
    }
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

/// Whether the caller already dropped the namespace with the key in `options`, and
/// still manages the schema that the receipt recorded. Its name may lead to nothing
/// now, or to another schema.
pub(super) async fn finished_namespace_drop(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
    catalog: &CatalogAuthority,
    namespace: &str,
    options: &WriteOptions,
) -> IcebergResult<bool> {
    let Some(changes) = catalog.clone().into_completed_changes() else {
        return Ok(false);
    };
    let dropped = changes
        .dropped_schema(NATIVE_CATALOG, namespace, false, options.clone())
        .await
        .map_err(IcebergError::from)?;
    let Some(dropped) = dropped else {
        return Ok(false);
    };
    let Ok(view) = read_view(state, ctx).await else {
        return Ok(false);
    };
    Ok(view.is_admitted() && view.allows(&CatalogAccess::manage_schema(&dropped)))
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
