//! Object-level authorization for the catalog routes.
//!
//! Native catalog, schema and table DDL and table reads authorize against the same compiled
//! permission view and table model as the Unity Catalog facade, through
//! `AppState::catalog_permissions` and [`arco_uc::catalog_access`]. The native
//! API addresses schemas as namespaces of the implicit [`NATIVE_CATALOG`]
//! catalog, so a native namespace `ns` is the schema `ns` of that catalog.
//!
//! A route resolves the names in its request to an [`ObjectPath`] once
//! ([`resolve_path`]), decides on the stable IDs in it, and binds the same path
//! to the change it commits.
//!
//! The control-plane transaction service authorizes its catalog operations with
//! the same [`require`], over HTTP, gRPC and root transactions, and so do the
//! Iceberg REST routes through [`IcebergAuthorizer`].

use std::sync::Arc;

use arco_catalog::writer::Table;
use arco_catalog::{
    CatalogAuthority, CatalogAuthorityKind, CatalogError, CompletedChanges, KeyedTableReplay,
    MutationTarget, TableExpectation, WriteOptions,
};
use arco_core::ControlPlaneScope;
use arco_iceberg::context::IcebergRequestContext;
use arco_iceberg::error::{IcebergError, IcebergResult};
use arco_iceberg::state::ObjectAuthorizer;
use arco_uc::catalog_access::{CallerView, CatalogAccess, ObjectPath};
use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use crate::context::RequestContext;
use crate::error::ApiError;
use crate::server::AppState;

use super::catalog_authority;

/// Catalog that native namespaces belong to.
pub const NATIVE_CATALOG: &str = "default";

/// Returns the request principal, or the refusal that [`require`] gives without
/// one.
///
/// # Errors
///
/// Returns `403` when the request has no principal.
pub fn require_principal<'a>(
    ctx: &'a RequestContext,
    operation: &str,
) -> Result<&'a str, ApiError> {
    ctx.user_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| ApiError::forbidden(format!("{operation}:unauthenticated_principal")))
}

/// Resolves the catalog, and the schema in it, that `operation` is decided on.
///
/// The caller also passes the path to the change, with
/// [`WriteOptions::with_expected_path`](arco_catalog::WriteOptions::with_expected_path).
///
/// # Errors
///
/// Returns `403` when the request has no principal, before anything is read,
/// and catalog read errors. A name that does not resolve is not an error:
/// [`require`] then refuses everyone but a metastore administrator.
pub async fn resolve_path(
    state: &AppState,
    ctx: &RequestContext,
    catalog: &str,
    schema: Option<&str>,
    operation: &str,
) -> Result<ObjectPath, ApiError> {
    require_principal(ctx, operation)?;
    catalog_authority::resolve_read(state, ctx)
        .await?
        .resolve_path(catalog, schema)
        .await
        .map_err(ApiError::from)
}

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
    require_view(state, ctx, access, operation).await.map(drop)
}

/// As [`require`], and returns the permission view that admitted the request, for
/// what the same request shows afterwards.
///
/// A stale view admits nothing, so the returned one meets the rule of
/// [`TableReadView::resolve`].
pub async fn require_view(
    state: &AppState,
    ctx: &RequestContext,
    access: &CatalogAccess,
    operation: &str,
) -> Result<TableReadView, ApiError> {
    let denied = |reason: &str| ApiError::forbidden(format!("{operation}:{reason}"));
    let principal = require_principal(ctx, operation)?;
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
        .map_err(|denial| match operation {
            // The unmet requirement depends on whether the name resolved.
            "update_table_denied"
            | "drop_table_denied"
            | "rename_table_denied"
            | "commit_table_denied" => denied(denial.mutation_reason()),
            _ => denied(&denial.reason()),
        })?;
    Ok(TableReadView(CallerView::new(
        permissions,
        principal,
        scope.metastore_id(),
        &ctx.request_id,
    )))
}

/// The permission view a table read or listing is evaluated on.
///
/// Built before any object is consulted, so the response does not depend on
/// whether the object exists. A missing principal is `403`; a view that is
/// unavailable or not fresh is `503`.
pub struct TableReadView(CallerView);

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
            Some(permissions) if permissions.fresh => Ok(Self(CallerView::new(
                permissions,
                principal,
                scope.metastore_id(),
                &ctx.request_id,
            ))),
            _ => Err(ApiError::table_authorization_unavailable()),
        }
    }

    pub(crate) fn allows(&self, access: &CatalogAccess) -> bool {
        self.0.allows(access)
    }

    /// Whether the caller may list tables in the schema.
    #[must_use]
    pub fn may_list(&self, schema: &ObjectPath) -> bool {
        self.0.tables().may_list(schema)
    }

    /// Whether the caller may see the catalog.
    #[must_use]
    pub fn catalog_visible(&self, path: &ObjectPath) -> bool {
        self.0.tables().catalog_visible(path)
    }

    /// Whether the caller may see the schema.
    #[must_use]
    pub fn schema_visible(&self, path: &ObjectPath) -> bool {
        self.0.tables().schema_visible(path)
    }

    /// Whether the caller still has any right in the workspace.
    #[must_use]
    pub fn is_admitted(&self) -> bool {
        self.0.is_admitted()
    }

    /// Whether the caller may see the table's storage fields too.
    #[must_use]
    pub fn table_loadable(&self, schema: &ObjectPath, table: &Table) -> bool {
        self.0.tables().table_loadable(schema, table)
    }

    /// Whether the caller may see the table on a point read or listing.
    #[must_use]
    pub fn table_visible(&self, schema: &ObjectPath, table: &Table) -> bool {
        self.0.tables().table_visible(schema, table)
    }
}

/// What the caller finished earlier with the key of this request, if the scope
/// keeps receipts that name their caller.
///
/// A retry asks this before anything else. The names in it may lead to nothing
/// now, or to another object, so they cannot authorize it.
pub async fn completed_changes(
    state: &AppState,
    ctx: &RequestContext,
) -> Result<Option<CompletedChanges>, ApiError> {
    let kind = state
        .catalog_authority_bindings()
        .resolve(&ctx.tenant, &ctx.workspace);
    if ctx.idempotency_key.is_none()
        || ctx.user_id.as_deref().is_none_or(str::is_empty)
        || kind != CatalogAuthorityKind::ControlV1
    {
        return Ok(None);
    }
    // Only the create itself can read the head format of this fixture, and it
    // answers from the receipt there.
    #[cfg(feature = "test-utils")]
    if state.inline_catalog_fixture.is_some() {
        return Ok(None);
    }
    let authority = catalog_authority::resolve(state, ctx).await?;
    Ok(authority.into_completed_changes())
}

/// Lets a metastore administrator retry with a receipt that does not name its
/// principal or its object. Everyone else is refused it (ADR-045 section 7.5).
pub async fn with_receipt_access(
    state: &AppState,
    ctx: &RequestContext,
    options: WriteOptions,
) -> WriteOptions {
    let kind = state
        .catalog_authority_bindings()
        .resolve(&ctx.tenant, &ctx.workspace);
    if ctx.idempotency_key.is_none() || kind != CatalogAuthorityKind::ControlV1 {
        return options;
    }
    match TableReadView::resolve(state, ctx).await {
        Ok(view) if view.0.is_administrator() => options.with_unattributed_receipts(),
        _ => options,
    }
}

/// The view that decides what the answer to a finished change may show. `None`
/// for a caller without any right, or when the view is unavailable or stale: the
/// request is then refused like a new one.
pub async fn completed_change_view(state: &AppState, ctx: &RequestContext) -> Option<CallerView> {
    let view = TableReadView::resolve(state, ctx).await.ok()?;
    Some(view.0).filter(CallerView::is_admitted)
}

/// The answer to a finished create. Without current read access to the recorded
/// object it is the status only (ADR-045 section 7.3).
pub fn completed_create<T: serde::Serialize>(content: Option<T>) -> Response {
    content.map_or_else(
        || Json(serde_json::json!({"status": "committed", "replayed": true})).into_response(),
        |content| (StatusCode::CREATED, Json(content)).into_response(),
    )
}

/// Decides the Iceberg REST routes with the same rules and permission view as
/// the native ones.
pub struct IcebergAuthorizer(pub Arc<AppState>);

fn native_context(ctx: &IcebergRequestContext) -> RequestContext {
    RequestContext {
        tenant: ctx.tenant.clone(),
        workspace: ctx.workspace.clone(),
        user_id: ctx.user_id.clone(),
        groups: Vec::new(),
        request_id: ctx.request_id.clone(),
        idempotency_key: ctx.idempotency_key.clone(),
    }
}

fn iceberg_error(error: &ApiError) -> IcebergError {
    let message = error.message().to_string();
    match error.status() {
        StatusCode::FORBIDDEN => IcebergError::Forbidden { message },
        StatusCode::SERVICE_UNAVAILABLE => IcebergError::ServiceUnavailable {
            message,
            retry_after_seconds: Some(5),
        },
        _ => IcebergError::Internal { message },
    }
}

#[async_trait::async_trait]
impl ObjectAuthorizer for IcebergAuthorizer {
    async fn require(
        &self,
        ctx: &IcebergRequestContext,
        access: &CatalogAccess,
        operation: &'static str,
    ) -> IcebergResult<()> {
        require(&self.0, &native_context(ctx), access, operation)
            .await
            .map_err(|error| iceberg_error(&error))
    }

    fn require_principal(
        &self,
        ctx: &IcebergRequestContext,
        operation: &'static str,
    ) -> IcebergResult<()> {
        require_principal(&native_context(ctx), operation)
            .map(|_| ())
            .map_err(|error| iceberg_error(&error))
    }

    async fn read_view(&self, ctx: &IcebergRequestContext) -> IcebergResult<CallerView> {
        TableReadView::resolve(&self.0, &native_context(ctx))
            .await
            .map(|view| view.0)
            .map_err(|error| iceberg_error(&error))
    }
}

/// Authorizes a table update or drop addressed by name and returns the table
/// identity the mutation must bind at commit.
///
/// `replay` is the read-only receipt probe for this request's key. When it
/// finds a receipt that admits the caller, the target is the table that
/// receipt recorded, in the schema that held it, not whatever the names resolve
/// to now. A receipt that does not record them admits only a metastore
/// administrator. Without a receipt the target is the table the name
/// resolves to, and an absent name is authorized at its schema, so the
/// authority's not-found outcome is only reachable by a principal that could
/// manage the schema. The returned expectation and schema path carry that
/// decision into the mutation, which admits only those live identities, and only
/// a receipt the decision covers.
///
/// The mutation looks the receipt up again. One committed after the probe may
/// need a different decision than the one made here; the mutation then refuses
/// it, and a new request finds it and is authorized for it.
///
/// The name is resolved before the probe runs, so a name that a concurrent
/// attempt with the same key already dropped always has a receipt to find.
/// Both are reads, and no write authority exists until this returns.
pub async fn authorize_table_mutation(
    state: &AppState,
    ctx: &RequestContext,
    reader: &CatalogAuthority,
    replay: impl Future<Output = Result<Option<KeyedTableReplay>, CatalogError>>,
    schema: &str,
    table: &str,
    operation: &str,
) -> Result<(TableExpectation, ObjectPath), ApiError> {
    let path = reader
        .resolve_path(NATIVE_CATALOG, Some(schema))
        .await
        .map_err(ApiError::from)?;
    let current = current_table_id(reader, schema, table).await?;
    let target = MutationTarget::resolve(path, current, replay.await);
    let path = target.path().clone();
    let access = target.table_id().map_or_else(
        || CatalogAccess::manage_schema(&path),
        |id| CatalogAccess::manage_table(&path, id),
    );
    require(state, ctx, &access, operation).await?;
    Ok((target.admit().map_err(ApiError::from)?, path))
}

/// The stable ID a native table name resolves to now, or `None` when it does
/// not resolve.
async fn current_table_id(
    reader: &CatalogAuthority,
    schema: &str,
    table: &str,
) -> Result<Option<String>, ApiError> {
    match reader.get_native_table(schema, table).await {
        Ok(resolved) => Ok(resolved.map(|table| table.id)),
        Err(CatalogError::NotFound { .. }) => Ok(None),
        Err(error) => Err(ApiError::from(error)),
    }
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
