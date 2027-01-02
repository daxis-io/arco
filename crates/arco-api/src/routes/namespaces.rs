//! Namespace API routes.
//!
//! Provides CRUD operations for namespaces within a tenant/workspace.
//!
//! ## Routes
//!
//! - `POST   /namespaces` - Create a namespace
//! - `GET    /namespaces` - List all namespaces
//! - `GET    /namespaces/{name}` - Get namespace by name
//! - `DELETE /namespaces/{name}` - Delete a namespace

use std::sync::Arc;

use axum::extract::{Path, Query as AxumQuery, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use arco_catalog::CatalogAuthorityKind;
use arco_catalog::idempotency::replay_target_unavailable;
use arco_uc::catalog_access::CatalogAccess;

use crate::context::RequestContext;
use crate::error::ApiError;
use crate::error::ApiErrorBody;
use crate::routes::catalog_authority;
use crate::routes::catalog_authz::{self, NATIVE_CATALOG};
use crate::routes::pagination::{ListPageQuery, catalog_list_request, page_by_key};
use crate::server::AppState;

/// Request to create a namespace.
#[derive(Debug, Deserialize, ToSchema)]
pub struct CreateNamespaceRequest {
    /// Namespace name (must be unique within workspace).
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
}

/// Namespace response.
#[derive(Debug, Serialize, ToSchema)]
pub struct NamespaceResponse {
    /// Namespace ID.
    pub id: String,
    /// Namespace name.
    pub name: String,
    /// Optional description.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Creation timestamp (ISO 8601).
    pub created_at: String,
    /// Last update timestamp (ISO 8601).
    pub updated_at: String,
}

/// List namespaces response.
#[derive(Debug, Serialize, ToSchema)]
pub struct ListNamespacesResponse {
    /// List of namespaces.
    pub namespaces: Vec<NamespaceResponse>,
    /// Cursor for the next page, when more namespaces are available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Creates namespace routes.
pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/namespaces", post(create_namespace).get(list_namespaces))
        .route(
            "/namespaces/:name",
            get(get_namespace).delete(delete_namespace),
        )
}

/// Create a namespace.
///
/// POST /api/v1/namespaces
#[utoipa::path(
    post,
    path = "/api/v1/namespaces",
    tag = "namespaces",
    request_body = CreateNamespaceRequest,
    responses(
        (status = 201, description = "Namespace created", body = NamespaceResponse),
        (status = 400, description = "Bad request", body = ApiErrorBody),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 403, description = "Forbidden", body = ApiErrorBody),
        (status = 409, description = "Conflict", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
#[allow(clippy::too_many_lines)]
pub(crate) async fn create_namespace(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateNamespaceRequest>,
) -> Result<Response, ApiError> {
    tracing::info!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        namespace = %req.name,
        "Creating namespace"
    );

    catalog_authority::require_format_writes(&state, &ctx).await?;
    let path =
        catalog_authz::resolve_path(&state, &ctx, NATIVE_CATALOG, None, "create_schema_denied")
            .await?;
    catalog_authz::require(
        &state,
        &ctx,
        &CatalogAccess::create_schema(&path),
        "create_schema_denied",
    )
    .await?;

    let options = crate::context::catalog_write_options(&state, &ctx)
        .with_actor(format!("api:{}", ctx.tenant))
        .with_request_id(&ctx.request_id)
        .with_expected_path(path.clone());

    let options = if let Some(key) = ctx.idempotency_key.as_ref() {
        options.with_idempotency_key(key)
    } else {
        options
    };
    let options = catalog_authz::with_receipt_access(&state, &ctx, options).await;

    let authority = catalog_authority::resolve(&state, &ctx).await?;
    let recorded = authority
        .recorded_native_namespace(&req.name, req.description.as_deref(), &options)
        .await
        .map_err(ApiError::from)?;
    if let Some(recorded) = recorded.filter(|recorded| recorded.committed) {
        // Decided on the recorded ID, whether or not the namespace still exists.
        let schema = path.with_schema(&req.name, Some(recorded.id));
        let view = catalog_authz::TableReadView::resolve(&state, &ctx).await?;
        if !view.schema_visible(&schema) {
            return match authority.kind() {
                CatalogAuthorityKind::ControlV1 => {
                    Ok(catalog_authz::completed_create::<NamespaceResponse>(None))
                }
                CatalogAuthorityKind::Legacy => Err(ApiError::from(replay_target_unavailable())),
            };
        }
    }

    let ns = authority
        .create_native_namespace(&req.name, req.description.as_deref(), options)
        .await
        .map_err(ApiError::from)?;

    let response = NamespaceResponse {
        id: ns.id,
        name: ns.name,
        description: ns.description,
        created_at: format_timestamp(ns.created_at),
        updated_at: format_timestamp(ns.updated_at),
    };

    Ok((StatusCode::CREATED, Json(response)).into_response())
}

/// List all namespaces.
///
/// GET /api/v1/namespaces
#[utoipa::path(
    get,
    path = "/api/v1/namespaces",
    tag = "namespaces",
    params(
        ("limit" = Option<usize>, Query, minimum = 1, maximum = 500, description = "Maximum number of namespaces to return (default 100, max 500)"),
        ("cursor" = Option<String>, Query, description = "Opaque cursor returned by the previous page")
    ),
    responses(
        (status = 200, description = "Namespaces listed", body = ListNamespacesResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn list_namespaces(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    AxumQuery(query): AxumQuery<ListPageQuery>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        "Listing namespaces"
    );

    let reader = catalog_authority::resolve_read(&state, &ctx).await?;

    let (namespaces, next_cursor) = if reader.kind() == CatalogAuthorityKind::Legacy {
        page_by_key(
            reader
                .list_native_namespaces()
                .await
                .map_err(ApiError::from)?,
            &query,
            |namespace| &namespace.name,
        )?
    } else {
        let page = reader
            .list_native_namespaces_page(catalog_list_request(&query)?)
            .await
            .map_err(ApiError::from)?;
        let next = page.next_page_token().map(str::to_string);
        (page.into_items(), next)
    };
    let namespaces = namespaces
        .into_iter()
        .map(|ns| NamespaceResponse {
            id: ns.id,
            name: ns.name,
            description: ns.description,
            created_at: format_timestamp(ns.created_at),
            updated_at: format_timestamp(ns.updated_at),
        })
        .collect();

    Ok(Json(ListNamespacesResponse {
        namespaces,
        next_cursor,
    }))
}

/// Get a namespace by name.
///
/// GET /api/v1/namespaces/{name}
#[utoipa::path(
    get,
    path = "/api/v1/namespaces/{name}",
    tag = "namespaces",
    params(
        ("name" = String, Path, description = "Namespace name")
    ),
    responses(
        (status = 200, description = "Namespace found", body = NamespaceResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn get_namespace(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        namespace = %name,
        "Getting namespace"
    );

    let reader = catalog_authority::resolve_read(&state, &ctx).await?;

    let ns = reader
        .get_native_namespace(&name)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Namespace not found: {name}")))?;

    let response = NamespaceResponse {
        id: ns.id,
        name: ns.name,
        description: ns.description,
        created_at: format_timestamp(ns.created_at),
        updated_at: format_timestamp(ns.updated_at),
    };

    Ok(Json(response))
}

/// Delete a namespace.
///
/// DELETE /api/v1/namespaces/{name}
#[utoipa::path(
    delete,
    path = "/api/v1/namespaces/{name}",
    tag = "namespaces",
    params(
        ("name" = String, Path, description = "Namespace name")
    ),
    responses(
        (status = 204, description = "Namespace deleted"),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 403, description = "Forbidden", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn delete_namespace(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        namespace = %name,
        "Deleting namespace"
    );

    catalog_authority::require_format_writes(&state, &ctx).await?;
    let options = crate::context::catalog_write_options(&state, &ctx)
        .with_actor(format!("api:{}", ctx.tenant))
        .with_request_id(&ctx.request_id);
    let options = if let Some(key) = ctx.idempotency_key.as_ref() {
        options.with_idempotency_key(key)
    } else {
        options
    };
    let options = catalog_authz::with_receipt_access(&state, &ctx, options).await;
    if let Some(changes) = catalog_authz::completed_changes(&state, &ctx).await?
        && let Some(dropped) = changes
            .dropped_schema(NATIVE_CATALOG, &name, false, options.clone())
            .await
            .map_err(ApiError::from)?
        && let Some(view) = catalog_authz::completed_change_view(&state, &ctx).await
        && view.allows(&CatalogAccess::manage_schema(&dropped))
    {
        return Ok(StatusCode::NO_CONTENT);
    }
    let path = catalog_authz::resolve_path(
        &state,
        &ctx,
        NATIVE_CATALOG,
        Some(&name),
        "delete_schema_denied",
    )
    .await?;
    catalog_authz::require(
        &state,
        &ctx,
        &CatalogAccess::manage_schema(&path),
        "delete_schema_denied",
    )
    .await?;

    let options = options.with_expected_path(path);
    catalog_authority::resolve(&state, &ctx)
        .await?
        .delete_native_namespace(&name, options)
        .await
        .map_err(ApiError::from)?;

    Ok(StatusCode::NO_CONTENT)
}

/// Format a millisecond timestamp as ISO 8601.
fn format_timestamp(millis: i64) -> String {
    chrono::DateTime::from_timestamp_millis(millis)
        .map_or_else(|| millis.to_string(), |dt| dt.to_rfc3339())
}
