//! Table API routes.
//!
//! Provides CRUD operations for tables within a namespace.
//!
//! ## Routes
//!
//! - `POST   /namespaces/{ns}/tables` - Register a table
//! - `GET    /namespaces/{ns}/tables` - List tables in namespace
//! - `GET    /namespaces/{ns}/tables/{name}` - Get table by name
//! - `PUT    /namespaces/{ns}/tables/{name}` - Update table
//! - `DELETE /namespaces/{ns}/tables/{name}` - Drop table

#![allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]

use std::sync::Arc;

use axum::extract::{Path, Query as AxumQuery, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use arco_uc::catalog_access::CatalogAccess;

use crate::context::RequestContext;
use crate::error::ApiError;
use crate::error::ApiErrorBody;
use crate::routes::catalog_authority;
use crate::routes::catalog_authz;
use crate::routes::pagination::{ListPageQuery, catalog_list_request, page_by_key};
use crate::server::AppState;
use arco_core::TableFormat;

/// Request to register a table.
#[derive(Debug, Deserialize, ToSchema)]
pub struct RegisterTableRequest {
    /// Table name (must be unique within namespace).
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Optional table format (`delta`, `iceberg`, `parquet`), defaults to `delta`.
    pub format: Option<String>,
    /// Table schema (columns).
    pub columns: Vec<ColumnDefinition>,
}

/// Column definition for table registration.
#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct ColumnDefinition {
    /// Column name.
    pub name: String,
    /// Column data type.
    pub data_type: String,
    /// Whether the column is nullable.
    #[serde(default = "default_true")]
    pub nullable: bool,
    /// Optional description.
    pub description: Option<String>,
}

fn default_true() -> bool {
    true
}

/// Request to update a table.
#[derive(Debug, Deserialize, ToSchema)]
pub struct UpdateTableRequest {
    /// Optional new description.
    pub description: Option<String>,
}

/// Table response.
#[derive(Debug, Serialize, ToSchema)]
pub struct TableResponse {
    /// Table ID.
    pub id: String,
    /// Namespace name.
    pub namespace: String,
    /// Table name.
    pub name: String,
    /// Optional description.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Effective table format.
    pub format: String,
    /// Table columns.
    pub columns: Vec<ColumnResponse>,
    /// Creation timestamp (ISO 8601).
    pub created_at: String,
    /// Last update timestamp (ISO 8601).
    pub updated_at: String,
}

/// Column response.
#[derive(Debug, Serialize, ToSchema)]
pub struct ColumnResponse {
    /// Column ID.
    pub id: String,
    /// Column name.
    pub name: String,
    /// Column data type.
    pub data_type: String,
    /// Whether the column is nullable.
    pub nullable: bool,
    /// Column position (0-indexed).
    pub position: i32,
    /// Optional description.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// List tables response.
#[derive(Debug, Serialize, ToSchema)]
pub struct ListTablesResponse {
    /// List of tables.
    pub tables: Vec<TableResponse>,
    /// Cursor for the next page, when more tables are available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Creates table routes.
pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route(
            "/namespaces/:namespace/tables",
            post(register_table).get(list_tables),
        )
        .route(
            "/namespaces/:namespace/tables/:name",
            get(get_table).put(update_table).delete(drop_table),
        )
}

/// Register a table.
///
/// POST /api/v1/namespaces/{namespace}/tables
#[utoipa::path(
    post,
    path = "/api/v1/namespaces/{namespace}/tables",
    tag = "tables",
    params(
        ("namespace" = String, Path, description = "Namespace name")
    ),
    request_body = RegisterTableRequest,
    responses(
        (status = 201, description = "Table registered", body = TableResponse),
        (status = 400, description = "Bad request", body = ApiErrorBody),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 404, description = "Namespace not found", body = ApiErrorBody),
        (status = 409, description = "Conflict", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
pub(crate) async fn register_table(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path(namespace): Path<String>,
    Json(req): Json<RegisterTableRequest>,
) -> Result<Response, ApiError> {
    tracing::info!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        namespace = %namespace,
        table = %req.name,
        "Registering table"
    );

    let options = crate::context::catalog_write_options(&state, &ctx)
        .with_actor(format!("api:{}", ctx.tenant))
        .with_request_id(&ctx.request_id);

    let options = if let Some(key) = ctx.idempotency_key.as_ref() {
        options.with_idempotency_key(key)
    } else {
        options
    };
    let options = catalog_authz::with_receipt_access(&state, &ctx, options).await;

    let columns: Vec<arco_catalog::ColumnDefinition> = req
        .columns
        .iter()
        .enumerate()
        .map(|(ordinal, c)| arco_catalog::ColumnDefinition {
            name: c.name.clone(),
            data_type: c.data_type.clone(),
            is_nullable: c.nullable,
            ordinal: ordinal as i32,
            description: c.description.clone(),
        })
        .collect();

    let request = |format| arco_catalog::RegisterTableInSchemaRequest {
        name: req.name.clone(),
        description: req.description.clone(),
        location: None,
        format: Some(format),
        table_type: None,
        properties: None,
        columns: columns.clone(),
    };
    if let Ok(format) = normalize_requested_format(req.format.as_deref())
        && let Some(changes) = catalog_authz::completed_changes(&state, &ctx).await?
        && let Some((table, path)) = changes
            .register_table(
                catalog_authz::NATIVE_CATALOG,
                &namespace,
                request(format),
                options.clone(),
            )
            .await
            .map_err(ApiError::from)?
        && let Some(view) = catalog_authz::completed_change_view(&state, &ctx).await
    {
        let visible = path.is_some_and(|path| view.tables().table_visible(&path, &table));
        let content = if visible {
            let authority = catalog_authority::resolve_read(&state, &ctx).await?;
            Some(registered_table(&authority, namespace, table).await?)
        } else {
            None
        };
        return Ok(catalog_authz::completed_create(content));
    }

    let path = catalog_authz::resolve_path(
        &state,
        &ctx,
        catalog_authz::NATIVE_CATALOG,
        Some(&namespace),
        "create_table_denied",
    )
    .await?;
    catalog_authz::require(
        &state,
        &ctx,
        &CatalogAccess::create_table(&path),
        "create_table_denied",
    )
    .await?;

    let requested_format = normalize_requested_format(req.format.as_deref())?;

    let authority = catalog_authority::resolve(&state, &ctx).await?;
    let table = authority
        .register_native_table(
            &namespace,
            request(requested_format),
            options.with_expected_path(path),
        )
        .await
        .map_err(ApiError::from)?;

    let response = registered_table(&authority, namespace, table).await?;
    Ok((StatusCode::CREATED, Json(response)).into_response())
}

/// A registered table with its columns.
async fn registered_table(
    authority: &arco_catalog::CatalogAuthority,
    namespace: String,
    table: arco_catalog::writer::Table,
) -> Result<TableResponse, ApiError> {
    let cols = authority
        .get_columns(&table.id)
        .await
        .map_err(ApiError::from)?;

    let response = TableResponse {
        id: table.id,
        namespace,
        name: table.name,
        description: table.description,
        format: effective_table_format(table.format.as_deref())?,
        columns: cols
            .into_iter()
            .map(|c| ColumnResponse {
                id: c.id,
                name: c.name,
                data_type: c.data_type,
                nullable: c.is_nullable,
                position: c.ordinal,
                description: c.description,
            })
            .collect(),
        created_at: format_timestamp(table.created_at),
        updated_at: format_timestamp(table.updated_at),
    };

    Ok(response)
}

/// List tables in a namespace.
///
/// GET /api/v1/namespaces/{namespace}/tables
///
/// Each table and its columns come from the same catalog revision. A control/v1
/// cursor retains that revision across pages. Each request checks permissions.
#[utoipa::path(
    get,
    path = "/api/v1/namespaces/{namespace}/tables",
    tag = "tables",
    params(
        ("namespace" = String, Path, description = "Namespace name"),
        ("limit" = Option<usize>, Query, minimum = 1, maximum = 500, description = "Maximum number of tables to return (default 100, max 500)"),
        ("cursor" = Option<String>, Query, description = "Opaque cursor returned by the previous page")
    ),
    responses(
        (status = 200, description = "Tables listed", body = ListTablesResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 404, description = "Namespace not found", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn list_tables(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path(namespace): Path<String>,
    AxumQuery(query): AxumQuery<ListPageQuery>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        namespace = %namespace,
        "Listing tables"
    );

    let view = catalog_authz::TableReadView::resolve(&state, &ctx).await?;
    let reader = catalog_authority::resolve_read(&state, &ctx).await?;
    let snapshot = reader
        .legacy_table_snapshot()
        .await
        .map_err(ApiError::from)?;

    let (tables, next_cursor, path, columns) = if let Some(snapshot) = snapshot {
        // Keep the legacy name cursor format. Control cursors carry their own revision.
        let (items, next) = page_by_key(
            snapshot.list_tables(&namespace).map_err(ApiError::from)?,
            &query,
            |table| &table.name,
        )?;
        let path = snapshot.resolve_path(catalog_authz::NATIVE_CATALOG, Some(&namespace));
        (items, next, path, snapshot.into())
    } else {
        let (page, path, columns) = reader
            .list_native_tables_page_with_reader(&namespace, catalog_list_request(&query)?)
            .await
            .map_err(ApiError::from)?;
        let next = page.next_page_token().map(str::to_string);
        (page.into_items(), next, path, columns)
    };

    if !view.may_list(&path) {
        return Err(catalog_authz::schema_not_found(
            catalog_authz::NATIVE_CATALOG,
            &namespace,
        ));
    }
    let tables = tables
        .into_iter()
        .filter(|table| view.table_visible(&path, table))
        .collect::<Vec<_>>();

    let mut responses = Vec::new();
    for table in tables {
        let cols = columns
            .get_columns(&table.id)
            .await
            .map_err(ApiError::from)?;

        responses.push(TableResponse {
            id: table.id,
            namespace: namespace.clone(),
            name: table.name,
            description: table.description,
            format: effective_table_format(table.format.as_deref())?,
            columns: cols
                .into_iter()
                .map(|c| ColumnResponse {
                    id: c.id,
                    name: c.name,
                    data_type: c.data_type,
                    nullable: c.is_nullable,
                    position: c.ordinal,
                    description: c.description,
                })
                .collect(),
            created_at: format_timestamp(table.created_at),
            updated_at: format_timestamp(table.updated_at),
        });
    }

    Ok(Json(ListTablesResponse {
        tables: responses,
        next_cursor,
    }))
}

/// Get a table by name.
///
/// GET /api/v1/namespaces/{namespace}/tables/{name}
///
/// The table and its columns come from the same catalog revision, even if a
/// concurrent write changes the table during the request.
#[utoipa::path(
    get,
    path = "/api/v1/namespaces/{namespace}/tables/{name}",
    tag = "tables",
    params(
        ("namespace" = String, Path, description = "Namespace name"),
        ("name" = String, Path, description = "Table name")
    ),
    responses(
        (status = 200, description = "Table found", body = TableResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn get_table(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path((namespace, name)): Path<(String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        namespace = %namespace,
        table = %name,
        "Getting table"
    );

    let view = catalog_authz::TableReadView::resolve(&state, &ctx).await?;
    let reader = catalog_authority::resolve_read(&state, &ctx).await?;
    let (table, path, columns) = reader
        .get_native_table_with_reader(&namespace, &name)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Table not found: {namespace}.{name}")))?;
    // A hidden table answers the same not-found as a missing one.
    if !view.table_visible(&path, &table) {
        return Err(ApiError::not_found(format!(
            "Table not found: {namespace}.{name}"
        )));
    }

    let cols = columns
        .get_columns(&table.id)
        .await
        .map_err(ApiError::from)?;

    let response = TableResponse {
        id: table.id,
        namespace,
        name: table.name,
        description: table.description,
        format: effective_table_format(table.format.as_deref())?,
        columns: cols
            .into_iter()
            .map(|c| ColumnResponse {
                id: c.id,
                name: c.name,
                data_type: c.data_type,
                nullable: c.is_nullable,
                position: c.ordinal,
                description: c.description,
            })
            .collect(),
        created_at: format_timestamp(table.created_at),
        updated_at: format_timestamp(table.updated_at),
    };

    Ok(Json(response))
}

/// Update a table.
///
/// PUT /api/v1/namespaces/{namespace}/tables/{name}
#[utoipa::path(
    put,
    path = "/api/v1/namespaces/{namespace}/tables/{name}",
    tag = "tables",
    params(
        ("namespace" = String, Path, description = "Namespace name"),
        ("name" = String, Path, description = "Table name")
    ),
    request_body = UpdateTableRequest,
    responses(
        (status = 200, description = "Table updated", body = TableResponse),
        (status = 400, description = "Bad request", body = ApiErrorBody),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 409, description = "Conflict", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn update_table(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path((namespace, name)): Path<(String, String)>,
    Json(req): Json<UpdateTableRequest>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        namespace = %namespace,
        table = %name,
        "Updating table"
    );

    let reader = catalog_authority::resolve_read(&state, &ctx).await?;

    let options = crate::context::catalog_write_options(&state, &ctx)
        .with_actor(format!("api:{}", ctx.tenant))
        .with_request_id(&ctx.request_id);

    let options = if let Some(key) = ctx.idempotency_key.as_ref() {
        options.with_idempotency_key(key)
    } else {
        options
    };
    let options = catalog_authz::with_receipt_access(&state, &ctx, options).await;

    let patch = arco_catalog::TablePatch {
        description: req.description.map(Some),
        ..Default::default()
    };

    let (expect, schema_path) = catalog_authz::authorize_table_mutation(
        &state,
        &ctx,
        &reader,
        reader.keyed_native_update_replay(&namespace, &name, patch.clone(), options.clone()),
        &namespace,
        &name,
        "update_table_denied",
    )
    .await?;

    let authority = catalog_authority::resolve(&state, &ctx).await?;
    let table = authority
        .update_native_table_expecting(
            &namespace,
            &name,
            patch,
            expect,
            options.with_expected_path(schema_path),
        )
        .await
        .map_err(ApiError::from)?;

    let cols = authority
        .get_columns(&table.id)
        .await
        .map_err(ApiError::from)?;

    let response = TableResponse {
        id: table.id,
        namespace,
        name: table.name,
        description: table.description,
        format: effective_table_format(table.format.as_deref())?,
        columns: cols
            .into_iter()
            .map(|c| ColumnResponse {
                id: c.id,
                name: c.name,
                data_type: c.data_type,
                nullable: c.is_nullable,
                position: c.ordinal,
                description: c.description,
            })
            .collect(),
        created_at: format_timestamp(table.created_at),
        updated_at: format_timestamp(table.updated_at),
    };

    Ok(Json(response))
}

/// Drop a table.
///
/// DELETE /api/v1/namespaces/{namespace}/tables/{name}
#[utoipa::path(
    delete,
    path = "/api/v1/namespaces/{namespace}/tables/{name}",
    tag = "tables",
    params(
        ("namespace" = String, Path, description = "Namespace name"),
        ("name" = String, Path, description = "Table name")
    ),
    responses(
        (status = 204, description = "Table dropped"),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn drop_table(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path((namespace, name)): Path<(String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        namespace = %namespace,
        table = %name,
        "Dropping table"
    );

    let reader = catalog_authority::resolve_read(&state, &ctx).await?;

    let options = crate::context::catalog_write_options(&state, &ctx)
        .with_actor(format!("api:{}", ctx.tenant))
        .with_request_id(&ctx.request_id);

    let options = if let Some(key) = ctx.idempotency_key.as_ref() {
        options.with_idempotency_key(key)
    } else {
        options
    };
    let options = catalog_authz::with_receipt_access(&state, &ctx, options).await;

    let (expect, schema_path) = catalog_authz::authorize_table_mutation(
        &state,
        &ctx,
        &reader,
        reader.keyed_drop_replay(
            catalog_authz::NATIVE_CATALOG,
            &namespace,
            &name,
            None,
            options.clone(),
        ),
        &namespace,
        &name,
        "drop_table_denied",
    )
    .await?;

    catalog_authority::resolve(&state, &ctx)
        .await?
        .drop_native_table_expecting(
            &namespace,
            &name,
            expect,
            options.with_expected_path(schema_path),
        )
        .await
        .map_err(ApiError::from)?;

    Ok(StatusCode::NO_CONTENT)
}

/// Format a millisecond timestamp as ISO 8601.
fn format_timestamp(millis: i64) -> String {
    chrono::DateTime::from_timestamp_millis(millis)
        .map_or_else(|| millis.to_string(), |dt| dt.to_rfc3339())
}

fn effective_table_format(format: Option<&str>) -> Result<String, ApiError> {
    TableFormat::effective(format)
        .map(|value| value.as_str().to_string())
        .map_err(|err| ApiError::internal(format!("invalid persisted table format: {err}")))
}

fn normalize_requested_format(format: Option<&str>) -> Result<String, ApiError> {
    format
        .map_or_else(
            || Ok(TableFormat::Delta.as_str().to_string()),
            TableFormat::normalize,
        )
        .map_err(ApiError::from)
}
