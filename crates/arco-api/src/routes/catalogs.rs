//! Catalog + schema API routes.
//!
//! Provides UC-like CRUD operations for catalogs and schemas, while preserving
//! Arco's native storage model (Tier-1 Parquet snapshots).
//!
//! ## Routes
//!
//! - `POST /catalogs` - Create a catalog
//! - `GET  /catalogs` - List catalogs
//! - `GET  /catalogs/{name}` - Get catalog by name
//! - `POST /catalogs/{catalog}/schemas` - Create a schema
//! - `GET  /catalogs/{catalog}/schemas` - List schemas in a catalog
//! - `POST /catalogs/{catalog}/schemas/{schema}/tables` - Register a table in a schema
//! - `GET  /catalogs/{catalog}/schemas/{schema}/tables` - List tables in a schema
//! - `GET  /catalogs/{catalog}/schemas/{schema}/tables/{name}` - Get table by name

#![allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]

use std::sync::Arc;

use axum::extract::{Path, Query as AxumQuery, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use arco_catalog::idempotency::{
    CatalogOperation, IdempotencyCheck, IdempotencyStore, IdempotencyStoreImpl,
    calculate_retry_after, canonical_request_hash, check_idempotency_bound, replay_target_changed,
};
use arco_catalog::manifest::SnapshotInfo;
use arco_catalog::{CatalogAuthorityKind, CatalogError, CatalogReader};
use arco_core::TableFormat;
use arco_uc::catalog_access::CatalogAccess;

use super::tables::ColumnDefinition;
use crate::context::RequestContext;
use crate::error::{ApiError, ApiErrorBody};
use crate::routes::catalog_authority;
use crate::routes::catalog_authz;
use crate::routes::pagination::{ListPageQuery, catalog_list_request, page_by_key};
use crate::server::AppState;

fn authority_write_options(state: &AppState, ctx: &RequestContext) -> arco_catalog::WriteOptions {
    let options = crate::context::catalog_write_options(state, ctx)
        .with_actor(format!("api:{}", ctx.tenant))
        .with_request_id(&ctx.request_id);
    let Some(key) = ctx.idempotency_key.as_deref() else {
        return options;
    };
    options.with_idempotency_key(key)
}

fn uses_control_v1(state: &AppState, ctx: &RequestContext) -> bool {
    state
        .catalog_authority_bindings()
        .resolve(&ctx.tenant, &ctx.workspace)
        == CatalogAuthorityKind::ControlV1
}

/// The catalog that a replayed create made, under the name it has now.
async fn replayed_catalog(
    state: &AppState,
    ctx: &RequestContext,
    id: &str,
) -> Result<CatalogResponse, ApiError> {
    let catalog = catalog_authority::resolve_read(state, ctx)
        .await?
        .list_catalogs()
        .await
        .map_err(ApiError::from)?
        .into_iter()
        .find(|catalog| catalog.id == id)
        .ok_or_else(|| ApiError::from(replay_target_changed("catalog")))?;
    Ok(CatalogResponse {
        id: catalog.id,
        name: catalog.name,
        description: catalog.description,
        created_at: format_timestamp(catalog.created_at),
        updated_at: format_timestamp(catalog.updated_at),
    })
}

/// The schema that a replayed create made, under the name it has now. It is
/// looked for only in the catalog that the request names and was authorized on.
async fn replayed_schema(
    state: &AppState,
    ctx: &RequestContext,
    catalog: String,
    id: &str,
) -> Result<SchemaResponse, ApiError> {
    let schemas = catalog_authority::resolve_read(state, ctx)
        .await?
        .list_schemas(&catalog)
        .await;
    let schema = absent_if_not_found(schemas)?
        .into_iter()
        .flatten()
        .find(|schema| schema.id == id)
        .ok_or_else(|| ApiError::from(replay_target_changed("schema")))?;
    Ok(SchemaResponse {
        id: schema.id,
        catalog,
        name: schema.name,
        description: schema.description,
        created_at: format_timestamp(schema.created_at),
        updated_at: format_timestamp(schema.updated_at),
    })
}

/// The table that a replayed registration made.
///
/// When the recorded names no longer lead to it, it is looked up by ID. Its
/// current names are then news to the caller, who must be allowed to see the
/// table. A hidden table answers like a deleted one.
async fn replayed_table(
    state: &AppState,
    ctx: &RequestContext,
    (catalog, schema, name): (String, String, String),
    id: &str,
) -> Result<SchemaTableResponse, ApiError> {
    let changed = || ApiError::from(replay_target_changed("table"));
    let reader = catalog_authority::resolve_read(state, ctx).await?;
    let named = absent_if_not_found(reader.get_table(&catalog, &schema, &name).await)?
        .flatten()
        .filter(|table| table.id == id);
    let (table, catalog, schema) = if let Some(table) = named {
        (table, catalog, schema)
    } else {
        let table = reader
            .get_table_by_id(id)
            .await
            .map_err(ApiError::from)?
            .ok_or_else(changed)?;
        let (catalog, schema) = reader
            .table_parents(id)
            .await
            .map_err(ApiError::from)?
            .ok_or_else(changed)?;
        let view = catalog_authz::TableReadView::resolve(state, ctx).await?;
        if !view.table_visible(&catalog, &schema, id) {
            return Err(changed());
        }
        (table, catalog, schema)
    };
    Ok(SchemaTableResponse {
        id: table.id,
        catalog,
        schema,
        name: table.name,
        description: table.description,
        location: table.location,
        format: effective_table_format(table.format.as_deref())?,
        created_at: format_timestamp(table.created_at),
        updated_at: format_timestamp(table.updated_at),
    })
}

/// A lookup under a parent that no longer exists finds nothing.
fn absent_if_not_found<T>(found: Result<T, CatalogError>) -> Result<Option<T>, ApiError> {
    match found {
        Ok(found) => Ok(Some(found)),
        Err(CatalogError::NotFound { .. }) => Ok(None),
        Err(error) => Err(ApiError::from(error)),
    }
}

/// Request to create a catalog.
#[derive(Debug, Deserialize, ToSchema)]
pub struct CreateCatalogRequest {
    /// Catalog name (unique within workspace).
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
}

/// Catalog response.
#[derive(Debug, Serialize, ToSchema)]
pub struct CatalogResponse {
    /// Catalog ID.
    pub id: String,
    /// Catalog name.
    pub name: String,
    /// Optional description.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Creation timestamp (ISO 8601).
    pub created_at: String,
    /// Last update timestamp (ISO 8601).
    pub updated_at: String,
}

/// List catalogs response.
#[derive(Debug, Serialize, ToSchema)]
pub struct ListCatalogsResponse {
    /// List of catalogs.
    pub catalogs: Vec<CatalogResponse>,
    /// Cursor for the next page, when more catalogs are available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Request to create a schema in a catalog.
#[derive(Debug, Deserialize, ToSchema)]
pub struct CreateSchemaRequest {
    /// Schema name (unique within catalog).
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
}

/// Schema response.
#[derive(Debug, Serialize, ToSchema)]
pub struct SchemaResponse {
    /// Schema ID.
    pub id: String,
    /// Parent catalog name.
    pub catalog: String,
    /// Schema name.
    pub name: String,
    /// Optional description.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Creation timestamp (ISO 8601).
    pub created_at: String,
    /// Last update timestamp (ISO 8601).
    pub updated_at: String,
}

/// List schemas response.
#[derive(Debug, Serialize, ToSchema)]
pub struct ListSchemasResponse {
    /// List of schemas.
    pub schemas: Vec<SchemaResponse>,
    /// Cursor for the next page, when more schemas are available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Request to register a table in a schema.
#[derive(Debug, Deserialize, ToSchema)]
pub struct RegisterSchemaTableRequest {
    /// Table name (must be unique within schema).
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Storage location (URI).
    pub location: Option<String>,
    /// Table format (e.g., "delta", "iceberg", "parquet").
    pub format: Option<String>,
    /// Column definitions.
    pub columns: Vec<ColumnDefinition>,
}

/// Table response (catalog + schema qualified).
#[derive(Debug, Serialize, ToSchema)]
pub struct SchemaTableResponse {
    /// Table ID.
    pub id: String,
    /// Catalog name.
    pub catalog: String,
    /// Schema name.
    pub schema: String,
    /// Table name.
    pub name: String,
    /// Optional description.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Storage location.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    /// Effective table format.
    pub format: String,
    /// Creation timestamp (ISO 8601).
    pub created_at: String,
    /// Last update timestamp (ISO 8601).
    pub updated_at: String,
}

/// List tables response.
#[derive(Debug, Serialize, ToSchema)]
pub struct ListSchemaTablesResponse {
    /// List of tables.
    pub tables: Vec<SchemaTableResponse>,
    /// Cursor for the next page, when more tables are available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Catalog inventory snapshot response for browser and UI discovery.
#[derive(Debug, Serialize, ToSchema)]
pub struct CatalogInventoryResponse {
    /// Stable response type discriminator.
    pub manifest_type: String,
    /// Response schema version.
    pub version: u32,
    /// Current catalog snapshot version.
    pub catalog_snapshot_version: u64,
    /// Current immutable catalog manifest ID.
    pub catalog_manifest_id: String,
    /// Snapshot publication timestamp (ISO 8601).
    pub published_at: String,
    /// Safe row counts for catalog object families.
    pub counts: CatalogInventoryCounts,
    /// Object families available to catalog browser clients.
    pub object_families: Vec<CatalogInventoryObjectFamily>,
}

/// Safe catalog inventory row counts.
#[derive(Debug, Serialize, ToSchema)]
pub struct CatalogInventoryCounts {
    /// Number of catalogs in the selected snapshot.
    pub catalogs: u64,
    /// Number of schemas in the selected snapshot.
    pub schemas: u64,
    /// Number of tables in the selected snapshot.
    pub tables: u64,
    /// Number of columns in the selected snapshot.
    pub columns: u64,
}

/// Catalog inventory object-family descriptor.
#[derive(Debug, Serialize, ToSchema)]
pub struct CatalogInventoryObjectFamily {
    /// Logical object family name.
    pub name: String,
    /// Whether this family has backing snapshot metadata.
    pub available: bool,
    /// Number of rows in the selected snapshot for this family.
    pub row_count: u64,
}

/// Creates catalog routes.
pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/catalog/inventory", get(get_catalog_inventory))
        .route("/catalogs", post(create_catalog).get(list_catalogs))
        .route("/catalogs/:name", get(get_catalog))
        .route(
            "/catalogs/:catalog/schemas",
            post(create_schema).get(list_schemas),
        )
        .route(
            "/catalogs/:catalog/schemas/:schema/tables",
            post(register_table_in_schema).get(list_tables_in_schema),
        )
        .route(
            "/catalogs/:catalog/schemas/:schema/tables/:name",
            get(get_table_in_schema),
        )
}

/// Get the current catalog inventory snapshot descriptor.
///
/// GET /api/v1/catalog/inventory
#[utoipa::path(
    get,
    path = "/api/v1/catalog/inventory",
    tag = "catalogs",
    responses(
        (status = 200, description = "Catalog inventory snapshot", body = CatalogInventoryResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn get_catalog_inventory(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        "Getting catalog inventory snapshot"
    );

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;

    if uses_control_v1(&state, &ctx) {
        return Err(ApiError::catalog_projection_unavailable());
    }

    let reader = CatalogReader::new(storage);
    let descriptor = reader
        .get_catalog_snapshot_descriptor()
        .await
        .map_err(ApiError::from)?;

    let snapshot = descriptor.snapshot.as_ref();
    let counts = CatalogInventoryCounts {
        catalogs: snapshot_row_count(snapshot, "catalogs.parquet"),
        schemas: snapshot_row_count(snapshot, "namespaces.parquet"),
        tables: snapshot_row_count(snapshot, "tables.parquet"),
        columns: snapshot_row_count(snapshot, "columns.parquet"),
    };

    let object_families = vec![
        object_family(
            "catalogs",
            snapshot_contains(snapshot, "catalogs.parquet"),
            counts.catalogs,
        ),
        object_family(
            "schemas",
            snapshot_contains(snapshot, "namespaces.parquet"),
            counts.schemas,
        ),
        object_family(
            "tables",
            snapshot_contains(snapshot, "tables.parquet"),
            counts.tables,
        ),
        object_family(
            "columns",
            snapshot_contains(snapshot, "columns.parquet"),
            counts.columns,
        ),
    ];

    Ok(Json(CatalogInventoryResponse {
        manifest_type: "catalog_inventory_snapshot".to_string(),
        version: 2,
        catalog_snapshot_version: descriptor.snapshot_version.as_u64(),
        catalog_manifest_id: descriptor.manifest_id,
        published_at: descriptor.published_at.to_rfc3339(),
        counts,
        object_families,
    }))
}

/// Create a catalog.
///
/// POST /api/v1/catalogs
#[utoipa::path(
    post,
    path = "/api/v1/catalogs",
    tag = "catalogs",
    request_body = CreateCatalogRequest,
    responses(
        (status = 201, description = "Catalog created", body = CatalogResponse),
        (status = 400, description = "Bad request", body = ApiErrorBody),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 403, description = "Forbidden", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 409, description = "Conflict", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
#[allow(clippy::too_many_lines)]
pub(crate) async fn create_catalog(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateCatalogRequest>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        catalog = %req.name,
        "Creating catalog"
    );

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    // The production activation check (ADR-045 section 14.3) runs before any
    // durable effect, including the idempotency claim below: a scope this
    // binary cannot write is refused without leaving a claim behind.
    catalog_authority::require_format_writes(&state, &ctx).await?;
    catalog_authz::require(
        &state,
        &ctx,
        &CatalogAccess::create_catalog(),
        "create_catalog_denied",
    )
    .await?;

    if uses_control_v1(&state, &ctx) {
        let authority = catalog_authority::resolve(&state, &ctx).await?;
        #[cfg(feature = "test-utils")]
        let authority = match (authority, &state.inline_catalog_fixture) {
            (arco_catalog::CatalogAuthority::ControlV1(control), Some(fixture)) => {
                arco_catalog::CatalogAuthority::ControlV1(Box::new(
                    control.with_inline_catalog_fixture(Arc::clone(fixture)),
                ))
            }
            (authority, _) => authority,
        };
        let catalog = authority
            .create_catalog_with_metadata(
                &req.name,
                req.description.as_deref(),
                None,
                None,
                authority_write_options(&state, &ctx),
            )
            .await
            .map_err(ApiError::from)?;
        let response = CatalogResponse {
            id: catalog.id,
            name: catalog.name,
            description: catalog.description,
            created_at: format_timestamp(catalog.created_at),
            updated_at: format_timestamp(catalog.updated_at),
        };
        return Ok((StatusCode::CREATED, Json(response)));
    }

    let request_json = serde_json::json!({
        "name": &req.name,
        "description": &req.description
    });
    let request_hash = canonical_request_hash(&request_json)
        .map_err(|e| ApiError::internal(format!("Failed to compute request hash: {e}")))?;

    let idempotency_store = IdempotencyStoreImpl::scoped(storage.clone());
    let replay_bindings = arco_catalog::authz::ownership::request_replay_bindings(
        &storage,
        ctx.catalog_caller().as_ref(),
        CatalogOperation::CreateCatalog.as_str(),
        &request_hash,
    )
    .await
    .map_err(ApiError::from)?;
    let idempotency_check = check_idempotency_bound(
        &idempotency_store,
        ctx.idempotency_key.as_deref(),
        CatalogOperation::CreateCatalog,
        &request_hash,
        state.config.idempotency_stale_timeout(),
        replay_bindings,
    )
    .await
    .map_err(ApiError::from)?;

    let (marker, marker_version) = match idempotency_check {
        IdempotencyCheck::NoKey => (None, None),
        IdempotencyCheck::Proceed { marker, version } => (Some(marker), Some(version)),
        IdempotencyCheck::StaleReserved { .. } => {
            return Err(ApiError::conflict(
                "request with Idempotency-Key is still in progress",
            ));
        }
        IdempotencyCheck::Replay { entity_id, .. } => {
            let response = replayed_catalog(&state, &ctx, &entity_id).await?;
            return Ok((StatusCode::CREATED, Json(response)));
        }
        IdempotencyCheck::Conflict => {
            return Err(ApiError::conflict(
                "Idempotency-Key already used with different request body",
            ));
        }
        IdempotencyCheck::PreviousFailed {
            http_status,
            message,
        } => {
            return Err(ApiError::from_status_and_message(http_status, message));
        }
        IdempotencyCheck::InProgress { started_at } => {
            let retry_after =
                calculate_retry_after(started_at, state.config.idempotency_stale_timeout());
            return Err(ApiError::conflict_in_progress(retry_after));
        }
    };

    let authority = catalog_authority::resolve(&state, &ctx).await?;

    let options = crate::context::catalog_write_options(&state, &ctx)
        .with_actor(format!("api:{}", ctx.tenant))
        .with_request_id(&ctx.request_id);

    let create_result = authority
        .create_catalog_with_metadata(&req.name, req.description.as_deref(), None, None, options)
        .await;

    if let (Some(marker), Some(version)) = (&marker, &marker_version) {
        match &create_result {
            Ok(catalog) => {
                let finalized = marker
                    .clone()
                    .finalize_committed(catalog.id.clone(), catalog.name.clone());
                if let Err(e) = idempotency_store.finalize(&finalized, version).await {
                    tracing::warn!(
                        idempotency_key = %marker.idempotency_key,
                        operation = ?marker.operation,
                        error = %e,
                        "Failed to finalize idempotency marker as committed"
                    );
                }
            }
            Err(e) => {
                if let Some(status) = e.http_status_code()
                    && (400..500).contains(&status)
                {
                    let finalized = marker.clone().finalize_failed(status, e.to_string());
                    if let Err(fin_err) = idempotency_store.finalize(&finalized, version).await {
                        tracing::warn!(
                            idempotency_key = %marker.idempotency_key,
                            operation = ?marker.operation,
                            error = %fin_err,
                            "Failed to finalize idempotency marker as failed"
                        );
                    }
                }
            }
        }
    }

    let created = create_result.map_err(ApiError::from)?;

    Ok((
        StatusCode::CREATED,
        Json(CatalogResponse {
            id: created.id,
            name: created.name,
            description: created.description,
            created_at: format_timestamp(created.created_at),
            updated_at: format_timestamp(created.updated_at),
        }),
    ))
}

/// List catalogs.
///
/// GET /api/v1/catalogs
#[utoipa::path(
    get,
    path = "/api/v1/catalogs",
    tag = "catalogs",
    params(
        ("limit" = Option<usize>, Query, minimum = 1, maximum = 500, description = "Maximum number of catalogs to return (default 100, max 500)"),
        ("cursor" = Option<String>, Query, description = "Opaque cursor returned by the previous page")
    ),
    responses(
        (status = 200, description = "Catalogs listed", body = ListCatalogsResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn list_catalogs(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    AxumQuery(query): AxumQuery<ListPageQuery>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        "Listing catalogs"
    );

    let reader = catalog_authority::resolve_read(&state, &ctx).await?;

    let (catalogs, next_cursor) = if reader.kind() == CatalogAuthorityKind::Legacy {
        page_by_key(
            reader.list_catalogs().await.map_err(ApiError::from)?,
            &query,
            |catalog| &catalog.name,
        )?
    } else {
        let page = reader
            .list_catalogs_page(catalog_list_request(&query)?)
            .await
            .map_err(ApiError::from)?;
        let next = page.next_page_token().map(str::to_string);
        (page.into_items(), next)
    };
    let catalogs = catalogs
        .into_iter()
        .map(|c| CatalogResponse {
            id: c.id,
            name: c.name,
            description: c.description,
            created_at: format_timestamp(c.created_at),
            updated_at: format_timestamp(c.updated_at),
        })
        .collect();

    Ok(Json(ListCatalogsResponse {
        catalogs,
        next_cursor,
    }))
}

/// Get a catalog by name.
///
/// GET /api/v1/catalogs/{name}
#[utoipa::path(
    get,
    path = "/api/v1/catalogs/{name}",
    tag = "catalogs",
    params(
        ("name" = String, Path, description = "Catalog name")
    ),
    responses(
        (status = 200, description = "Catalog found", body = CatalogResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn get_catalog(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        catalog = %name,
        "Getting catalog"
    );

    let reader = catalog_authority::resolve_read(&state, &ctx).await?;

    let catalog = reader
        .get_catalog(&name)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Catalog not found: {name}")))?;

    Ok(Json(CatalogResponse {
        id: catalog.id,
        name: catalog.name,
        description: catalog.description,
        created_at: format_timestamp(catalog.created_at),
        updated_at: format_timestamp(catalog.updated_at),
    }))
}

/// Create a schema in a catalog.
///
/// POST /api/v1/catalogs/{catalog}/schemas
#[utoipa::path(
    post,
    path = "/api/v1/catalogs/{catalog}/schemas",
    tag = "schemas",
    params(
        ("catalog" = String, Path, description = "Catalog name")
    ),
    request_body = CreateSchemaRequest,
    responses(
        (status = 201, description = "Schema created", body = SchemaResponse),
        (status = 400, description = "Bad request", body = ApiErrorBody),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 403, description = "Forbidden", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 409, description = "Conflict", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
#[allow(clippy::too_many_lines)]
pub(crate) async fn create_schema(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path(catalog): Path<String>,
    Json(req): Json<CreateSchemaRequest>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        catalog = %catalog,
        schema = %req.name,
        "Creating schema"
    );

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    // The production activation check (ADR-045 section 14.3) runs before any
    // durable effect, including the idempotency claim below: a scope this
    // binary cannot write is refused without leaving a claim behind.
    catalog_authority::require_format_writes(&state, &ctx).await?;
    catalog_authz::require(
        &state,
        &ctx,
        &CatalogAccess::create_schema(&catalog),
        "create_schema_denied",
    )
    .await?;

    if uses_control_v1(&state, &ctx) {
        let schema_record = catalog_authority::resolve(&state, &ctx)
            .await?
            .create_schema_with_metadata(
                &catalog,
                &req.name,
                req.description.as_deref(),
                None,
                None,
                authority_write_options(&state, &ctx),
            )
            .await
            .map_err(ApiError::from)?;
        let response = SchemaResponse {
            id: schema_record.id,
            catalog,
            name: schema_record.name,
            description: schema_record.description,
            created_at: format_timestamp(schema_record.created_at),
            updated_at: format_timestamp(schema_record.updated_at),
        };
        return Ok((StatusCode::CREATED, Json(response)));
    }

    let request_json = serde_json::json!({
        "catalog": &catalog,
        "name": &req.name,
        "description": &req.description
    });
    let request_hash = canonical_request_hash(&request_json)
        .map_err(|e| ApiError::internal(format!("Failed to compute request hash: {e}")))?;

    let idempotency_store = IdempotencyStoreImpl::scoped(storage.clone());
    let replay_bindings = arco_catalog::authz::ownership::request_replay_bindings(
        &storage,
        ctx.catalog_caller().as_ref(),
        CatalogOperation::CreateSchema.as_str(),
        &request_hash,
    )
    .await
    .map_err(ApiError::from)?;
    let idempotency_check = check_idempotency_bound(
        &idempotency_store,
        ctx.idempotency_key.as_deref(),
        CatalogOperation::CreateSchema,
        &request_hash,
        state.config.idempotency_stale_timeout(),
        replay_bindings,
    )
    .await
    .map_err(ApiError::from)?;

    let (marker, marker_version) = match idempotency_check {
        IdempotencyCheck::NoKey => (None, None),
        IdempotencyCheck::Proceed { marker, version } => (Some(marker), Some(version)),
        IdempotencyCheck::StaleReserved { .. } => {
            return Err(ApiError::conflict(
                "request with Idempotency-Key is still in progress",
            ));
        }
        IdempotencyCheck::Replay { entity_id, .. } => {
            let response = replayed_schema(&state, &ctx, catalog, &entity_id).await?;
            return Ok((StatusCode::CREATED, Json(response)));
        }
        IdempotencyCheck::Conflict => {
            return Err(ApiError::conflict(
                "Idempotency-Key already used with different request body",
            ));
        }
        IdempotencyCheck::PreviousFailed {
            http_status,
            message,
        } => {
            return Err(ApiError::from_status_and_message(http_status, message));
        }
        IdempotencyCheck::InProgress { started_at } => {
            let retry_after =
                calculate_retry_after(started_at, state.config.idempotency_stale_timeout());
            return Err(ApiError::conflict_in_progress(retry_after));
        }
    };

    let authority = catalog_authority::resolve(&state, &ctx).await?;

    let options = crate::context::catalog_write_options(&state, &ctx)
        .with_actor(format!("api:{}", ctx.tenant))
        .with_request_id(&ctx.request_id);

    let create_result = authority
        .create_schema_with_metadata(
            &catalog,
            &req.name,
            req.description.as_deref(),
            None,
            None,
            options,
        )
        .await;

    if let (Some(marker), Some(version)) = (&marker, &marker_version) {
        match &create_result {
            Ok(schema) => {
                let finalized = marker
                    .clone()
                    .finalize_committed(schema.id.clone(), schema.name.clone());
                if let Err(e) = idempotency_store.finalize(&finalized, version).await {
                    tracing::warn!(
                        idempotency_key = %marker.idempotency_key,
                        operation = ?marker.operation,
                        error = %e,
                        "Failed to finalize idempotency marker as committed"
                    );
                }
            }
            Err(e) => {
                if let Some(status) = e.http_status_code()
                    && (400..500).contains(&status)
                {
                    let finalized = marker.clone().finalize_failed(status, e.to_string());
                    if let Err(fin_err) = idempotency_store.finalize(&finalized, version).await {
                        tracing::warn!(
                            idempotency_key = %marker.idempotency_key,
                            operation = ?marker.operation,
                            error = %fin_err,
                            "Failed to finalize idempotency marker as failed"
                        );
                    }
                }
            }
        }
    }

    let created = create_result.map_err(ApiError::from)?;

    Ok((
        StatusCode::CREATED,
        Json(SchemaResponse {
            id: created.id,
            catalog,
            name: created.name,
            description: created.description,
            created_at: format_timestamp(created.created_at),
            updated_at: format_timestamp(created.updated_at),
        }),
    ))
}

/// List schemas in a catalog.
///
/// GET /api/v1/catalogs/{catalog}/schemas
#[utoipa::path(
    get,
    path = "/api/v1/catalogs/{catalog}/schemas",
    tag = "schemas",
    params(
        ("catalog" = String, Path, description = "Catalog name"),
        ("limit" = Option<usize>, Query, minimum = 1, maximum = 500, description = "Maximum number of schemas to return (default 100, max 500)"),
        ("cursor" = Option<String>, Query, description = "Opaque cursor returned by the previous page")
    ),
    responses(
        (status = 200, description = "Schemas listed", body = ListSchemasResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn list_schemas(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path(catalog): Path<String>,
    AxumQuery(query): AxumQuery<ListPageQuery>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        catalog = %catalog,
        "Listing schemas"
    );

    let reader = catalog_authority::resolve_read(&state, &ctx).await?;

    let (schemas, next_cursor) = if reader.kind() == CatalogAuthorityKind::Legacy {
        page_by_key(
            reader
                .list_schemas(&catalog)
                .await
                .map_err(ApiError::from)?,
            &query,
            |schema| &schema.name,
        )?
    } else {
        let page = reader
            .list_schemas_page(&catalog, catalog_list_request(&query)?)
            .await
            .map_err(ApiError::from)?;
        let next = page.next_page_token().map(str::to_string);
        (page.into_items(), next)
    };
    let schemas = schemas
        .into_iter()
        .map(|ns| SchemaResponse {
            id: ns.id,
            catalog: catalog.clone(),
            name: ns.name,
            description: ns.description,
            created_at: format_timestamp(ns.created_at),
            updated_at: format_timestamp(ns.updated_at),
        })
        .collect();

    Ok(Json(ListSchemasResponse {
        schemas,
        next_cursor,
    }))
}

/// Register a table in a schema.
///
/// POST /api/v1/catalogs/{catalog}/schemas/{schema}/tables
#[utoipa::path(
    post,
    path = "/api/v1/catalogs/{catalog}/schemas/{schema}/tables",
    tag = "tables",
    params(
        ("catalog" = String, Path, description = "Catalog name"),
        ("schema" = String, Path, description = "Schema name")
    ),
    request_body = RegisterSchemaTableRequest,
    responses(
        (status = 201, description = "Table registered", body = SchemaTableResponse),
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
#[allow(clippy::too_many_lines)]
pub(crate) async fn register_table_in_schema(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path((catalog, schema)): Path<(String, String)>,
    Json(req): Json<RegisterSchemaTableRequest>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        catalog = %catalog,
        schema = %schema,
        table = %req.name,
        "Registering table in schema"
    );

    catalog_authz::require(
        &state,
        &ctx,
        &CatalogAccess::create_table(&catalog, &schema),
        "create_table_denied",
    )
    .await?;

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    let requested_format = normalize_requested_format(req.format.as_deref())?;
    // The production activation check (ADR-045 section 14.3) runs before any
    // durable effect, including the idempotency claim below: a scope this
    // binary cannot write is refused without leaving a claim behind.
    catalog_authority::require_format_writes(&state, &ctx).await?;

    // #358 sibling-route closure: a client-supplied location must satisfy
    // storage governance when a governance projection exists for this scope
    // (ungoverned/ambiguous locations are a typed 400; a stale projection
    // denies closed with 503). Ungoverned scopes preserve current behavior.
    if let Some(location) = req.location.as_deref() {
        arco_catalog::metastore::publish::validate_governed_location_if_configured(
            &storage,
            &ctx.workspace,
            location,
        )
        .await
        .map_err(ApiError::from)?;
    }

    if uses_control_v1(&state, &ctx) {
        let columns = req
            .columns
            .into_iter()
            .enumerate()
            .map(|(ordinal, column)| {
                Ok(arco_catalog::ColumnDefinition {
                    name: column.name,
                    data_type: column.data_type,
                    is_nullable: column.nullable,
                    ordinal: i32::try_from(ordinal)
                        .map_err(|_| ApiError::bad_request("table has too many columns"))?,
                    description: column.description,
                })
            })
            .collect::<Result<Vec<_>, ApiError>>()?;
        let table = catalog_authority::resolve(&state, &ctx)
            .await?
            .register_table(
                &catalog,
                &schema,
                arco_catalog::RegisterTableInSchemaRequest {
                    name: req.name,
                    description: req.description,
                    location: req.location,
                    format: Some(requested_format),
                    table_type: None,
                    properties: None,
                    columns,
                },
                authority_write_options(&state, &ctx),
            )
            .await
            .map_err(ApiError::from)?;
        let response = SchemaTableResponse {
            id: table.id,
            catalog,
            schema,
            name: table.name,
            description: table.description,
            location: table.location,
            format: effective_table_format(table.format.as_deref())?,
            created_at: format_timestamp(table.created_at),
            updated_at: format_timestamp(table.updated_at),
        };
        return Ok((StatusCode::CREATED, Json(response)));
    }

    let request_json = serde_json::json!({
        "catalog": &catalog,
        "schema": &schema,
        "name": &req.name,
        "description": &req.description,
        "location": &req.location,
        "format": &requested_format,
        "columns": &req.columns,
    });
    let request_hash = canonical_request_hash(&request_json)
        .map_err(|e| ApiError::internal(format!("Failed to compute request hash: {e}")))?;

    let idempotency_store = IdempotencyStoreImpl::scoped(storage.clone());
    let replay_bindings = arco_catalog::authz::ownership::request_replay_bindings(
        &storage,
        ctx.catalog_caller().as_ref(),
        CatalogOperation::RegisterTableInSchema.as_str(),
        &request_hash,
    )
    .await
    .map_err(ApiError::from)?;
    let idempotency_check = check_idempotency_bound(
        &idempotency_store,
        ctx.idempotency_key.as_deref(),
        CatalogOperation::RegisterTableInSchema,
        &request_hash,
        state.config.idempotency_stale_timeout(),
        replay_bindings,
    )
    .await
    .map_err(ApiError::from)?;

    let (marker, marker_version) = match idempotency_check {
        IdempotencyCheck::NoKey => (None, None),
        IdempotencyCheck::Proceed { marker, version } => (Some(marker), Some(version)),
        IdempotencyCheck::StaleReserved { .. } => {
            return Err(ApiError::conflict(
                "request with Idempotency-Key is still in progress",
            ));
        }
        IdempotencyCheck::Replay {
            entity_id,
            entity_name,
        } => {
            let response =
                replayed_table(&state, &ctx, (catalog, schema, entity_name), &entity_id).await?;
            return Ok((StatusCode::CREATED, Json(response)));
        }
        IdempotencyCheck::Conflict => {
            return Err(ApiError::conflict(
                "Idempotency-Key already used with different request body",
            ));
        }
        IdempotencyCheck::PreviousFailed {
            http_status,
            message,
        } => {
            return Err(ApiError::from_status_and_message(http_status, message));
        }
        IdempotencyCheck::InProgress { started_at } => {
            let retry_after =
                calculate_retry_after(started_at, state.config.idempotency_stale_timeout());
            return Err(ApiError::conflict_in_progress(retry_after));
        }
    };

    let authority = catalog_authority::resolve(&state, &ctx).await?;

    let options = crate::context::catalog_write_options(&state, &ctx)
        .with_actor(format!("api:{}", ctx.tenant))
        .with_request_id(&ctx.request_id);

    let columns = req
        .columns
        .into_iter()
        .enumerate()
        .map(|(ordinal, c)| arco_catalog::ColumnDefinition {
            name: c.name,
            data_type: c.data_type,
            is_nullable: c.nullable,
            ordinal: ordinal as i32,
            description: c.description,
        })
        .collect();

    let create_result = authority
        .register_table(
            &catalog,
            &schema,
            arco_catalog::RegisterTableInSchemaRequest {
                name: req.name,
                description: req.description,
                location: req.location,
                format: Some(requested_format.clone()),
                table_type: None,
                properties: None,
                columns,
            },
            options,
        )
        .await;

    if let (Some(marker), Some(version)) = (&marker, &marker_version) {
        match &create_result {
            Ok(table) => {
                let finalized = marker
                    .clone()
                    .finalize_committed(table.id.clone(), table.name.clone());
                if let Err(e) = idempotency_store.finalize(&finalized, version).await {
                    tracing::warn!(
                        idempotency_key = %marker.idempotency_key,
                        operation = ?marker.operation,
                        error = %e,
                        "Failed to finalize idempotency marker as committed"
                    );
                }
            }
            Err(e) => {
                if let Some(status) = e.http_status_code()
                    && (400..500).contains(&status)
                {
                    let finalized = marker.clone().finalize_failed(status, e.to_string());
                    if let Err(fin_err) = idempotency_store.finalize(&finalized, version).await {
                        tracing::warn!(
                            idempotency_key = %marker.idempotency_key,
                            operation = ?marker.operation,
                            error = %fin_err,
                            "Failed to finalize idempotency marker as failed"
                        );
                    }
                }
            }
        }
    }

    let created = create_result.map_err(ApiError::from)?;

    Ok((
        StatusCode::CREATED,
        Json(SchemaTableResponse {
            id: created.id,
            catalog,
            schema,
            name: created.name,
            description: created.description,
            location: created.location,
            format: effective_table_format(created.format.as_deref())?,
            created_at: format_timestamp(created.created_at),
            updated_at: format_timestamp(created.updated_at),
        }),
    ))
}

/// List tables in a schema.
///
/// GET /api/v1/catalogs/{catalog}/schemas/{schema}/tables
#[utoipa::path(
    get,
    path = "/api/v1/catalogs/{catalog}/schemas/{schema}/tables",
    tag = "tables",
    params(
        ("catalog" = String, Path, description = "Catalog name"),
        ("schema" = String, Path, description = "Schema name"),
        ("limit" = Option<usize>, Query, minimum = 1, maximum = 500, description = "Maximum number of tables to return (default 100, max 500)"),
        ("cursor" = Option<String>, Query, description = "Opaque cursor returned by the previous page")
    ),
    responses(
        (status = 200, description = "Tables listed", body = ListSchemaTablesResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn list_tables_in_schema(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path((catalog, schema)): Path<(String, String)>,
    AxumQuery(query): AxumQuery<ListPageQuery>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        catalog = %catalog,
        schema = %schema,
        "Listing tables in schema"
    );

    let view = catalog_authz::TableReadView::resolve(&state, &ctx).await?;
    let reader = catalog_authority::resolve_read(&state, &ctx).await?;

    let (page_tables, next_cursor) = if reader.kind() == CatalogAuthorityKind::Legacy {
        page_by_key(
            reader
                .list_tables(&catalog, &schema)
                .await
                .map_err(ApiError::from)?,
            &query,
            |table| &table.name,
        )?
    } else {
        let page = reader
            .list_tables_page(&catalog, &schema, catalog_list_request(&query)?)
            .await
            .map_err(ApiError::from)?;
        let next = page.next_page_token().map(str::to_string);
        (page.into_items(), next)
    };
    if !view.may_list(&catalog, &schema) {
        return Err(catalog_authz::schema_not_found(&catalog, &schema));
    }
    let page_tables = page_tables
        .into_iter()
        .filter(|table| view.table_visible(&catalog, &schema, &table.id))
        .collect::<Vec<_>>();
    let mut tables = Vec::new();
    for table in page_tables {
        tables.push(SchemaTableResponse {
            id: table.id,
            catalog: catalog.clone(),
            schema: schema.clone(),
            name: table.name,
            description: table.description,
            location: table.location,
            format: effective_table_format(table.format.as_deref())?,
            created_at: format_timestamp(table.created_at),
            updated_at: format_timestamp(table.updated_at),
        });
    }
    Ok(Json(ListSchemaTablesResponse {
        tables,
        next_cursor,
    }))
}

/// Get a table by name in a schema.
///
/// GET /api/v1/catalogs/{catalog}/schemas/{schema}/tables/{name}
#[utoipa::path(
    get,
    path = "/api/v1/catalogs/{catalog}/schemas/{schema}/tables/{name}",
    tag = "tables",
    params(
        ("catalog" = String, Path, description = "Catalog name"),
        ("schema" = String, Path, description = "Schema name"),
        ("name" = String, Path, description = "Table name")
    ),
    responses(
        (status = 200, description = "Table found", body = SchemaTableResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn get_table_in_schema(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path((catalog, schema, name)): Path<(String, String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        catalog = %catalog,
        schema = %schema,
        table = %name,
        "Getting table in schema"
    );

    let view = catalog_authz::TableReadView::resolve(&state, &ctx).await?;
    let reader = catalog_authority::resolve_read(&state, &ctx).await?;

    let table = reader
        .get_table(&catalog, &schema, &name)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| {
            ApiError::not_found(format!("Table not found: {catalog}.{schema}.{name}"))
        })?;
    // A hidden table answers the same not-found as a missing one.
    if !view.table_visible(&catalog, &schema, &table.id) {
        return Err(ApiError::not_found(format!(
            "Table not found: {catalog}.{schema}.{name}"
        )));
    }

    Ok(Json(SchemaTableResponse {
        id: table.id,
        catalog,
        schema,
        name: table.name,
        description: table.description,
        location: table.location,
        format: effective_table_format(table.format.as_deref())?,
        created_at: format_timestamp(table.created_at),
        updated_at: format_timestamp(table.updated_at),
    }))
}

pub(super) fn format_timestamp(millis: i64) -> String {
    chrono::DateTime::from_timestamp_millis(millis)
        .unwrap_or_else(chrono::Utc::now)
        .to_rfc3339()
}

fn snapshot_row_count(snapshot: Option<&SnapshotInfo>, file_name: &str) -> u64 {
    snapshot
        .and_then(|snapshot| {
            snapshot
                .files
                .iter()
                .find(|file| file.path == file_name)
                .map(|file| file.row_count)
        })
        .unwrap_or_default()
}

fn snapshot_contains(snapshot: Option<&SnapshotInfo>, file_name: &str) -> bool {
    snapshot.is_some_and(|snapshot| snapshot.files.iter().any(|file| file.path == file_name))
}

fn object_family(
    name: impl Into<String>,
    available: bool,
    row_count: u64,
) -> CatalogInventoryObjectFamily {
    CatalogInventoryObjectFamily {
        name: name.into(),
        available,
        row_count,
    }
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
