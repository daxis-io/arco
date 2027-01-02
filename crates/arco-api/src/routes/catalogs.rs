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
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use arco_catalog::catalog_authority::LegacyTableSnapshot;
use arco_catalog::idempotency::{
    CatalogIdempotencyMarker, CatalogOperation, IdempotencyCheck, IdempotencyStatus,
    IdempotencyStore, IdempotencyStoreImpl, calculate_retry_after, canonical_request_hash,
    check_idempotency_bound, replay_target_unavailable,
};
use arco_catalog::manifest::SnapshotInfo;
use arco_catalog::{CatalogAuthorityKind, CatalogReader};
use arco_core::TableFormat;
use arco_uc::catalog_access::{CatalogAccess, ObjectPath};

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

/// What a caller may learn now about the object that its earlier create made.
///
/// A finished create is replayed from the recorded object ID, on the legacy
/// authority. The object is looked up by that ID together with its parents on one
/// catalog snapshot, so it is found under its current names, and is authorized
/// under the same ones. An object that is gone and one that the caller may not see
/// answer the same: the permission view is resolved before the catalog is read,
/// whether or not the object exists.
struct Replay {
    view: catalog_authz::TableReadView,
    snapshot: LegacyTableSnapshot,
}

impl Replay {
    /// `view` is the one that admitted the create, so it was read before the
    /// catalog, whether or not the object exists.
    async fn resolve(
        view: catalog_authz::TableReadView,
        state: &AppState,
        ctx: &RequestContext,
    ) -> Result<Self, ApiError> {
        let snapshot = catalog_authority::resolve_read(state, ctx)
            .await?
            .legacy_table_snapshot()
            .await
            .map_err(ApiError::from)?
            .ok_or_else(|| ApiError::internal("a control/v1 create is replayed by its receipt"))?;
        Ok(Self { view, snapshot })
    }

    /// The finished create that this caller made with the same key and request,
    /// and the ID of its object, for a caller who may not make a new one. That can
    /// be because the privilege was revoked, or because a parent in the request
    /// was renamed since.
    ///
    /// The record admits the caller (ADR-045 section 7.1), so it must be bound to
    /// its principal. Records from before the format-capability marker are not.
    /// Anything else, also a failed read or a caller without any right, is `None`, and the caller gets the
    /// refusal of an unused key.
    async fn of_own_create(
        state: &AppState,
        ctx: &RequestContext,
        operation: CatalogOperation,
        request: &serde_json::Value,
    ) -> Option<(Self, String)> {
        let key = ctx.idempotency_key.as_deref()?;
        if uses_control_v1(state, ctx) {
            return None;
        }
        let storage = ctx.scoped_storage(state.storage_backend().ok()?).ok()?;
        let hash = canonical_request_hash(request).ok()?;
        let caller = ctx.catalog_caller();
        let bindings = arco_catalog::authz::ownership::request_replay_bindings(
            &storage,
            caller.as_ref(),
            operation.as_str(),
            &hash,
        )
        .await
        .ok()?;
        let (marker, _) = IdempotencyStoreImpl::scoped(storage)
            .load(operation, &CatalogIdempotencyMarker::hash_key(key))
            .await
            .ok()??;
        if marker.status != IdempotencyStatus::Committed
            || marker.binding().is_none()
            || !marker.admits(&hash, bindings.request.as_ref())
        {
            return None;
        }
        let view = catalog_authz::TableReadView::resolve(state, ctx)
            .await
            .ok()
            .filter(catalog_authz::TableReadView::is_admitted)?;
        let replay = Self::resolve(view, state, ctx).await.ok()?;
        Some((replay, marker.entity_id?))
    }

    fn catalog(&self, id: &str) -> Result<CatalogResponse, ApiError> {
        let catalog = self
            .snapshot
            .catalog_by_id(id)
            .filter(|catalog| {
                let path = ObjectPath::catalog(&catalog.name, Some(catalog.id.clone()));
                self.view.catalog_visible(&path)
            })
            .ok_or_else(|| ApiError::from(replay_target_unavailable()))?;
        Ok(CatalogResponse {
            id: catalog.id.clone(),
            name: catalog.name.clone(),
            description: catalog.description.clone(),
            created_at: format_timestamp(catalog.created_at),
            updated_at: format_timestamp(catalog.updated_at),
        })
    }

    fn schema(&self, id: &str) -> Result<SchemaResponse, ApiError> {
        let (path, schema) = self
            .snapshot
            .schema_by_id(id)
            .filter(|(path, _)| self.view.schema_visible(path))
            .ok_or_else(|| ApiError::from(replay_target_unavailable()))?;
        Ok(SchemaResponse {
            id: schema.id.clone(),
            catalog: path.catalog_name().to_string(),
            name: schema.name.clone(),
            description: schema.description.clone(),
            created_at: format_timestamp(schema.created_at),
            updated_at: format_timestamp(schema.updated_at),
        })
    }

    /// The location is a storage field: a caller that may only browse the table
    /// gets the answer without it.
    fn table(&self, id: &str) -> Result<SchemaTableResponse, ApiError> {
        let (path, table) = self
            .snapshot
            .table_by_id(id)
            .map_err(ApiError::from)?
            .filter(|(path, table)| self.view.table_visible(path, table))
            .ok_or_else(|| ApiError::from(replay_target_unavailable()))?;
        let loadable = self.view.table_loadable(&path, table);
        Ok(SchemaTableResponse {
            id: table.id.clone(),
            catalog: path.catalog_name().to_string(),
            schema: path.schema_name().unwrap_or_default().to_string(),
            name: table.name.clone(),
            description: table.description.clone(),
            location: table.location.clone().filter(|_| loadable),
            format: effective_table_format(table.format.as_deref())?,
            created_at: format_timestamp(table.created_at),
            updated_at: format_timestamp(table.updated_at),
        })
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

impl From<arco_catalog::writer::Catalog> for CatalogResponse {
    fn from(catalog: arco_catalog::writer::Catalog) -> Self {
        Self {
            id: catalog.id,
            name: catalog.name,
            description: catalog.description,
            created_at: format_timestamp(catalog.created_at),
            updated_at: format_timestamp(catalog.updated_at),
        }
    }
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

impl SchemaResponse {
    fn new(catalog: String, schema: arco_catalog::writer::Schema) -> Self {
        Self {
            id: schema.id,
            catalog,
            name: schema.name,
            description: schema.description,
            created_at: format_timestamp(schema.created_at),
            updated_at: format_timestamp(schema.updated_at),
        }
    }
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

impl RegisterSchemaTableRequest {
    fn authority_request(
        &self,
        format: String,
    ) -> Result<arco_catalog::RegisterTableInSchemaRequest, ApiError> {
        let columns = self.columns.iter().enumerate().map(|(ordinal, column)| {
            Ok(arco_catalog::ColumnDefinition {
                name: column.name.clone(),
                data_type: column.data_type.clone(),
                is_nullable: column.nullable,
                ordinal: i32::try_from(ordinal)
                    .map_err(|_| ApiError::bad_request("table has too many columns"))?,
                description: column.description.clone(),
            })
        });
        Ok(arco_catalog::RegisterTableInSchemaRequest {
            name: self.name.clone(),
            description: self.description.clone(),
            location: self.location.clone(),
            format: Some(format),
            table_type: None,
            properties: None,
            columns: columns.collect::<Result<_, ApiError>>()?,
        })
    }
}

impl RegisterSchemaTableRequest {
    /// What a retry with the same key must repeat.
    fn request_json(&self, catalog: &str, schema: &str, format: &str) -> serde_json::Value {
        serde_json::json!({
            "catalog": catalog,
            "schema": schema,
            "name": &self.name,
            "description": &self.description,
            "location": &self.location,
            "format": format,
            "columns": &self.columns,
        })
    }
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

impl SchemaTableResponse {
    fn new(
        catalog: String,
        schema: String,
        table: arco_catalog::writer::Table,
    ) -> Result<Self, ApiError> {
        Ok(Self {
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
) -> Result<Response, ApiError> {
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
    if let Some(changes) = catalog_authz::completed_changes(&state, &ctx).await?
        && let Some(catalog) = changes
            .create_catalog_with_metadata(
                &req.name,
                req.description.as_deref(),
                None,
                None,
                authority_write_options(&state, &ctx),
            )
            .await
            .map_err(ApiError::from)?
        && let Some(view) = catalog_authz::completed_change_view(&state, &ctx).await
    {
        let path = ObjectPath::catalog(&catalog.name, Some(catalog.id.clone()));
        let visible = view.tables().catalog_visible(&path);
        return Ok(catalog_authz::completed_create(
            visible.then(|| CatalogResponse::from(catalog)),
        ));
    }
    let request_json = serde_json::json!({
        "name": &req.name,
        "description": &req.description
    });
    let access = CatalogAccess::create_catalog();
    let view =
        match catalog_authz::require_view(&state, &ctx, &access, "create_catalog_denied").await {
            Ok(view) => view,
            Err(denial) => {
                let operation = CatalogOperation::CreateCatalog;
                let (replay, id) = Replay::of_own_create(&state, &ctx, operation, &request_json)
                    .await
                    .ok_or(denial)?;
                return Ok((StatusCode::CREATED, Json(replay.catalog(&id)?)).into_response());
            }
        };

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
                catalog_authz::with_receipt_access(
                    &state,
                    &ctx,
                    authority_write_options(&state, &ctx),
                )
                .await,
            )
            .await
            .map_err(ApiError::from)?;
        let response = CatalogResponse::from(catalog);
        return Ok((StatusCode::CREATED, Json(response)).into_response());
    }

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
            let response = Replay::resolve(view, &state, &ctx)
                .await?
                .catalog(&entity_id)?;
            return Ok((StatusCode::CREATED, Json(response)).into_response());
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
    )
        .into_response())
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
) -> Result<Response, ApiError> {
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
    if let Some(changes) = catalog_authz::completed_changes(&state, &ctx).await?
        && let Some(schema) = changes
            .create_schema_with_metadata(
                &catalog,
                &req.name,
                req.description.as_deref(),
                None,
                None,
                authority_write_options(&state, &ctx),
            )
            .await
            .map_err(ApiError::from)?
        && let Some(view) = catalog_authz::completed_change_view(&state, &ctx).await
    {
        let path = ObjectPath::catalog(&catalog, schema.catalog_id.clone())
            .with_schema(&schema.name, Some(schema.id.clone()));
        let visible = view.tables().schema_visible(&path);
        return Ok(catalog_authz::completed_create(
            visible.then(|| SchemaResponse::new(catalog, schema)),
        ));
    }
    let path =
        catalog_authz::resolve_path(&state, &ctx, &catalog, None, "create_schema_denied").await?;
    let request_json = serde_json::json!({
        "catalog": &catalog,
        "name": &req.name,
        "description": &req.description
    });
    let access = CatalogAccess::create_schema(&path);
    let view =
        match catalog_authz::require_view(&state, &ctx, &access, "create_schema_denied").await {
            Ok(view) => view,
            Err(denial) => {
                let operation = CatalogOperation::CreateSchema;
                let (replay, id) = Replay::of_own_create(&state, &ctx, operation, &request_json)
                    .await
                    .ok_or(denial)?;
                return Ok((StatusCode::CREATED, Json(replay.schema(&id)?)).into_response());
            }
        };

    if uses_control_v1(&state, &ctx) {
        let schema_record = catalog_authority::resolve(&state, &ctx)
            .await?
            .create_schema_with_metadata(
                &catalog,
                &req.name,
                req.description.as_deref(),
                None,
                None,
                catalog_authz::with_receipt_access(
                    &state,
                    &ctx,
                    authority_write_options(&state, &ctx).with_expected_path(path),
                )
                .await,
            )
            .await
            .map_err(ApiError::from)?;
        let response = SchemaResponse::new(catalog, schema_record);
        return Ok((StatusCode::CREATED, Json(response)).into_response());
    }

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
            let response = Replay::resolve(view, &state, &ctx)
                .await?
                .schema(&entity_id)?;
            return Ok((StatusCode::CREATED, Json(response)).into_response());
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
        .with_request_id(&ctx.request_id)
        .with_expected_path(path);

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
    )
        .into_response())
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
) -> Result<Response, ApiError> {
    tracing::info!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        catalog = %catalog,
        schema = %schema,
        table = %req.name,
        "Registering table in schema"
    );

    if let Ok(format) = normalize_requested_format(req.format.as_deref())
        && let Some(changes) = catalog_authz::completed_changes(&state, &ctx).await?
        && let Some((mut table, path)) = changes
            .register_table(
                &catalog,
                &schema,
                req.authority_request(format)?,
                authority_write_options(&state, &ctx),
            )
            .await
            .map_err(ApiError::from)?
        && let Some(view) = catalog_authz::completed_change_view(&state, &ctx).await
    {
        let path = path.filter(|path| view.tables().table_visible(path, &table));
        let content = match path {
            Some(path) => {
                if !view.tables().table_loadable(&path, &table) {
                    table.location = None;
                }
                Some(SchemaTableResponse::new(catalog, schema, table)?)
            }
            None => None,
        };
        return Ok(catalog_authz::completed_create(content));
    }

    let path =
        catalog_authz::resolve_path(&state, &ctx, &catalog, Some(&schema), "create_table_denied")
            .await?;
    let access = CatalogAccess::create_table(&path);
    let view = match catalog_authz::require_view(&state, &ctx, &access, "create_table_denied").await
    {
        Ok(view) => view,
        Err(denial) => {
            let Ok(format) = normalize_requested_format(req.format.as_deref()) else {
                return Err(denial);
            };
            let request = req.request_json(&catalog, &schema, &format);
            let operation = CatalogOperation::RegisterTableInSchema;
            let (replay, id) = Replay::of_own_create(&state, &ctx, operation, &request)
                .await
                .ok_or(denial)?;
            return Ok((StatusCode::CREATED, Json(replay.table(&id)?)).into_response());
        }
    };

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
        let table = catalog_authority::resolve(&state, &ctx)
            .await?
            .register_table(
                &catalog,
                &schema,
                req.authority_request(requested_format)?,
                catalog_authz::with_receipt_access(
                    &state,
                    &ctx,
                    authority_write_options(&state, &ctx).with_expected_path(path),
                )
                .await,
            )
            .await
            .map_err(ApiError::from)?;
        let response = SchemaTableResponse::new(catalog, schema, table)?;
        return Ok((StatusCode::CREATED, Json(response)).into_response());
    }

    let request_json = req.request_json(&catalog, &schema, &requested_format);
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
        IdempotencyCheck::Replay { entity_id, .. } => {
            let response = Replay::resolve(view, &state, &ctx)
                .await?
                .table(&entity_id)?;
            return Ok((StatusCode::CREATED, Json(response)).into_response());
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
        .with_request_id(&ctx.request_id)
        .with_expected_path(path);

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
    )
        .into_response())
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
    let snapshot = reader
        .legacy_table_snapshot()
        .await
        .map_err(ApiError::from)?;
    let (page_tables, next_cursor, path) = if let Some(snapshot) = snapshot {
        let (items, next) = page_by_key(
            snapshot
                .list_tables_in_schema(&catalog, &schema)
                .map_err(ApiError::from)?,
            &query,
            |table| &table.name,
        )?;
        (items, next, snapshot.resolve_path(&catalog, Some(&schema)))
    } else {
        let (page, path) = reader
            .list_tables_page_with_path(&catalog, &schema, catalog_list_request(&query)?)
            .await
            .map_err(ApiError::from)?;
        let next = page.next_page_token().map(str::to_string);
        (page.into_items(), next, path)
    };
    if !view.may_list(&path) {
        return Err(catalog_authz::schema_not_found(&catalog, &schema));
    }
    let page_tables = page_tables
        .into_iter()
        .filter(|table| view.table_visible(&path, table))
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
    let (table, path) = reader
        .get_table_with_path(&catalog, &schema, &name)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| {
            ApiError::not_found(format!("Table not found: {catalog}.{schema}.{name}"))
        })?;
    // A hidden table answers the same not-found as a missing one.
    if !view.table_visible(&path, &table) {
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
