//! Table routes for the Unity Catalog facade.
//!
//! These handlers expose UC-shaped table operations over Arco's authoritative
//! catalog ledger and manifest-published snapshot path.

use arco_catalog::{
    CatalogError, ColumnDefinition, MutationTarget, RegisterTableInSchemaRequest, TableExpectation,
};
use arco_core::IcebergPaths;
use axum::Json;
use axum::Router;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use uuid::Uuid;

use crate::catalog_access::{CatalogAccess, ObjectPath, TableVisibility};
use crate::context::UnityCatalogRequestContext;
use crate::error::{UnityCatalogError, UnityCatalogErrorResponse, UnityCatalogResult};
use crate::routes::{common, preview};
use crate::state::UnityCatalogState;

/// Table route group.
pub fn routes() -> Router<UnityCatalogState> {
    Router::new()
        .route("/tables", post(post_tables).get(get_tables))
        .route("/tables/:full_name", get(get_table).delete(delete_table))
}

#[derive(Debug, Clone, Default, Deserialize, utoipa::ToSchema)]
#[serde(default)]
pub(crate) struct ListTablesQuery {
    catalog_name: Option<String>,
    schema_name: Option<String>,
    max_results: Option<i32>,
    page_token: Option<String>,
    #[serde(flatten)]
    extra: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub(crate) struct CreateTablePayload {
    name: Option<String>,
    catalog_name: Option<String>,
    schema_name: Option<String>,
    table_type: Option<String>,
    data_source_format: Option<String>,
    columns: Option<Vec<Value>>,
    storage_location: Option<String>,
    comment: Option<String>,
    properties: Option<BTreeMap<String, String>>,
    #[serde(flatten)]
    extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum TableTypeValue {
    Managed,
    External,
    StreamingTable,
    MaterializedView,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "UPPERCASE")]
enum DataSourceFormatValue {
    Delta,
    Csv,
    Json,
    Avro,
    Parquet,
    Orc,
    Text,
}

const VALID_TABLE_TYPES: &[&str] = &[
    "MANAGED",
    "EXTERNAL",
    "STREAMING_TABLE",
    "MATERIALIZED_VIEW",
];
const VALID_DATA_SOURCE_FORMATS: &[&str] =
    &["DELTA", "CSV", "JSON", "AVRO", "PARQUET", "ORC", "TEXT"];

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
#[schema(title = "CreateTableRequestBody")]
pub(crate) struct CreateTableRequestBody {
    name: String,
    catalog_name: String,
    schema_name: String,
    table_type: TableTypeValue,
    data_source_format: DataSourceFormatValue,
    columns: Vec<Value>,
    storage_location: String,
    comment: Option<String>,
    properties: Option<BTreeMap<String, String>>,
}

/// Response payload for a table object.
#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub(crate) struct TableInfo {
    name: String,
    catalog_name: String,
    schema_name: String,
    full_name: String,
    table_type: Option<String>,
    data_source_format: Option<String>,
    columns: Option<Vec<Value>>,
    storage_location: Option<String>,
    comment: Option<String>,
    properties: Option<BTreeMap<String, String>>,
}

/// Response payload for listing tables.
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub(crate) struct ListTablesResponse {
    tables: Vec<TableInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

fn table_info_base(
    catalog_name: &str,
    schema_name: &str,
    table: arco_catalog::writer::Table,
) -> TableInfo {
    TableInfo {
        name: table.name.clone(),
        catalog_name: catalog_name.to_string(),
        schema_name: schema_name.to_string(),
        full_name: format!("{catalog_name}.{schema_name}.{}", table.name),
        table_type: table.table_type,
        data_source_format: table.format.map(|format| format.to_ascii_uppercase()),
        columns: None,
        storage_location: table.location,
        comment: table.description,
        properties: table.properties,
    }
}

fn column_value(column: arco_catalog::writer::Column) -> Value {
    let data_type = column.data_type.clone();
    let mut value = json!({
        "name": column.name,
        "type_text": data_type,
        "type_name": column.data_type,
        "position": column.ordinal,
        "nullable": column.is_nullable,
    });
    if let Some(comment) = column.description
        && let Some(object) = value.as_object_mut()
    {
        object.insert("comment".to_string(), Value::String(comment));
    }
    value
}

fn column_definitions(columns: &[Value]) -> UnityCatalogResult<Vec<ColumnDefinition>> {
    columns
        .iter()
        .enumerate()
        .map(|(ordinal, column)| {
            let ordinal = i32::try_from(ordinal).map_err(|_| UnityCatalogError::BadRequest {
                message: "too many columns: column ordinal exceeds i32".to_string(),
            })?;
            let name = column.get("name").and_then(Value::as_str).ok_or_else(|| {
                UnityCatalogError::BadRequest {
                    message: format!("invalid columns[{ordinal}].name: expected string"),
                }
            })?;
            let data_type = column
                .get("type_text")
                .or_else(|| column.get("type_name"))
                .or_else(|| column.get("type"))
                .and_then(Value::as_str)
                .ok_or_else(|| UnityCatalogError::BadRequest {
                    message: format!(
                        "invalid columns[{ordinal}]: expected one of type_text, type_name, or type"
                    ),
                })?;
            Ok(ColumnDefinition {
                name: name.to_string(),
                data_type: data_type.to_string(),
                is_nullable: column
                    .get("nullable")
                    .and_then(Value::as_bool)
                    .unwrap_or(true),
                ordinal,
                description: column
                    .get("comment")
                    .or_else(|| column.get("description"))
                    .and_then(Value::as_str)
                    .map(str::to_string),
            })
        })
        .collect()
}

/// Lists tables.
///
/// # Errors
///
/// Returns [`UnityCatalogError`] when request validation fails, parent resources are missing,
/// or storage access fails.
#[utoipa::path(
    get,
    path = "/tables",
    tag = "Tables",
    params(
        ("catalog_name" = String, Query, description = "Name of parent catalog for tables of interest."),
        ("schema_name" = String, Query, description = "Parent schema of tables."),
        ("max_results" = Option<i32>, Query, description = "Maximum number of tables to return."),
        ("page_token" = Option<String>, Query, description = "Opaque token to send for the next page of results (pagination).")
    ),
    responses(
        (status = 200, description = "The tables list was successfully retrieved.", body = ListTablesResponse),
        (status = 400, description = "Bad request.", body = UnityCatalogErrorResponse),
        (status = 401, description = "Unauthorized.", body = UnityCatalogErrorResponse),
        (status = 403, description = "Forbidden.", body = UnityCatalogErrorResponse),
        (status = 404, description = "Not found.", body = UnityCatalogErrorResponse),
        (status = 500, description = "Internal server error.", body = UnityCatalogErrorResponse),
    )
)]
pub(crate) async fn get_tables(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    query: Query<ListTablesQuery>,
) -> UnityCatalogResult<Json<ListTablesResponse>> {
    let Query(query) = query;
    let _ = &query.extra;

    let catalog_name = preview::require_identifier(query.catalog_name, "catalog_name")?;
    let schema_name = preview::require_identifier(query.schema_name, "schema_name")?;
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalog_name = %catalog_name,
        schema_name = %schema_name,
        page_token_present = query.page_token.is_some(),
        max_results = ?query.max_results,
        "unity catalog list tables from authoritative catalog state"
    );
    if !common::uses_control_v1_catalog_authority(&state, &ctx) {
        preview::validate_legacy_page_token(query.page_token.as_deref())?;
    }
    let pagination = preview::catalog_list_request(
        query.page_token,
        query.max_results,
        preview::DEFAULT_PAGE_SIZE,
        50,
    )?;

    // Authorization runs before any listing: a hidden schema answers the same
    // not-found as a missing one, and each item is filtered by visibility on
    // every page, so a revoke takes effect on the next page request.
    let (permissions, principal_id) = common::table_read_permissions(&state, &ctx).await?;
    let scope = common::control_plane_scope(&ctx)?;
    let visibility = TableVisibility::new(
        &permissions,
        &principal_id,
        scope.metastore_id(),
        &ctx.request_id,
    );
    let reader = common::authoritative_catalog_reader(&state, &ctx)
        .await?
        .ok_or_else(|| UnityCatalogError::NotFound {
            message: format!("catalog not found: {catalog_name}"),
        })?;
    let (page, path) = reader
        .list_tables_page_with_path(&catalog_name, &schema_name, pagination)
        .await
        .map_err(common::map_catalog_error)?;
    if !visibility.may_list(&path) {
        return Err(schema_not_found(&catalog_name, &schema_name));
    }
    let next_page_token = page.next_page_token().map(str::to_string);
    let tables = page
        .into_items()
        .into_iter()
        .filter(|table| visibility.table_visible(&path, table))
        .map(|table| table_info_base(&catalog_name, &schema_name, table))
        .collect::<Vec<_>>();
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalog_name = %catalog_name,
        schema_name = %schema_name,
        tables = tables.len(),
        next_page_token_present = next_page_token.is_some(),
        "unity catalog listed tables from authoritative catalog state"
    );

    Ok(Json(ListTablesResponse {
        tables,
        next_page_token,
    }))
}

/// Creates a table.
///
/// # Errors
///
/// Returns [`UnityCatalogError`] when request validation fails, parent resources are missing,
/// table already exists, or storage access fails.
#[utoipa::path(
    post,
    path = "/tables",
    tag = "Tables",
    request_body = CreateTableRequestBody,
    responses(
        (status = 200, description = "The new external table was successfully created.", body = TableInfo),
        (status = 400, description = "Bad request.", body = UnityCatalogErrorResponse),
        (status = 401, description = "Unauthorized.", body = UnityCatalogErrorResponse),
        (status = 403, description = "Forbidden.", body = UnityCatalogErrorResponse),
        (status = 404, description = "Not found.", body = UnityCatalogErrorResponse),
        (status = 409, description = "Conflict.", body = UnityCatalogErrorResponse),
        (status = 500, description = "Internal server error.", body = UnityCatalogErrorResponse),
    )
)]
#[allow(clippy::too_many_lines)]
pub(crate) async fn post_tables(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    payload: Json<CreateTablePayload>,
) -> UnityCatalogResult<Response> {
    let Json(payload) = payload;
    let _ = payload.extra;

    let name = preview::require_identifier(payload.name, "name")?;
    let catalog_name = preview::require_identifier(payload.catalog_name, "catalog_name")?;
    let schema_name = preview::require_identifier(payload.schema_name, "schema_name")?;
    let table_type = validate_enum_value(
        preview::require_non_empty_string(payload.table_type, "table_type")?,
        "table_type",
        VALID_TABLE_TYPES,
    )?;
    let data_source_format = validate_enum_value(
        preview::require_non_empty_string(payload.data_source_format, "data_source_format")?,
        "data_source_format",
        VALID_DATA_SOURCE_FORMATS,
    )?;
    let columns = validate_columns(preview::require_present(payload.columns, "columns")?)?;
    let storage_location =
        preview::require_non_empty_string(payload.storage_location, "storage_location")?;
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalog_name = %catalog_name,
        schema_name = %schema_name,
        table_name = %name,
        table_type = %table_type,
        data_source_format = %data_source_format,
        "unity catalog create table on authoritative catalog state"
    );

    let request = RegisterTableInSchemaRequest {
        name: name.clone(),
        description: payload.comment.clone(),
        location: Some(storage_location.clone()),
        format: Some(data_source_format.to_ascii_lowercase()),
        table_type: Some(table_type.clone()),
        properties: payload.properties.clone(),
        columns: column_definitions(&columns)?,
    };
    if let Some(changes) = common::completed_changes(&state, &ctx).await?
        && let Some((table, path)) = changes
            .register_table(
                &catalog_name,
                &schema_name,
                request.clone(),
                common::writer_options(&state, &ctx),
            )
            .await
            .map_err(common::map_catalog_error)?
        && let Some(view) = common::completed_change_view(&state, &ctx).await?
    {
        let shown = view.visibility().zip(path).and_then(|(view, path)| {
            view.table_visible(&path, &table)
                .then(|| view.table_loadable(&path, &table))
        });
        return Ok(common::completed_response(shown.map(|loadable| {
            let mut info = table_info_base(&catalog_name, &schema_name, table);
            info.columns = Some(columns);
            if !loadable {
                info.storage_location = None;
                info.properties = None;
            }
            info
        })));
    }

    // #358 sibling-route closure: the client-supplied storage_location is a
    // governed-location channel. When a storage-governance projection exists
    // for this scope it must resolve to a bound path authority
    // (ungoverned/ambiguous locations are a typed 400; a stale projection
    // denies closed with 503). Ungoverned scopes preserve current behavior.
    // Authorize the DDL *before* any governance state is loaded or any
    // location-specific error is produced. Until this check existed the route
    // was authentication-only, so any authenticated principal in the workspace
    // could probe candidate locations and read back which ones resolved to a
    // bound path authority — a governance oracle over the workspace's storage
    // layout. An unauthorized principal now receives the same 403 for governed
    // and ungoverned candidates alike, with no catalog, metadata, pointer, or
    // idempotency mutation.
    // UC semantics also require parent usage: USE_CATALOG on the catalog and
    // USE_SCHEMA on the schema, in addition to CREATE_TABLE on the schema.
    let path = common::resolve_path(
        &state,
        &ctx,
        &catalog_name,
        Some(&schema_name),
        "create_table_denied",
    )
    .await?;
    common::require_catalog_access(
        &state,
        &ctx,
        &CatalogAccess::create_table(&path),
        "create_table_denied",
    )
    .await?;

    let scoped = common::scoped_storage(&state, &ctx)?;
    arco_catalog::metastore::publish::validate_governed_location_if_configured(
        &scoped,
        &ctx.workspace,
        &storage_location,
    )
    .await
    .map_err(common::map_catalog_error)?;

    // #358: `properties` is persisted verbatim onto the table, so a
    // location-bearing property (`write.data.path`, `write.metadata.path`,
    // `write.object-storage.path`) is a second client-controlled location
    // channel on this route. Validate it before it reaches
    // `RegisterTableInSchemaRequest`, or a governed `storage_location` would
    // be enough to smuggle a foreign data path past governance.
    let governed_properties = payload.properties.as_ref();
    arco_catalog::metastore::publish::validate_governed_location_properties_if_configured(
        &scoped,
        &ctx.workspace,
        governed_properties
            .into_iter()
            .flatten()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .await
    .map_err(common::map_catalog_error)?;

    let authority = common::catalog_authority(&state, &ctx).await?;
    let table = authority
        .register_table(
            &catalog_name,
            &schema_name,
            request,
            common::with_receipt_access(
                &state,
                &ctx,
                common::writer_options(&state, &ctx).with_expected_path(path),
            )
            .await,
        )
        .await
        .map_err(common::map_catalog_error)?;

    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalog_name = %catalog_name,
        schema_name = %schema_name,
        table_name = %name,
        "unity catalog created table on authoritative catalog state"
    );

    let mut response = table_info_base(&catalog_name, &schema_name, table);
    response.columns = Some(columns);
    Ok(Json(response).into_response())
}

/// Gets a table by full name (`catalog.schema.table`).
///
/// # Errors
///
/// Returns an error if `full_name` is malformed or the referenced table cannot
/// be read from storage.
#[utoipa::path(
    get,
    path = "/tables/{full_name}",
    tag = "Tables",
    params(
        ("full_name" = String, Path, description = "Table full name"),
    ),
    responses(
        (status = 200, description = "The table was successfully retrieved.", body = TableInfo),
        (status = 400, description = "Bad request.", body = UnityCatalogErrorResponse),
        (status = 401, description = "Unauthorized.", body = UnityCatalogErrorResponse),
        (status = 403, description = "Forbidden.", body = UnityCatalogErrorResponse),
        (status = 404, description = "Not found.", body = UnityCatalogErrorResponse),
        (status = 500, description = "Internal server error.", body = UnityCatalogErrorResponse),
    )
)]
pub(crate) async fn get_table(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Path(full_name): Path<String>,
) -> UnityCatalogResult<Json<TableInfo>> {
    let (catalog_name, schema_name, table_name) = parse_table_full_name(&full_name)?;
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalog_name = %catalog_name,
        schema_name = %schema_name,
        table_name = %table_name,
        "unity catalog get table from authoritative catalog state"
    );

    let (permissions, principal_id) = common::table_read_permissions(&state, &ctx).await?;
    let scope = common::control_plane_scope(&ctx)?;
    let visibility = TableVisibility::new(
        &permissions,
        &principal_id,
        scope.metastore_id(),
        &ctx.request_id,
    );
    let reader = common::authoritative_catalog_reader(&state, &ctx)
        .await?
        .ok_or_else(|| table_not_found(&catalog_name, &schema_name, &table_name))?;
    let (table, columns, path) = reader
        .get_table_with_columns(&catalog_name, &schema_name, &table_name)
        .await
        .map_err(common::map_catalog_error)?
        .ok_or_else(|| table_not_found(&catalog_name, &schema_name, &table_name))?;
    // A hidden table answers the same not-found as a missing one.
    if !visibility.table_visible(&path, &table) {
        return Err(table_not_found(&catalog_name, &schema_name, &table_name));
    }
    let mut info = table_info_base(&catalog_name, &schema_name, table);
    info.columns = Some(columns.into_iter().map(column_value).collect());
    Ok(Json(info))
}

/// Deletes a table.
#[utoipa::path(
    delete,
    path = "/tables/{full_name}",
    tag = "Tables",
    params(
        ("full_name" = String, Path, description = "Table full name"),
    ),
    responses(
        (status = 200, description = "The table was successfully deleted."),
        (status = 400, description = "Bad request.", body = UnityCatalogErrorResponse),
        (status = 401, description = "Unauthorized.", body = UnityCatalogErrorResponse),
        (status = 403, description = "Forbidden.", body = UnityCatalogErrorResponse),
        (status = 404, description = "Not found.", body = UnityCatalogErrorResponse),
        (status = 501, description = "Not implemented.", body = UnityCatalogErrorResponse),
        (status = 500, description = "Internal server error.", body = UnityCatalogErrorResponse),
    )
)]
pub(crate) async fn delete_table(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Path(full_name): Path<String>,
) -> UnityCatalogResult<(StatusCode, Json<Value>)> {
    let (catalog_name, schema_name, table_name) = parse_table_full_name(&full_name)?;
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalog_name = %catalog_name,
        schema_name = %schema_name,
        table_name = %table_name,
        "unity catalog delete table from authoritative catalog state"
    );

    // Resolve the table read-only so its stable ID is authorized before any
    // authority is opened for mutation. A retry whose earlier attempt dropped
    // the table is authorized on that table, through its receipt. A name without
    // either is authorized at its schema, so the not-found below is reachable
    // only by a principal that could manage the schema.
    let options =
        common::with_receipt_access(&state, &ctx, common::writer_options(&state, &ctx)).await;
    let (path, current, replay) = match common::authoritative_catalog_reader(&state, &ctx).await? {
        Some(reader) => {
            let path = reader
                .resolve_path(&catalog_name, Some(&schema_name))
                .await
                .map_err(common::map_catalog_error)?;
            let current = match reader
                .get_table(&catalog_name, &schema_name, &table_name)
                .await
            {
                Ok(table) => table,
                Err(CatalogError::NotFound { .. }) => None,
                Err(error) => return Err(common::map_catalog_error(error)),
            };
            let replay = reader
                .keyed_drop_replay(
                    &catalog_name,
                    &schema_name,
                    &table_name,
                    None,
                    options.clone(),
                )
                .await;
            (path, current, replay)
        }
        None => (
            ObjectPath::unresolved(&catalog_name, Some(&schema_name)),
            None,
            Ok(None),
        ),
    };
    let other_format = current
        .as_ref()
        .is_some_and(|table| !is_iceberg_table(table.format.as_deref()));
    let target = MutationTarget::resolve(path, current.map(|table| table.id), replay);
    let path = target.path().clone();
    let access = target.table_id().map_or_else(
        || CatalogAccess::manage_schema(&path),
        |id| CatalogAccess::manage_table(&path, id),
    );
    common::require_catalog_access(&state, &ctx, &access, "delete_table_denied").await?;
    let replayed = target.replayed();
    let expect = target.admit().map_err(common::map_catalog_error)?;
    let dropped = match &expect {
        TableExpectation::Existing(id) => Uuid::parse_str(id).ok(),
        _ if replayed => None,
        _ => return Err(table_not_found(&catalog_name, &schema_name, &table_name)),
    };

    // The commit drops only the table that was authorized. A replacement that
    // took the name since the read is refused, and so is the replay of a
    // receipt for another table, so the pointer cleanup below runs only for
    // the table this delete dropped.
    let authority = common::catalog_authority(&state, &ctx).await?;
    authority
        .drop_table_expecting(
            &catalog_name,
            &schema_name,
            &table_name,
            expect,
            options.with_expected_path(path),
        )
        .await
        .map_err(common::map_catalog_error)?;

    // A receipt does not tell the format. Only an Iceberg table has a pointer.
    if let Some(uuid) = dropped.filter(|_| replayed || !other_format) {
        let pointer_path = IcebergPaths::pointer_path(&uuid);
        let storage = common::scoped_storage(&state, &ctx)?;
        if let Err(err) = storage.delete(&pointer_path).await {
            tracing::warn!(
                error = %err,
                path = %pointer_path,
                table_uuid = %uuid,
                "Failed to delete Iceberg pointer file during UC table drop"
            );
        }
    }

    Ok((StatusCode::OK, Json(json!({}))))
}

fn table_not_found(catalog_name: &str, schema_name: &str, table_name: &str) -> UnityCatalogError {
    UnityCatalogError::NotFound {
        message: format!("table not found: {catalog_name}.{schema_name}.{table_name}"),
    }
}

/// The not-found answer for a listing whose schema is hidden. It matches the
/// authority's own not-found for an absent schema.
fn schema_not_found(catalog_name: &str, schema_name: &str) -> UnityCatalogError {
    common::map_catalog_error(CatalogError::NotFound {
        entity: "schema".to_string(),
        name: format!("{catalog_name}.{schema_name}"),
    })
}

fn validate_enum_value(
    value: String,
    field: &str,
    valid_values: &[&str],
) -> UnityCatalogResult<String> {
    if valid_values.contains(&value.as_str()) {
        return Ok(value);
    }

    Err(UnityCatalogError::BadRequest {
        message: format!(
            "invalid {field}: expected one of {}",
            valid_values.join(", ")
        ),
    })
}

fn validate_columns(columns: Vec<Value>) -> UnityCatalogResult<Vec<Value>> {
    for (index, column) in columns.iter().enumerate() {
        if !column.is_object() {
            return Err(UnityCatalogError::BadRequest {
                message: format!("invalid columns[{index}]: expected object"),
            });
        }
    }
    Ok(columns)
}

fn parse_table_full_name(full_name: &str) -> UnityCatalogResult<(String, String, String)> {
    let mut parts = full_name.split('.');
    let catalog_name = parts.next();
    let schema_name = parts.next();
    let table_name = parts.next();
    let extra = parts.next();

    let (Some(catalog_name), Some(schema_name), Some(table_name), None) =
        (catalog_name, schema_name, table_name, extra)
    else {
        return Err(UnityCatalogError::BadRequest {
            message: format!("invalid table full name: {full_name}"),
        });
    };

    let catalog_name = preview::require_identifier(Some(catalog_name.to_string()), "catalog_name")?;
    let schema_name = preview::require_identifier(Some(schema_name.to_string()), "schema_name")?;
    let table_name = preview::require_identifier(Some(table_name.to_string()), "name")?;
    Ok((catalog_name, schema_name, table_name))
}

fn is_iceberg_table(format: Option<&str>) -> bool {
    format.is_some_and(|value| value.eq_ignore_ascii_case("iceberg"))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use arco_catalog::write_options::WriteOptions;
    use arco_catalog::{CatalogWriter, Tier1Compactor};
    use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition};
    use arco_core::{IcebergPaths, ScopedStorage};
    use axum::body::Body;
    use axum::http::Request;
    use bytes::Bytes;
    use tower::ServiceExt;
    use uuid::Uuid;

    use crate::router::unity_catalog_router;

    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "end-to-end delete fixture keeps its setup and assertions in one place"
    )]
    async fn delete_iceberg_table_removes_pointer() {
        let backend = Arc::new(MemoryBackend::new());
        let storage_backend: Arc<dyn StorageBackend> = backend.clone();
        let scoped_storage =
            ScopedStorage::new(storage_backend.clone(), "acme", "analytics").expect("scope");
        let compactor = Arc::new(Tier1Compactor::new(scoped_storage.clone()));
        let writer = CatalogWriter::new(scoped_storage.clone()).with_sync_compactor(compactor);

        writer.initialize().await.expect("initialize");
        writer
            .create_catalog("main", None, WriteOptions::default())
            .await
            .expect("create catalog");
        writer
            .create_schema("main", "sales", None, WriteOptions::default())
            .await
            .expect("create schema");
        let table = writer
            .register_table_in_schema(
                "main",
                "sales",
                RegisterTableInSchemaRequest {
                    name: "orders".to_string(),
                    description: None,
                    location: Some("gs://bucket/warehouse/sales/orders".to_string()),
                    format: Some("iceberg".to_string()),
                    table_type: None,
                    properties: None,
                    columns: vec![],
                },
                WriteOptions::default(),
            )
            .await
            .expect("register table");

        let table_uuid = Uuid::parse_str(&table.id).expect("table uuid");
        let pointer_path = IcebergPaths::pointer_path(&table_uuid);
        scoped_storage
            .put(
                &pointer_path,
                Bytes::from_static(b"{\"current-metadata-location\":\"metadata.json\"}"),
                WritePrecondition::None,
            )
            .await
            .expect("put pointer");
        assert!(
            scoped_storage
                .head_raw(&pointer_path)
                .await
                .expect("head pointer")
                .is_some()
        );

        // The dropping principal owns the table and holds its parents' usage.
        let parents = arco_catalog::CatalogReader::new(scoped_storage.clone())
            .resolve_path("main", Some("sales"))
            .await
            .expect("read the fixture catalog");
        let owned = |object_id: &str, object_type: &str, privilege| {
            arco_catalog::authz::compiler::CompiledPermissionRow {
                principal_id: "user_owner".to_string(),
                object_id: object_id.to_string(),
                object_type: object_type.to_string(),
                privilege,
                source: "owner".to_string(),
                source_grant_id: None,
                source_principal_id: "user_owner".to_string(),
                source_object_id: object_id.to_string(),
                inheritance_path: object_id.to_string(),
                grant_option: true,
                group_snapshot_version: "groups".to_string(),
            }
        };
        let permissions = arco_catalog::authz::compiler::CompiledPermissionSet::new(
            "event_1",
            "groups",
            true,
            vec![
                owned(
                    parents.catalog_id().expect("fixture catalog"),
                    "CATALOG",
                    arco_catalog::authz::privileges::Privilege::UseCatalog,
                ),
                owned(
                    parents.schema_id().expect("fixture schema"),
                    "SCHEMA",
                    arco_catalog::authz::privileges::Privilege::UseSchema,
                ),
                owned(
                    &table.id,
                    "TABLE",
                    arco_catalog::authz::privileges::Privilege::Manage,
                ),
            ],
        );
        let app = unity_catalog_router(
            UnityCatalogState::new(storage_backend).with_compiled_permissions(permissions),
        );
        let mut request = Request::builder()
            .method("DELETE")
            .uri("/tables/main.sales.orders")
            .header("X-Tenant-Id", "acme")
            .header("X-Workspace-Id", "analytics")
            .body(Body::empty())
            .expect("request");
        request.extensions_mut().insert(UnityCatalogRequestContext {
            tenant: "acme".to_string(),
            workspace: "analytics".to_string(),
            request_id: "req_delete".to_string(),
            user_id: Some("user_owner".to_string()),
            idempotency_key: None,
        });
        let response = app.oneshot(request).await.expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            scoped_storage
                .head_raw(&pointer_path)
                .await
                .expect("head pointer after delete")
                .is_none()
        );
    }
}
