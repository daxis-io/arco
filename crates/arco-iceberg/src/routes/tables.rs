//! Handlers for table endpoints.
//!
//! Implements:
//! - `GET /v1/{prefix}/namespaces/{namespace}/tables` - List tables
//! - `HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}` - Check table exists
//! - `GET /v1/{prefix}/namespaces/{namespace}/tables/{table}` - Load table
//! - `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}` - Commit table updates
//! - `GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials` - Get credentials
//! - `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics` - Report metrics (ICE-8)

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use axum::extract::{Extension, Path, Query, State};
use axum::http::header::USER_AGENT;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;
use tracing::instrument;

use arco_catalog::authz::object_access::{CallerView, CatalogAccess};
use arco_catalog::table_location::ClaimedFiles;
use arco_catalog::write_options::WriteOptions;
use arco_catalog::{
    CatalogAuthority, CatalogError, MutationTarget, RecordedCreate, RegisterTableInSchemaRequest,
    Table, TableExpectation,
};
use arco_core::error::Error as StorageError;
use arco_core::{ScopedStorage, TableFormat};

use crate::audit::{
    REASON_COMMIT_CACHED_FAILURE, REASON_COMMIT_CAS_CONFLICT, REASON_COMMIT_IN_PROGRESS,
    REASON_COMMIT_INTERNAL_ERROR, REASON_COMMIT_REQUIREMENTS_FAILED,
    REASON_CRED_VEND_ACCESS_DENIED, REASON_CRED_VEND_DISABLED, REASON_CRED_VEND_PROVIDER_ERROR,
    REASON_CRED_VEND_UNSUPPORTED_DELEGATION, emit_cred_vend_allow, emit_cred_vend_deny,
    emit_iceberg_commit, emit_iceberg_commit_deny,
};
use crate::commit::{CommitError, CommitService};
use crate::context::IcebergRequestContext;
use crate::error::{IcebergError, IcebergResult};
use crate::governance::{
    is_location_bearing_property, validate_client_supplied_location,
    validate_location_bearing_table_properties,
};
use crate::idempotency::canonical_request_hash;
use crate::paths::resolve_metadata_path;
use crate::pointer::{IcebergTablePointer, UpdateSource, resolve_effective_metadata_location};
use crate::pointer_store::IcebergPointerStore;
use crate::routes::authority::{NATIVE_CATALOG, ReplayDenial};
use crate::routes::publish_table::{TablePublication, live_replayed_table};
use crate::routes::utils::{
    catalog_list_request, commit_idempotency_key, ensure_prefix, is_iceberg_table, join_namespace,
    paginate, parse_namespace,
};
use crate::routes::{authority, load_metadata};
use crate::state::{CredentialRequest, IcebergState, TableInfo};
use crate::transactions::TransactionStoreImpl;
use crate::types::{
    AccessDelegation, CommitTableRequest, CommitTableResponse, CreateTableRequest,
    CredentialsQuery, DropTableQuery, ListTablesQuery, ListTablesResponse, LoadTableQuery,
    LoadTableResponse, NamespaceIdent, PartitionSpec, RegisterTableRequest, ReportMetricsRequest,
    SnapshotsFilter, SortOrder, TableCredentialsResponse, TableIdent, TableMetadata,
};

/// Creates table routes.
pub fn routes() -> Router<IcebergState> {
    Router::new()
        .route(
            "/namespaces/:namespace/tables",
            get(list_tables).post(create_table),
        )
        .route(
            "/namespaces/:namespace/tables/:table",
            get(load_table)
                .head(head_table)
                .post(commit_table)
                .delete(drop_table),
        )
        .route(
            "/namespaces/:namespace/tables/:table/credentials",
            get(get_credentials),
        )
        .route(
            "/namespaces/:namespace/tables/:table/metrics",
            axum::routing::post(report_metrics),
        )
        .route(
            "/namespaces/:namespace/register",
            axum::routing::post(register_table),
        )
}

#[derive(Debug, Deserialize)]
struct NamespaceTablesPath {
    prefix: String,
    namespace: String,
}

#[derive(Debug, Deserialize)]
struct TablePath {
    prefix: String,
    namespace: String,
    table: String,
}

/// List tables.
#[utoipa::path(
    get,
    path = "/v1/{prefix}/namespaces/{namespace}/tables",
    params(
        ("prefix" = String, Path, description = "Catalog prefix"),
        ("namespace" = String, Path, description = "Namespace name"),
        ListTablesQuery
    ),
    responses(
        (status = 200, description = "Tables listed", body = ListTablesResponse),
        (status = 404, description = "Not found", body = crate::error::IcebergErrorResponse),
        (status = 400, description = "Bad request", body = crate::error::IcebergErrorResponse),
        (status = 401, description = "Unauthorized", body = crate::error::IcebergErrorResponse),
        (status = 403, description = "Forbidden", body = crate::error::IcebergErrorResponse),
        (status = 419, description = "Authentication timeout", body = crate::error::IcebergErrorResponse),
        (status = 503, description = "Service unavailable", body = crate::error::IcebergErrorResponse),
        (status = 500, description = "Internal error", body = crate::error::IcebergErrorResponse),
    ),
    tag = "Tables"
)]
#[instrument(skip_all, fields(request_id = %ctx.request_id, tenant = %ctx.tenant, workspace = %ctx.workspace, prefix = %path.prefix, namespace = %path.namespace))]
async fn list_tables(
    Extension(ctx): Extension<IcebergRequestContext>,
    State(state): State<IcebergState>,
    Path(path): Path<NamespaceTablesPath>,
    Query(query): Query<ListTablesQuery>,
) -> IcebergResult<Json<ListTablesResponse>> {
    ensure_prefix(&path.prefix, &state.config)?;
    let separator = state.config.namespace_separator_decoded();
    let namespace_ident = parse_namespace(&path.namespace, &separator)?;
    let namespace_name = join_namespace(&namespace_ident, &separator)?;

    let view = authority::read_view(&state, &ctx).await?;
    let catalog = authority::read(&state, &ctx).await?;
    let schema = authority::resolve_path(&catalog, Some(&namespace_name)).await?;
    if !view.tables().may_list(&schema) {
        return Err(IcebergError::namespace_not_found(&namespace_name));
    }

    let (tables, next) = if authority::is_control_v1(&state, &ctx) {
        list_control_tables_page(
            &catalog,
            &view,
            &namespace_name,
            &namespace_ident,
            query.page_token,
            query.page_size,
        )
        .await?
    } else {
        let mut tables = catalog
            .list_native_tables(&namespace_name)
            .await
            .map_err(IcebergError::from)?
            .into_iter()
            .filter(|table| {
                is_iceberg_table(table.format.as_deref())
                    && view.tables().table_visible(&schema, table)
            })
            .map(|table| TableIdent::new(namespace_ident.clone(), table.name))
            .collect::<Vec<_>>();
        tables.sort_by(|left, right| left.name.cmp(&right.name));
        paginate(tables, query.page_token, query.page_size)?
    };

    Ok(Json(ListTablesResponse {
        identifiers: tables,
        next_page_token: next,
    }))
}

async fn list_control_tables_page(
    catalog: &CatalogAuthority,
    view: &CallerView,
    namespace_name: &str,
    namespace_ident: &NamespaceIdent,
    mut page_token: Option<String>,
    page_size: Option<u32>,
) -> IcebergResult<(Vec<TableIdent>, Option<String>)> {
    let page_limit = catalog_list_request(None, page_size)?.max_results();
    let mut tables = Vec::with_capacity(page_limit);
    loop {
        let remaining = page_limit.saturating_sub(tables.len());
        let mut request =
            arco_catalog::CatalogListRequest::new(remaining).map_err(IcebergError::from)?;
        if let Some(token) = page_token.take() {
            request = request.with_page_token(token);
        }
        let (page, schema, _) = catalog
            .list_native_tables_page_with_reader(namespace_name, request)
            .await
            .map_err(IcebergError::from)?;
        let next = page.next_page_token().map(str::to_string);
        tables.extend(
            page.into_items()
                .into_iter()
                .filter(|table| {
                    is_iceberg_table(table.format.as_deref())
                        && view.tables().table_visible(&schema, table)
                })
                .map(|table| TableIdent::new(namespace_ident.clone(), table.name)),
        );
        if tables.len() == page_limit || next.is_none() {
            return Ok((tables, next));
        }
        page_token = next;
    }
}

/// Create table.
#[utoipa::path(
    post,
    path = "/v1/{prefix}/namespaces/{namespace}/tables",
    params(
        ("prefix" = String, Path, description = "Catalog prefix"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("X-Iceberg-Access-Delegation" = Option<String>, Header, description = "Credential vending hint"),
        ("Idempotency-Key" = Option<String>, Header, description = "Idempotency key")
    ),
    request_body = CreateTableRequest,
    responses(
        (status = 200, description = "Table created", body = LoadTableResponse),
        (status = 400, description = "Bad request", body = crate::error::IcebergErrorResponse),
        (status = 401, description = "Unauthorized", body = crate::error::IcebergErrorResponse),
        (status = 403, description = "Forbidden", body = crate::error::IcebergErrorResponse),
        (status = 404, description = "Namespace not found", body = crate::error::IcebergErrorResponse),
        (status = 406, description = "Unsupported operation", body = crate::error::IcebergErrorResponse),
        (status = 409, description = "Table already exists", body = crate::error::IcebergErrorResponse),
        (status = 419, description = "Authentication timeout", body = crate::error::IcebergErrorResponse),
        (status = 503, description = "Service unavailable", body = crate::error::IcebergErrorResponse),
        (status = 500, description = "Internal error", body = crate::error::IcebergErrorResponse),
    ),
    tag = "Tables"
)]
#[instrument(skip_all, fields(request_id = %ctx.request_id, tenant = %ctx.tenant, workspace = %ctx.workspace, prefix = %path.prefix, namespace = %path.namespace))]
#[allow(clippy::too_many_lines)]
async fn create_table(
    Extension(ctx): Extension<IcebergRequestContext>,
    State(state): State<IcebergState>,
    Path(path): Path<NamespaceTablesPath>,
    headers: HeaderMap,
    Json(req): Json<CreateTableRequest>,
) -> IcebergResult<Response> {
    ensure_prefix(&path.prefix, &state.config)?;
    ensure_table_crud_enabled(&state.config)?;

    if req.stage_create {
        return Err(IcebergError::unsupported_operation(
            "Staged table creation is not supported",
        ));
    }

    let separator = state.config.namespace_separator_decoded();
    let namespace_ident = parse_namespace(&path.namespace, &separator)?;
    let namespace_name = join_namespace(&namespace_ident, &separator)?;

    let storage = ctx.scoped_storage(Arc::clone(&state.storage))?;
    authority::require_principal(&state, &ctx, "create_table_denied")?;
    let reader = authority::read_for_write(&state, &ctx).await?;
    let schema = authority::resolve_path(&reader, Some(&namespace_name)).await?;
    authority::require(
        &state,
        &ctx,
        &CatalogAccess::create_table(&schema),
        "create_table_denied",
    )
    .await?;
    let catalog = authority::write(&state, &ctx).await?;

    let mut options = authority::write_options(&state, &ctx).with_expected_path(schema.clone());

    if let Some(ref key) = ctx.idempotency_key {
        options = options.with_idempotency_key(key);
    }
    options = authority::with_receipt_access(&state, &ctx, options).await;

    let default_relative_location = format!("warehouse/{}/{}", namespace_name, req.name);
    let default_scoped_location = format!(
        "tenant={}/workspace={}/{}",
        ctx.tenant, ctx.workspace, default_relative_location
    );

    let (table_location, storage_relative_location) = match &req.location {
        Some(loc) => {
            // #358: when storage governance is enabled for this scope, a
            // client-supplied location must resolve to a governed path
            // authority before it can be advertised or written.
            validate_client_supplied_location(&storage, &ctx.workspace, loc).await?;
            let resolved =
                resolve_metadata_path(loc, &ctx.tenant, &ctx.workspace).map_err(|e| {
                    IcebergError::BadRequest {
                        message: format!("Invalid table location '{loc}': {e}"),
                        error_type: "BadRequestException",
                    }
                })?;
            (loc.clone(), resolved)
        }
        None => (default_scoped_location, default_relative_location),
    };

    // #358: location-bearing table properties (write.data.path,
    // write.metadata.path, write.object-storage.path) redirect reads/writes to
    // arbitrary storage, so under governance they are validated against
    // governed authorities exactly like the advertised location. Ungoverned
    // scopes are untouched.
    validate_location_bearing_table_properties(&storage, &ctx.workspace, &req.properties).await?;

    // The header requests vended credentials only when it names a delegation
    // mode, as on load. PyIceberg sends an empty value to opt out of its
    // default request; that must not reject the create.
    let requests_delegation = headers
        .get("X-Iceberg-Access-Delegation")
        .and_then(|value| value.to_str().ok())
        .and_then(AccessDelegation::from_header)
        .is_some();
    if requests_delegation && state.credential_provider.is_none() {
        return Err(IcebergError::BadRequest {
            message: "Credential vending is not enabled".to_string(),
            error_type: "BadRequestException",
        });
    }

    // The catalog entry does not record these, so the key binds them here,
    // before any metadata exists to compare a retry with.
    let body_digest = canonical_request_hash(&serde_json::json!({
        "schema": &req.schema,
        "partition-spec": &req.partition_spec,
        "write-order": &req.write_order,
    }))
    .map_err(|e| IcebergError::Internal {
        message: format!("Failed to hash create request: {e}"),
    })?;
    let options = options.with_request_digest(body_digest);
    let request = iceberg_registration(
        &req.name,
        &table_location,
        req.properties.clone().into_iter().collect(),
    );
    let recorded = catalog
        .recorded_native_registration(&namespace_name, &request, &options)
        .await
        .map_err(IcebergError::from)?;
    let mut denial = ReplayDenial::of(&state, &ctx, &schema, recorded.as_ref()).await?;

    let registration = catalog
        .register_native_table_reporting(&namespace_name, request, options)
        .await
        .map_err(IcebergError::from);
    let mut registration = denial.instead_of(registration)?;
    if registration.replayed {
        let live = live_replayed_table(&catalog, &namespace_name, &registration.table).await;
        registration.table = denial.instead_of(live)?;
    }
    let table_id = registration.table.id.clone();

    let table_uuid = uuid::Uuid::parse_str(&table_id).map_err(|_| IcebergError::Internal {
        message: format!("Invalid table UUID from catalog: {table_id}"),
    })?;

    let now_ms = chrono::Utc::now().timestamp_millis();
    let metadata = TableMetadata {
        extra: serde_json::Map::new(),
        format_version: 2,
        table_uuid: crate::types::TableUuid::new(table_uuid),
        location: table_location.clone(),
        last_sequence_number: 0,
        last_updated_ms: now_ms,
        last_column_id: req.schema.fields.iter().map(|f| f.id).max().unwrap_or(0),
        current_schema_id: req.schema.schema_id,
        schemas: vec![req.schema],
        current_snapshot_id: None,
        snapshots: vec![],
        snapshot_log: vec![],
        metadata_log: vec![],
        properties: req.properties,
        default_spec_id: req.partition_spec.as_ref().map_or(0, |s| s.spec_id),
        // The REST spec makes `partition-spec` and `write-order` optional on
        // create; a missing one means unpartitioned or unsorted. Table
        // metadata must still list a default spec and sort order: the Java
        // client rejects metadata whose lists are empty.
        partition_specs: vec![req.partition_spec.unwrap_or_else(|| PartitionSpec {
            extra: serde_json::Map::new(),
            spec_id: 0,
            fields: Vec::new(),
        })],
        last_partition_id: 0,
        refs: HashMap::new(),
        default_sort_order_id: req.write_order.as_ref().map_or(0, |s| s.order_id),
        sort_orders: vec![req.write_order.unwrap_or_else(|| SortOrder {
            extra: serde_json::Map::new(),
            order_id: 0,
            fields: Vec::new(),
        })],
    };

    let published = TablePublication {
        ctx: &ctx,
        storage: &storage,
        catalog: &catalog,
        namespace: &namespace_name,
        registration: &registration,
        table_uuid,
        metadata,
        metadata_path: format!(
            "{storage_relative_location}/metadata/00000-{table_uuid}.metadata.json"
        ),
        metadata_location: format!("{table_location}/metadata/00000-{table_uuid}.metadata.json"),
    }
    .publish()
    .await;
    let published = denial.instead_of(published)?;
    // After the publication, which an earlier attempt may have left unfinished.
    if registration.replayed {
        authority::require_replay_read(&state, &ctx, &schema, &registration.table).await?;
    }

    let storage_credentials = maybe_vended_credentials(
        &state,
        &ctx,
        headers.get("X-Iceberg-Access-Delegation"),
        None,
        TableInfo {
            ident: TableIdent::new(namespace_ident, req.name),
            table_id,
            location: Some(table_location),
        },
    )
    .await?;

    let response = LoadTableResponse {
        metadata_location: published.metadata_location,
        metadata: published.metadata,
        config: HashMap::new(),
        storage_credentials,
    };

    let mut resp = Json(response).into_response();
    if let Ok(value) = HeaderValue::from_str(&published.etag) {
        resp.headers_mut().insert("ETag", value);
    }
    Ok(resp)
}

/// Load table.
#[utoipa::path(
    get,
    path = "/v1/{prefix}/namespaces/{namespace}/tables/{table}",
    params(
        ("prefix" = String, Path, description = "Catalog prefix"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name"),
        ("If-None-Match" = Option<String>, Header, description = "ETag for conditional table load"),
        LoadTableQuery,
        ("X-Iceberg-Access-Delegation" = Option<String>, Header, description = "Credential vending hint")
    ),
    responses(
        (status = 200, description = "Table loaded", body = LoadTableResponse),
        (status = 304, description = "Not modified"),
        (status = 404, description = "Not found", body = crate::error::IcebergErrorResponse),
        (status = 400, description = "Bad request", body = crate::error::IcebergErrorResponse),
        (status = 401, description = "Unauthorized", body = crate::error::IcebergErrorResponse),
        (status = 403, description = "Forbidden", body = crate::error::IcebergErrorResponse),
        (status = 419, description = "Authentication timeout", body = crate::error::IcebergErrorResponse),
        (status = 503, description = "Service unavailable", body = crate::error::IcebergErrorResponse),
        (status = 500, description = "Internal error", body = crate::error::IcebergErrorResponse),
    ),
    tag = "Tables"
)]
#[instrument(skip_all, fields(request_id = %ctx.request_id, tenant = %ctx.tenant, workspace = %ctx.workspace, prefix = %path.prefix, namespace = %path.namespace, table = %path.table))]
#[allow(clippy::too_many_lines)] // Handler with multiple steps: load, ETag check, metadata, credentials
async fn load_table(
    Extension(ctx): Extension<IcebergRequestContext>,
    State(state): State<IcebergState>,
    Path(path): Path<TablePath>,
    Query(query): Query<LoadTableQuery>,
    headers: HeaderMap,
) -> IcebergResult<Response> {
    ensure_prefix(&path.prefix, &state.config)?;
    let separator = state.config.namespace_separator_decoded();
    let namespace_ident = parse_namespace(&path.namespace, &separator)?;
    let namespace_name = join_namespace(&namespace_ident, &separator)?;

    let storage = ctx.scoped_storage(Arc::clone(&state.storage))?;
    let view = authority::read_view(&state, &ctx).await?;
    let catalog = authority::read(&state, &ctx).await?;

    let table = catalog
        .get_native_table_with_reader(&namespace_name, &path.table)
        .await
        .map_err(IcebergError::from)?
        .filter(|(table, schema, _)| {
            is_iceberg_table(table.format.as_deref()) && view.tables().table_loadable(schema, table)
        })
        .map(|(table, _, _)| table)
        .ok_or_else(|| IcebergError::table_not_found(&namespace_name, &path.table))?;

    let table_uuid = uuid::Uuid::parse_str(&table.id).map_err(|_| IcebergError::Internal {
        message: format!("Invalid table UUID: {}", table.id),
    })?;

    let pointer_path = IcebergTablePointer::storage_path(&table_uuid);
    let pointer_meta =
        storage
            .head_raw(&pointer_path)
            .await
            .map_err(|err| IcebergError::Internal {
                message: err.to_string(),
            })?;

    let Some(pointer_meta) = pointer_meta else {
        return Err(IcebergError::table_not_found(&namespace_name, &path.table));
    };

    let pointer_etag = pointer_meta
        .etag
        .clone()
        .unwrap_or_else(|| pointer_meta.version.clone());

    if let Some(if_none_match) = headers
        .get("If-None-Match")
        .and_then(|value| value.to_str().ok())
        && etag_matches(if_none_match, &pointer_etag)
    {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .body(axum::body::Body::empty())
            .map_err(|e| IcebergError::Internal {
                message: format!("Failed to build response: {e}"),
            });
    }

    let pointer_bytes =
        storage
            .get_raw(&pointer_path)
            .await
            .map_err(|err| IcebergError::Internal {
                message: err.to_string(),
            })?;

    let pointer: IcebergTablePointer =
        serde_json::from_slice(&pointer_bytes).map_err(|err| IcebergError::Internal {
            message: format!("Failed to parse pointer: {err}"),
        })?;
    if pointer.table_uuid != table_uuid {
        return Err(IcebergError::Internal {
            message: "Iceberg pointer does not match catalog table UUID".into(),
        });
    }
    pointer
        .validate_version()
        .map_err(|err| IcebergError::Internal {
            message: err.to_string(),
        })?;

    let tx_store = TransactionStoreImpl::scoped(Arc::new(storage.clone()));
    let effective = resolve_effective_metadata_location(&pointer, &tx_store).await?;

    let mut metadata = load_metadata::load_metadata(&storage, &ctx, &pointer, &effective).await?;

    if query.snapshots == Some(SnapshotsFilter::Refs) {
        let referenced_ids: std::collections::HashSet<i64> =
            metadata.refs.values().map(|r| r.snapshot_id).collect();
        metadata
            .snapshots
            .retain(|s| referenced_ids.contains(&s.snapshot_id));
    }

    let storage_credentials = maybe_vended_credentials(
        &state,
        &ctx,
        headers.get("X-Iceberg-Access-Delegation"),
        None,
        TableInfo {
            ident: TableIdent::new(namespace_ident, table.name.clone()),
            table_id: table.id.clone(),
            location: table.location.clone(),
        },
    )
    .await?;

    let mut config = HashMap::new();
    let has_credentials = storage_credentials
        .as_ref()
        .is_some_and(|creds| !creds.is_empty());
    if has_credentials && state.credentials_enabled() {
        config.insert(
            "client.refresh-credentials-endpoint".to_string(),
            format!(
                "/v1/{}/namespaces/{}/tables/{}/credentials",
                path.prefix, path.namespace, path.table
            ),
        );
    }

    let response = LoadTableResponse {
        metadata_location: effective.metadata_location,
        metadata,
        config,
        storage_credentials,
    };

    let mut response = Json(response).into_response();
    if let Ok(value) = HeaderValue::from_str(&pointer_etag) {
        response.headers_mut().insert("ETag", value);
    }
    Ok(response)
}

/// Head table.
#[utoipa::path(
    head,
    path = "/v1/{prefix}/namespaces/{namespace}/tables/{table}",
    params(
        ("prefix" = String, Path, description = "Catalog prefix"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name"),
    ),
    responses(
        (status = 204, description = "Table exists"),
        (status = 404, description = "Not found", body = crate::error::IcebergErrorResponse),
        (status = 400, description = "Bad request", body = crate::error::IcebergErrorResponse),
        (status = 401, description = "Unauthorized", body = crate::error::IcebergErrorResponse),
        (status = 403, description = "Forbidden", body = crate::error::IcebergErrorResponse),
        (status = 419, description = "Authentication timeout", body = crate::error::IcebergErrorResponse),
        (status = 503, description = "Service unavailable", body = crate::error::IcebergErrorResponse),
        (status = 500, description = "Internal error", body = crate::error::IcebergErrorResponse),
    ),
    tag = "Tables"
)]
#[instrument(skip_all, fields(request_id = %ctx.request_id, tenant = %ctx.tenant, workspace = %ctx.workspace, prefix = %path.prefix, namespace = %path.namespace, table = %path.table))]
async fn head_table(
    Extension(ctx): Extension<IcebergRequestContext>,
    State(state): State<IcebergState>,
    Path(path): Path<TablePath>,
) -> IcebergResult<Response> {
    ensure_prefix(&path.prefix, &state.config)?;
    let separator = state.config.namespace_separator_decoded();
    let namespace_ident = parse_namespace(&path.namespace, &separator)?;
    let namespace_name = join_namespace(&namespace_ident, &separator)?;

    let storage = ctx.scoped_storage(Arc::clone(&state.storage))?;
    let view = authority::read_view(&state, &ctx).await?;
    let catalog = authority::read(&state, &ctx).await?;

    let table = catalog
        .get_native_table_with_reader(&namespace_name, &path.table)
        .await
        .map_err(IcebergError::from)?
        .filter(|(table, schema, _)| {
            is_iceberg_table(table.format.as_deref()) && view.tables().table_visible(schema, table)
        })
        .map(|(table, _, _)| table);

    let exists = if let Some(table) = table {
        let table_uuid = uuid::Uuid::parse_str(&table.id).map_err(|_| IcebergError::Internal {
            message: format!("Invalid table UUID: {}", table.id),
        })?;
        let pointer_store = IcebergPointerStore::new(Arc::new(storage.clone()));
        pointer_store.exists(&table_uuid).await?
    } else {
        false
    };

    let status = if exists {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    };

    Response::builder()
        .status(status)
        .body(axum::body::Body::empty())
        .map_err(|e| IcebergError::Internal {
            message: format!("Failed to build response: {e}"),
        })
}

/// Commit table updates.
#[utoipa::path(
    post,
    path = "/v1/{prefix}/namespaces/{namespace}/tables/{table}",
    params(
        ("prefix" = String, Path, description = "Catalog prefix"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name"),
        ("Idempotency-Key" = Option<String>, Header, description = "Optional idempotency key for commit_table")
    ),
    request_body = CommitTableRequest,
    responses(
        (status = 200, description = "Commit successful", body = CommitTableResponse),
        (status = 400, description = "Bad request", body = crate::error::IcebergErrorResponse),
        (status = 401, description = "Unauthorized", body = crate::error::IcebergErrorResponse),
        (status = 403, description = "Forbidden", body = crate::error::IcebergErrorResponse),
        (status = 404, description = "Not found", body = crate::error::IcebergErrorResponse),
        (status = 409, description = "Conflict", body = crate::error::IcebergErrorResponse),
        (status = 419, description = "Authentication timeout", body = crate::error::IcebergErrorResponse),
        (status = 502, description = "Bad gateway", body = crate::error::IcebergErrorResponse),
        (status = 504, description = "Gateway timeout", body = crate::error::IcebergErrorResponse),
        (status = 503, description = "Service unavailable", body = crate::error::IcebergErrorResponse),
        (status = 500, description = "Internal error", body = crate::error::IcebergErrorResponse),
    ),
    tag = "Tables"
)]
#[allow(clippy::too_many_lines)]
#[instrument(skip_all, fields(request_id = %ctx.request_id, tenant = %ctx.tenant, workspace = %ctx.workspace, prefix = %path.prefix, namespace = %path.namespace, table = %path.table))]
async fn commit_table(
    Extension(ctx): Extension<IcebergRequestContext>,
    State(state): State<IcebergState>,
    Path(path): Path<TablePath>,
    headers: HeaderMap,
    Json(request_value): Json<serde_json::Value>,
) -> IcebergResult<Response> {
    ensure_prefix(&path.prefix, &state.config)?;
    authority::reject_table_commit_for_control_v1(&state, &ctx)?;

    if !state.config.allow_write {
        return Err(IcebergError::BadRequest {
            message: "Write operations are not enabled".to_string(),
            error_type: "NotImplementedException",
        });
    }

    let request_hash =
        canonical_request_hash(&request_value).map_err(|err| IcebergError::BadRequest {
            message: format!("Invalid commit request: {err}"),
            error_type: "BadRequestException",
        })?;

    let request: CommitTableRequest =
        serde_json::from_value(request_value).map_err(|err| IcebergError::BadRequest {
            message: format!("Invalid commit request: {err}"),
            error_type: "BadRequestException",
        })?;

    if let Some(identifier) = &request.identifier {
        let separator = state.config.namespace_separator_decoded();
        let namespace_ident = parse_namespace(&path.namespace, &separator)?;
        if identifier.name != path.table || identifier.namespace != namespace_ident {
            return Err(IcebergError::BadRequest {
                message: "Request identifier does not match path".to_string(),
                error_type: "BadRequestException",
            });
        }
    }

    if let Some(reason) = request.check_guardrails() {
        return Err(IcebergError::BadRequest {
            message: reason,
            error_type: "BadRequestException",
        });
    }

    let idempotency_key = commit_idempotency_key(ctx.idempotency_key.clone())?;

    let separator = state.config.namespace_separator_decoded();
    let namespace_ident = parse_namespace(&path.namespace, &separator)?;
    let namespace_name = join_namespace(&namespace_ident, &separator)?;

    let storage = ctx.scoped_storage(Arc::clone(&state.storage))?;
    let catalog = authority::read_for_write(&state, &ctx).await?;
    let schema = authority::resolve_path(&catalog, Some(&namespace_name)).await?;

    let table = catalog
        .get_native_table(&namespace_name, &path.table)
        .await
        .map_err(IcebergError::from)?
        .filter(|table| is_iceberg_table(table.format.as_deref()) && schema.holds(table));
    authority::require_commit(
        &state,
        &ctx,
        &schema,
        table.as_ref().map(|table| table.id.as_str()),
    )
    .await?;
    let table = table.ok_or_else(|| IcebergError::table_not_found(&namespace_name, &path.table))?;

    let table_uuid = uuid::Uuid::parse_str(&table.id).map_err(|_| IcebergError::Internal {
        message: format!("Invalid table UUID: {}", table.id),
    })?;

    let client_info = headers
        .get(USER_AGENT)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);

    let source = UpdateSource::IcebergRest {
        client_info,
        principal: None,
    };

    let commit_service = CommitService::new(Arc::new(storage))
        .with_selected_publication_receipts(state.selected_publication_receipts);

    let result = commit_service
        .commit_table(
            table_uuid,
            &namespace_name,
            &path.table,
            request,
            request_hash,
            idempotency_key,
            source,
            &ctx.tenant,
            &ctx.workspace,
        )
        .await;

    match result {
        Ok(response) => {
            if let Some(emitter) = state.audit() {
                let seq = response
                    .metadata
                    .get("last-sequence-number")
                    .and_then(serde_json::Value::as_i64);
                emit_iceberg_commit(
                    emitter,
                    &ctx.tenant,
                    &ctx.workspace,
                    &ctx.request_id,
                    &namespace_name,
                    &path.table,
                    seq,
                );
            }
            Ok(Json::<CommitTableResponse>(response).into_response())
        }
        Err(CommitError::Iceberg(err)) => {
            if let Some(emitter) = state.audit() {
                let reason = match &err {
                    IcebergError::Conflict { .. } => REASON_COMMIT_CAS_CONFLICT,
                    IcebergError::BadRequest { .. } => REASON_COMMIT_REQUIREMENTS_FAILED,
                    _ => REASON_COMMIT_INTERNAL_ERROR,
                };
                emit_iceberg_commit_deny(
                    emitter,
                    &ctx.tenant,
                    &ctx.workspace,
                    &ctx.request_id,
                    &namespace_name,
                    &path.table,
                    reason,
                );
            }
            Err(err)
        }
        Err(CommitError::CachedFailure { status, payload }) => {
            if let Some(emitter) = state.audit() {
                let reason = match status {
                    409 => REASON_COMMIT_CAS_CONFLICT,
                    400 => REASON_COMMIT_REQUIREMENTS_FAILED,
                    _ => REASON_COMMIT_CACHED_FAILURE,
                };
                emit_iceberg_commit_deny(
                    emitter,
                    &ctx.tenant,
                    &ctx.workspace,
                    &ctx.request_id,
                    &namespace_name,
                    &path.table,
                    reason,
                );
            }
            let status = StatusCode::from_u16(status).unwrap_or(StatusCode::CONFLICT);
            Ok((status, Json(payload)).into_response())
        }
        Err(CommitError::RetryAfter { seconds }) => {
            if let Some(emitter) = state.audit() {
                emit_iceberg_commit_deny(
                    emitter,
                    &ctx.tenant,
                    &ctx.workspace,
                    &ctx.request_id,
                    &namespace_name,
                    &path.table,
                    REASON_COMMIT_IN_PROGRESS,
                );
            }
            Err(IcebergError::ServiceUnavailable {
                message: "Commit already in progress".to_string(),
                retry_after_seconds: Some(seconds),
            })
        }
    }
}

/// Drop table.
#[utoipa::path(
    delete,
    path = "/v1/{prefix}/namespaces/{namespace}/tables/{table}",
    params(
        ("prefix" = String, Path, description = "Catalog prefix"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name"),
        DropTableQuery,
        ("Idempotency-Key" = Option<String>, Header, description = "Idempotency key")
    ),
    responses(
        (status = 204, description = "Table dropped"),
        (status = 400, description = "Bad request", body = crate::error::IcebergErrorResponse),
        (status = 401, description = "Unauthorized", body = crate::error::IcebergErrorResponse),
        (status = 403, description = "Forbidden", body = crate::error::IcebergErrorResponse),
        (status = 404, description = "Table not found", body = crate::error::IcebergErrorResponse),
        (status = 406, description = "Unsupported operation", body = crate::error::IcebergErrorResponse),
        (status = 409, description = "Concurrent table change", body = crate::error::IcebergErrorResponse),
        (status = 419, description = "Authentication timeout", body = crate::error::IcebergErrorResponse),
        (status = 503, description = "Service unavailable", body = crate::error::IcebergErrorResponse),
        (status = 500, description = "Internal error", body = crate::error::IcebergErrorResponse),
    ),
    tag = "Tables"
)]
#[instrument(skip_all, fields(request_id = %ctx.request_id, tenant = %ctx.tenant, workspace = %ctx.workspace, prefix = %path.prefix, namespace = %path.namespace, table = %path.table, purge_requested = %query.purge_requested))]
async fn drop_table(
    Extension(ctx): Extension<IcebergRequestContext>,
    State(state): State<IcebergState>,
    Path(path): Path<TablePath>,
    Query(query): Query<DropTableQuery>,
) -> IcebergResult<Response> {
    ensure_prefix(&path.prefix, &state.config)?;
    ensure_table_crud_enabled(&state.config)?;

    if query.purge_requested {
        return Err(IcebergError::unsupported_operation(
            "Data purge is not supported. Use purgeRequested=false to drop the table without purging data files.",
        ));
    }

    let separator = state.config.namespace_separator_decoded();
    let namespace_ident = parse_namespace(&path.namespace, &separator)?;
    let namespace_name = join_namespace(&namespace_ident, &separator)?;

    let storage = ctx.scoped_storage(Arc::clone(&state.storage))?;

    let mut options = authority::write_options(&state, &ctx);
    if let Some(ref key) = ctx.idempotency_key {
        options = options.with_idempotency_key(key);
    }
    options = authority::with_receipt_access(&state, &ctx, options).await;

    // The name is resolved before the receipt is looked up, so a name that a
    // concurrent attempt with this key already dropped has a receipt to find.
    let catalog = authority::read_for_write(&state, &ctx).await?;
    let schema = authority::resolve_path(&catalog, Some(&namespace_name)).await?;
    let current = catalog
        .get_native_table(&namespace_name, &path.table)
        .await
        .map_err(IcebergError::from)?
        .filter(|table| is_iceberg_table(table.format.as_deref()))
        .map(|table| table.id);
    let replay = catalog
        .keyed_drop_replay(
            NATIVE_CATALOG,
            &namespace_name,
            &path.table,
            Some(TableFormat::Iceberg),
            options.clone(),
        )
        .await;
    let target = MutationTarget::resolve(schema, current, replay);
    let schema = target.path().clone();
    let access = target.table_id().map_or_else(
        || CatalogAccess::manage_schema(&schema),
        |id| CatalogAccess::manage_table(&schema, id),
    );
    authority::require(&state, &ctx, &access, "drop_table_denied").await?;
    // A receipt that names no table does not say that it was an Iceberg one.
    let TableExpectation::Existing(table_id) = target.admit().map_err(IcebergError::from)? else {
        return Err(IcebergError::table_not_found(&namespace_name, &path.table));
    };

    #[cfg(test)]
    tests::pause_after_drop_lookup().await;

    let catalog = authority::write(&state, &ctx).await?;
    let table_uuid = uuid::Uuid::parse_str(&table_id).ok();
    let expect = TableExpectation::ExistingWithFormat {
        id: table_id,
        format: TableFormat::Iceberg,
    };
    catalog
        .drop_native_table_expecting(
            &namespace_name,
            &path.table,
            expect,
            options.with_expected_path(schema),
        )
        .await
        .map_err(IcebergError::from)?;

    if let Some(uuid) = table_uuid {
        let pointer_path = IcebergTablePointer::storage_path(&uuid);
        if let Err(e) = storage.delete(&pointer_path).await {
            tracing::warn!(error = %e, path = %pointer_path, table_uuid = %uuid, "Failed to delete pointer file during table drop");
        }
    }

    Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(axum::body::Body::empty())
        .map_err(|e| IcebergError::Internal {
            message: format!("Failed to build response: {e}"),
        })
}

/// Get credentials for a table.
#[utoipa::path(
    get,
    path = "/v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials",
    params(
        ("prefix" = String, Path, description = "Catalog prefix"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name"),
        ("planId" = Option<String>, Query, description = "Plan ID for server-side scan planning (not yet implemented; parameter accepted but ignored)")
    ),
    responses(
        (status = 200, description = "Credentials returned", body = TableCredentialsResponse),
        (status = 404, description = "Not found", body = crate::error::IcebergErrorResponse),
        (status = 400, description = "Bad request", body = crate::error::IcebergErrorResponse),
        (status = 401, description = "Unauthorized", body = crate::error::IcebergErrorResponse),
        (status = 403, description = "Forbidden", body = crate::error::IcebergErrorResponse),
        (status = 419, description = "Authentication timeout", body = crate::error::IcebergErrorResponse),
        (status = 503, description = "Service unavailable", body = crate::error::IcebergErrorResponse),
        (status = 500, description = "Internal error", body = crate::error::IcebergErrorResponse),
    ),
    tag = "Tables"
)]
#[instrument(skip_all, fields(request_id = %ctx.request_id, tenant = %ctx.tenant, workspace = %ctx.workspace, prefix = %path.prefix, namespace = %path.namespace, table = %path.table, plan_id))]
async fn get_credentials(
    Extension(ctx): Extension<IcebergRequestContext>,
    State(state): State<IcebergState>,
    Path(path): Path<TablePath>,
    Query(query): Query<CredentialsQuery>,
    headers: HeaderMap,
) -> IcebergResult<Json<TableCredentialsResponse>> {
    if let Some(ref plan_id) = query.plan_id {
        // UTF-8 safe truncation: find a valid char boundary at or before byte 256
        let bounded = if plan_id.len() > 256 {
            let mut end = 256;
            while end > 0 && !plan_id.is_char_boundary(end) {
                end -= 1;
            }
            &plan_id[..end]
        } else {
            plan_id.as_str()
        };
        tracing::Span::current().record("plan_id", bounded);
    }
    ensure_prefix(&path.prefix, &state.config)?;
    let separator = state.config.namespace_separator_decoded();
    let namespace_ident = parse_namespace(&path.namespace, &separator)?;
    let namespace_name = join_namespace(&namespace_ident, &separator)?;

    let view = authority::read_view(&state, &ctx).await?;
    let catalog = authority::read(&state, &ctx).await?;

    let table = catalog
        .get_native_table_with_reader(&namespace_name, &path.table)
        .await
        .map_err(IcebergError::from)?
        .filter(|(table, schema, _)| {
            is_iceberg_table(table.format.as_deref()) && view.tables().table_loadable(schema, table)
        })
        .map(|(table, _, _)| table)
        .ok_or_else(|| IcebergError::table_not_found(&namespace_name, &path.table))?;

    let credentials = maybe_vended_credentials(
        &state,
        &ctx,
        headers.get("X-Iceberg-Access-Delegation"),
        Some(AccessDelegation::VendedCredentials),
        TableInfo {
            ident: TableIdent::new(namespace_ident, table.name),
            table_id: table.id,
            location: table.location,
        },
    )
    .await?
    .ok_or_else(|| IcebergError::BadRequest {
        message: "Credential vending is not enabled".to_string(),
        error_type: "BadRequestException",
    })?;

    Ok(Json(TableCredentialsResponse {
        storage_credentials: credentials,
    }))
}

#[utoipa::path(
    post,
    path = "/v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics",
    params(
        ("prefix" = String, Path, description = "Catalog prefix"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name"),
    ),
    request_body = ReportMetricsRequest,
    responses(
        (status = 204, description = "Metrics reported"),
        (status = 400, description = "Bad request", body = crate::error::IcebergErrorResponse),
        (status = 401, description = "Unauthorized", body = crate::error::IcebergErrorResponse),
        (status = 403, description = "Forbidden", body = crate::error::IcebergErrorResponse),
        (status = 404, description = "Table not found", body = crate::error::IcebergErrorResponse),
        (status = 419, description = "Authentication timeout", body = crate::error::IcebergErrorResponse),
        (status = 503, description = "Service unavailable", body = crate::error::IcebergErrorResponse),
        (status = 500, description = "Internal error", body = crate::error::IcebergErrorResponse),
    ),
    tag = "Tables"
)]
#[instrument(skip_all, fields(request_id = %ctx.request_id, tenant = %ctx.tenant, workspace = %ctx.workspace, prefix = %path.prefix, namespace = %path.namespace, table = %path.table))]
async fn report_metrics(
    Extension(ctx): Extension<IcebergRequestContext>,
    State(state): State<IcebergState>,
    Path(path): Path<TablePath>,
    Json(req): Json<ReportMetricsRequest>,
) -> IcebergResult<Response> {
    ensure_prefix(&path.prefix, &state.config)?;

    if req.report_type != "scan-report" && req.report_type != "commit-report" {
        return Err(IcebergError::BadRequest {
            message: format!(
                "Invalid report-type '{}'; expected 'scan-report' or 'commit-report'",
                req.report_type
            ),
            error_type: "BadRequestException",
        });
    }

    let separator = state.config.namespace_separator_decoded();
    let namespace_ident = parse_namespace(&path.namespace, &separator)?;
    let namespace_name = join_namespace(&namespace_ident, &separator)?;

    let view = authority::read_view(&state, &ctx).await?;
    let catalog = authority::read_for_write(&state, &ctx).await?;

    catalog
        .get_native_table_with_reader(&namespace_name, &path.table)
        .await
        .map_err(IcebergError::from)?
        .filter(|(table, schema, _)| {
            is_iceberg_table(table.format.as_deref()) && view.tables().table_visible(schema, table)
        })
        .map(|(table, _, _)| table)
        .ok_or_else(|| IcebergError::table_not_found(&namespace_name, &path.table))?;

    Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(axum::body::Body::empty())
        .map_err(|e| IcebergError::Internal {
            message: format!("Failed to build response: {e}"),
        })
}

/// Register an existing Iceberg table with the catalog.
///
/// This endpoint creates a new metadata file with the catalog-assigned UUID,
/// leaving the original metadata file unchanged (immutable). The response
/// returns the new metadata location that clients should use for subsequent
/// operations.
#[utoipa::path(
    post,
    path = "/v1/{prefix}/namespaces/{namespace}/register",
    params(
        ("prefix" = String, Path, description = "Catalog prefix"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("Idempotency-Key" = Option<String>, Header, description = "Idempotency key")
    ),
    request_body = RegisterTableRequest,
    responses(
        (status = 200, description = "Table registered. The metadata-location in the response points to a new metadata file with the catalog-assigned UUID.", body = LoadTableResponse),
        (status = 400, description = "Bad request", body = crate::error::IcebergErrorResponse),
        (status = 401, description = "Unauthorized", body = crate::error::IcebergErrorResponse),
        (status = 403, description = "Forbidden", body = crate::error::IcebergErrorResponse),
        (status = 404, description = "Namespace not found", body = crate::error::IcebergErrorResponse),
        (status = 406, description = "Unsupported operation", body = crate::error::IcebergErrorResponse),
        (status = 409, description = "Table already exists", body = crate::error::IcebergErrorResponse),
        (status = 419, description = "Authentication timeout", body = crate::error::IcebergErrorResponse),
        (status = 503, description = "Service unavailable", body = crate::error::IcebergErrorResponse),
        (status = 500, description = "Internal error", body = crate::error::IcebergErrorResponse),
    ),
    tag = "Tables"
)]
#[instrument(skip_all, fields(request_id = %ctx.request_id, tenant = %ctx.tenant, workspace = %ctx.workspace, prefix = %path.prefix, namespace = %path.namespace))]
#[allow(clippy::too_many_lines)]
async fn register_table(
    Extension(ctx): Extension<IcebergRequestContext>,
    State(state): State<IcebergState>,
    Path(path): Path<NamespaceTablesPath>,
    Json(req): Json<RegisterTableRequest>,
) -> IcebergResult<Response> {
    ensure_prefix(&path.prefix, &state.config)?;
    ensure_table_crud_enabled(&state.config)?;

    let separator = state.config.namespace_separator_decoded();
    let namespace_ident = parse_namespace(&path.namespace, &separator)?;
    let namespace_name = join_namespace(&namespace_ident, &separator)?;

    let storage = ctx.scoped_storage(Arc::clone(&state.storage))?;

    authority::require_principal(&state, &ctx, "create_table_denied")?;
    let catalog = authority::read_for_write(&state, &ctx).await?;
    let schema = authority::resolve_path(&catalog, Some(&namespace_name)).await?;
    authority::require(
        &state,
        &ctx,
        &CatalogAccess::create_table(&schema),
        "create_table_denied",
    )
    .await?;

    let existing = catalog
        .get_native_table(&namespace_name, &req.name)
        .await
        .map_err(IcebergError::from)?;

    let mut options = authority::write_options(&state, &ctx).with_expected_path(schema.clone());
    if let Some(ref key) = ctx.idempotency_key {
        options = options.with_idempotency_key(key);
    }
    options = authority::with_receipt_access(&state, &ctx, options).await;

    // The catalog entry does not record the source file, so the key binds it.
    let request_digest = canonical_request_hash(&serde_json::json!({
        "metadata-location": &req.metadata_location,
    }))
    .map_err(|e| IcebergError::Internal {
        message: format!("Failed to hash register request: {e}"),
    })?;
    let registration_options = options.clone().with_request_digest(request_digest);

    // The table that an earlier attempt of this request registered is not one
    // to replace: the registration below answers with it.
    let earlier = EarlierRegistration::find(
        &state,
        &ctx,
        &catalog,
        &storage,
        &KeyedRequest {
            namespace: &namespace_name,
            name: &req.name,
            metadata_location: &req.metadata_location,
            options: &registration_options,
        },
        existing.as_ref(),
    )
    .await?;
    let recorded = earlier.recorded.as_ref();
    let mut denial = ReplayDenial::of(&state, &ctx, &schema, recorded).await?;
    let drops_existing = existing
        .as_ref()
        .is_some_and(|existing| !earlier.answers_with(&existing.id));
    if let Some(existing) = existing.as_ref().filter(|_| drops_existing) {
        // The Iceberg routes do not show a table of another format, so an
        // overwrite does not drop one either.
        if !req.overwrite || !is_iceberg_table(existing.format.as_deref()) {
            return denial.instead_of(Err(IcebergError::Conflict {
                message: format!("Table already exists: {}.{}", namespace_name, req.name),
                error_type: "AlreadyExistsException",
            }));
        }
        // An overwrite also drops the table that has the name now.
        let access = CatalogAccess::manage_table(&schema, &existing.id);
        let allowed = authority::require(&state, &ctx, &access, "drop_table_denied").await;
        denial.instead_of(allowed)?;
    }

    let replaced = existing.as_ref().map(|table| table.id.as_str());
    let source = check_source(
        &catalog,
        &storage,
        &ctx,
        replaced,
        &req.metadata_location,
        earlier.source,
    )
    .await;
    // Another table can have the files by now, which would tell that the one of this
    // request is gone.
    let (mut metadata, storage_relative_location) = denial.instead_of(source)?;

    let catalog = authority::write(&state, &ctx).await?;

    let request = iceberg_registration(
        &req.name,
        &metadata.location,
        metadata.properties.clone().into_iter().collect(),
    );

    // A registration that its key answers or refuses drops nothing. The drop and
    // the registration are two commits: if the second one fails, the old entry is
    // gone. The files stay, and a new request can register them.
    if let Some(existing) = existing.filter(|_| drops_existing)
        && catalog
            .native_registration_proceeds(&namespace_name, &request, &registration_options)
            .await
            .map_err(IcebergError::from)?
    {
        catalog
            .drop_native_table_expecting(
                &namespace_name,
                &req.name,
                TableExpectation::ExistingWithFormat {
                    id: existing.id,
                    format: TableFormat::Iceberg,
                },
                options,
            )
            .await
            .map_err(IcebergError::from)?;
    }

    let registration = catalog
        .register_native_table_reporting(&namespace_name, request, registration_options)
        .await
        .map_err(IcebergError::from);
    let mut registration = denial.instead_of(registration)?;
    if registration.replayed {
        let live = live_replayed_table(&catalog, &namespace_name, &registration.table).await;
        registration.table = denial.instead_of(live)?;
    }

    let table_uuid =
        uuid::Uuid::parse_str(&registration.table.id).map_err(|_| IcebergError::Internal {
            message: format!("Invalid table UUID: {}", registration.table.id),
        })?;
    metadata.table_uuid = crate::types::TableUuid::new(table_uuid);
    let published = TablePublication {
        ctx: &ctx,
        storage: &storage,
        catalog: &catalog,
        namespace: &namespace_name,
        registration: &registration,
        table_uuid,
        metadata_path: format!(
            "{storage_relative_location}/metadata/arco-registered-{table_uuid}.metadata.json"
        ),
        metadata_location: format!(
            "{}/metadata/arco-registered-{table_uuid}.metadata.json",
            metadata.location
        ),
        metadata,
    }
    .publish()
    .await;
    let published = denial.instead_of(published)?;
    // After the publication, which an earlier attempt may have left unfinished.
    if registration.replayed {
        authority::require_replay_read(&state, &ctx, &schema, &registration.table).await?;
    }

    let response = LoadTableResponse {
        metadata_location: published.metadata_location,
        metadata: published.metadata,
        config: HashMap::new(),
        storage_credentials: None,
    };

    Ok(Json(response).into_response())
}

/// The catalog entry of an Iceberg table.
fn iceberg_registration(
    name: &str,
    location: &str,
    properties: BTreeMap<String, String>,
) -> RegisterTableInSchemaRequest {
    RegisterTableInSchemaRequest {
        name: name.to_string(),
        description: None,
        location: Some(location.to_string()),
        format: Some("iceberg".to_string()),
        table_type: None,
        properties: Some(properties),
        columns: vec![],
    }
}

/// A registration with an idempotency key.
struct KeyedRequest<'a> {
    namespace: &'a str,
    name: &'a str,
    metadata_location: &'a str,
    /// They bind `metadata_location`.
    options: &'a WriteOptions,
}

/// What is known from the key of a registration before it is decided.
struct EarlierRegistration {
    /// The finished or reserved attempt of this same request.
    recorded: Option<RecordedCreate>,
    /// The metadata file still gives the registration that was recorded.
    repeatable: bool,
    /// What reading the metadata file gave, if it was read to find that out.
    source: Option<IcebergResult<TableMetadata>>,
}

impl EarlierRegistration {
    /// The key says nothing about this request, as if it was never used.
    const fn unused(source: Option<IcebergResult<TableMetadata>>) -> Self {
        Self {
            recorded: None,
            repeatable: false,
            source,
        }
    }

    /// Whether the registration answers with this table instead of replacing it. A
    /// retry whose metadata file is gone or has changed is decided like a new request.
    fn answers_with(&self, table_id: &str) -> bool {
        let recorded = self.recorded.as_ref();
        self.repeatable && recorded.is_some_and(|recorded| recorded.id == table_id)
    }

    /// Finds the earlier attempt of this request by this caller.
    ///
    /// The record binds the metadata location of the request, and the table location
    /// and properties that the file had. The latter two are also in the `control/v1`
    /// receipt, and in the catalog entry on the legacy authority, whose record is only
    /// a hash. So the request is compared before the file is read.
    ///
    /// Only a request that this proves to be the recorded one, by the recorded caller
    /// or an administrator, gets an error of its own: a temporary failure to read the
    /// file, which it has to send again to finish its table. In every other case a key
    /// is the same as an unused one, whatever reading the file gives. Such a file is
    /// read here only on the legacy authority, when the catalog entry is gone or was
    /// changed, and the outcome is kept for the answer that an unused key gets.
    async fn find(
        state: &IcebergState,
        ctx: &IcebergRequestContext,
        catalog: &CatalogAuthority,
        storage: &ScopedStorage,
        request: &KeyedRequest<'_>,
        existing: Option<&Table>,
    ) -> IcebergResult<Self> {
        let keyed = match catalog.keyed_native_registration(request.options).await {
            Ok(Some(keyed)) => keyed,
            Ok(None) => return Ok(Self::unused(None)),
            // Without the record nobody can tell whose key it is. To call the key
            // unused would end a retry of the recorded caller, so everyone may send
            // the request again.
            Err(error @ CatalogError::Storage { .. }) => return Err(error.into()),
            // A damaged record is reported after the caller's rights are checked.
            Err(error) => return Ok(Self::unused(Some(Err(error.into())))),
        };
        let same_request = async |location: &str, properties: BTreeMap<String, String>| {
            let registration = iceberg_registration(request.name, location, properties);
            catalog
                .recorded_native_registration(request.namespace, &registration, request.options)
                .await
                .map_err(IcebergError::from)
        };

        let receipt = keyed.registered.is_some();
        let entry = keyed
            .registered
            .as_ref()
            .or_else(|| existing.filter(|existing| existing.id == keyed.table_id));
        let proven = match entry {
            Some(entry) => {
                let location = entry.location.as_deref().unwrap_or_default();
                same_request(location, entry.properties.clone().unwrap_or_default()).await?
            }
            None => None,
        };
        if receipt && proven.is_none() {
            return Ok(Self::unused(None));
        }

        let source = read_source_metadata(storage, ctx, request.metadata_location).await;
        match (&source, proven) {
            (Ok(metadata), proven) => {
                let properties = metadata.properties.clone().into_iter().collect();
                let recorded = same_request(&metadata.location, properties).await?;
                Ok(Self {
                    repeatable: recorded.is_some(),
                    recorded: recorded.or(proven),
                    source: Some(source),
                })
            }
            (Err(error), Some(recorded)) => {
                if !error.status_code().is_server_error() {
                    return Ok(Self {
                        recorded: Some(recorded),
                        repeatable: false,
                        source: Some(source),
                    });
                }
                let admitted = keyed.attributed
                    || authority::read_view(state, ctx)
                        .await
                        .is_ok_and(|view| view.is_administrator());
                if admitted {
                    return source.map(|_| Self::unused(None));
                }
                Ok(Self::unused(Some(source)))
            }
            (Err(_), None) => Ok(Self::unused(Some(source))),
        }
    }
}

/// Reads the metadata file to register and checks the locations that it names. Returns
/// the file's content and the table location within the workspace.
///
/// `source` is the outcome of an earlier read in this request, which is not repeated:
/// the request was already decided on it.
async fn check_source(
    catalog: &CatalogAuthority,
    storage: &ScopedStorage,
    ctx: &IcebergRequestContext,
    replaced: Option<&str>,
    metadata_location: &str,
    source: Option<IcebergResult<TableMetadata>>,
) -> IcebergResult<(TableMetadata, String)> {
    // The response returns this file, so it must not belong to another table.
    // Checked before the read, so the answer does not tell whether it exists.
    let (_, tables) = catalog
        .tables_at_current_cut()
        .await
        .map_err(IcebergError::from)?;
    let claimed = ClaimedFiles::new(storage, &tables, replaced).map_err(IcebergError::from)?;
    claimed
        .require_unclaimed(metadata_location)
        .map_err(IcebergError::from)?;

    let metadata = match source {
        Some(source) => source?,
        None => read_source_metadata(storage, ctx, metadata_location).await?,
    };

    // #358: a registered metadata file is entirely client-controlled and is
    // persisted wholesale, so both of its location channels must satisfy
    // storage governance when it is enabled for this scope. Validating only
    // `metadata.location` left a bypass: a metadata file whose advertised
    // location is governed but whose properties name a foreign bucket.
    validate_client_supplied_location(storage, &ctx.workspace, &metadata.location).await?;
    validate_location_bearing_table_properties(storage, &ctx.workspace, &metadata.properties)
        .await?;
    let storage_relative_location =
        resolve_metadata_path(&metadata.location, &ctx.tenant, &ctx.workspace).map_err(|e| {
            IcebergError::BadRequest {
                message: format!(
                    "Invalid table location '{}' in metadata file: {e}",
                    metadata.location
                ),
                error_type: "BadRequestException",
            }
        })?;

    // The registration checks this again on the state that it commits on. An
    // overwrite drops the old table first, so refuse it while that one exists.
    for path in std::iter::once(&metadata.location).chain(
        metadata
            .properties
            .iter()
            .filter(|(key, _)| is_location_bearing_property(key))
            .map(|(_, path)| path),
    ) {
        claimed
            .require_unclaimed(path)
            .map_err(IcebergError::from)?;
    }
    Ok((metadata, storage_relative_location))
}

/// A file that is absent or not valid metadata is the request's error. Any other failed
/// read is temporary, and the same request can succeed later.
async fn read_source_metadata(
    storage: &ScopedStorage,
    ctx: &IcebergRequestContext,
    location: &str,
) -> IcebergResult<TableMetadata> {
    let path = resolve_metadata_path(location, &ctx.tenant, &ctx.workspace)?;
    let bytes = storage.get_raw(&path).await.map_err(|error| match error {
        StorageError::NotFound(_)
        | StorageError::ResourceNotFound { .. }
        | StorageError::InvalidInput(_)
        | StorageError::InvalidId { .. }
        | StorageError::TenantIsolation { .. } => IcebergError::BadRequest {
            message: format!("Cannot read metadata at {location}: {error}"),
            error_type: "BadRequestException",
        },
        error => {
            tracing::warn!(%error, "cannot read the metadata file to register");
            IcebergError::ServiceUnavailable {
                message: "The metadata file cannot be read at the moment".to_string(),
                retry_after_seconds: Some(5),
            }
        }
    })?;
    serde_json::from_slice(&bytes).map_err(|e| IcebergError::BadRequest {
        message: format!("Invalid metadata file: {e}"),
        error_type: "BadRequestException",
    })
}

fn ensure_table_crud_enabled(config: &crate::state::IcebergConfig) -> IcebergResult<()> {
    if !config.allow_table_crud {
        return Err(IcebergError::unsupported_operation(
            "Table mutations are not enabled",
        ));
    }
    Ok(())
}

fn etag_matches(if_none_match: &str, version: &str) -> bool {
    let expected = normalize_etag(version);
    if_none_match.split(',').map(str::trim).any(|etag| {
        let normalized = normalize_etag(etag);
        normalized == "*" || normalized == expected
    })
}

fn normalize_etag(value: &str) -> &str {
    let value = value.trim();
    let value = value.strip_prefix("W/").unwrap_or(value);
    value.trim_matches('"')
}

async fn maybe_vended_credentials(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
    delegation_header: Option<&HeaderValue>,
    default_delegation: Option<AccessDelegation>,
    table: TableInfo,
) -> IcebergResult<Option<Vec<crate::types::StorageCredential>>> {
    let delegation = delegation_header
        .and_then(|value| value.to_str().ok())
        .and_then(AccessDelegation::from_header)
        .or(default_delegation);

    let Some(delegation) = delegation else {
        return Ok(None);
    };
    if !delegation.is_supported() {
        if let Some(emitter) = state.audit() {
            emit_cred_vend_deny(
                emitter,
                ctx,
                &table,
                REASON_CRED_VEND_UNSUPPORTED_DELEGATION,
            );
        }
        return Err(IcebergError::BadRequest {
            message: format!("Unsupported access delegation: {delegation:?}"),
            error_type: "BadRequestException",
        });
    }

    let Some(provider) = state.credential_provider.as_ref() else {
        if let Some(emitter) = state.audit() {
            emit_cred_vend_deny(emitter, ctx, &table, REASON_CRED_VEND_DISABLED);
        }
        return Err(IcebergError::BadRequest {
            message: "Credential vending is not enabled".to_string(),
            error_type: "BadRequestException",
        });
    };

    let credentials = match provider
        .vended_credentials(CredentialRequest {
            table: table.clone(),
            delegation,
        })
        .await
    {
        Ok(creds) => creds,
        Err(err) => {
            if let Some(emitter) = state.audit() {
                let reason = match &err {
                    IcebergError::Forbidden { .. } | IcebergError::Unauthorized { .. } => {
                        REASON_CRED_VEND_ACCESS_DENIED
                    }
                    _ => REASON_CRED_VEND_PROVIDER_ERROR,
                };
                emit_cred_vend_deny(emitter, ctx, &table, reason);
            }
            return Err(err);
        }
    };

    if let Some(emitter) = state.audit() {
        emit_cred_vend_allow(emitter, ctx, &table);
    }

    Ok(Some(credentials))
}

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::too_many_lines, clippy::unreadable_literal)]
mod tests {
    use super::*;
    use crate::state::IcebergConfig;
    use arco_catalog::Tier1Compactor;
    use arco_catalog::write_options::WriteOptions;
    use arco_catalog::{
        CatalogAuthority, CatalogAuthorityBinding, CatalogAuthorityBindings, CatalogReader,
        CatalogWriter, StateScope, TablePatch,
    };
    use arco_core::ScopedStorage;
    use arco_core::storage::{
        MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
    };
    use async_trait::async_trait;
    use axum::body::Body;
    use axum::http::Request;
    use bytes::Bytes;
    use std::ops::Range;
    use std::sync::Arc;
    use std::time::Duration;
    use tower::ServiceExt;

    #[derive(Clone)]
    struct PointerConflictBackend {
        inner: Arc<MemoryBackend>,
    }

    impl PointerConflictBackend {
        fn new() -> Self {
            Self {
                inner: Arc::new(MemoryBackend::new()),
            }
        }
    }

    #[async_trait]
    impl StorageBackend for PointerConflictBackend {
        async fn get(&self, path: &str) -> arco_core::error::Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(
            &self,
            path: &str,
            range: Range<u64>,
        ) -> arco_core::error::Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::error::Result<WriteResult> {
            if path.contains("/_catalog/iceberg_pointers/")
                && matches!(precondition, WritePrecondition::DoesNotExist)
            {
                return Ok(WriteResult::PreconditionFailed {
                    current_version: "forced-precondition-failure".to_string(),
                });
            }

            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::error::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::error::Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(&self, path: &str) -> arco_core::error::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(
            &self,
            path: &str,
            expiry: Duration,
        ) -> arco_core::error::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    fn build_state() -> IcebergState {
        let storage = Arc::new(MemoryBackend::new());
        IcebergState::new(storage)
            .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess))
    }

    fn build_state_with_write_enabled() -> IcebergState {
        let storage = Arc::new(MemoryBackend::new());
        let config = IcebergConfig {
            allow_write: true,
            ..Default::default()
        };
        IcebergState::with_config(storage, config)
            .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess))
    }

    fn build_state_with_table_crud_enabled() -> IcebergState {
        let storage = Arc::new(MemoryBackend::new());
        let config = IcebergConfig {
            allow_table_crud: true,
            ..Default::default()
        };
        IcebergState::with_config(storage, config)
            .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess))
            .with_compactor_factory(Arc::new(crate::state::Tier1CompactorFactory))
    }

    fn build_state_with_table_crud_and_write_enabled() -> IcebergState {
        let storage = Arc::new(MemoryBackend::new());
        let config = IcebergConfig {
            allow_table_crud: true,
            allow_write: true,
            ..Default::default()
        };
        IcebergState::with_config(storage, config)
            .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess))
            .with_compactor_factory(Arc::new(crate::state::Tier1CompactorFactory))
    }

    fn build_control_v1_state_with_write_enabled() -> IcebergState {
        let bindings = CatalogAuthorityBindings::new([CatalogAuthorityBinding::control_v1(
            "acme",
            "analytics",
        )])
        .expect("exact binding");
        build_state_with_write_enabled().with_catalog_authority_bindings(Arc::new(bindings))
    }

    async fn seed_table(state: &IcebergState, namespace: &str, table: &str) -> String {
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
        let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);
        writer.initialize().await.expect("init");
        writer
            .create_namespace(namespace, None, WriteOptions::default())
            .await
            .expect("create namespace");

        let table = writer
            .register_table(
                arco_catalog::RegisterTableRequest {
                    namespace: namespace.to_string(),
                    name: table.to_string(),
                    description: None,
                    location: Some("tenant=acme/workspace=analytics/warehouse/table".to_string()),
                    format: Some("iceberg".to_string()),
                    columns: vec![],
                },
                WriteOptions::default(),
            )
            .await
            .expect("register table");

        let pointer = IcebergTablePointer::new(
            uuid::Uuid::parse_str(&table.id).expect("uuid"),
            "tenant=acme/workspace=analytics/warehouse/table/metadata/00000.metadata.json"
                .to_string(),
        );
        let pointer_path =
            IcebergTablePointer::storage_path(&uuid::Uuid::parse_str(&table.id).expect("uuid"));
        let pointer_bytes = serde_json::to_vec(&pointer).expect("serialize");
        storage
            .put_raw(
                &pointer_path,
                Bytes::from(pointer_bytes),
                WritePrecondition::None,
            )
            .await
            .expect("put pointer");

        let metadata = TableMetadata {
            extra: serde_json::Map::new(),
            format_version: 2,
            table_uuid: crate::types::TableUuid::new(
                uuid::Uuid::parse_str(&table.id).expect("uuid"),
            ),
            location: "tenant=acme/workspace=analytics/warehouse/table".to_string(),
            last_sequence_number: 0,
            last_updated_ms: 1234567890000,
            last_column_id: 0,
            current_schema_id: 0,
            schemas: vec![crate::types::Schema {
                extra: serde_json::Map::new(),
                schema_id: 0,
                schema_type: "struct".to_string(),
                fields: vec![],
            }],
            current_snapshot_id: None,
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            properties: HashMap::new(),
            default_spec_id: 0,
            partition_specs: vec![],
            last_partition_id: 0,
            refs: HashMap::new(),
            default_sort_order_id: 0,
            sort_orders: vec![],
        };
        let metadata_bytes = serde_json::to_vec(&metadata).expect("serialize");
        storage
            .put_raw(
                "warehouse/table/metadata/00000.metadata.json",
                Bytes::from(metadata_bytes),
                WritePrecondition::None,
            )
            .await
            .expect("put metadata");

        table.id
    }

    async fn register_table_with_format(
        state: &IcebergState,
        namespace: &str,
        table: &str,
        format: &str,
    ) -> String {
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
        let writer = CatalogWriter::new(storage).with_sync_compactor(compactor);
        writer.initialize().await.expect("init");

        let table = writer
            .register_table(
                arco_catalog::RegisterTableRequest {
                    namespace: namespace.to_string(),
                    name: table.to_string(),
                    description: None,
                    location: Some(format!(
                        "tenant=acme/workspace=analytics/warehouse/{namespace}/{table}"
                    )),
                    format: Some(format.to_string()),
                    columns: vec![],
                },
                WriteOptions::default(),
            )
            .await
            .expect("register table");

        table.id
    }

    fn app(state: IcebergState) -> Router {
        Router::new()
            .nest("/v1/:prefix", routes())
            .layer(axum::middleware::from_fn(
                crate::context::context_middleware,
            ))
            .with_state(state)
    }

    #[tokio::test]
    async fn test_list_tables_filters_non_iceberg_and_supports_pagination() {
        let state = build_state();
        seed_namespace_only(&state, "sales").await;
        register_table_with_format(&state, "sales", "orders", "iceberg").await;
        register_table_with_format(&state, "sales", "customers", "ICEBERG").await;
        register_table_with_format(&state, "sales", "legacy", "parquet").await;

        let first_page = app(state.clone())
            .oneshot(
                Request::builder()
                    .uri("/v1/arco/namespaces/sales/tables?pageSize=1")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(first_page.status(), StatusCode::OK);
        let first_page_body = axum::body::to_bytes(first_page.into_body(), 65536)
            .await
            .expect("read body");
        let first_page_json: serde_json::Value =
            serde_json::from_slice(&first_page_body).expect("parse json");
        let first_identifiers = first_page_json["identifiers"]
            .as_array()
            .expect("identifiers array");
        assert_eq!(first_identifiers.len(), 1);
        assert_eq!(first_identifiers[0]["name"], "customers");
        assert_eq!(first_page_json["next-page-token"], "1");

        let second_page = app(state)
            .oneshot(
                Request::builder()
                    .uri("/v1/arco/namespaces/sales/tables?pageToken=1&pageSize=2")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(second_page.status(), StatusCode::OK);
        let second_page_body = axum::body::to_bytes(second_page.into_body(), 65536)
            .await
            .expect("read body");
        let second_page_json: serde_json::Value =
            serde_json::from_slice(&second_page_body).expect("parse json");
        let second_identifiers = second_page_json["identifiers"]
            .as_array()
            .expect("identifiers array");
        assert_eq!(second_identifiers.len(), 1);
        assert_eq!(second_identifiers[0]["name"], "orders");
        assert!(
            second_page_json.get("next-page-token").is_none(),
            "last page should not include next-page-token"
        );
    }

    #[tokio::test]
    async fn test_list_tables_namespace_not_found_returns_404() {
        let state = build_state();

        let app = app(state);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v1/arco/namespaces/missing/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_load_table_returns_metadata_location_and_etag() {
        let state = build_state();
        seed_table(&state, "sales", "orders").await;

        let app = app(state);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response.headers().get("ETag").is_some(),
            "load-table should return ETag header"
        );

        let response_body = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .expect("read body");
        let payload: serde_json::Value = serde_json::from_slice(&response_body).expect("json");
        let metadata_location = payload
            .get("metadata-location")
            .and_then(serde_json::Value::as_str)
            .expect("metadata-location");
        assert!(metadata_location.contains("/metadata/00000.metadata.json"));
    }

    async fn load_orders(state: &IcebergState) -> (StatusCode, serde_json::Value) {
        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 65_536)
            .await
            .unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    #[tokio::test]
    async fn load_table_preserves_published_legacy_v1_and_v2_responses() {
        use serde_json::{Value, json};

        let state = build_state();
        let uuid = seed_table(&state, "sales", "orders").await;
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").unwrap();
        let path = "warehouse/table/metadata/00000.metadata.json";
        let mut schemaless: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/metadata-corpus/register-schemaless.metadata.json"
        ))
        .unwrap();
        schemaless["table-uuid"] = json!(uuid);
        let mut v1 = schemaless.clone();
        v1["format-version"] = json!(1);
        let mut empty_summary: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/metadata-corpus/commit-empty-summary.metadata.json"
        ))
        .unwrap();
        empty_summary["table-uuid"] = json!(uuid);

        for metadata in [v1, schemaless, empty_summary] {
            let bytes = Bytes::from(metadata.to_string());
            let old: TableMetadata = serde_json::from_slice(&bytes).unwrap();
            assert!(serde_json::from_slice::<iceberg::spec::TableMetadata>(&bytes).is_err());
            storage
                .put_raw(path, bytes.clone(), WritePrecondition::None)
                .await
                .unwrap();

            let (status, payload) = load_orders(&state).await;
            assert_eq!(status, StatusCode::OK, "{payload}");
            assert_eq!(payload["metadata"], serde_json::to_value(old).unwrap());
            assert_eq!(storage.get_raw(path).await.unwrap(), bytes);
        }
    }

    #[tokio::test]
    async fn load_table_requires_upstream_validation_when_properties_are_omitted() {
        use iceberg::spec::TableMetadata as IcebergMetadata;
        use serde_json::{Value, json};

        let state = build_state();
        let uuid = seed_table(&state, "sales", "orders").await;
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").unwrap();
        let path = "warehouse/table/metadata/00000.metadata.json";
        let mut metadata: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/metadata-corpus/create-for-upgrade.metadata.json"
        ))
        .unwrap();
        metadata["table-uuid"] = json!(uuid);
        metadata["location"] = json!("warehouse/table");

        for valid in [true, false] {
            if !valid {
                metadata["current-schema-id"] = json!(999);
            }
            assert!(serde_json::from_value::<TableMetadata>(metadata.clone()).is_ok());
            let mut omitted = metadata.clone();
            omitted
                .as_object_mut()
                .unwrap()
                .remove("properties")
                .unwrap();
            let bytes = Bytes::from(omitted.to_string());
            assert_eq!(
                serde_json::from_slice::<IcebergMetadata>(&bytes).is_ok(),
                valid
            );
            storage
                .put_raw(path, bytes.clone(), WritePrecondition::None)
                .await
                .unwrap();

            let (status, payload) = load_orders(&state).await;
            if valid {
                assert_eq!(status, StatusCode::OK, "{payload}");
                assert_eq!(payload["metadata"]["properties"], json!({}));
            } else {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{payload}");
                assert!(payload.get("metadata").is_none());
            }
            assert_eq!(storage.get_raw(path).await.unwrap(), bytes);
        }
    }

    #[tokio::test]
    async fn legacy_v3_predecessor_requires_upstream_validation_when_properties_are_omitted() {
        use iceberg::spec::TableMetadata as IcebergMetadata;
        use serde_json::{Value, json};

        let state = build_state();
        let uuid = uuid::Uuid::parse_str(&seed_table(&state, "sales", "orders").await).unwrap();
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").unwrap();
        let path = "warehouse/table/metadata/1-upgrade.metadata.json";
        let previous_path = "warehouse/table/metadata/00000.metadata.json";
        let mut pointer = IcebergTablePointer::new(uuid, path.into());
        pointer.previous_metadata_location = Some(previous_path.into());
        pointer.last_sequence_number = 1;
        let pointer_path = IcebergTablePointer::storage_path(&uuid);
        let pointer_bytes = Bytes::from(serde_json::to_vec(&pointer).unwrap());
        storage
            .put_raw(
                &pointer_path,
                pointer_bytes.clone(),
                WritePrecondition::None,
            )
            .await
            .unwrap();

        let mut previous: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/metadata-corpus/create-for-upgrade.metadata.json"
        ))
        .unwrap();
        previous["table-uuid"] = json!(uuid);
        previous["location"] = json!("warehouse/table");
        for valid in [true, false] {
            if !valid {
                previous["current-schema-id"] = json!(999);
            }
            let mut head = previous.clone();
            head["format-version"] = json!(3);
            head["last-sequence-number"] = json!(1);
            head["metadata-log"] = json!([{
                "metadata-file": previous_path,
                "timestamp-ms": previous["last-updated-ms"],
            }]);
            assert!(serde_json::from_value::<TableMetadata>(previous.clone()).is_ok());
            let mut omitted = previous.clone();
            omitted
                .as_object_mut()
                .unwrap()
                .remove("properties")
                .unwrap();
            let previous_bytes = Bytes::from(omitted.to_string());
            assert_eq!(
                serde_json::from_slice::<IcebergMetadata>(&previous_bytes).is_ok(),
                valid
            );
            let head_bytes = Bytes::from(head.to_string());
            storage
                .put_raw(
                    previous_path,
                    previous_bytes.clone(),
                    WritePrecondition::None,
                )
                .await
                .unwrap();
            storage
                .put_raw(path, head_bytes.clone(), WritePrecondition::None)
                .await
                .unwrap();

            let (status, payload) = load_orders(&state).await;
            if valid {
                assert_eq!(status, StatusCode::OK, "{payload}");
                assert_eq!(payload["metadata"]["next-row-id"], json!(0));
            } else {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{payload}");
                assert!(payload.get("metadata").is_none());
            }
            assert_eq!(storage.get_raw(path).await.unwrap(), head_bytes);
            assert_eq!(
                storage.get_raw(previous_path).await.unwrap(),
                previous_bytes
            );
            assert_eq!(storage.get_raw(&pointer_path).await.unwrap(), pointer_bytes);
        }
    }

    #[tokio::test]
    async fn load_table_serves_verified_v3_upgrade_without_republishing() {
        use crate::pointer::PendingPointerUpdate;
        use crate::transactions::{TransactionRecord, TransactionTableEntry};
        use serde_json::json;

        let state = build_state();
        let uuid = uuid::Uuid::parse_str(&seed_table(&state, "sales", "orders").await).unwrap();
        let storage =
            ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").expect("scope");
        let path = "warehouse/table/metadata/1-test.metadata.json";
        let previous_path = format!("warehouse/table/metadata/00000-{uuid}.metadata.json");
        let mut previous: serde_json::Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/metadata-corpus/create-for-upgrade.metadata.json"
        ))
        .unwrap();
        previous["table-uuid"] = json!(uuid);
        previous["location"] = json!("warehouse/table");
        let mut current = previous.clone();
        current["format-version"] = json!(3);
        current["last-sequence-number"] = json!(1);
        current["metadata-log"] = json!([{
            "metadata-file": previous_path,
            "timestamp-ms": previous["last-updated-ms"],
        }]);

        let tx_id = uuid::Uuid::now_v7().to_string();
        let pending = IcebergTablePointer::new(uuid, previous_path.clone()).with_pending(
            PendingPointerUpdate {
                tx_id: tx_id.clone(),
                metadata_location: path.to_string(),
                snapshot_id: None,
                last_sequence_number: 1,
                prepared_at: chrono::Utc::now(),
            },
        );
        let pointer_path = IcebergTablePointer::storage_path(&uuid);
        let record_path = TransactionRecord::storage_path(&tx_id);
        let preparing = TransactionRecord::new_preparing(tx_id, "test-request-hash".into())
            .with_table(TransactionTableEntry {
                table_uuid: uuid,
                namespace: "sales".into(),
                table_name: "orders".into(),
                base_pointer_version: "1".into(),
                new_metadata_location: path.into(),
                new_snapshot_id: None,
                new_last_sequence_number: 1,
            });
        let committed = preparing.clone().commit();
        let mut crossed_base = pending.clone();
        crossed_base.last_sequence_number = 7;
        crossed_base.current_snapshot_id = Some(42);
        let original_current = Bytes::from(current.to_string());
        let mut unproved = current.clone();
        unproved["metadata-log"][0]["metadata-file"] = json!("warehouse/table/metadata/untrusted");
        let mut omitted = current.clone();
        for key in ["snapshots", "snapshot-log", "properties"] {
            omitted.as_object_mut().unwrap().remove(key);
        }
        current["next-row-id"] = json!(0);

        for (pointer, record, bytes, expected) in [
            (
                pending.clone(),
                preparing,
                original_current.clone(),
                Some((previous_path.as_str(), &previous)),
            ),
            (
                pending.clone(),
                committed.clone(),
                original_current,
                Some((path, &current)),
            ),
            (
                pending.clone(),
                committed.clone(),
                Bytes::from(unproved.to_string()),
                None,
            ),
            (
                crossed_base,
                committed.clone(),
                Bytes::from(omitted.to_string()),
                None,
            ),
            (
                pending.finalize_pending(),
                committed,
                Bytes::from(omitted.to_string()),
                Some((path, &current)),
            ),
        ] {
            let originals = [
                (previous_path.as_str(), Bytes::from(previous.to_string())),
                (path, bytes),
                (
                    pointer_path.as_str(),
                    Bytes::from(serde_json::to_vec(&pointer).unwrap()),
                ),
                (
                    record_path.as_str(),
                    Bytes::from(serde_json::to_vec(&record).unwrap()),
                ),
            ];
            let mut versions = Vec::new();
            for (key, bytes) in &originals {
                storage
                    .put_raw(key, bytes.clone(), WritePrecondition::None)
                    .await
                    .unwrap();
                versions.push(storage.head_raw(key).await.unwrap().unwrap().version);
            }

            let (status, payload) = load_orders(&state).await;
            if let Some((location, metadata)) = expected {
                assert_eq!(status, StatusCode::OK, "{payload}");
                assert_eq!(payload["metadata-location"], location);
                assert_eq!(&payload["metadata"], metadata);
            } else {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{payload}");
                assert!(
                    payload["error"]["message"]
                        .as_str()
                        .unwrap()
                        .contains("published v2 predecessor")
                );
                assert!(payload.get("metadata").is_none());
            }

            for ((key, bytes), version) in originals.into_iter().zip(versions) {
                assert_eq!(storage.get_raw(key).await.unwrap(), bytes);
                assert_eq!(
                    storage.head_raw(key).await.unwrap().unwrap().version,
                    version
                );
            }
        }
    }

    #[tokio::test]
    async fn load_table_requires_retained_v2_evidence_to_recover_an_omitted_counter() {
        use arco_test_utils::storage::{StorageOp, TracingMemoryBackend};
        use serde_json::{Value, json};

        let backend = Arc::new(TracingMemoryBackend::new());
        let state = IcebergState::new(backend.clone())
            .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess));
        let uuid = uuid::Uuid::parse_str(&seed_table(&state, "sales", "orders").await).unwrap();
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").unwrap();
        let path = "warehouse/table/metadata/2-upgrade.metadata.json";
        let previous_path = "warehouse/table/metadata/1-v2.metadata.json";
        let pointer_path = IcebergTablePointer::storage_path(&uuid);
        let mut previous: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/metadata-corpus/commit-append.metadata.json"
        ))
        .unwrap();
        previous["table-uuid"] = json!(uuid);
        previous["location"] = json!("warehouse/table");
        let prior_bytes = Bytes::from(previous.to_string());
        let mut legacy = previous.clone();
        legacy["format-version"] = json!(3);
        legacy["last-sequence-number"] =
            json!(previous["last-sequence-number"].as_i64().unwrap() + 1);
        legacy["metadata-log"].as_array_mut().unwrap().push(json!({
            "metadata-file": previous_path,
            "timestamp-ms": previous["last-updated-ms"],
        }));
        let mut pruned = legacy.clone();
        pruned["metadata-log"] = json!([]);
        let mut changed_snapshot = legacy.clone();
        changed_snapshot["snapshots"][0]["manifest-list"] = json!("warehouse/unrelated.avro");

        let mut pointer = IcebergTablePointer::new(uuid, path.to_string());
        pointer.previous_metadata_location = Some(previous_path.into());
        pointer.last_sequence_number = legacy["last-sequence-number"].as_i64().unwrap();
        pointer.current_snapshot_id = legacy["current-snapshot-id"].as_i64();
        let pointer_bytes = Bytes::from(serde_json::to_vec(&pointer).unwrap());
        storage
            .put_raw(
                &pointer_path,
                pointer_bytes.clone(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        storage
            .put_raw(previous_path, prior_bytes, WritePrecondition::None)
            .await
            .unwrap();

        for (head, predecessor_exists, read_predecessor, expected) in [
            (&legacy, true, true, StatusCode::OK),
            (&pruned, true, false, StatusCode::INTERNAL_SERVER_ERROR),
            (
                &changed_snapshot,
                true,
                true,
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (&legacy, false, true, StatusCode::INTERNAL_SERVER_ERROR),
        ] {
            if !predecessor_exists {
                storage.delete(previous_path).await.unwrap();
            }
            let bytes = Bytes::from(head.to_string());
            storage
                .put_raw(path, bytes.clone(), WritePrecondition::None)
                .await
                .unwrap();

            backend.clear_operations();
            let (status, payload) = load_orders(&state).await;
            assert_eq!(status, expected, "{payload}");
            if status == StatusCode::OK {
                let mut recovered = head.clone();
                recovered["next-row-id"] = json!(0);
                assert_eq!(payload["metadata"], recovered);
            } else {
                assert!(payload.get("metadata").is_none());
                assert!(payload.get("storage-credentials").is_none());
            }
            let operations = backend.operations();
            assert_eq!(
                operations.iter().any(
                    |op| matches!(op, StorageOp::Get { path } if path.ends_with(previous_path))
                ),
                read_predecessor
            );
            assert!(
                operations
                    .iter()
                    .all(|op| !matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. }))
            );
            assert_eq!(storage.get_raw(path).await.unwrap(), bytes);
            assert_eq!(storage.get_raw(&pointer_path).await.unwrap(), pointer_bytes);
        }
    }

    #[tokio::test]
    async fn load_table_preserves_inherited_legacy_v2_fields_in_proved_v3_upgrades() {
        use arco_test_utils::storage::{StorageOp, TracingMemoryBackend};
        use serde_json::{Value, json};

        let backend = Arc::new(TracingMemoryBackend::new());
        let state = IcebergState::new(backend.clone())
            .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess));
        let uuid = uuid::Uuid::parse_str(&seed_table(&state, "sales", "orders").await).unwrap();
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").unwrap();
        let previous_path =
            format!("warehouse/table/metadata/arco-registered-{uuid}.metadata.json");
        let path = "warehouse/table/metadata/2-upgrade.metadata.json";
        let pointer_path = IcebergTablePointer::storage_path(&uuid);

        for fixture in [
            include_bytes!(
                "../../tests/fixtures/metadata-corpus/register-schemaless.metadata.json"
            )
            .as_slice(),
            include_bytes!(
                "../../tests/fixtures/metadata-corpus/commit-empty-summary.metadata.json"
            )
            .as_slice(),
        ] {
            let mut previous: Value = serde_json::from_slice(fixture).unwrap();
            previous["table-uuid"] = json!(uuid);
            previous["location"] = json!("warehouse/table");
            assert!(
                serde_json::from_value::<iceberg::spec::TableMetadata>(previous.clone()).is_err()
            );

            let mut current = previous.clone();
            current["format-version"] = json!(3);
            let sequence = previous["last-sequence-number"].as_i64().unwrap() + 1;
            current["last-sequence-number"] = json!(sequence);
            current["metadata-log"].as_array_mut().unwrap().push(json!({
                "metadata-file": previous_path,
                "timestamp-ms": previous["last-updated-ms"],
            }));
            let prior_bytes = Bytes::from(previous.to_string());
            let bytes = Bytes::from(current.to_string());
            let mut pointer = IcebergTablePointer::new(uuid, path.into());
            pointer.last_sequence_number = sequence;
            pointer.current_snapshot_id = current["current-snapshot-id"].as_i64();
            storage
                .put_raw(&previous_path, prior_bytes.clone(), WritePrecondition::None)
                .await
                .unwrap();
            storage
                .put_raw(path, bytes.clone(), WritePrecondition::None)
                .await
                .unwrap();
            current["next-row-id"] = json!(0);

            for prove in [false, true] {
                pointer.previous_metadata_location = prove.then(|| previous_path.clone());
                let pointer_bytes = Bytes::from(serde_json::to_vec(&pointer).unwrap());
                storage
                    .put_raw(
                        &pointer_path,
                        pointer_bytes.clone(),
                        WritePrecondition::None,
                    )
                    .await
                    .unwrap();
                backend.clear_operations();

                let (status, payload) = load_orders(&state).await;
                if prove {
                    assert_eq!(status, StatusCode::OK, "{payload}");
                    assert_eq!(payload["metadata"], current);
                } else {
                    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{payload}");
                    assert!(payload.get("metadata").is_none());
                }
                assert!(
                    backend
                        .operations()
                        .iter()
                        .all(|op| !matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. }))
                );
                assert_eq!(storage.get_raw(path).await.unwrap(), bytes);
                assert_eq!(storage.get_raw(&previous_path).await.unwrap(), prior_bytes);
                assert_eq!(storage.get_raw(&pointer_path).await.unwrap(), pointer_bytes);
            }
        }
    }

    #[tokio::test]
    async fn load_table_validates_modern_v3_at_the_route() {
        use serde_json::{Value, json};

        let state = build_state();
        seed_table(&state, "sales", "orders").await;
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").unwrap();
        let path = "warehouse/table/metadata/00000.metadata.json";
        let mut valid: Value =
            serde_json::from_slice(&storage.get_raw(path).await.unwrap()).unwrap();
        valid["format-version"] = json!(3);
        valid["next-row-id"] = json!(0);
        valid.as_object_mut().unwrap().remove("snapshots");
        let mut malformed = valid.clone();
        malformed["next-row-id"] = Value::Null;
        let mut wrong_table = valid.clone();
        wrong_table["table-uuid"] = json!(uuid::Uuid::new_v4());

        for (metadata, expected) in [
            (valid, StatusCode::OK),
            (malformed, StatusCode::INTERNAL_SERVER_ERROR),
            (wrong_table, StatusCode::INTERNAL_SERVER_ERROR),
        ] {
            storage
                .put_raw(
                    path,
                    Bytes::from(metadata.to_string()),
                    WritePrecondition::None,
                )
                .await
                .unwrap();
            let response = app(state.clone())
                .oneshot(
                    Request::builder()
                        .uri("/v1/arco/namespaces/sales/tables/orders")
                        .header("X-Tenant-Id", "acme")
                        .header("X-Workspace-Id", "analytics")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 65_536)
                .await
                .unwrap();
            assert_eq!(status, expected, "{}", String::from_utf8_lossy(&body));
            let payload: Value = serde_json::from_slice(&body).unwrap();
            if expected == StatusCode::OK {
                assert_eq!(payload["metadata"]["next-row-id"], 0);
                assert_eq!(payload["metadata"]["snapshots"], json!([]));
            } else {
                assert!(payload.get("metadata").is_none());
                assert!(payload.get("storage-credentials").is_none());
            }
        }
    }

    #[tokio::test]
    async fn load_table_preserves_counter_present_v3_with_legacy_schema_and_summary() {
        use iceberg::spec::TableMetadata as IcebergMetadata;
        use serde_json::{Value, json};

        let state = build_state();
        let uuid = seed_table(&state, "sales", "orders").await;
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").unwrap();
        let path = "warehouse/table/metadata/00000.metadata.json";
        let mut metadata: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/metadata-corpus/register-v3.metadata.json"
        ))
        .unwrap();
        metadata["table-uuid"] = json!(uuid);
        metadata["next-row-id"] = json!(10);
        metadata["snapshots"][0]["first-row-id"] = json!(0);
        metadata["snapshots"][0]["added-rows"] = json!(10);
        let mut missing_schema = metadata.clone();
        missing_schema["schemas"] = json!([]);
        let mut missing_operation = metadata;
        missing_operation["snapshots"][0]["summary"] = json!({});

        missing_schema["snapshots"][0]
            .as_object_mut()
            .unwrap()
            .remove("first-row-id");
        missing_schema["snapshots"][0]
            .as_object_mut()
            .unwrap()
            .remove("added-rows");
        missing_operation["snapshots"][0]["first-row-id"] = Value::Null;
        missing_operation["snapshots"][0]["added-rows"] = Value::Null;
        for fixture in [missing_schema, missing_operation] {
            let bytes = Bytes::from(fixture.to_string());
            let old: TableMetadata = serde_json::from_slice(&bytes).unwrap();
            assert!(serde_json::from_slice::<IcebergMetadata>(&bytes).is_err());
            storage
                .put_raw(path, bytes.clone(), WritePrecondition::None)
                .await
                .unwrap();
            let version = storage.head_raw(path).await.unwrap().unwrap().version;
            let (status, payload) = load_orders(&state).await;
            assert_eq!(status, StatusCode::OK, "{payload}");
            assert_eq!(payload["metadata"], serde_json::to_value(old).unwrap());
            assert_eq!(storage.get_raw(path).await.unwrap(), bytes);
            assert_eq!(
                storage.head_raw(path).await.unwrap().unwrap().version,
                version
            );
        }
    }

    #[tokio::test]
    async fn load_table_rejects_invalid_v3_row_ranges_without_writes() {
        use arco_test_utils::storage::{StorageOp, TracingMemoryBackend};
        use serde_json::{Value, json};

        let backend = Arc::new(TracingMemoryBackend::new());
        let state = IcebergState::new(backend.clone())
            .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess));
        let uuid = uuid::Uuid::parse_str(&seed_table(&state, "sales", "orders").await).unwrap();
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").unwrap();
        let path = "warehouse/table/metadata/00000.metadata.json";
        let pointer_path = IcebergTablePointer::storage_path(&uuid);
        let pointer = storage.get_raw(&pointer_path).await.unwrap();
        let mut valid: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/metadata-corpus/register-v3.metadata.json"
        ))
        .unwrap();
        valid["table-uuid"] = json!(uuid);
        valid["location"] = json!("warehouse/table");
        valid["next-row-id"] = json!(10);
        valid["snapshots"][0]["first-row-id"] = json!(0);
        valid["snapshots"][0]["added-rows"] = json!(10);

        let mut cases = Vec::new();
        for key in ["first-row-id", "added-rows"] {
            let mut missing = valid.clone();
            missing["snapshots"][0].as_object_mut().unwrap().remove(key);
            cases.push((key, missing.to_string()));
            let mut partial_null = valid.clone();
            partial_null["snapshots"][0][key] = Value::Null;
            cases.push((key, partial_null.to_string()));
        }
        for (name, first, added) in [
            ("malformed", json!("0"), json!(10)),
            ("negative", json!(0), json!(-1)),
            ("overflow", json!(i64::MAX), json!(1)),
            ("past counter", json!(5), json!(6)),
        ] {
            let mut invalid = valid.clone();
            invalid["snapshots"][0]["first-row-id"] = first;
            invalid["snapshots"][0]["added-rows"] = added;
            if name == "overflow" {
                invalid["next-row-id"] = json!(i64::MAX);
            }
            cases.push((name, invalid.to_string()));
        }
        for (name, id) in [("duplicate snapshot ID", 1), ("overlap", 2)] {
            let mut invalid = valid.clone();
            let mut snapshot = invalid["snapshots"][0].clone();
            snapshot["snapshot-id"] = json!(id);
            snapshot["first-row-id"] = json!(9);
            snapshot["added-rows"] = json!(1);
            invalid["snapshots"].as_array_mut().unwrap().push(snapshot);
            cases.push((name, invalid.to_string()));
        }
        let valid_bytes = valid.to_string();
        for key in ["next-row-id", "first-row-id", "added-rows"] {
            let prefix = format!(r#""{key}":"#);
            assert_eq!(valid_bytes.matches(&prefix).count(), 1);
            let duplicate = valid_bytes.replacen(&prefix, &format!("{prefix}0,{prefix}"), 1);
            assert!(serde_json::from_str::<TableMetadata>(&duplicate).is_ok());
            cases.push((key, duplicate));
        }

        storage
            .put_raw(path, Bytes::from(valid_bytes), WritePrecondition::None)
            .await
            .unwrap();
        let (status, payload) = load_orders(&state).await;
        assert_eq!(status, StatusCode::OK, "{payload}");
        assert_eq!(payload["metadata"], valid);

        for (name, bytes) in cases {
            let bytes = Bytes::from(bytes);
            storage
                .put_raw(path, bytes.clone(), WritePrecondition::None)
                .await
                .unwrap();

            backend.clear_operations();
            let (status, payload) = load_orders(&state).await;
            assert_eq!(
                status,
                StatusCode::INTERNAL_SERVER_ERROR,
                "{name}: {payload}"
            );
            assert!(payload.get("metadata").is_none());
            assert!(payload.get("storage-credentials").is_none());
            assert!(
                backend
                    .operations()
                    .iter()
                    .all(|op| !matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. }))
            );
            assert_eq!(storage.get_raw(path).await.unwrap(), bytes);
            assert_eq!(storage.get_raw(&pointer_path).await.unwrap(), pointer);
        }
    }

    #[tokio::test]
    async fn load_table_serves_registered_v3_without_reading_import_history() {
        use arco_test_utils::storage::{StorageOp, TracingMemoryBackend};
        use serde_json::{Value, json};

        let backend = Arc::new(TracingMemoryBackend::new());
        let state = IcebergState::with_config(
            backend.clone(),
            IcebergConfig {
                allow_table_crud: true,
                ..Default::default()
            },
        )
        .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess))
        .with_compactor_factory(Arc::new(crate::state::Tier1CompactorFactory));
        seed_namespace_only(&state, "sales").await;
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").unwrap();
        let import = "warehouse/imported/metadata/source.metadata.json";
        let older = "warehouse/imported/metadata/pruned.metadata.json";
        let mut metadata: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/metadata-corpus/register-v3.metadata.json"
        ))
        .unwrap();
        metadata["location"] = json!("warehouse/imported");
        metadata["next-row-id"] = json!(23);
        metadata["metadata-log"] =
            json!([{"metadata-file": older, "timestamp-ms": 1700000000000_i64}]);
        assert!(metadata["snapshots"][0].get("first-row-id").is_none());
        assert!(metadata["snapshots"][0].get("added-rows").is_none());
        let original = Bytes::from(metadata.to_string());
        storage
            .put_raw(import, original.clone(), WritePrecondition::None)
            .await
            .unwrap();
        assert!(storage.head_raw(older).await.unwrap().is_none());

        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/register")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({"name": "orders", "metadata-location": import}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 65_536)
            .await
            .unwrap();
        let registered: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status, StatusCode::OK, "{registered}");
        let location = registered["metadata-location"].as_str().unwrap();
        let uuid: uuid::Uuid =
            serde_json::from_value(registered["metadata"]["table-uuid"].clone()).unwrap();
        let pointer_path = IcebergTablePointer::storage_path(&uuid);
        let pointer_bytes = storage.get_raw(&pointer_path).await.unwrap();
        let published_bytes = storage.get_raw(location).await.unwrap();
        metadata["table-uuid"] = json!(uuid);

        backend.clear_operations();
        let (status, loaded) = load_orders(&state).await;
        assert_eq!(status, StatusCode::OK, "{loaded}");
        assert_eq!(loaded["metadata-location"], location);
        assert_eq!(loaded["metadata"], metadata);
        let operations = backend.operations();
        assert!(
            operations
                .iter()
                .any(|op| matches!(op, StorageOp::Get { path } if path.ends_with(location)))
        );
        assert!(
            operations.iter().all(|op| match op {
                StorageOp::Get { path } => !path.ends_with(import) && !path.ends_with(older),
                StorageOp::Put { .. } | StorageOp::Delete { .. } => false,
                _ => true,
            }),
            "{operations:?}"
        );
        assert_eq!(storage.get_raw(import).await.unwrap(), original);
        assert_eq!(storage.get_raw(location).await.unwrap(), published_bytes);
        assert_eq!(storage.get_raw(&pointer_path).await.unwrap(), pointer_bytes);
    }

    #[tokio::test]
    async fn load_table_preserves_recorded_v3_ranges_after_history_pruning() {
        use crate::pointer::PendingPointerUpdate;
        use crate::transactions::TransactionRecord;
        use arco_test_utils::storage::{StorageOp, TracingMemoryBackend};
        use iceberg::spec::{
            FormatVersion, Operation, Snapshot, Summary, TableMetadata as IcebergMetadata,
        };
        use serde_json::{Value, json};

        let backend = Arc::new(TracingMemoryBackend::new());
        let state = IcebergState::new(backend.clone())
            .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess));
        let uuid = uuid::Uuid::parse_str(&seed_table(&state, "sales", "orders").await).unwrap();
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").unwrap();
        // Registration preserves the trailing slash. Both commit writers trim it.
        let v2_path = format!("warehouse/table//metadata/arco-registered-{uuid}.metadata.json");
        let upgrade_path = "warehouse/table/metadata/2-upgrade.metadata.json";
        let head_path = "warehouse/table/metadata/3-v3.metadata.json";
        let pointer_path = IcebergTablePointer::storage_path(&uuid);

        let mut v2: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/metadata-corpus/commit-append.metadata.json"
        ))
        .unwrap();
        v2["table-uuid"] = json!(uuid);
        v2["location"] = json!("warehouse/table/");
        v2["metadata-log"] = json!([]);
        let upgraded = serde_json::from_value::<IcebergMetadata>(v2.clone())
            .unwrap()
            .into_builder(Some(v2_path.clone()))
            .upgrade_format_version(FormatVersion::V3)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let upgrade = serde_json::to_value(&upgraded).unwrap();
        let append = Snapshot::builder()
            .with_snapshot_id(2)
            .with_timestamp_ms(upgrade["last-updated-ms"].as_i64().unwrap() + 1)
            .with_sequence_number(2)
            .with_schema_id(0)
            .with_manifest_list("warehouse/table/metadata/snap-2.avro")
            .with_parent_snapshot_id(Some(1))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_row_range(0, 10)
            .build();
        let head = serde_json::to_value(
            upgraded
                .into_builder(Some(upgrade_path.into()))
                .set_branch_snapshot(append, "main")
                .unwrap()
                .build()
                .unwrap()
                .metadata,
        )
        .unwrap();
        assert_eq!(head["next-row-id"], 10);
        assert_eq!(head["metadata-log"].as_array().unwrap().len(), 2);

        let snapshots = head["snapshots"].as_array().unwrap();
        let retained = snapshots
            .iter()
            .find(|snap| snap["snapshot-id"] == 1)
            .unwrap();
        assert_eq!(retained, &v2["snapshots"][0]);
        assert!(retained.get("first-row-id").is_none());
        assert!(retained.get("added-rows").is_none());
        let added = snapshots
            .iter()
            .find(|snap| snap["snapshot-id"] == 2)
            .unwrap();
        assert_eq!(added["first-row-id"], 0);
        assert_eq!(added["added-rows"], 10);

        let tx_id = uuid::Uuid::now_v7().to_string();
        let mut pending = IcebergTablePointer::new(uuid, upgrade_path.into());
        pending.previous_metadata_location = Some(v2_path.clone());
        pending.last_sequence_number = 1;
        pending.current_snapshot_id = Some(1);
        let pending = pending.with_pending(PendingPointerUpdate {
            tx_id: tx_id.clone(),
            metadata_location: head_path.into(),
            snapshot_id: Some(2),
            last_sequence_number: 2,
            prepared_at: chrono::Utc::now(),
        });
        let finalized = pending.clone().finalize_pending();
        let record_path = TransactionRecord::storage_path(&tx_id);
        let record = TransactionRecord::new_preparing(tx_id, "test".into()).commit();
        let record_bytes = Bytes::from(serde_json::to_vec(&record).unwrap());
        storage
            .put_raw(&record_path, record_bytes.clone(), WritePrecondition::None)
            .await
            .unwrap();
        let record_version = storage
            .head_raw(&record_path)
            .await
            .unwrap()
            .unwrap()
            .version;
        // Publish the earlier v3 object and remove it before the short-log case.
        // The retained v2 snapshot's original file is already gone.
        storage
            .put_raw(
                upgrade_path,
                Bytes::from(upgrade.to_string()),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(storage.head_raw(&v2_path).await.unwrap().is_none());

        let mut short_log = head.clone();
        short_log["metadata-log"].as_array_mut().unwrap().remove(0);
        let mut empty_log = head.clone();
        empty_log["metadata-log"] = json!([]);
        let retained = empty_log["snapshots"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|snap| snap["snapshot-id"] == 1)
            .unwrap();
        retained["first-row-id"] = Value::Null;
        retained["added-rows"] = Value::Null;
        let mut omitted_log = head.clone();
        omitted_log.as_object_mut().unwrap().remove("metadata-log");

        for (head, pointer, remove_upgrade, expected_log) in [
            (&head, &pending, false, &head["metadata-log"]),
            (&short_log, &finalized, true, &short_log["metadata-log"]),
            (&empty_log, &finalized, false, &empty_log["metadata-log"]),
            (&omitted_log, &finalized, false, &empty_log["metadata-log"]),
        ] {
            if remove_upgrade {
                storage.delete(upgrade_path).await.unwrap();
            }
            let pointer_bytes = Bytes::from(serde_json::to_vec(pointer).unwrap());
            storage
                .put_raw(
                    &pointer_path,
                    pointer_bytes.clone(),
                    WritePrecondition::None,
                )
                .await
                .unwrap();
            let head_bytes = Bytes::from(head.to_string());
            storage
                .put_raw(head_path, head_bytes.clone(), WritePrecondition::None)
                .await
                .unwrap();

            backend.clear_operations();
            let (status, payload) = load_orders(&state).await;
            assert_eq!(status, StatusCode::OK, "{payload}");
            assert_eq!(payload["metadata-location"], head_path);
            assert_eq!(payload["metadata"]["snapshots"], head["snapshots"]);
            assert_eq!(payload["metadata"]["next-row-id"], 10);
            assert_eq!(&payload["metadata"]["metadata-log"], expected_log);
            let operations = backend.operations();
            assert!(
                operations
                    .iter()
                    .any(|op| matches!(op, StorageOp::Get { path } if path.ends_with(head_path)))
            );
            assert!(
                operations.iter().all(|op| match op {
                    StorageOp::Get { path } =>
                        !path.ends_with(&v2_path) && !path.ends_with(upgrade_path),
                    StorageOp::Put { .. } | StorageOp::Delete { .. } => false,
                    _ => true,
                }),
                "{operations:?}"
            );
            assert_eq!(storage.get_raw(&record_path).await.unwrap(), record_bytes);
            assert_eq!(
                storage
                    .head_raw(&record_path)
                    .await
                    .unwrap()
                    .unwrap()
                    .version,
                record_version
            );
            assert_eq!(storage.get_raw(head_path).await.unwrap(), head_bytes);
            assert_eq!(storage.get_raw(&pointer_path).await.unwrap(), pointer_bytes);
        }
    }

    #[tokio::test]
    async fn test_load_table_if_none_match_star() {
        let state = build_state();
        seed_table(&state, "sales", "orders").await;

        let app = app(state);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("If-None-Match", "*")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    }

    #[tokio::test]
    async fn test_load_table_if_none_match_etag_returns_not_modified() {
        let state = build_state();
        seed_table(&state, "sales", "orders").await;

        let initial = app(state.clone())
            .oneshot(
                Request::builder()
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(initial.status(), StatusCode::OK);
        let etag = initial
            .headers()
            .get("ETag")
            .expect("etag")
            .to_str()
            .expect("etag utf8")
            .to_string();

        let not_modified = app(state)
            .oneshot(
                Request::builder()
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("If-None-Match", etag)
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(not_modified.status(), StatusCode::NOT_MODIFIED);
        let body = axum::body::to_bytes(not_modified.into_body(), 65536)
            .await
            .expect("read body");
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn test_load_table_missing_returns_404() {
        let state = build_state();
        seed_namespace_only(&state, "sales").await;

        let app = app(state);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v1/arco/namespaces/sales/tables/missing")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_head_table_exists_returns_no_content() {
        let state = build_state();
        seed_table(&state, "sales", "orders").await;

        let app = app(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        let body = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .expect("body");
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn test_head_table_missing_returns_not_found_and_no_body() {
        let state = build_state();
        seed_namespace_only(&state, "sales").await;

        let app = app(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/v1/arco/namespaces/sales/tables/missing")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .expect("body");
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn test_head_table_without_pointer_returns_not_found() {
        let state = build_state();
        seed_namespace_only(&state, "sales").await;
        register_table_with_format(&state, "sales", "orders", "iceberg").await;

        let app = app(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_commit_table_guardrails_reject_set_location() {
        let state = build_state_with_write_enabled();
        seed_table(&state, "sales", "orders").await;

        let app = app(state);
        let request_body = serde_json::json!({
            "requirements": [],
            "updates": [{"action": "set-location", "location": "s3://new-bucket/table"}]
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Idempotency-Key", "01924a7c-8d9f-7000-8000-000000000001")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        serde_json::to_string(&request_body).expect("serialize body"),
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn control_v1_root_rejects_table_metadata_commit_before_catalog_lookup() {
        let response = app(build_control_v1_state_with_write_enabled())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from("{}"))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get("Retry-After").unwrap(), "5");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body_text = String::from_utf8(body.to_vec()).expect("utf8");
        assert!(body_text.contains("catalog_authority_table_commit_disabled"));
        assert!(!body_text.contains("StateToken"));
    }

    async fn seed_namespace_only(state: &IcebergState, namespace: &str) {
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
        let writer = CatalogWriter::new(storage).with_sync_compactor(compactor);
        writer.initialize().await.expect("init");
        writer
            .create_namespace(namespace, None, WriteOptions::default())
            .await
            .expect("create namespace");
    }

    #[tokio::test]
    async fn test_create_table() {
        let state = build_state_with_table_crud_enabled();
        seed_namespace_only(&state, "sales").await;

        let app = app(state);
        let req_body = serde_json::json!({
            "name": "orders",
            "schema": {
                "schema-id": 0,
                "type": "struct",
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"},
                    {"id": 2, "name": "data", "required": false, "type": "string"}
                ]
            },
            "properties": {"owner": "data-team"}
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&req_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response.headers().get("ETag").is_some(),
            "create-table should return ETag header"
        );

        let body = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .expect("body");
        let resp: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert!(resp["metadata"]["table-uuid"].is_string());
        assert_eq!(resp["metadata"]["format-version"], 2);
    }

    #[tokio::test]
    async fn test_create_table_then_load_succeeds() {
        let state = build_state_with_table_crud_enabled();
        seed_namespace_only(&state, "sales").await;

        let req_body = serde_json::json!({
            "name": "orders",
            "schema": {
                "schema-id": 0,
                "type": "struct",
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"}
                ]
            }
        });

        let create_resp = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&req_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(create_resp.status(), StatusCode::OK);

        let load_resp = app(state)
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(load_resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(load_resp.into_body(), 65536)
            .await
            .expect("body");
        let resp: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert!(resp["metadata"]["table-uuid"].is_string());
    }

    #[tokio::test]
    async fn test_create_table_then_commit_with_uuid_assert_succeeds() {
        let state = build_state_with_table_crud_and_write_enabled();
        seed_namespace_only(&state, "sales").await;

        let create_body = serde_json::json!({
            "name": "orders",
            "schema": {
                "schema-id": 0,
                "type": "struct",
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"}
                ]
            }
        });

        let create_resp = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&create_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(create_resp.status(), StatusCode::OK);
        let create_body_bytes = axum::body::to_bytes(create_resp.into_body(), 65536)
            .await
            .expect("body");
        let create_json: serde_json::Value =
            serde_json::from_slice(&create_body_bytes).expect("json");
        let table_uuid = create_json["metadata"]["table-uuid"]
            .as_str()
            .expect("table-uuid");

        let commit_body = serde_json::json!({
            "requirements": [
                {"type": "assert-table-uuid", "uuid": table_uuid}
            ],
            "updates": []
        });

        let commit_resp = app(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Idempotency-Key", "01924a7c-8d9f-7000-8000-000000000001")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&commit_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        let commit_status = commit_resp.status();
        let commit_body_bytes = axum::body::to_bytes(commit_resp.into_body(), 65536)
            .await
            .expect("body");
        let commit_body_str = String::from_utf8_lossy(&commit_body_bytes);

        assert_eq!(
            commit_status,
            StatusCode::OK,
            "commit with assert-table-uuid should succeed: {commit_body_str}"
        );
    }

    #[tokio::test]
    async fn test_create_table_then_commit_without_idempotency_key_succeeds() {
        let state = build_state_with_table_crud_and_write_enabled();
        seed_namespace_only(&state, "sales").await;

        let create_body = serde_json::json!({
            "name": "orders",
            "schema": {
                "schema-id": 0,
                "type": "struct",
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"}
                ]
            }
        });

        let create_resp = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&create_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(create_resp.status(), StatusCode::OK);
        let create_body_bytes = axum::body::to_bytes(create_resp.into_body(), 65536)
            .await
            .expect("body");
        let create_json: serde_json::Value =
            serde_json::from_slice(&create_body_bytes).expect("json");
        let table_uuid = create_json["metadata"]["table-uuid"]
            .as_str()
            .expect("table-uuid");

        let commit_body = serde_json::json!({
            "requirements": [
                {"type": "assert-table-uuid", "uuid": table_uuid}
            ],
            "updates": []
        });

        let commit_resp = app(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&commit_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        let commit_status = commit_resp.status();
        let commit_body_bytes = axum::body::to_bytes(commit_resp.into_body(), 65536)
            .await
            .expect("body");
        let commit_body_str = String::from_utf8_lossy(&commit_body_bytes);

        assert_eq!(
            commit_status,
            StatusCode::OK,
            "commit without Idempotency-Key should succeed: {commit_body_str}"
        );
    }

    #[tokio::test]
    async fn test_create_table_disabled() {
        let state = build_state();

        let app = app(state);
        let req_body = serde_json::json!({
            "name": "orders",
            "schema": {"schema-id": 0, "fields": []}
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&req_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_ACCEPTABLE);
    }

    #[tokio::test]
    async fn test_drop_table() {
        let state = build_state_with_table_crud_enabled();
        seed_table(&state, "sales", "orders").await;

        let app = app(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    tokio::task_local! {
        static DROP_LOOKUP_PAUSE: std::cell::Cell<Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>>;
    }

    pub(super) async fn pause_after_drop_lookup() {
        if let Ok(Some((observed, resume))) = DROP_LOOKUP_PAUSE.try_with(std::cell::Cell::take) {
            observed.send(()).expect("fixture waiting for lookup");
            resume.await.expect("fixture finished mutation");
        }
    }

    async fn drop_orders(router: Router, ctx: Option<&IcebergRequestContext>) -> Response {
        let mut request = Request::builder()
            .method("DELETE")
            .uri("/v1/arco/namespaces/sales/tables/orders")
            .header("X-Tenant-Id", "acme")
            .header("X-Workspace-Id", "analytics");
        if let Some(ctx) = ctx {
            request = request.extension(ctx.clone());
        }
        router
            .oneshot(request.body(Body::empty()).expect("request"))
            .await
            .expect("response")
    }

    #[derive(Clone, Copy, Debug)]
    enum DropFixtureChange {
        Unchanged,
        Replace,
        Remove,
        ChangeFormat,
        KeyedReplay,
        IdLessReceipt,
        OtherFormatReceipt,
    }

    #[tokio::test]
    async fn test_drop_table_checks_identity_and_format_at_commit() {
        for control_v1 in [false, true] {
            for change in [
                DropFixtureChange::Unchanged,
                DropFixtureChange::Replace,
                DropFixtureChange::Remove,
                DropFixtureChange::ChangeFormat,
            ] {
                Box::pin(assert_drop_after_fixture_change(control_v1, change)).await;
            }
        }
    }

    #[tokio::test]
    async fn test_keyed_drop_replays_only_for_observed_iceberg_uuid() {
        for change in [
            DropFixtureChange::KeyedReplay,
            DropFixtureChange::IdLessReceipt,
            DropFixtureChange::OtherFormatReceipt,
        ] {
            Box::pin(assert_drop_after_fixture_change(true, change)).await;
        }
    }

    async fn assert_drop_after_fixture_change(control_v1: bool, change: DropFixtureChange) {
        let mut state = build_state_with_table_crud_enabled();
        let storage =
            ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").expect("storage");
        let opts = WriteOptions::default;
        let catalog = if control_v1 {
            let bindings = Arc::new(
                CatalogAuthorityBindings::new([CatalogAuthorityBinding::control_v1(
                    "acme",
                    "analytics",
                )])
                .expect("bindings"),
            );
            let catalog = CatalogAuthority::control_v1_bound(
                storage.clone(),
                StateScope::new("acme", "analytics", "catalog"),
                &bindings,
            )
            .expect("control authority");
            state = state.with_catalog_authority_bindings(bindings);
            catalog
                .create_catalog_with_metadata("default", None, None, None, opts())
                .await
                .expect("create default catalog");
            catalog
        } else {
            CatalogAuthority::legacy(
                storage.clone(),
                Arc::new(Tier1Compactor::new(storage.clone())),
            )
            .await
            .expect("legacy authority")
        };
        catalog
            .create_native_namespace("sales", None, opts())
            .await
            .expect("create namespace");
        let request = || RegisterTableInSchemaRequest {
            name: "orders".to_string(),
            description: None,
            location: None,
            format: Some("iceberg".to_string()),
            table_type: None,
            properties: None,
            columns: Vec::new(),
        };
        let original = catalog
            .register_native_table("sales", request(), opts())
            .await
            .expect("register original");
        let pointer_path = |id: &str| IcebergTablePointer::storage_path(&id.parse().expect("UUID"));
        let metadata = "warehouse/orders/metadata/00000.metadata.json";
        let data = "warehouse/orders/data/data.parquet";
        let fixture_bytes = Bytes::from_static(b"fixture bytes");
        let preserved = [
            metadata,
            data,
            "tables/orders/data.parquet",
            "retention/managed-delta-holds/v1/current.json",
        ];
        for path in std::iter::once(pointer_path(&original.id).as_str()).chain(preserved) {
            storage
                .put_raw(path, fixture_bytes.clone(), WritePrecondition::None)
                .await
                .expect("seed fixture object");
        }

        let keyed = matches!(
            change,
            DropFixtureChange::KeyedReplay
                | DropFixtureChange::IdLessReceipt
                | DropFixtureChange::OtherFormatReceipt
        );
        let ctx = keyed.then(|| IcebergRequestContext {
            tenant: "acme".into(),
            workspace: "analytics".into(),
            request_id: "fixture-request".into(),
            idempotency_key: Some("018f0000-0000-7000-8000-000000000001".into()),
            user_id: Some("fixture-principal".into()),
        });
        if keyed && !matches!(change, DropFixtureChange::IdLessReceipt) {
            use arco_catalog::authz::formats::{
                FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
            };
            let marker = FormatCapabilityMarkerV1::new(
                storage.scope(),
                MarkerAttestation {
                    attested_by: "operator".into(),
                    drain_attestation: "drained".into(),
                    attested_at_ms: 1,
                },
            )
            .expect("marker");
            publish_format_marker(&storage, &marker)
                .await
                .expect("publish marker");
        }
        let drop_options = ctx.as_ref().map_or_else(opts, |ctx| {
            authority::write_options(&state, ctx)
                .with_idempotency_key(ctx.idempotency_key.as_deref().expect("fixture key"))
        });
        let (observed, lookup_done) = tokio::sync::oneshot::channel();
        let (resume, paused) = tokio::sync::oneshot::channel();
        let router = app(state);
        let drop_request = DROP_LOOKUP_PAUSE.scope(
            std::cell::Cell::new(Some((observed, paused))),
            drop_orders(router.clone(), ctx.as_ref()),
        );
        let mutate = async {
            lookup_done
                .await
                .expect("route observed the original table");
            let reformatted = if matches!(
                change,
                DropFixtureChange::ChangeFormat | DropFixtureChange::OtherFormatReceipt
            ) {
                let table = catalog
                    .update_native_table(
                        "sales",
                        "orders",
                        TablePatch {
                            format: Some(Some("parquet".to_string())),
                            ..Default::default()
                        },
                        opts(),
                    )
                    .await
                    .expect("change format in place");
                assert_eq!(table.id, original.id);
                Some(table)
            } else {
                None
            };
            let expected = match change {
                DropFixtureChange::Unchanged => None,
                DropFixtureChange::ChangeFormat => reformatted,
                _ => {
                    let expect = if keyed {
                        TableExpectation::ExistingWithFormat {
                            id: original.id.clone(),
                            format: if reformatted.is_some() {
                                TableFormat::Parquet
                            } else {
                                TableFormat::Iceberg
                            },
                        }
                    } else {
                        TableExpectation::Unchecked
                    };
                    // The fixture commits the winning drop and leaves pointer cleanup pending.
                    catalog
                        .drop_native_table_expecting("sales", "orders", expect, drop_options)
                        .await
                        .expect("fixture drops original");
                    if matches!(
                        change,
                        DropFixtureChange::Replace | DropFixtureChange::KeyedReplay
                    ) {
                        let replacement = catalog
                            .register_native_table("sales", request(), opts())
                            .await
                            .expect("fixture registers replacement");
                        assert_ne!(replacement.id, original.id);
                        storage
                            .put_raw(
                                &pointer_path(&replacement.id),
                                fixture_bytes.clone(),
                                WritePrecondition::None,
                            )
                            .await
                            .expect("seed replacement pointer");
                        Some(replacement)
                    } else {
                        None
                    }
                }
            };
            resume.send(()).expect("route waiting for fixture");
            expected
        };
        let (response, expected) = tokio::join!(drop_request, mutate);
        let success = matches!(
            change,
            DropFixtureChange::Unchanged | DropFixtureChange::KeyedReplay
        );
        if success {
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
            assert!(
                storage
                    .head_raw(&pointer_path(&original.id))
                    .await
                    .expect("original pointer HEAD")
                    .is_none()
            );
        } else {
            assert_eq!(
                response.status(),
                StatusCode::CONFLICT,
                "{control_v1} {change:?}"
            );
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("error body");
            let error: crate::error::IcebergErrorResponse =
                serde_json::from_slice(&body).expect("Iceberg error");
            assert_eq!(error.error.error_type, "CommitFailedException");
            assert_eq!(
                storage
                    .get_raw(&pointer_path(&original.id))
                    .await
                    .expect("original pointer"),
                fixture_bytes
            );
        }
        if matches!(change, DropFixtureChange::KeyedReplay) {
            // A retry finds the receipt and leaves the replacement alone.
            assert_eq!(
                drop_orders(router.clone(), ctx.as_ref()).await.status(),
                StatusCode::NO_CONTENT
            );
        }
        let current = catalog
            .get_native_table("sales", "orders")
            .await
            .expect("lookup")
            .map(|table| (table.id, table.format));
        assert_eq!(current, expected.map(|table| (table.id, table.format)));
        for path in preserved {
            assert_eq!(
                storage.get_raw(path).await.expect("preserved object"),
                fixture_bytes
            );
        }
        if matches!(
            change,
            DropFixtureChange::Replace | DropFixtureChange::KeyedReplay
        ) {
            let (replacement_id, _) = current.expect("replacement survives");
            assert_eq!(
                storage
                    .get_raw(&pointer_path(&replacement_id))
                    .await
                    .expect("replacement pointer"),
                fixture_bytes
            );
        }
        if matches!(change, DropFixtureChange::ChangeFormat) {
            assert_eq!(
                drop_orders(router, None).await.status(),
                StatusCode::NOT_FOUND
            );
        }
    }

    #[tokio::test]
    async fn test_drop_table_with_purge_returns_406() {
        let state = build_state_with_table_crud_enabled();
        seed_table(&state, "sales", "orders").await;

        let app = app(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/v1/arco/namespaces/sales/tables/orders?purgeRequested=true")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_ACCEPTABLE);
    }

    #[tokio::test]
    async fn test_drop_table_accepts_python_style_purge_false() {
        let state = build_state_with_table_crud_enabled();
        seed_table(&state, "sales", "orders").await;

        let response = app(state)
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/v1/arco/namespaces/sales/tables/orders?purgeRequested=False")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_drop_table_not_found() {
        let state = build_state_with_table_crud_enabled();
        seed_namespace_only(&state, "sales").await;

        let app = app(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/v1/arco/namespaces/sales/tables/nonexistent")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_drop_table_disabled() {
        let state = build_state();

        let app = app(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/v1/arco/namespaces/sales/tables/orders")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_ACCEPTABLE);
    }

    #[tokio::test]
    async fn test_register_table() {
        let state = build_state_with_table_crud_enabled();

        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
        let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);
        writer.initialize().await.expect("init");
        writer
            .create_namespace("imports", None, WriteOptions::default())
            .await
            .expect("create namespace");

        let metadata = TableMetadata {
            extra: serde_json::Map::new(),
            format_version: 2,
            table_uuid: crate::types::TableUuid::new(uuid::Uuid::new_v4()),
            location: "warehouse/imported".to_string(),
            last_sequence_number: 0,
            last_updated_ms: 1234567890000,
            last_column_id: 1,
            current_schema_id: 0,
            schemas: vec![],
            current_snapshot_id: None,
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            properties: HashMap::new(),
            default_spec_id: 0,
            partition_specs: vec![],
            last_partition_id: 0,
            refs: HashMap::new(),
            default_sort_order_id: 0,
            sort_orders: vec![],
        };
        let metadata_bytes = serde_json::to_vec(&metadata).expect("serialize");
        storage
            .put_raw(
                "warehouse/imported/metadata/v1.metadata.json",
                Bytes::from(metadata_bytes),
                WritePrecondition::None,
            )
            .await
            .expect("put metadata");

        let app = app(state);
        let req_body = serde_json::json!({
            "name": "imported_table",
            "metadata-location": "warehouse/imported/metadata/v1.metadata.json"
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/imports/register")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&req_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .expect("body");
        let resp: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(resp["metadata"]["format-version"], 2);
    }

    #[tokio::test]
    async fn test_register_table_then_commit_with_uuid_assert_succeeds() {
        let state = build_state_with_table_crud_and_write_enabled();

        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
        let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);
        writer.initialize().await.expect("init");
        writer
            .create_namespace("imports", None, WriteOptions::default())
            .await
            .expect("create namespace");

        let original_uuid = uuid::Uuid::new_v4();
        let metadata = TableMetadata {
            extra: serde_json::Map::new(),
            format_version: 2,
            table_uuid: crate::types::TableUuid::new(original_uuid),
            location: "warehouse/imported".to_string(),
            last_sequence_number: 0,
            last_updated_ms: 1234567890000,
            last_column_id: 1,
            current_schema_id: 0,
            schemas: vec![],
            current_snapshot_id: None,
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            properties: HashMap::new(),
            default_spec_id: 0,
            partition_specs: vec![],
            last_partition_id: 0,
            refs: HashMap::new(),
            default_sort_order_id: 0,
            sort_orders: vec![],
        };
        let metadata_bytes = serde_json::to_vec(&metadata).expect("serialize");
        storage
            .put_raw(
                "warehouse/imported/metadata/v1.metadata.json",
                Bytes::from(metadata_bytes),
                WritePrecondition::None,
            )
            .await
            .expect("put metadata");

        let register_body = serde_json::json!({
            "name": "imported_table",
            "metadata-location": "warehouse/imported/metadata/v1.metadata.json"
        });

        let register_resp = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/imports/register")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&register_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(register_resp.status(), StatusCode::OK);

        let register_body_bytes = axum::body::to_bytes(register_resp.into_body(), 65536)
            .await
            .expect("body");
        let register_json: serde_json::Value =
            serde_json::from_slice(&register_body_bytes).expect("json");
        assert!(
            serde_json::from_value::<iceberg::spec::TableMetadata>(
                register_json["metadata"].clone()
            )
            .is_err(),
            "the registered schemaless head needs legacy requirement evaluation"
        );
        let table_uuid = register_json["metadata"]["table-uuid"]
            .as_str()
            .expect("table-uuid");

        assert_ne!(
            table_uuid,
            original_uuid.to_string(),
            "table-uuid should be updated to catalog UUID, not the original"
        );

        let commit_body = serde_json::json!({
            "requirements": [
                {"type": "assert-table-uuid", "uuid": table_uuid}
            ],
            "updates": []
        });

        let commit_resp = app(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/imports/tables/imported_table")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Idempotency-Key", "01924a7c-8d9f-7000-8000-000000000002")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&commit_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        let commit_status = commit_resp.status();
        let commit_body_bytes = axum::body::to_bytes(commit_resp.into_body(), 65536)
            .await
            .expect("body");
        let commit_body_str = String::from_utf8_lossy(&commit_body_bytes);

        assert_eq!(
            commit_status,
            StatusCode::OK,
            "commit with assert-table-uuid on registered table should succeed: {commit_body_str}"
        );
    }

    #[tokio::test]
    async fn test_register_table_disabled() {
        let state = build_state();

        let app = app(state);
        let req_body = serde_json::json!({
            "name": "imported",
            "metadata-location": "warehouse/metadata.json"
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/imports/register")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&req_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_ACCEPTABLE);
    }

    #[tokio::test]
    async fn test_register_table_preserves_original_metadata_file() {
        let state = build_state_with_table_crud_and_write_enabled();

        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
        let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);
        writer.initialize().await.expect("init");
        writer
            .create_namespace("immutable_test", None, WriteOptions::default())
            .await
            .expect("create namespace");

        let original_uuid = uuid::Uuid::new_v4();
        let metadata = TableMetadata {
            extra: serde_json::Map::new(),
            format_version: 2,
            table_uuid: crate::types::TableUuid::new(original_uuid),
            location: "warehouse/immutable_test".to_string(),
            last_sequence_number: 0,
            last_updated_ms: 1234567890000,
            last_column_id: 1,
            current_schema_id: 0,
            schemas: vec![],
            current_snapshot_id: None,
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            properties: HashMap::new(),
            default_spec_id: 0,
            partition_specs: vec![],
            last_partition_id: 0,
            refs: HashMap::new(),
            default_sort_order_id: 0,
            sort_orders: vec![],
        };
        let original_metadata_bytes = serde_json::to_vec(&metadata).expect("serialize");
        let original_path = "warehouse/immutable_test/metadata/v1.metadata.json";
        storage
            .put_raw(
                original_path,
                Bytes::from(original_metadata_bytes.clone()),
                WritePrecondition::None,
            )
            .await
            .expect("put metadata");

        let register_body = serde_json::json!({
            "name": "immutable_table",
            "metadata-location": original_path
        });

        let register_resp = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/immutable_test/register")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&register_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(register_resp.status(), StatusCode::OK);

        let register_body_bytes = axum::body::to_bytes(register_resp.into_body(), 65536)
            .await
            .expect("body");
        let register_json: serde_json::Value =
            serde_json::from_slice(&register_body_bytes).expect("json");

        let returned_metadata_location = register_json["metadata-location"]
            .as_str()
            .expect("metadata-location");
        assert!(
            returned_metadata_location.contains("arco-registered-"),
            "response should return new metadata location with arco-registered prefix: {returned_metadata_location}"
        );

        let catalog_uuid = register_json["metadata"]["table-uuid"]
            .as_str()
            .expect("table-uuid");
        assert!(
            returned_metadata_location.contains(catalog_uuid),
            "new metadata location should contain catalog UUID"
        );

        let original_file_bytes = storage.get_raw(original_path).await.expect("get original");
        let original_file_metadata: TableMetadata =
            serde_json::from_slice(&original_file_bytes).expect("parse original");
        assert_eq!(
            original_file_metadata.table_uuid.as_uuid().to_string(),
            original_uuid.to_string(),
            "original metadata file should be unchanged"
        );

        let new_metadata_path = format!(
            "warehouse/immutable_test/metadata/arco-registered-{catalog_uuid}.metadata.json"
        );
        let new_file_bytes = storage.get_raw(&new_metadata_path).await.expect("get new");
        let new_file_metadata: TableMetadata =
            serde_json::from_slice(&new_file_bytes).expect("parse new");
        assert_eq!(
            new_file_metadata.table_uuid.as_uuid().to_string(),
            catalog_uuid,
            "new metadata file should have catalog UUID"
        );
    }

    #[tokio::test]
    async fn test_create_table_with_invalid_location_returns_400() {
        let state = build_state_with_table_crud_and_write_enabled();
        seed_namespace_only(&state, "test_ns").await;

        let create_body = serde_json::json!({
            "name": "invalid_loc_table",
            "location": "gs://bucket",
            "schema": {
                "schema-id": 0,
                "type": "struct",
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"}
                ]
            }
        });

        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/test_ns/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&create_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let body = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .expect("body");
        let error: serde_json::Value = serde_json::from_slice(&body).expect("json");
        let error_message = error["error"]["message"]
            .as_str()
            .or_else(|| error["message"].as_str())
            .unwrap_or("");
        assert!(
            error_message.contains("Invalid table location"),
            "Error should mention invalid location: {error}"
        );
    }

    #[tokio::test]
    async fn test_create_table_with_cred_vending_header_but_disabled_returns_400_before_writes() {
        let state = build_state_with_table_crud_and_write_enabled();
        seed_namespace_only(&state, "cred_test").await;

        let create_body = serde_json::json!({
            "name": "cred_table",
            "schema": {
                "schema-id": 0,
                "type": "struct",
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"}
                ]
            }
        });

        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/cred_test/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("X-Iceberg-Access-Delegation", "vended-credentials")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&create_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let body = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .expect("body");
        let error: serde_json::Value = serde_json::from_slice(&body).expect("json");
        let error_message = error["error"]["message"]
            .as_str()
            .or_else(|| error["message"].as_str())
            .unwrap_or("");
        assert!(
            error_message.contains("Credential vending is not enabled"),
            "Error should mention credential vending: {error}"
        );

        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        let reader = CatalogReader::new(storage);
        let table = reader
            .get_table("cred_test", "cred_table")
            .await
            .expect("get table");
        assert!(
            table.is_none(),
            "Table should not exist when credential vending check fails early"
        );
    }

    #[tokio::test]
    async fn test_create_table_with_empty_delegation_header_creates_without_vending() {
        let state = build_state_with_table_crud_and_write_enabled();
        seed_namespace_only(&state, "optout").await;

        let create_body = serde_json::json!({
            "name": "optout_table",
            "schema": {
                "schema-id": 0,
                "type": "struct",
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"}
                ]
            }
        });

        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/optout/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("X-Iceberg-Access-Delegation", "")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&create_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1_048_576)
            .await
            .expect("body");
        let payload: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert!(
            payload
                .get("storage-credentials")
                .is_none_or(serde_json::Value::is_null),
            "an empty delegation header must not vend credentials: {payload}"
        );

        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        let table = CatalogReader::new(storage)
            .get_table("optout", "optout_table")
            .await
            .expect("get table");
        assert!(table.is_some(), "the table should be created");
    }

    /// Counts calls and vends a credential, so any call is visible both in
    /// the count and in the response.
    #[derive(Default)]
    struct RecordingCredentialProvider {
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl crate::state::CredentialProvider for RecordingCredentialProvider {
        async fn vended_credentials(
            &self,
            _request: CredentialRequest,
        ) -> IcebergResult<Vec<crate::types::StorageCredential>> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(vec![crate::types::StorageCredential::gcs(
                "gs://recording/",
                "recorded-token",
                "2099-01-01T00:00:00Z",
            )])
        }
    }

    #[tokio::test]
    async fn test_create_table_with_empty_delegation_header_never_calls_provider() {
        let provider = Arc::new(RecordingCredentialProvider::default());
        let shared: Arc<dyn crate::state::CredentialProvider> =
            Arc::<RecordingCredentialProvider>::clone(&provider);
        let state = build_state_with_table_crud_and_write_enabled().with_credentials(shared);
        seed_namespace_only(&state, "optout").await;

        let create_body = serde_json::json!({
            "name": "optout_table",
            "schema": {
                "schema-id": 0,
                "type": "struct",
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"}
                ]
            }
        });

        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/optout/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("X-Iceberg-Access-Delegation", "")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&create_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1_048_576)
            .await
            .expect("body");
        let payload: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert!(
            payload
                .get("storage-credentials")
                .is_none_or(serde_json::Value::is_null),
            "an empty delegation header must not vend credentials: {payload}"
        );
        assert!(
            !payload.to_string().contains("recorded-token"),
            "no vended credential may reach the response: {payload}"
        );
        assert_eq!(
            provider.calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the credential provider must not be called"
        );

        // Control: an explicit vending request does reach the provider, so
        // the zero count above is not vacuous.
        let response = app(state)
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/v1/arco/namespaces/optout/tables/optout_table")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("X-Iceberg-Access-Delegation", "vended-credentials")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_create_table_without_spec_or_order_defaults_to_unpartitioned_unsorted() {
        let state = build_state_with_table_crud_and_write_enabled();
        seed_namespace_only(&state, "defaults").await;

        // The Java client omits `write-order` for an unsorted table.
        let create_body = serde_json::json!({
            "name": "defaults_table",
            "schema": {
                "schema-id": 0,
                "type": "struct",
                "fields": [
                    {"id": 1, "name": "id", "required": false, "type": "long"}
                ]
            }
        });

        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/defaults/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&create_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1_048_576)
            .await
            .expect("body");
        let payload: serde_json::Value = serde_json::from_slice(&body).expect("json");
        let metadata = &payload["metadata"];
        assert_eq!(
            metadata["partition-specs"],
            serde_json::json!([{"spec-id": 0, "fields": []}])
        );
        assert_eq!(metadata["default-spec-id"], 0);
        assert_eq!(
            metadata["sort-orders"],
            serde_json::json!([{"order-id": 0, "fields": []}])
        );
        assert_eq!(metadata["default-sort-order-id"], 0);
    }

    #[tokio::test]
    async fn test_create_table_pointer_conflict_rolls_back() {
        let storage: Arc<dyn StorageBackend> = Arc::new(PointerConflictBackend::new());
        let config = IcebergConfig {
            allow_table_crud: true,
            allow_write: true,
            ..Default::default()
        };
        let state = IcebergState::with_config(storage, config)
            .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess))
            .with_compactor_factory(Arc::new(crate::state::Tier1CompactorFactory));

        seed_namespace_only(&state, "conflict_ns").await;

        let create_body = serde_json::json!({
            "name": "conflict_table",
            "schema": {
                "schema-id": 0,
                "type": "struct",
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"}
                ]
            }
        });

        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/conflict_ns/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&create_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::CONFLICT);

        let scoped = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        let reader = CatalogReader::new(scoped.clone());
        let table = reader
            .get_table("conflict_ns", "conflict_table")
            .await
            .expect("get table");
        assert!(table.is_none(), "catalog entry should be rolled back");

        let objects = scoped
            .list("warehouse/conflict_ns/conflict_table/metadata/")
            .await
            .expect("list");
        assert!(objects.is_empty(), "metadata file should be rolled back");
    }

    #[tokio::test]
    async fn test_register_table_pointer_conflict_rolls_back() {
        let storage: Arc<dyn StorageBackend> = Arc::new(PointerConflictBackend::new());
        let config = IcebergConfig {
            allow_table_crud: true,
            allow_write: true,
            ..Default::default()
        };
        let state = IcebergState::with_config(storage, config)
            .with_object_authorizer(Arc::new(crate::state::UnrestrictedAccess))
            .with_compactor_factory(Arc::new(crate::state::Tier1CompactorFactory));

        let scoped = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        let compactor = Arc::new(Tier1Compactor::new(scoped.clone()));
        let writer = CatalogWriter::new(scoped.clone()).with_sync_compactor(compactor);
        writer.initialize().await.expect("init");
        writer
            .create_namespace("imports", None, WriteOptions::default())
            .await
            .expect("create namespace");

        let metadata = TableMetadata {
            extra: serde_json::Map::new(),
            format_version: 2,
            table_uuid: crate::types::TableUuid::new(uuid::Uuid::new_v4()),
            location: "warehouse/imported".to_string(),
            last_sequence_number: 0,
            last_updated_ms: 1234567890000,
            last_column_id: 1,
            current_schema_id: 0,
            schemas: vec![],
            current_snapshot_id: None,
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            properties: HashMap::new(),
            default_spec_id: 0,
            partition_specs: vec![],
            last_partition_id: 0,
            refs: HashMap::new(),
            default_sort_order_id: 0,
            sort_orders: vec![],
        };
        let metadata_bytes = serde_json::to_vec(&metadata).expect("serialize");
        scoped
            .put_raw(
                "warehouse/imported/metadata/v1.metadata.json",
                Bytes::from(metadata_bytes),
                WritePrecondition::None,
            )
            .await
            .expect("put metadata");

        let register_body = serde_json::json!({
            "name": "imported_table",
            "metadata-location": "warehouse/imported/metadata/v1.metadata.json"
        });

        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/imports/register")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&register_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::CONFLICT);

        let reader = CatalogReader::new(scoped.clone());
        let table = reader
            .get_table("imports", "imported_table")
            .await
            .expect("get table");
        assert!(table.is_none(), "catalog entry should be rolled back");

        let objects = scoped
            .list("warehouse/imported/metadata/")
            .await
            .expect("list");
        assert_eq!(objects.len(), 1);
        assert_eq!(
            objects[0].as_str(),
            "warehouse/imported/metadata/v1.metadata.json"
        );
    }

    #[tokio::test]
    async fn test_report_metrics_returns_204_for_existing_table() {
        let state = build_state();
        seed_table(&state, "sales", "orders").await;

        let app = app(state);
        let req_body = serde_json::json!({
            "report-type": "scan-report",
            "table-name": "sales.orders",
            "snapshot-id": 123456789,
            "filter": {"type": "true"},
            "schema-id": 0,
            "projected-field-ids": [1],
            "projected-field-names": ["id"],
            "metrics": {}
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables/orders/metrics")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&req_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_report_metrics_returns_404_for_missing_table() {
        let state = build_state();
        seed_namespace_only(&state, "sales").await;

        let app = app(state);
        let req_body = serde_json::json!({
            "report-type": "scan-report",
            "table-name": "sales.missing",
            "snapshot-id": 123456789,
            "metrics": {}
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables/missing/metrics")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&req_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_report_metrics_rejects_invalid_report_type() {
        let state = build_state();
        seed_table(&state, "sales", "orders").await;

        let app = app(state);
        let req_body = serde_json::json!({
            "report-type": "invalid-type",
            "table-name": "sales.orders",
            "snapshot-id": 123456789,
            "metrics": {}
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables/orders/metrics")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("Content-Type", "application/json")
                    .body(Body::from(serde_json::to_string(&req_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}
