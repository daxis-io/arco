//! Handlers for table endpoints.
//!
//! Implements:
//! - `GET /v1/{prefix}/namespaces/{namespace}/tables` - List tables
//! - `HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}` - Check table exists
//! - `GET /v1/{prefix}/namespaces/{namespace}/tables/{table}` - Load table
//! - `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}` - Commit table updates
//! - `GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials` - Get credentials
//! - `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics` - Report metrics (ICE-8)

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Extension, Path, Query, State};
use axum::http::header::{CACHE_CONTROL, ETAG, IF_NONE_MATCH, USER_AGENT, VARY};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tracing::instrument;

use arco_catalog::RegisterTableInSchemaRequest;
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::write_options::WriteOptions;
use arco_core::error::Error as CoreError;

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
    validate_client_supplied_location, validate_location_bearing_table_properties,
};
use crate::idempotency::canonical_request_hash;
use crate::paths::resolve_metadata_path;
use crate::pointer::{IcebergTablePointer, UpdateSource, resolve_effective_metadata_location};
use crate::pointer_store::IcebergPointerStore;
use crate::routes::utils::{
    catalog_list_request, commit_idempotency_key, ensure_prefix, join_namespace, paginate,
    parse_namespace,
};
use crate::routes::{authority, authz};
use crate::state::{CredentialRequest, IcebergState, TableInfo};
use crate::transactions::TransactionStoreImpl;
use crate::types::{
    AccessDelegation, CommitTableRequest, CommitTableResponse, CreateTableRequest,
    CredentialsQuery, DropTableQuery, ListTablesQuery, ListTablesResponse, LoadTableQuery,
    LoadTableResponse, NamespaceIdent, RegisterTableRequest, ReportMetricsRequest, SnapshotsFilter,
    TableCredentialsResponse, TableIdent, TableMetadata,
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

    authz::require_catalog(&ctx, Privilege::UseCatalog)?;
    authz::require_namespace(&ctx, &namespace_name, Privilege::UseSchema)?;
    let catalog = authority::read(&state, &ctx).await?;

    let (tables, next) = if authority::is_control_v1(&state, &ctx) {
        list_control_tables_page(
            &catalog,
            &ctx,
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
            .filter(|table| authz::can_discover_table(&ctx, table))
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
    catalog: &arco_catalog::CatalogAuthority,
    ctx: &IcebergRequestContext,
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
        let page = catalog
            .list_native_tables_page(namespace_name, request)
            .await
            .map_err(IcebergError::from)?;
        let next = page.next_page_token().map(str::to_string);
        tables.extend(
            page.into_items()
                .into_iter()
                .filter(|table| authz::can_discover_table(ctx, table))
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

    authz::require_namespace(&ctx, &namespace_name, Privilege::CreateTable)?;
    let delegation_header = headers.get("X-Iceberg-Access-Delegation");
    let delegation = access_delegation(delegation_header);
    let credential_authorization = delegation
        .map(|mode| {
            authz::require_namespace(&ctx, &namespace_name, Privilege::Modify)
                .map(|authorization| (mode, authorization))
        })
        .transpose()?;
    if delegation_header.is_some() && state.credential_provider.is_none() {
        return Err(IcebergError::BadRequest {
            message: "Credential vending is not enabled".to_string(),
            error_type: "BadRequestException",
        });
    }

    let storage = ctx.scoped_storage(Arc::clone(&state.storage))?;
    let catalog = authority::write(&state, &ctx).await?;

    let mut options = authority::write_options(&state, &ctx);

    if let Some(ref key) = ctx.idempotency_key {
        options = options.with_idempotency_key(key);
    }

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

    let table = catalog
        .register_native_table(
            &namespace_name,
            RegisterTableInSchemaRequest {
                name: req.name.clone(),
                description: None,
                location: Some(table_location.clone()),
                format: Some("iceberg".to_string()),
                table_type: None,
                properties: Some(req.properties.clone().into_iter().collect()),
                columns: vec![],
            },
            options,
        )
        .await
        .map_err(IcebergError::from)?;

    let table_uuid = uuid::Uuid::parse_str(&table.id).map_err(|_| IcebergError::Internal {
        message: format!("Invalid table UUID from catalog: {}", table.id),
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
        partition_specs: req.partition_spec.map(|s| vec![s]).unwrap_or_default(),
        last_partition_id: 0,
        refs: HashMap::new(),
        default_sort_order_id: req.write_order.as_ref().map_or(0, |s| s.order_id),
        sort_orders: req.write_order.map(|s| vec![s]).unwrap_or_default(),
    };

    let metadata_bytes = serde_json::to_vec(&metadata).map_err(|e| IcebergError::Internal {
        message: format!("Failed to serialize metadata: {e}"),
    })?;
    let metadata_storage_path =
        format!("{storage_relative_location}/metadata/00000-{table_uuid}.metadata.json");
    let metadata_location = format!("{table_location}/metadata/00000-{table_uuid}.metadata.json");

    if let Err(e) = storage
        .put_raw(
            &metadata_storage_path,
            bytes::Bytes::from(metadata_bytes),
            arco_core::storage::WritePrecondition::None,
        )
        .await
    {
        if let Err(rollback_err) = catalog
            .drop_native_table(&namespace_name, &req.name, WriteOptions::default())
            .await
        {
            tracing::warn!(error = %rollback_err, "Failed to rollback catalog entry after metadata write failure");
        }
        return Err(IcebergError::Internal {
            message: format!("Failed to write metadata: {e}"),
        });
    }

    let pointer = IcebergTablePointer::new(table_uuid, metadata_location.clone());
    let pointer_path = IcebergTablePointer::storage_path(&table_uuid);
    let pointer_bytes = serde_json::to_vec(&pointer).map_err(|e| IcebergError::Internal {
        message: format!("Failed to serialize pointer: {e}"),
    })?;

    let pointer_write_result = match storage
        .put_raw(
            &pointer_path,
            bytes::Bytes::from(pointer_bytes),
            arco_core::storage::WritePrecondition::DoesNotExist,
        )
        .await
    {
        Ok(result) => result,
        Err(e) => {
            if let Err(rollback_err) = storage.delete(&metadata_storage_path).await {
                tracing::warn!(error = %rollback_err, path = %metadata_storage_path, "Failed to rollback metadata file after pointer write failure");
            }
            if let Err(rollback_err) = catalog
                .drop_native_table(&namespace_name, &req.name, WriteOptions::default())
                .await
            {
                tracing::warn!(error = %rollback_err, "Failed to rollback catalog entry after pointer write failure");
            }
            return Err(IcebergError::Internal {
                message: format!("Failed to write pointer: {e}"),
            });
        }
    };

    if matches!(
        pointer_write_result,
        arco_core::storage::WriteResult::PreconditionFailed { .. }
    ) {
        if let Err(rollback_err) = storage.delete(&metadata_storage_path).await {
            tracing::warn!(error = %rollback_err, path = %metadata_storage_path, "Failed to rollback metadata file after pointer conflict");
        }
        if let Err(rollback_err) = catalog
            .drop_native_table(&namespace_name, &req.name, WriteOptions::default())
            .await
        {
            tracing::warn!(error = %rollback_err, "Failed to rollback catalog entry after pointer conflict");
        }
        return Err(IcebergError::Conflict {
            message: "Table pointer already exists".to_string(),
            error_type: "AlreadyExistsException",
        });
    }

    let storage_credentials = if let Some((delegation, authorization)) = credential_authorization {
        Some(
            vended_credentials(
                &state,
                &ctx,
                delegation,
                TableInfo {
                    ident: TableIdent::new(namespace_ident, req.name),
                    table_id: table.id,
                    location: Some(table_location),
                },
                authorization,
            )
            .await?,
        )
    } else {
        None
    };

    let cache_header = if storage_credentials.is_some() {
        (CACHE_CONTROL, HeaderValue::from_static("no-store"))
    } else {
        (
            ETAG,
            load_table_etag(&ctx, &table_uuid, &metadata_location, SnapshotsFilter::All)?,
        )
    };
    let response = LoadTableResponse {
        metadata_location,
        metadata,
        config: HashMap::new(),
        storage_credentials,
    };

    Ok(([cache_header], Json(response)).into_response())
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
        ("X-Iceberg-Access-Delegation" = Option<String>, Header, description = "Credential vending hint. Requests for vended credentials bypass conditional responses.")
    ),
    responses(
        (status = 200, description = "Table loaded", body = LoadTableResponse),
        (status = 304, description = "The selected metadata representation is unchanged"),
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
    let catalog = authority::read(&state, &ctx).await?;

    let (table, authorization) = authz::require_table(
        &ctx,
        &catalog,
        &namespace_name,
        &path.table,
        Privilege::Select,
    )
    .await?;

    let table_uuid = uuid::Uuid::parse_str(&table.id).map_err(|_| IcebergError::Internal {
        message: format!("Invalid table UUID: {}", table.id),
    })?;

    // A pointer HEAD cannot tell whether a pending transaction has committed.
    let pointer_path = IcebergTablePointer::storage_path(&table_uuid);
    let pointer_bytes = storage
        .get_raw(&pointer_path)
        .await
        .map_err(|err| match err {
            CoreError::NotFound(_) | CoreError::ResourceNotFound { .. } => {
                IcebergError::table_not_found(&namespace_name, &path.table)
            }
            other => IcebergError::Internal {
                message: other.to_string(),
            },
        })?;

    let pointer: IcebergTablePointer =
        serde_json::from_slice(&pointer_bytes).map_err(|err| IcebergError::Internal {
            message: format!("Failed to parse pointer: {err}"),
        })?;
    pointer
        .validate_version()
        .map_err(|err| IcebergError::Internal {
            message: err.to_string(),
        })?;

    let tx_store = TransactionStoreImpl::scoped(Arc::new(storage.clone()));
    let effective = resolve_effective_metadata_location(&pointer, &tx_store).await?;

    let metadata_path =
        resolve_metadata_path(&effective.metadata_location, &ctx.tenant, &ctx.workspace)?;
    let snapshots = query.snapshots.unwrap_or_default();
    let delegation = access_delegation(headers.get("X-Iceberg-Access-Delegation"));
    let mut cache_headers = HeaderMap::new();
    cache_headers.insert(
        VARY,
        HeaderValue::from_static("X-Iceberg-Access-Delegation"),
    );
    if delegation.is_some() {
        // Credentials can expire independently of the metadata.
        cache_headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    } else {
        let etag = load_table_etag(&ctx, &table_uuid, &effective.metadata_location, snapshots)?;
        let not_modified = etag_matches(&headers, &etag);
        cache_headers.insert(ETAG, etag);
        cache_headers.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-cache"));
        if not_modified {
            return Ok((StatusCode::NOT_MODIFIED, cache_headers).into_response());
        }
    }

    let metadata_bytes =
        storage
            .get_raw(&metadata_path)
            .await
            .map_err(|err| IcebergError::Internal {
                message: err.to_string(),
            })?;

    let mut metadata: TableMetadata =
        serde_json::from_slice(&metadata_bytes).map_err(|err| IcebergError::Internal {
            message: format!("Failed to parse table metadata: {err}"),
        })?;

    if snapshots == SnapshotsFilter::Refs {
        let referenced_ids: std::collections::HashSet<i64> =
            metadata.refs.values().map(|r| r.snapshot_id).collect();
        metadata
            .snapshots
            .retain(|s| referenced_ids.contains(&s.snapshot_id));
    }

    let storage_credentials = if let Some(delegation) = delegation {
        Some(
            vended_credentials(
                &state,
                &ctx,
                delegation,
                TableInfo {
                    ident: TableIdent::new(namespace_ident, table.name),
                    table_id: table.id,
                    location: table.location,
                },
                authorization,
            )
            .await?,
        )
    } else {
        None
    };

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

    Ok((cache_headers, Json(response)).into_response())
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
    let catalog = authority::read(&state, &ctx).await?;

    let (table, _) = authz::require_table(
        &ctx,
        &catalog,
        &namespace_name,
        &path.table,
        Privilege::Select,
    )
    .await?;

    let table_uuid = uuid::Uuid::parse_str(&table.id).map_err(|_| IcebergError::Internal {
        message: format!("Invalid table UUID: {}", table.id),
    })?;
    let pointer_store = IcebergPointerStore::new(Arc::new(storage));
    let exists = pointer_store.exists(&table_uuid).await?;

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

    let (table, _) = authz::require_table(
        &ctx,
        &catalog,
        &namespace_name,
        &path.table,
        Privilege::Modify,
    )
    .await?;

    let table_uuid = uuid::Uuid::parse_str(&table.id).map_err(|_| IcebergError::Internal {
        message: format!("Invalid table UUID: {}", table.id),
    })?;

    let client_info = headers
        .get(USER_AGENT)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);

    let source = UpdateSource::IcebergRest {
        client_info,
        principal: ctx.user_id.clone(),
    };

    let commit_service = CommitService::new(Arc::new(storage));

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

    let catalog = authority::read_for_write(&state, &ctx).await?;
    let (table, _) = authz::require_table(
        &ctx,
        &catalog,
        &namespace_name,
        &path.table,
        Privilege::Manage,
    )
    .await?;

    let catalog = authority::write(&state, &ctx).await?;

    let mut options = authority::write_options(&state, &ctx);

    if let Some(ref key) = ctx.idempotency_key {
        options = options.with_idempotency_key(key);
    }

    catalog
        .drop_native_table(&namespace_name, &path.table, options)
        .await
        .map_err(IcebergError::from)?;

    let table_uuid = uuid::Uuid::parse_str(&table.id).ok();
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

    let catalog = authority::read(&state, &ctx).await?;

    let (table, authorization) = authz::require_table(
        &ctx,
        &catalog,
        &namespace_name,
        &path.table,
        Privilege::Select,
    )
    .await?;

    let credentials = vended_credentials(
        &state,
        &ctx,
        access_delegation(headers.get("X-Iceberg-Access-Delegation"))
            .unwrap_or(AccessDelegation::VendedCredentials),
        TableInfo {
            ident: TableIdent::new(namespace_ident, table.name),
            table_id: table.id,
            location: table.location,
        },
        authorization,
    )
    .await?;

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

    let catalog = authority::read_for_write(&state, &ctx).await?;

    let privilege = if req.report_type == "scan-report" {
        Privilege::Select
    } else {
        Privilege::Modify
    };
    authz::require_table(&ctx, &catalog, &namespace_name, &path.table, privilege).await?;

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

    authz::require_namespace(&ctx, &namespace_name, Privilege::CreateTable)?;
    let catalog = authority::read_for_write(&state, &ctx).await?;
    let existing = catalog
        .get_native_table(&namespace_name, &req.name)
        .await
        .map_err(IcebergError::from)?;

    if existing.is_some() && !req.overwrite {
        return Err(IcebergError::Conflict {
            message: format!("Table already exists: {}.{}", namespace_name, req.name),
            error_type: "AlreadyExistsException",
        });
    }

    if let Some(table) = &existing {
        authz::require(&ctx, &table.id, "TABLE", Privilege::Manage)?;
    }

    let storage = ctx.scoped_storage(Arc::clone(&state.storage))?;

    let metadata_path = resolve_metadata_path(&req.metadata_location, &ctx.tenant, &ctx.workspace)?;
    let metadata_bytes =
        storage
            .get_raw(&metadata_path)
            .await
            .map_err(|e| IcebergError::BadRequest {
                message: format!("Cannot read metadata at {}: {e}", req.metadata_location),
                error_type: "BadRequestException",
            })?;

    let mut metadata: TableMetadata =
        serde_json::from_slice(&metadata_bytes).map_err(|e| IcebergError::BadRequest {
            message: format!("Invalid metadata file: {e}"),
            error_type: "BadRequestException",
        })?;

    // #358: a registered metadata file is entirely client-controlled and is
    // persisted wholesale, so both of its location channels must satisfy
    // storage governance when it is enabled for this scope. Validating only
    // `metadata.location` left a bypass: a metadata file whose advertised
    // location is governed but whose properties name a foreign bucket.
    validate_client_supplied_location(&storage, &ctx.workspace, &metadata.location).await?;
    validate_location_bearing_table_properties(&storage, &ctx.workspace, &metadata.properties)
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

    let catalog = authority::write(&state, &ctx).await?;

    let mut options = authority::write_options(&state, &ctx);

    if let Some(ref key) = ctx.idempotency_key {
        options = options.with_idempotency_key(key);
    }

    if existing.is_some() && req.overwrite {
        catalog
            .drop_native_table(&namespace_name, &req.name, options.clone())
            .await
            .map_err(IcebergError::from)?;
    }

    let table = catalog
        .register_native_table(
            &namespace_name,
            RegisterTableInSchemaRequest {
                name: req.name.clone(),
                description: None,
                location: Some(metadata.location.clone()),
                format: Some("iceberg".to_string()),
                table_type: None,
                properties: Some(metadata.properties.clone().into_iter().collect()),
                columns: vec![],
            },
            options,
        )
        .await
        .map_err(IcebergError::from)?;

    let table_uuid = uuid::Uuid::parse_str(&table.id).map_err(|_| IcebergError::Internal {
        message: format!("Invalid table UUID: {}", table.id),
    })?;

    metadata.table_uuid = crate::types::TableUuid::new(table_uuid);
    let new_metadata_storage_path =
        format!("{storage_relative_location}/metadata/arco-registered-{table_uuid}.metadata.json");
    let new_metadata_location = format!(
        "{}/metadata/arco-registered-{table_uuid}.metadata.json",
        metadata.location
    );

    let updated_metadata_bytes =
        serde_json::to_vec(&metadata).map_err(|e| IcebergError::Internal {
            message: format!("Failed to serialize updated metadata: {e}"),
        })?;

    if let Err(e) = storage
        .put_raw(
            &new_metadata_storage_path,
            bytes::Bytes::from(updated_metadata_bytes),
            arco_core::storage::WritePrecondition::None,
        )
        .await
    {
        if let Err(rollback_err) = catalog
            .drop_native_table(&namespace_name, &req.name, WriteOptions::default())
            .await
        {
            tracing::warn!(error = %rollback_err, "Failed to rollback catalog entry after metadata write failure in register");
        }
        return Err(IcebergError::Internal {
            message: format!("Failed to write metadata file: {e}"),
        });
    }

    let pointer = IcebergTablePointer::new(table_uuid, new_metadata_location.clone());
    let pointer_path = IcebergTablePointer::storage_path(&table_uuid);
    let pointer_bytes = serde_json::to_vec(&pointer).map_err(|e| IcebergError::Internal {
        message: format!("Failed to serialize pointer: {e}"),
    })?;

    let pointer_write_result = match storage
        .put_raw(
            &pointer_path,
            bytes::Bytes::from(pointer_bytes),
            arco_core::storage::WritePrecondition::DoesNotExist,
        )
        .await
    {
        Ok(result) => result,
        Err(e) => {
            if let Err(rollback_err) = storage.delete(&new_metadata_storage_path).await {
                tracing::warn!(error = %rollback_err, path = %new_metadata_storage_path, "Failed to rollback metadata file after pointer write failure in register");
            }
            if let Err(rollback_err) = catalog
                .drop_native_table(&namespace_name, &req.name, WriteOptions::default())
                .await
            {
                tracing::warn!(error = %rollback_err, "Failed to rollback catalog entry after pointer write failure in register");
            }
            return Err(IcebergError::Internal {
                message: format!("Failed to write pointer: {e}"),
            });
        }
    };

    if matches!(
        pointer_write_result,
        arco_core::storage::WriteResult::PreconditionFailed { .. }
    ) {
        if let Err(rollback_err) = storage.delete(&new_metadata_storage_path).await {
            tracing::warn!(error = %rollback_err, path = %new_metadata_storage_path, "Failed to rollback metadata file after pointer conflict in register");
        }
        if let Err(rollback_err) = catalog
            .drop_native_table(&namespace_name, &req.name, WriteOptions::default())
            .await
        {
            tracing::warn!(error = %rollback_err, "Failed to rollback catalog entry after pointer conflict in register");
        }
        return Err(IcebergError::Conflict {
            message: "Table pointer already exists".to_string(),
            error_type: "AlreadyExistsException",
        });
    }

    let response = LoadTableResponse {
        metadata_location: new_metadata_location,
        metadata,
        config: HashMap::new(),
        storage_credentials: None,
    };

    Ok(Json(response).into_response())
}

fn ensure_table_crud_enabled(config: &crate::state::IcebergConfig) -> IcebergResult<()> {
    if !config.allow_table_crud {
        return Err(IcebergError::unsupported_operation(
            "Table mutations are not enabled",
        ));
    }
    Ok(())
}

fn load_table_etag(
    ctx: &IcebergRequestContext,
    table_uuid: &uuid::Uuid,
    metadata_location: &str,
    snapshots: SnapshotsFilter,
) -> IcebergResult<HeaderValue> {
    let mut hash = Sha256::new();
    hash.update(table_uuid.as_bytes());
    for field in [&ctx.tenant, &ctx.workspace, metadata_location] {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    let mode = match snapshots {
        SnapshotsFilter::All => "all",
        SnapshotsFilter::Refs => "refs",
    };
    // Bump arco-load-v1 when the non-delegated response body changes for the same metadata.
    // JSON map ordering can differ across serializations of the same metadata.
    HeaderValue::from_str(&format!("W/\"arco-load-v1-{mode}-{:x}\"", hash.finalize())).map_err(
        |err| IcebergError::Internal {
            message: format!("Failed to encode table ETag: {err}"),
        },
    )
}

fn etag_matches(headers: &HeaderMap, etag: &HeaderValue) -> bool {
    let conditions = headers.get_all(IF_NONE_MATCH);
    let mut fields = conditions.iter();
    let Some(first) = fields.next() else {
        return false;
    };
    if first.as_bytes().trim_ascii() == b"*" {
        return fields.next().is_none();
    }

    let expected = etag
        .as_bytes()
        .strip_prefix(b"W/")
        .unwrap_or(etag.as_bytes());
    std::iter::once(first).chain(fields).any(|field| {
        field.as_bytes().split(|&byte| byte == b',').any(|tag| {
            let tag = tag.trim_ascii();
            tag.strip_prefix(b"W/").unwrap_or(tag) == expected
        })
    })
}

fn access_delegation(header: Option<&HeaderValue>) -> Option<AccessDelegation> {
    header
        .and_then(|value| value.to_str().ok())
        .and_then(AccessDelegation::from_header)
}

async fn vended_credentials(
    state: &IcebergState,
    ctx: &IcebergRequestContext,
    delegation: AccessDelegation,
    table: TableInfo,
    (authorization_request, authorization_decision): authz::ObjectAuthorization,
) -> IcebergResult<Vec<crate::types::StorageCredential>> {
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
            authorization_request,
            authorization_decision,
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

    Ok(credentials)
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
        CatalogAuthorityBinding, CatalogAuthorityBindings, CatalogReader, CatalogWriter,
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
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tower::ServiceExt;

    #[derive(Default)]
    struct TestPointerBackend {
        inner: MemoryBackend,
        conflict_on_create: bool,
        replacement: Mutex<Option<(String, Bytes)>>,
    }

    impl TestPointerBackend {
        fn with_create_conflict() -> Self {
            Self {
                conflict_on_create: true,
                ..Self::default()
            }
        }

        async fn advance_pointer(&self, path: &str) -> arco_core::error::Result<()> {
            let replacement = {
                let mut replacement = self.replacement.lock().expect("replacement");
                if replacement.as_ref().is_some_and(|(key, _)| key == path) {
                    replacement.take()
                } else {
                    None
                }
            };
            if let Some((_, bytes)) = replacement {
                self.inner.put(path, bytes, WritePrecondition::None).await?;
            }
            Ok(())
        }
    }

    #[async_trait]
    impl StorageBackend for TestPointerBackend {
        async fn get(&self, path: &str) -> arco_core::error::Result<Bytes> {
            self.advance_pointer(path).await?;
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
            if self.conflict_on_create
                && path.contains("/_catalog/iceberg_pointers/")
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
            let observed = self.inner.head(path).await?;
            self.advance_pointer(path).await?;
            Ok(observed)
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
    }

    fn build_state_with_write_enabled() -> IcebergState {
        let storage = Arc::new(MemoryBackend::new());
        let config = IcebergConfig {
            allow_write: true,
            ..Default::default()
        };
        IcebergState::with_config(storage, config)
    }

    fn build_state_with_table_crud_enabled() -> IcebergState {
        let storage = Arc::new(MemoryBackend::new());
        let config = IcebergConfig {
            allow_table_crud: true,
            ..Default::default()
        };
        IcebergState::with_config(storage, config)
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

        let table_path = format!("warehouse/{table}");
        let table_location = format!("tenant=acme/workspace=analytics/{table_path}");
        let metadata_path = format!("{table_path}/metadata/00000.metadata.json");
        let table = writer
            .register_table(
                arco_catalog::RegisterTableRequest {
                    namespace: namespace.to_string(),
                    name: table.to_string(),
                    description: None,
                    location: Some(table_location.clone()),
                    format: Some("iceberg".to_string()),
                    columns: vec![],
                },
                WriteOptions::default(),
            )
            .await
            .expect("register table");

        let pointer = IcebergTablePointer::new(
            uuid::Uuid::parse_str(&table.id).expect("uuid"),
            format!("tenant=acme/workspace=analytics/{metadata_path}"),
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
            location: table_location,
            last_sequence_number: 0,
            last_updated_ms: 1234567890000,
            last_column_id: 0,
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
                &metadata_path,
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
        crate::test_authz::authorized_router(state)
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
    async fn list_tables_filters_ungranted_tables_before_pagination() {
        let state = build_state();
        seed_table(&state, "sales", "hidden").await;
        let visible_id = register_table_with_format(&state, "sales", "visible", "iceberg").await;
        let req = Request::builder()
            .uri("/v1/arco/namespaces/sales/tables?pageSize=1")
            .header("X-Tenant-Id", "acme")
            .header("X-Workspace-Id", "analytics")
            .body(Body::empty())
            .expect("request");

        let response = crate::test_authz::call_with_grants(
            crate::iceberg_router(state),
            req,
            &[
                crate::test_authz::owned("default", "CATALOG"),
                crate::test_authz::owned("default.sales", "SCHEMA"),
                crate::test_authz::owned(visible_id, "TABLE"),
            ],
        )
        .await;

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .expect("body");
        let payload: ListTablesResponse = serde_json::from_slice(&body).expect("table list");
        let [visible] = payload.identifiers.as_slice() else {
            panic!("expected only the granted table");
        };
        assert_eq!(visible.namespace, ["sales"]);
        assert_eq!(visible.name, "visible");
        assert!(payload.next_page_token.is_none());
    }

    #[tokio::test]
    async fn test_list_tables_namespace_not_found_is_forbidden() {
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

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    const LOAD_TABLE_URI: &str = "/v1/arco/namespaces/sales/tables/orders";
    const OLD_METADATA_PATH: &str = "warehouse/orders/metadata/00000.metadata.json";
    const NEXT_METADATA_PATH: &str = "warehouse/orders/metadata/00001.metadata.json";

    async fn load_response(router: &Router, query: &str, tag: Option<&HeaderValue>) -> Response {
        let mut request = Request::builder()
            .uri(format!("{LOAD_TABLE_URI}{query}"))
            .header("X-Tenant-Id", "acme")
            .header("X-Workspace-Id", "analytics");
        if let Some(tag) = tag {
            request = request.header("If-None-Match", tag);
        }
        router
            .clone()
            .oneshot(request.body(Body::empty()).expect("request"))
            .await
            .expect("load table response")
    }

    async fn table_payload(response: Response) -> LoadTableResponse {
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .expect("read body");
        serde_json::from_slice(&body).expect("load table payload")
    }

    async fn write_next_load_metadata(storage: &ScopedStorage, previous: &str, next: &str) {
        let bytes = storage.get_raw(previous).await.expect("old metadata");
        let mut metadata: TableMetadata = serde_json::from_slice(&bytes).expect("table metadata");
        metadata.last_updated_ms += 1;
        metadata.properties.insert("revision".into(), "new".into());
        let bytes = serde_json::to_vec(&metadata).expect("serialize next metadata");
        storage
            .put_raw(next, Bytes::from(bytes), WritePrecondition::DoesNotExist)
            .await
            .expect("write next metadata");
    }

    #[tokio::test]
    async fn load_table_etag_tracks_committed_transaction_before_pointer_finalization() {
        use crate::pointer::{PendingPointerUpdate, PointerStore, PointerStoreImpl};
        use crate::transactions::{
            CreateTransactionResult, TransactionCasResult, TransactionRecord, TransactionStore,
            TransactionTableEntry,
        };

        let state = build_state();
        let orders_id = seed_table(&state, "sales", "orders").await;
        let customers_id = seed_table(&state, "marketing", "customers").await;
        let router = app(state.clone());
        let initial = load_response(&router, "", None).await;
        assert_eq!(initial.status(), StatusCode::OK);
        let old_tag = initial.headers()[ETAG].clone();
        let storage = Arc::new(
            ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics").expect("storage"),
        );
        let tx_id = uuid::Uuid::now_v7().to_string();
        let tx_store = TransactionStoreImpl::new(Arc::clone(&storage));
        let pointers = PointerStoreImpl::new(Arc::clone(&storage));
        let mut record = TransactionRecord::new_preparing(tx_id.clone(), "test-request".into());
        let CreateTransactionResult::Success { version } =
            tx_store.create(&record).await.expect("create transaction")
        else {
            panic!("fresh transaction already exists");
        };

        for (namespace, table_name, id) in [
            ("sales", "orders", orders_id),
            ("marketing", "customers", customers_id),
        ] {
            let table_uuid = id.parse().expect("table UUID");
            let (base, base_version) = pointers
                .load(&table_uuid)
                .await
                .expect("read pointer")
                .expect("pointer");
            let previous =
                resolve_metadata_path(&base.current_metadata_location, "acme", "analytics")
                    .expect("metadata path");
            let next = previous.replace("00000", "00001");
            write_next_load_metadata(&storage, &previous, &next).await;
            let prepared = base.with_pending(PendingPointerUpdate {
                tx_id: tx_id.clone(),
                metadata_location: next.clone(),
                snapshot_id: None,
                last_sequence_number: 0,
                prepared_at: record.started_at,
            });
            let result = pointers
                .compare_and_swap(&table_uuid, &base_version, &prepared)
                .await
                .expect("prepare pointer");
            assert!(matches!(result, crate::pointer::CasResult::Success { .. }));
            record = record.with_table(TransactionTableEntry {
                table_uuid,
                namespace: namespace.into(),
                table_name: table_name.into(),
                base_pointer_version: base_version.as_str().into(),
                new_metadata_location: next,
                new_snapshot_id: None,
                new_last_sequence_number: 0,
            });
        }
        let TransactionCasResult::Success { version } = tx_store
            .compare_and_swap(&record, &version)
            .await
            .expect("record prepared participants")
        else {
            panic!("prepare transaction conflict");
        };
        let orders_uuid = record.tables[0].table_uuid;
        let (prepared, prepared_version) = pointers
            .load(&orders_uuid)
            .await
            .expect("peek pointer")
            .expect("pointer");

        let preparing = load_response(&router, "", None).await;
        assert_eq!(preparing.status(), StatusCode::OK);
        assert_eq!(preparing.headers()[ETAG], old_tag);
        assert!(
            table_payload(preparing)
                .await
                .metadata_location
                .ends_with(OLD_METADATA_PATH)
        );

        assert!(matches!(
            tx_store
                .compare_and_swap(&record.commit(), &version)
                .await
                .expect("commit barrier"),
            TransactionCasResult::Success { .. }
        ));

        let after = load_response(&router, "", Some(&old_tag)).await;
        assert_eq!(after.status(), StatusCode::OK);
        let new_tag = after.headers()["ETag"].clone();
        assert_ne!(new_tag, old_tag);
        let payload = table_payload(after).await;
        assert_eq!(payload.metadata_location, NEXT_METADATA_PATH);
        assert_eq!(payload.metadata.properties["revision"], "new");

        let (_, actual_version) = pointers
            .load(&orders_uuid)
            .await
            .expect("peek pointer")
            .expect("pointer");
        assert_eq!(actual_version.as_str(), prepared_version.as_str());
        let result = pointers
            .compare_and_swap(
                &orders_uuid,
                &prepared_version,
                &prepared.finalize_pending(),
            )
            .await
            .expect("finalize pointer");
        assert!(matches!(result, crate::pointer::CasResult::Success { .. }));
        let finalized = load_response(&router, "", Some(&new_tag)).await;
        assert_eq!(finalized.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(finalized.headers()["ETag"], new_tag);
    }

    #[tokio::test]
    async fn load_table_etag_distinguishes_all_and_referenced_snapshots() {
        use crate::types::{Snapshot, SnapshotRefMetadata};

        let state = build_state();
        seed_table(&state, "sales", "orders").await;
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        let bytes = storage
            .get_raw(OLD_METADATA_PATH)
            .await
            .expect("table metadata");
        let mut metadata: TableMetadata = serde_json::from_slice(&bytes).expect("parse metadata");
        metadata.snapshots = [1, 2]
            .into_iter()
            .map(|snapshot_id| Snapshot {
                extra: serde_json::Map::new(),
                snapshot_id,
                parent_snapshot_id: None,
                sequence_number: snapshot_id,
                timestamp_ms: 1234567890000,
                manifest_list: format!("manifest-{snapshot_id}.avro"),
                summary: HashMap::new(),
                schema_id: None,
            })
            .collect();
        metadata.refs.insert(
            "main".into(),
            SnapshotRefMetadata {
                extra: serde_json::Map::new(),
                snapshot_id: 2,
                ref_type: "branch".into(),
            },
        );
        let bytes = serde_json::to_vec(&metadata).expect("serialize metadata");
        storage
            .put_raw(
                OLD_METADATA_PATH,
                Bytes::from(bytes),
                WritePrecondition::None,
            )
            .await
            .expect("write fixture before initial load");

        let router = app(state);
        let all = load_response(&router, "?snapshots=all", None).await;
        let all_tag = all.headers()["ETag"].clone();
        assert_eq!(table_payload(all).await.metadata.snapshots.len(), 2);

        let refs = load_response(&router, "?snapshots=refs", Some(&all_tag)).await;
        assert_eq!(refs.status(), StatusCode::OK);
        let refs_tag = refs.headers()["ETag"].clone();
        assert_ne!(refs_tag, all_tag);
        let payload = table_payload(refs).await;
        assert_eq!(payload.metadata.snapshots.len(), 1);
        assert_eq!(payload.metadata.snapshots[0].snapshot_id, 2);

        assert_eq!(
            load_response(&router, "?snapshots=all", Some(&refs_tag))
                .await
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            load_response(&router, "?snapshots=refs", Some(&refs_tag))
                .await
                .status(),
            StatusCode::NOT_MODIFIED
        );
        assert_eq!(
            load_response(&router, "", Some(&all_tag)).await.status(),
            StatusCode::NOT_MODIFIED
        );
    }

    #[tokio::test]
    async fn load_table_etag_uses_pointer_read_during_concurrent_update() {
        let backend = Arc::new(TestPointerBackend::default());
        let state = IcebergState::new(backend.clone());
        let id = seed_table(&state, "sales", "orders").await;
        let table_uuid = uuid::Uuid::parse_str(&id).expect("table UUID");
        let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
            .expect("scoped storage");
        write_next_load_metadata(&storage, OLD_METADATA_PATH, NEXT_METADATA_PATH).await;
        let router = app(state);
        let before = load_response(&router, "", None).await;
        assert_eq!(before.status(), StatusCode::OK);
        let old_tag = before.headers()["ETag"].clone();

        // Publish between the old HEAD observation and its next read, or before a direct GET.
        let path = IcebergTablePointer::storage_path(&table_uuid);
        let next = IcebergTablePointer::new(table_uuid, NEXT_METADATA_PATH.into());
        let bytes = serde_json::to_vec(&next).expect("new pointer");
        *backend.replacement.lock().expect("replacement") = Some((
            format!("tenant=acme/workspace=analytics/{path}"),
            Bytes::from(bytes),
        ));

        let after = load_response(&router, "", Some(&old_tag)).await;
        assert_eq!(after.status(), StatusCode::OK);
        let new_tag = after.headers()["ETag"].clone();
        assert_ne!(new_tag, old_tag);
        assert_eq!(
            table_payload(after).await.metadata_location,
            NEXT_METADATA_PATH
        );
        let unchanged = load_response(&router, "", Some(&new_tag)).await;
        assert_eq!(unchanged.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(unchanged.headers()["ETag"], new_tag);
    }

    #[tokio::test]
    async fn load_table_etag_changes_when_a_new_table_reuses_the_metadata_location() {
        let state = build_state_with_table_crud_enabled();
        let previous_id = seed_table(&state, "sales", "orders").await;
        let router = app(state.clone());
        let initial = load_response(&router, "", None).await;
        let old_tag = initial.headers()[ETAG].clone();
        let mut payload = table_payload(initial).await;

        let dropped = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(LOAD_TABLE_URI)
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("drop table response");
        assert_eq!(dropped.status(), StatusCode::NO_CONTENT);

        let new_id = register_table_with_format(&state, "sales", "orders", "iceberg").await;
        assert_ne!(new_id, previous_id);
        let new_uuid = new_id.parse().expect("table UUID");
        let storage = ScopedStorage::new(state.storage, "acme", "analytics").expect("storage");
        payload
            .metadata
            .properties
            .insert("revision".into(), "replacement".into());
        storage
            .put_raw(
                OLD_METADATA_PATH,
                Bytes::from(serde_json::to_vec(&payload.metadata).expect("replacement metadata")),
                WritePrecondition::None,
            )
            .await
            .expect("external writer replaces metadata");
        let pointer = IcebergTablePointer::new(new_uuid, payload.metadata_location.clone());
        storage
            .put_raw(
                &IcebergTablePointer::storage_path(&new_uuid),
                Bytes::from(serde_json::to_vec(&pointer).expect("new pointer")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("put new pointer");

        let replacement = load_response(&router, "", Some(&old_tag)).await;
        assert_eq!(replacement.status(), StatusCode::OK);
        assert_ne!(replacement.headers()[ETAG], old_tag);
        let new_payload = table_payload(replacement).await;
        assert_eq!(new_payload.metadata_location, payload.metadata_location);
        assert_eq!(new_payload.metadata.properties["revision"], "replacement");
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

    #[tokio::test]
    async fn test_load_table_if_none_match_star() {
        let state = build_state();
        seed_table(&state, "sales", "orders").await;
        let router = app(state);

        for (condition, expected) in [("*", StatusCode::NOT_MODIFIED), ("\"*\"", StatusCode::OK)] {
            let response =
                load_response(&router, "", Some(&HeaderValue::from_static(condition))).await;
            assert_eq!(response.status(), expected);
        }
    }

    #[tokio::test]
    async fn test_load_table_if_none_match_etag_returns_not_modified() {
        let state = build_state();
        seed_table(&state, "sales", "orders").await;
        let router = app(state);
        let initial = load_response(&router, "", None).await;
        assert_eq!(initial.status(), StatusCode::OK);
        let etag = &initial.headers()["ETag"];

        let not_modified = load_response(&router, "", Some(etag)).await;
        assert_eq!(not_modified.status(), StatusCode::NOT_MODIFIED);
        for name in [ETAG, CACHE_CONTROL, VARY] {
            assert_eq!(not_modified.headers()[&name], initial.headers()[&name]);
        }
        let body = axum::body::to_bytes(not_modified.into_body(), 65536)
            .await
            .expect("read body");
        assert!(body.is_empty());

        let strong_tag = etag
            .to_str()
            .expect("ETag")
            .strip_prefix("W/")
            .expect("weak ETag");
        let response = router
            .oneshot(
                Request::builder()
                    .uri(LOAD_TABLE_URI)
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header(IF_NONE_MATCH, "\"unrelated,tag\"")
                    .header(IF_NONE_MATCH, format!("\"older\", {strong_tag}"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(response.headers()[ETAG], etag);
    }

    #[tokio::test]
    async fn load_table_denies_without_select_even_when_etag_matches() {
        let state = build_state();
        seed_table(&state, "sales", "orders").await;
        let uri = "/v1/arco/namespaces/sales/tables/orders";
        let request = || {
            Request::builder()
                .uri(uri)
                .header("X-Tenant-Id", "acme")
                .header("X-Workspace-Id", "analytics")
        };
        let allowed = app(state.clone())
            .oneshot(request().body(Body::empty()).expect("request"))
            .await
            .expect("response");
        assert_eq!(allowed.status(), StatusCode::OK);
        let etag = allowed.headers().get("ETag").expect("etag");

        for if_none_match in [None, Some(etag), Some(&HeaderValue::from_static("*"))] {
            let mut denied_request = request();
            if let Some(tag) = if_none_match {
                denied_request = denied_request.header("If-None-Match", tag);
            }
            let denied = crate::test_authz::call_with_grants(
                crate::iceberg_router(state.clone()),
                denied_request.body(Body::empty()).expect("request"),
                &[crate::test_authz::owned("default.sales", "SCHEMA")],
            )
            .await;
            assert_eq!(denied.status(), StatusCode::FORBIDDEN);
            assert!(!denied.headers().contains_key("ETag"));
            let bytes = axum::body::to_bytes(denied.into_body(), 65536)
                .await
                .expect("response body");
            let body: serde_json::Value = serde_json::from_slice(&bytes).expect("response JSON");
            assert!(body.get("metadata").is_none());
            assert!(body.get("metadata-location").is_none());
            assert!(body.get("storage-credentials").is_none());
        }
    }

    #[derive(Default)]
    struct RecordingProvider(Mutex<Vec<CredentialRequest>>);

    #[async_trait]
    impl crate::CredentialProvider for RecordingProvider {
        async fn vended_credentials(
            &self,
            request: CredentialRequest,
        ) -> IcebergResult<Vec<crate::types::StorageCredential>> {
            let mut calls = self.0.lock().expect("provider log");
            calls.push(request);
            Ok(vec![crate::types::StorageCredential::gcs(
                "gs://test/table",
                format!("fixture-token-{}", calls.len()),
                "1234567890000",
            )])
        }
    }

    #[tokio::test]
    async fn credential_refresh_and_load_require_select_before_vending() {
        use arco_catalog::authz::decision::DecisionOutcome;

        let provider = Arc::new(RecordingProvider::default());
        let state = build_state().with_credentials(provider.clone());
        let table_id = seed_table(&state, "sales", "orders").await;
        let ordinary = load_response(&app(state.clone()), "", None).await;
        assert_eq!(ordinary.status(), StatusCode::OK);
        let tag = ordinary.headers()["ETag"].clone();
        let router = crate::iceberg_router(state);
        let request = |suffix, mode, tag: &HeaderValue| {
            Request::builder()
                .uri(format!("/v1/arco/namespaces/sales/tables/orders{suffix}"))
                .header("X-Tenant-Id", "acme")
                .header("X-Workspace-Id", "analytics")
                .header("X-Iceberg-Access-Delegation", mode)
                .header("If-None-Match", tag)
                .body(Body::empty())
                .expect("request")
        };
        for suffix in ["", "/credentials"] {
            let denied = crate::test_authz::call_with_grants(
                router.clone(),
                request(suffix, "vended-credentials", &tag),
                &[],
            )
            .await;
            assert_eq!(denied.status(), StatusCode::FORBIDDEN);
            assert!(provider.0.lock().expect("provider log").is_empty());
        }
        for (mode, status) in [
            ("unknown", StatusCode::NOT_MODIFIED),
            ("remote-signing", StatusCode::BAD_REQUEST),
        ] {
            let response = crate::test_authz::call_with_grants(
                router.clone(),
                request("", mode, &tag),
                &[crate::test_authz::owned(&table_id, "TABLE")],
            )
            .await;
            assert_eq!(response.status(), status, "{mode}");
            if status == StatusCode::NOT_MODIFIED {
                assert_eq!(response.headers()[ETAG], tag);
            }
            assert!(provider.0.lock().expect("provider log").is_empty());
        }
        for (suffix, conditional) in [
            ("", &tag),
            ("", &HeaderValue::from_static("*")),
            ("/credentials", &tag),
        ] {
            let allowed = crate::test_authz::call_with_grants(
                router.clone(),
                request(suffix, "unknown, vended-credentials", conditional),
                &[crate::test_authz::owned(&table_id, "TABLE")],
            )
            .await;
            assert_eq!(allowed.status(), StatusCode::OK);
            if suffix.is_empty() {
                assert!(!allowed.headers().contains_key("ETag"));
                assert_eq!(allowed.headers()["Cache-Control"], "no-store");
                let payload = table_payload(allowed).await;
                let credentials = payload.storage_credentials.expect("fresh credentials");
                let count = provider.0.lock().expect("provider log").len();
                assert_eq!(
                    credentials[0].config["gcs.oauth2.token"],
                    format!("fixture-token-{count}")
                );
            }
        }

        let calls = provider.0.lock().expect("provider log");
        assert_eq!(calls.len(), 3);
        for call in calls.iter() {
            assert_eq!(
                call.authorization_request.principal_id,
                crate::test_authz::PRINCIPAL
            );
            assert_eq!(call.authorization_request.object_id, table_id);
            assert_eq!(call.authorization_request.privilege, Privilege::Select);
            assert_eq!(call.authorization_decision.outcome, DecisionOutcome::Allow);
        }
    }

    #[tokio::test]
    async fn test_load_table_missing_is_forbidden() {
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

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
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
    async fn test_head_table_missing_is_forbidden_and_no_body() {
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

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .expect("body");
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn test_load_table_without_pointer_returns_not_found() {
        let state = build_state();
        seed_namespace_only(&state, "sales").await;
        register_table_with_format(&state, "sales", "orders", "iceberg").await;
        let router = app(state);

        for tag in [None, Some(&HeaderValue::from_static("*"))] {
            let response = load_response(&router, "", tag).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
            assert!(!response.headers().contains_key(ETAG));
            let body = axum::body::to_bytes(response.into_body(), 65536)
                .await
                .expect("body");
            let error: serde_json::Value = serde_json::from_slice(&body).expect("error");
            assert_eq!(error["error"]["type"], "NoSuchTableException");
        }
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
    async fn object_endpoints_reject_an_authenticated_principal_without_grants() {
        let mut state = build_state_with_table_crud_and_write_enabled();
        state.config.allow_namespace_crud = true;
        state.config.allow_multi_table_transactions = true;
        seed_table(&state, "sales", "orders").await;
        let router = crate::iceberg_router(state);
        let namespace = "/v1/arco/namespaces/sales";
        let tables = format!("{namespace}/tables");
        let table = format!("{tables}/orders");
        let commit = serde_json::json!({"updates": [], "requirements": []});
        let requests = [
            ("GET", "/v1/arco/namespaces".to_string(), None),
            ("GET", "/v1/arco/namespaces?parent=sales".to_string(), None),
            (
                "POST",
                "/v1/arco/namespaces".to_string(),
                Some(serde_json::json!({"namespace": ["new"], "properties": {}})),
            ),
            ("GET", namespace.to_string(), None),
            ("HEAD", namespace.to_string(), None),
            ("DELETE", namespace.to_string(), None),
            (
                "POST",
                format!("{namespace}/properties"),
                Some(serde_json::json!({"updates": {"comment": "denied"}})),
            ),
            ("GET", tables.clone(), None),
            (
                "POST",
                tables,
                Some(serde_json::json!({
                    "name": "new",
                    "schema": {"type": "struct", "schema-id": 0, "fields": []}
                })),
            ),
            ("GET", table.clone(), None),
            ("HEAD", table.clone(), None),
            ("POST", table.clone(), Some(commit)),
            ("DELETE", table.clone(), None),
            ("GET", format!("{table}/credentials"), None),
            (
                "POST",
                format!("{table}/metrics"),
                Some(serde_json::json!({"report-type": "scan-report", "metrics": {}})),
            ),
            (
                "POST",
                format!("{namespace}/register"),
                Some(serde_json::json!({
                    "name": "new", "metadata-location": "warehouse/new.metadata.json"
                })),
            ),
            (
                "POST",
                "/v1/arco/tables/rename".to_string(),
                Some(serde_json::json!({
                    "source": {"namespace": ["sales"], "name": "orders"},
                    "destination": {"namespace": ["sales"], "name": "new"}
                })),
            ),
            (
                "POST",
                "/v1/arco/transactions/commit".to_string(),
                Some(serde_json::json!({"table-changes": [{
                    "identifier": {"namespace": ["sales"], "name": "orders"},
                    "requirements": [],
                    "updates": []
                }]})),
            ),
        ];
        for (method, uri, body) in requests {
            let req = Request::builder()
                .method(method)
                .uri(&uri)
                .header("X-Tenant-Id", "acme")
                .header("X-Workspace-Id", "analytics")
                .header("Content-Type", "application/json")
                .body(body.map_or_else(Body::empty, |value| Body::from(value.to_string())))
                .expect("request");
            let response = crate::test_authz::call_with_grants(router.clone(), req, &[]).await;
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{method} {uri}");
        }
    }

    #[tokio::test]
    async fn create_table_without_create_table_grant_leaves_storage_unchanged() {
        let state = build_state_with_table_crud_enabled();
        seed_namespace_only(&state, "sales").await;
        let before = state.storage.list("").await.expect("initial storage");
        let req = Request::builder()
            .method("POST")
            .uri("/v1/arco/namespaces/sales/tables")
            .header("X-Tenant-Id", "acme")
            .header("X-Workspace-Id", "analytics")
            .header("Content-Type", "application/json")
            .body(Body::from(
                serde_json::json!({
                    "name": "denied",
                    "schema": {"type": "struct", "schema-id": 0, "fields": []}
                })
                .to_string(),
            ))
            .expect("request");

        let response = crate::test_authz::call_with_grants(
            crate::iceberg_router(state.clone()),
            req,
            &[crate::test_authz::owned("default", "CATALOG")],
        )
        .await;

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let after = state.storage.list("").await.expect("storage after denial");
        let versions = |objects: Vec<ObjectMeta>| {
            objects
                .into_iter()
                .map(|object| (object.path, object.version))
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        assert_eq!(versions(before), versions(after));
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

        let router = app(state);
        let create_resp = router
            .clone()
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

        let created_tag = &create_resp.headers()[ETAG];
        assert!(
            created_tag
                .to_str()
                .expect("ETag")
                .starts_with("W/\"arco-load-v1-all-")
        );
        let load_resp = load_response(&router, "", None).await;
        assert_eq!(load_resp.status(), StatusCode::OK);
        assert_eq!(load_resp.headers()[ETAG], created_tag);
        let conditional = load_response(&router, "", Some(created_tag)).await;
        assert_eq!(conditional.status(), StatusCode::NOT_MODIFIED);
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
    async fn test_drop_table_is_forbidden() {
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

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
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
    async fn create_table_with_vended_credentials_is_not_cacheable() {
        let provider = Arc::new(RecordingProvider::default());
        let state = build_state_with_table_crud_enabled().with_credentials(provider.clone());
        seed_namespace_only(&state, "sales").await;
        let response = app(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/arco/namespaces/sales/tables")
                    .header("X-Tenant-Id", "acme")
                    .header("X-Workspace-Id", "analytics")
                    .header("X-Iceberg-Access-Delegation", "vended-credentials")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "name": "orders",
                            "schema": {"type": "struct", "schema-id": 0, "fields": []}
                        })
                        .to_string(),
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        assert!(!response.headers().contains_key(ETAG));
        assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        let credentials = table_payload(response)
            .await
            .storage_credentials
            .expect("credentials");
        assert_eq!(credentials[0].config["gcs.oauth2.token"], "fixture-token-1");
        assert_eq!(provider.0.lock().expect("provider log").len(), 1);
    }

    #[tokio::test]
    async fn create_table_with_credentials_requires_schema_modify_before_writing() {
        struct NeverVends;

        #[async_trait]
        impl crate::CredentialProvider for NeverVends {
            async fn vended_credentials(
                &self,
                _request: CredentialRequest,
            ) -> IcebergResult<Vec<crate::types::StorageCredential>> {
                Err(IcebergError::Internal {
                    message: "provider called without MODIFY".to_string(),
                })
            }
        }

        let state =
            build_state_with_table_crud_and_write_enabled().with_credentials(Arc::new(NeverVends));
        seed_namespace_only(&state, "sales").await;
        let mut req = Request::builder()
            .method("POST")
            .uri("/v1/arco/namespaces/sales/tables")
            .header("X-Tenant-Id", "acme")
            .header("X-Workspace-Id", "analytics")
            .header("X-Iceberg-Access-Delegation", "vended-credentials")
            .header("Content-Type", "application/json")
            .body(Body::from(
                serde_json::json!({
                    "name": "denied",
                    "schema": {"type": "struct", "schema-id": 0, "fields": []}
                })
                .to_string(),
            ))
            .expect("request");
        crate::test_authz::grant(&mut req, "default.sales", "SCHEMA", Privilege::CreateTable);

        let response = crate::iceberg_router(state.clone())
            .oneshot(req)
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let storage = ScopedStorage::new(state.storage, "acme", "analytics").expect("scope");
        assert!(
            CatalogReader::new(storage)
                .get_table("sales", "denied")
                .await
                .expect("table lookup")
                .is_none()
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
    async fn test_create_table_pointer_conflict_rolls_back() {
        let storage: Arc<dyn StorageBackend> = Arc::new(TestPointerBackend::with_create_conflict());
        let config = IcebergConfig {
            allow_table_crud: true,
            allow_write: true,
            ..Default::default()
        };
        let state = IcebergState::with_config(storage, config)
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
        let storage: Arc<dyn StorageBackend> = Arc::new(TestPointerBackend::with_create_conflict());
        let config = IcebergConfig {
            allow_table_crud: true,
            allow_write: true,
            ..Default::default()
        };
        let state = IcebergState::with_config(storage, config)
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
    async fn test_report_metrics_is_forbidden_for_missing_table() {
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

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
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
