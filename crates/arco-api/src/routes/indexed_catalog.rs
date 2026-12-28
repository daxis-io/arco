//! Catalog create and get on a server bound to one indexed metastore.
//!
//! These handlers know nothing about the engine or its formats. They verify
//! the caller, load permissions and call [`IndexedCatalog`]. To add the next
//! indexed operation, add a command there and a route here.

use std::sync::Arc;

use arco_catalog::catalog_authority::{
    CatalogBody, IndexedCatalog, IndexedCatalogQueue, catalog_create_forbidden, catalog_not_found,
};
use arco_catalog::storage_allocation::CatalogStorageProvisioner;
use arco_catalog::storage_allocation::TenantIdentityProvisioner;
use arco_core::ControlPlaneScope;
use arco_core::storage::StorageBackend;
use arco_uc::{MetastorePermissionSource, permissions::CompiledPermissionSource};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;

use crate::config::{Config, IndexedCatalogConfig};
use crate::context::{RequestContext, VerifiedCaller};
use crate::error::ApiError;
use crate::server::AppState;

/// The one metastore this server serves, chosen by its configuration.
pub struct IndexedCatalogBinding {
    scope: ControlPlaneScope,
    catalog: Arc<IndexedCatalog>,
    queue: Option<Arc<IndexedCatalogQueue>>,
    pub(crate) permissions: Arc<MetastorePermissionSource>,
}

impl IndexedCatalogBinding {
    /// Opens the configured allocation. It must already be ready.
    pub async fn open(
        config: &Config,
        registry: Arc<dyn StorageBackend>,
        data: Arc<dyn StorageBackend>,
    ) -> arco_core::Result<Self> {
        let (Some(binding), Some(bucket)) = (&config.indexed_catalog, &config.storage.bucket)
        else {
            return Err(arco_core::Error::InvalidInput(
                "ARCO_INDEXED_CATALOG and a storage bucket are required".into(),
            ));
        };
        let identity = if config.indexed_tenant_identity {
            let verified = crate::context::identity_configuration(config).ok_or_else(|| {
                arco_core::Error::InvalidInput(
                    "indexed identity requires JWT issuer, claim and audience".into(),
                )
            })?;
            let root = TenantIdentityProvisioner::open_ready(
                registry.clone(),
                data.clone(),
                &binding.tenant_id,
                bucket,
            )
            .await?;
            Some((root, verified))
        } else {
            None
        };
        let permissions = Arc::new(match &identity {
            Some((root, _)) => {
                MetastorePermissionSource::for_tenant_identity(data.clone(), root.operation_id())
            }
            None => MetastorePermissionSource::new(data.clone()),
        });
        let (scope, mut catalog) =
            open_catalog(binding, bucket, registry, data, Some(&permissions)).await?;
        if let Some((root, verified)) = identity {
            let source = permissions.as_ref();
            catalog =
                Box::pin(
                    catalog.with_tenant_identity(root, verified, |scope, pin| async move {
                        source
                            .enforcing_for_request(
                                &scope,
                                &pin,
                                &arco_uc::permissions::RequestMarker::default(),
                            )
                            .await
                    }),
                )
                .await
                .map_err(|err| {
                    arco_core::Error::storage_with_source("indexed identity scope_not_ready", err)
                })?;
        }
        let catalog = Arc::new(catalog);
        let queue = if config.indexed_catalog_queue {
            let source = permissions.clone();
            Some(
                IndexedCatalogQueue::new(catalog.clone(), move || {
                    let source = source.clone();
                    let marker = Arc::new(arco_uc::permissions::RequestMarker::default());
                    move |scope, pin| {
                        let source = source.clone();
                        let marker = marker.clone();
                        async move { source.enforcing_for_request(&scope, &pin, &marker).await }
                    }
                })
                .map_err(|e| {
                    arco_core::Error::storage_with_source("open indexed publication queue", e)
                })?,
            )
        } else {
            None
        };
        Ok(Self {
            scope,
            catalog,
            queue,
            permissions,
        })
    }
}

/// Opens the allocation of `binding`, whose data is in `bucket`.
pub async fn open_catalog(
    binding: &IndexedCatalogConfig,
    bucket: &str,
    registry: Arc<dyn StorageBackend>,
    data: Arc<dyn StorageBackend>,
    permissions: Option<&MetastorePermissionSource>,
) -> arco_core::Result<(ControlPlaneScope, IndexedCatalog)> {
    let scope = ControlPlaneScope::new(
        &binding.tenant_id,
        &binding.workspace_id,
        &binding.metastore_id,
    )?;
    let owner = CatalogStorageProvisioner::new_indexed_metastore(
        registry,
        data,
        &scope,
        bucket,
        binding.operation_id,
    )?;
    if let Some(source) = permissions {
        let record = source.position_recorder(&scope).map_err(|error| {
            arco_core::Error::storage_with_source("bind the permission witness", error)
        })?;
        owner.observe_indexed_permissions(record)?;
    }
    let catalog = owner.open_indexed_catalog().await.map_err(|error| {
        arco_core::Error::storage_with_source("open the indexed metastore", error)
    })?;
    Ok((scope, catalog))
}

/// Request to create a catalog. An indexed catalog has only a name for now.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateIndexedCatalogRequest {
    name: String,
}

pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/catalogs", post(create_catalog).fallback(unavailable))
        .route("/catalogs/:name", get(get_catalog).fallback(unavailable))
}

async fn unavailable() -> ApiError {
    ApiError::not_implemented("this operation is not available on an indexed metastore yet")
}

async fn create_catalog(
    caller: VerifiedCaller,
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Json(request): Json<CreateIndexedCatalogRequest>,
) -> Result<Response, ApiError> {
    let binding = binding(&state)?;
    let answer = |error| ApiError::from(error).with_request_id(ctx.request_id.clone());
    let caller = caller
        .for_scope(&binding.scope)
        .map_err(|_| answer(catalog_create_forbidden()))?;
    let key = ctx.idempotency_key.as_deref().ok_or_else(|| {
        ApiError::bad_request("an Idempotency-Key header with a UUIDv7 is required")
            .with_request_id(ctx.request_id.clone())
    })?;
    // Both paths return only the caller's stored JSON after disclosure.
    let stored = if let Some(queue) = &binding.queue {
        queue.create_catalog(&request.name, caller, key).await
    } else {
        let permissions = &state.catalog_permissions;
        let marker = &arco_uc::permissions::RequestMarker::default();
        binding
            .catalog
            .create_catalog_pinned(&request.name, caller, key, |scope, pin| async move {
                permissions
                    .enforcing_for_request(&scope, &pin, marker)
                    .await
            })
            .await
    }
    .map_err(answer)?;
    Ok((StatusCode::CREATED, Json(stored)).into_response())
}

async fn get_catalog(
    caller: VerifiedCaller,
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
) -> Result<Json<CatalogBody>, ApiError> {
    let binding = binding(&state)?;
    let answer = |error| ApiError::from(error).with_request_id(ctx.request_id.clone());
    let caller = caller
        .for_scope(&binding.scope)
        .map_err(|_| answer(catalog_not_found(&name)))?;
    let permissions = &state.catalog_permissions;
    let marker = &arco_uc::permissions::RequestMarker::default();
    let catalog = Box::pin(binding.catalog.get_catalog_pinned(
        &name,
        &caller,
        |scope, pin| async move {
            permissions
                .enforcing_for_request(&scope, &pin, marker)
                .await
        },
    ))
    .await
    .map_err(answer)?;
    Ok(Json(catalog))
}

fn binding(state: &AppState) -> Result<&IndexedCatalogBinding, ApiError> {
    state
        .indexed_catalog
        .as_deref()
        .ok_or_else(|| ApiError::internal("the indexed metastore is not open"))
}
