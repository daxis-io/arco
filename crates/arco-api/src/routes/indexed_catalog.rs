//! Catalog create and get on a server bound to one indexed metastore.
//!
//! These handlers know nothing about the engine or its formats. They verify
//! the caller, load permissions and call [`IndexedCatalog`]. To add the next
//! indexed operation, add a command there and a route here.

use std::sync::Arc;

use arco_catalog::Catalog;
use arco_catalog::catalog_authority::{
    IndexedCatalog, catalog_create_forbidden, catalog_not_found,
};
use arco_catalog::storage_allocation::{CatalogStorageProvisioner, TokenKeys};
use arco_core::ControlPlaneScope;
use arco_core::storage::StorageBackend;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;

use super::catalogs::{CatalogResponse, format_timestamp};
use crate::config::Config;
use crate::context::{RequestContext, VerifiedCaller};
use crate::error::ApiError;
use crate::server::AppState;

/// The one metastore this server serves, chosen by its configuration.
pub struct IndexedCatalogBinding {
    scope: ControlPlaneScope,
    catalog: IndexedCatalog,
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
        let scope = ControlPlaneScope::new(
            &binding.tenant_id,
            &binding.workspace_id,
            &binding.metastore_id,
        )?;
        let token_keys = config
            .indexed_catalog_token_keys
            .as_ref()
            .map(|keys| parse_token_keys(keys.expose_str()))
            .transpose()?;
        let catalog = CatalogStorageProvisioner::new_indexed_metastore(
            registry,
            data,
            &scope,
            bucket.as_str(),
            binding.operation_id,
        )?
        .open_indexed_catalog(token_keys)
        .await
        .map_err(|error| {
            arco_core::Error::storage_with_source("open the indexed metastore", error)
        })?;
        Ok(Self { scope, catalog })
    }
}

/// The error never contains any part of the value.
fn parse_token_keys(encoded: &str) -> arco_core::Result<TokenKeys> {
    let mut keys = encoded.split(',').map(|key| STANDARD.decode(key.trim()));
    let current = keys.next().and_then(Result::ok);
    let previous = keys.collect::<Result<Vec<_>, _>>().ok();
    current
        .zip(previous)
        .and_then(|(current, previous)| TokenKeys::new(current, previous).ok())
        .ok_or_else(|| {
            arco_core::Error::InvalidInput(
                "ARCO_INDEXED_CATALOG_TOKEN_KEYS must be one to four base64 keys of at least \
                 32 bytes, separated by commas"
                    .into(),
            )
        })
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
) -> Result<(StatusCode, Json<CatalogResponse>), ApiError> {
    let binding = binding(&state)?;
    let answer = |error| ApiError::from(error).with_request_id(ctx.request_id.clone());
    let caller = caller
        .for_scope(&binding.scope)
        .map_err(|_| answer(catalog_create_forbidden()))?;
    let key = ctx.idempotency_key.as_deref().ok_or_else(|| {
        ApiError::bad_request("an Idempotency-Key header with a UUIDv7 is required")
            .with_request_id(ctx.request_id.clone())
    })?;
    let permissions = &state.catalog_permissions;
    let catalog = binding
        .catalog
        .create_catalog(&request.name, caller, key, |scope| async move {
            permissions.enforcing_authorizer(&scope).await
        })
        .await
        .map_err(answer)?;
    Ok((StatusCode::CREATED, Json(response(catalog))))
}

async fn get_catalog(
    caller: VerifiedCaller,
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
) -> Result<Json<CatalogResponse>, ApiError> {
    let binding = binding(&state)?;
    let answer = |error| ApiError::from(error).with_request_id(ctx.request_id.clone());
    let caller = caller
        .for_scope(&binding.scope)
        .map_err(|_| answer(catalog_not_found(&name)))?;
    let permissions = &state.catalog_permissions;
    let catalog = binding
        .catalog
        .get_catalog(&name, &caller, |scope| async move {
            permissions.enforcing_authorizer(&scope).await
        })
        .await
        .map_err(answer)?;
    Ok(Json(response(catalog)))
}

fn binding(state: &AppState) -> Result<&IndexedCatalogBinding, ApiError> {
    state
        .indexed_catalog
        .as_deref()
        .ok_or_else(|| ApiError::internal("the indexed metastore is not open"))
}

fn response(catalog: Catalog) -> CatalogResponse {
    CatalogResponse {
        id: catalog.id,
        name: catalog.name,
        description: catalog.description,
        created_at: format_timestamp(catalog.created_at),
        updated_at: format_timestamp(catalog.updated_at),
    }
}
