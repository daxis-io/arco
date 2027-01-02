//! Catalog routes for the Unity Catalog facade.
//!
//! These handlers expose UC-shaped catalog operations over Arco's authoritative
//! catalog ledger and manifest-published snapshot path.

#![allow(clippy::option_option)]

use arco_catalog::CatalogError;
use arco_catalog::writer::CatalogPatch;
use axum::Json;
use axum::Router;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::catalog_access::{CatalogAccess, ObjectPath};
use crate::context::UnityCatalogRequestContext;
use crate::error::{UnityCatalogError, UnityCatalogErrorResponse, UnityCatalogResult};
use crate::routes::{common, preview};
use crate::state::UnityCatalogState;

/// Catalog route group.
pub fn routes() -> Router<UnityCatalogState> {
    Router::new()
        .route("/catalogs", post(post_catalogs).get(get_catalogs))
        .route(
            "/catalogs/:name",
            get(get_catalog)
                .patch(update_catalog)
                .delete(delete_catalog),
        )
}

#[derive(Debug, Clone, Default, Deserialize, utoipa::ToSchema)]
#[serde(default)]
pub(crate) struct ListCatalogsQuery {
    page_token: Option<String>,
    max_results: Option<i32>,
    #[serde(flatten)]
    extra: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub(crate) struct CreateCatalogPayload {
    name: Option<String>,
    comment: Option<String>,
    properties: Option<BTreeMap<String, String>>,
    storage_root: Option<String>,
    #[serde(flatten)]
    extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Default, Deserialize, utoipa::ToSchema)]
#[serde(default)]
pub(crate) struct DeleteCatalogQuery {
    force: Option<bool>,
    #[serde(flatten)]
    extra: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
#[schema(title = "CreateCatalogRequestBody")]
pub(crate) struct CreateCatalogRequestBody {
    name: String,
    comment: Option<String>,
    properties: Option<BTreeMap<String, String>>,
    storage_root: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub(crate) struct UpdateCatalogPayload {
    #[serde(default, deserialize_with = "common::deserialize_nullable_patch_field")]
    comment: Option<Option<String>>,
    #[serde(default, deserialize_with = "common::deserialize_nullable_patch_field")]
    properties: Option<Option<BTreeMap<String, String>>>,
    new_name: Option<String>,
    #[serde(default, deserialize_with = "common::deserialize_nullable_patch_field")]
    storage_root: Option<Option<String>>,
    #[serde(flatten)]
    extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
#[schema(title = "UpdateCatalogRequestBody")]
pub(crate) struct UpdateCatalogRequestBody {
    comment: Option<String>,
    properties: Option<BTreeMap<String, String>>,
    new_name: Option<String>,
    storage_root: Option<String>,
}

/// Response payload for a catalog object.
#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub(crate) struct CatalogInfo {
    name: String,
    comment: Option<String>,
    properties: Option<BTreeMap<String, String>>,
    storage_root: Option<String>,
}

/// Response payload for listing catalogs.
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub(crate) struct ListCatalogsResponse {
    catalogs: Vec<CatalogInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

fn catalog_info(catalog: arco_catalog::writer::Catalog) -> CatalogInfo {
    CatalogInfo {
        name: catalog.name,
        comment: catalog.description,
        properties: catalog.properties,
        storage_root: catalog.storage_root,
    }
}

const fn has_details(catalog: &arco_catalog::writer::Catalog) -> bool {
    catalog.properties.is_some() || catalog.storage_root.is_some()
}

/// The catalog as this caller may read it.
fn visible_catalog_info(
    view: &common::DetailView,
    catalog: arco_catalog::writer::Catalog,
) -> CatalogInfo {
    let path = ObjectPath::catalog(&catalog.name, Some(catalog.id.clone()));
    let shown = view.shows(&CatalogAccess::manage_catalog(&path));
    let mut info = catalog_info(catalog);
    if !shown {
        info.properties = None;
        info.storage_root = None;
    }
    info
}

/// The answer to a retry of a finished create, update or rename of the catalog.
fn completed_catalog(
    view: &common::DetailView,
    catalog: arco_catalog::writer::Catalog,
) -> Response {
    let path = ObjectPath::catalog(&catalog.name, Some(catalog.id.clone()));
    let visible = view
        .visibility()
        .is_some_and(|view| view.catalog_visible(&path));
    common::completed_response(visible.then(|| visible_catalog_info(view, catalog)))
}

fn validate_storage_root(value: Option<String>) -> UnityCatalogResult<Option<String>> {
    value
        .map(|storage_root| preview::require_non_empty_string(Some(storage_root), "storage_root"))
        .transpose()
}

fn validate_storage_root_patch(
    value: Option<Option<String>>,
) -> UnityCatalogResult<Option<Option<String>>> {
    value
        .map(|storage_root| {
            storage_root
                .map(|storage_root| {
                    preview::require_non_empty_string(Some(storage_root), "storage_root")
                })
                .transpose()
        })
        .transpose()
}

fn reject_unknown_catalog_patch_fields(extra: &BTreeMap<String, Value>) -> UnityCatalogResult<()> {
    if extra.is_empty() {
        return Ok(());
    }

    let fields = extra.keys().cloned().collect::<Vec<_>>().join(", ");
    Err(UnityCatalogError::BadRequest {
        message: format!("unexpected fields in catalog patch: {fields}"),
    })
}

fn map_delete_catalog_error(err: CatalogError) -> UnityCatalogError {
    match err {
        CatalogError::Validation { message } if message.contains("cannot delete") => {
            UnityCatalogError::Conflict { message }
        }
        other => common::map_catalog_error(other),
    }
}

/// Lists catalogs.
///
/// # Errors
///
/// Returns [`UnityCatalogError`] when request validation fails or storage access fails.
#[utoipa::path(
    get,
    path = "/catalogs",
    tag = "Catalogs",
    params(
        ("page_token" = Option<String>, Query, description = "Opaque pagination token to go to next page based on previous query."),
        ("max_results" = Option<i32>, Query, description = "Maximum number of catalogs to return.")
    ),
    responses(
        (status = 200, description = "The catalog list was successfully retrieved.", body = ListCatalogsResponse),
        (status = 400, description = "Bad request.", body = UnityCatalogErrorResponse),
        (status = 401, description = "Unauthorized.", body = UnityCatalogErrorResponse),
        (status = 403, description = "Forbidden.", body = UnityCatalogErrorResponse),
        (status = 500, description = "Internal server error.", body = UnityCatalogErrorResponse),
    )
)]
pub(crate) async fn get_catalogs(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    query: Query<ListCatalogsQuery>,
) -> UnityCatalogResult<Json<ListCatalogsResponse>> {
    let Query(query) = query;
    let _ = &query.extra;
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        page_token_present = query.page_token.is_some(),
        max_results = ?query.max_results,
        "unity catalog list catalogs from authoritative catalog state"
    );

    if !common::uses_control_v1_catalog_authority(&state, &ctx) {
        preview::validate_legacy_page_token(query.page_token.as_deref())?;
    }

    let pagination = preview::catalog_list_request(
        query.page_token,
        query.max_results,
        preview::DEFAULT_PAGE_SIZE,
        1000,
    )?;

    let (catalogs, next_page_token) =
        match common::authoritative_catalog_reader(&state, &ctx).await? {
            Some(reader) => {
                let page = reader
                    .list_catalogs_page(pagination)
                    .await
                    .map_err(common::map_catalog_error)?;
                let next = page.next_page_token().map(str::to_string);
                let catalogs = page.into_items();
                let needed = catalogs.iter().any(has_details);
                let view = common::DetailView::resolve(&state, &ctx, needed).await?;
                (
                    catalogs
                        .into_iter()
                        .map(|catalog| visible_catalog_info(&view, catalog))
                        .collect::<Vec<_>>(),
                    next,
                )
            }
            None => (Vec::new(), None),
        };
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalogs = catalogs.len(),
        next_page_token_present = next_page_token.is_some(),
        "unity catalog listed catalogs from authoritative catalog state"
    );

    Ok(Json(ListCatalogsResponse {
        catalogs,
        next_page_token,
    }))
}

/// Creates a catalog.
///
/// # Errors
///
/// Returns [`UnityCatalogError`] when request validation fails, the catalog exists, or
/// storage access fails.
#[utoipa::path(
    post,
    path = "/catalogs",
    tag = "Catalogs",
    request_body = CreateCatalogRequestBody,
    responses(
        (status = 200, description = "The new catalog was successfully created.", body = CatalogInfo),
        (status = 400, description = "Bad request.", body = UnityCatalogErrorResponse),
        (status = 401, description = "Unauthorized.", body = UnityCatalogErrorResponse),
        (status = 403, description = "Forbidden.", body = UnityCatalogErrorResponse),
        (status = 409, description = "Conflict.", body = UnityCatalogErrorResponse),
        (status = 500, description = "Internal server error.", body = UnityCatalogErrorResponse),
    )
)]
pub(crate) async fn post_catalogs(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    payload: Json<CreateCatalogPayload>,
) -> UnityCatalogResult<Response> {
    let Json(payload) = payload;
    let _ = payload.extra;

    let name = preview::require_identifier(payload.name, "name")?;
    let storage_root = validate_storage_root(payload.storage_root)?;
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalog_name = %name,
        "unity catalog create catalog on authoritative catalog state"
    );

    if let Some(changes) = common::completed_changes(&state, &ctx).await?
        && let Some(catalog) = changes
            .create_catalog_with_metadata(
                &name,
                payload.comment.as_deref(),
                payload.properties.clone(),
                storage_root.as_deref(),
                common::writer_options(&state, &ctx),
            )
            .await
            .map_err(common::map_catalog_error)?
        && let Some(view) = common::completed_change_view(&state, &ctx).await?
    {
        return Ok(completed_catalog(&view, catalog));
    }
    common::require_catalog_access(
        &state,
        &ctx,
        &CatalogAccess::create_catalog().with_storage_root(storage_root.is_some()),
        "create_catalog_denied",
    )
    .await?;
    let authority = common::catalog_authority(&state, &ctx).await?;
    let catalog = authority
        .create_catalog_with_metadata(
            &name,
            payload.comment.as_deref(),
            payload.properties,
            storage_root.as_deref(),
            common::with_receipt_access(&state, &ctx, common::writer_options(&state, &ctx)).await,
        )
        .await
        .map_err(common::map_catalog_error)?;

    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalog_name = %name,
        "unity catalog created catalog on authoritative catalog state"
    );
    Ok(Json(catalog_info(catalog)).into_response())
}

/// Gets a catalog by name.
#[utoipa::path(
    get,
    path = "/catalogs/{name}",
    tag = "Catalogs",
    params(
        ("name" = String, Path, description = "Catalog name"),
    ),
    responses(
        (status = 200, description = "The catalog was successfully retrieved.", body = CatalogInfo),
        (status = 400, description = "Bad request.", body = UnityCatalogErrorResponse),
        (status = 401, description = "Unauthorized.", body = UnityCatalogErrorResponse),
        (status = 403, description = "Forbidden.", body = UnityCatalogErrorResponse),
        (status = 404, description = "Not found.", body = UnityCatalogErrorResponse),
        (status = 500, description = "Internal server error.", body = UnityCatalogErrorResponse),
    )
)]
pub(crate) async fn get_catalog(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Path(name): Path<String>,
) -> UnityCatalogResult<Json<CatalogInfo>> {
    let name = preview::require_identifier(Some(name), "name")?;
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalog_name = %name,
        "unity catalog get catalog from authoritative catalog state"
    );

    let reader = common::authoritative_catalog_reader(&state, &ctx)
        .await?
        .ok_or_else(|| UnityCatalogError::NotFound {
            message: format!("catalog not found: {name}"),
        })?;
    let catalog = reader
        .get_catalog(&name)
        .await
        .map_err(common::map_catalog_error)?
        .ok_or_else(|| UnityCatalogError::NotFound {
            message: format!("catalog not found: {name}"),
        })?;
    let view = common::DetailView::resolve(&state, &ctx, has_details(&catalog)).await?;
    Ok(Json(visible_catalog_info(&view, catalog)))
}

/// Updates a catalog.
#[utoipa::path(
    patch,
    path = "/catalogs/{name}",
    tag = "Catalogs",
    params(
        ("name" = String, Path, description = "Catalog name"),
    ),
    request_body = UpdateCatalogRequestBody,
    responses(
        (status = 200, description = "The catalog was successfully updated.", body = CatalogInfo),
        (status = 400, description = "Bad request.", body = UnityCatalogErrorResponse),
        (status = 401, description = "Unauthorized.", body = UnityCatalogErrorResponse),
        (status = 403, description = "Forbidden.", body = UnityCatalogErrorResponse),
        (status = 404, description = "Not found.", body = UnityCatalogErrorResponse),
        (status = 409, description = "Conflict.", body = UnityCatalogErrorResponse),
        (status = 500, description = "Internal server error.", body = UnityCatalogErrorResponse),
    )
)]
pub(crate) async fn update_catalog(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Path(name): Path<String>,
    payload: Json<UpdateCatalogPayload>,
) -> UnityCatalogResult<Response> {
    let name = preview::require_identifier(Some(name), "name")?;
    let Json(payload) = payload;
    reject_unknown_catalog_patch_fields(&payload.extra)?;
    let new_name = payload
        .new_name
        .map(|new_name| preview::require_identifier(Some(new_name), "new_name"))
        .transpose()?;
    let storage_root = validate_storage_root_patch(payload.storage_root)?;

    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalog_name = %name,
        "unity catalog update catalog on authoritative catalog state"
    );

    let renames = new_name.as_ref().is_some_and(|new| *new != name);
    let sets_storage_root = storage_root.is_some();
    let update = CatalogPatch {
        description: payload.comment,
        new_name,
        properties: payload.properties,
        storage_root,
    };
    if let Some(changes) = common::completed_changes(&state, &ctx).await?
        && let Some(catalog) = changes
            .patch_catalog(&name, update.clone(), common::writer_options(&state, &ctx))
            .await
            .map_err(common::map_catalog_error)?
        && let Some(view) = common::completed_change_view(&state, &ctx).await?
    {
        return Ok(completed_catalog(&view, catalog));
    }

    let path = common::resolve_path(&state, &ctx, &name, None, "update_catalog_denied").await?;
    let access = if renames {
        CatalogAccess::rename_catalog(&path)
    } else {
        CatalogAccess::manage_catalog(&path)
    };
    common::require_catalog_access(
        &state,
        &ctx,
        &access.with_storage_root(sets_storage_root),
        "update_catalog_denied",
    )
    .await?;
    let authority = common::catalog_authority(&state, &ctx).await?;
    let catalog = authority
        .patch_catalog(
            &name,
            update,
            common::with_receipt_access(
                &state,
                &ctx,
                common::writer_options(&state, &ctx).with_expected_path(path),
            )
            .await,
        )
        .await
        .map_err(common::map_catalog_error)?;
    Ok(Json(catalog_info(catalog)).into_response())
}

/// Deletes a catalog.
#[utoipa::path(
    delete,
    path = "/catalogs/{name}",
    tag = "Catalogs",
    params(
        ("name" = String, Path, description = "Catalog name"),
        ("force" = Option<bool>, Query, description = "Force deletion even if the catalog is not empty."),
    ),
    responses(
        (status = 200, description = "The catalog was successfully deleted."),
        (status = 400, description = "Bad request.", body = UnityCatalogErrorResponse),
        (status = 401, description = "Unauthorized.", body = UnityCatalogErrorResponse),
        (status = 403, description = "Forbidden.", body = UnityCatalogErrorResponse),
        (status = 404, description = "Not found.", body = UnityCatalogErrorResponse),
        (status = 409, description = "Conflict.", body = UnityCatalogErrorResponse),
        (status = 500, description = "Internal server error.", body = UnityCatalogErrorResponse),
    )
)]
pub(crate) async fn delete_catalog(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Path(name): Path<String>,
    query: Query<DeleteCatalogQuery>,
) -> UnityCatalogResult<(StatusCode, Json<Value>)> {
    let name = preview::require_identifier(Some(name), "name")?;
    let Query(query) = query;
    let _ = query.extra;
    let force = query.force.unwrap_or(false);
    tracing::debug!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        request_id = %ctx.request_id,
        catalog_name = %name,
        force,
        "unity catalog delete catalog from authoritative catalog state"
    );

    if let Some(changes) = common::completed_changes(&state, &ctx).await?
        && let Some(dropped) = changes
            .dropped_catalog(&name, force, common::writer_options(&state, &ctx))
            .await
            .map_err(common::map_catalog_error)?
        && let Some(view) = common::completed_change_view(&state, &ctx).await?
        && view.shows(&CatalogAccess::manage_catalog(&dropped))
    {
        return Ok((StatusCode::OK, Json(json!({}))));
    }
    let path = common::resolve_path(&state, &ctx, &name, None, "delete_catalog_denied").await?;
    common::require_catalog_access(
        &state,
        &ctx,
        &CatalogAccess::manage_catalog(&path),
        "delete_catalog_denied",
    )
    .await?;
    let authority = common::catalog_authority(&state, &ctx).await?;
    // The commit itself refuses a catalog with children. A check here would answer
    // a retry, whose first attempt removed the catalog, before its receipt does.
    authority
        .delete_catalog(
            &name,
            force,
            common::with_receipt_access(
                &state,
                &ctx,
                common::writer_options(&state, &ctx).with_expected_path(path),
            )
            .await,
        )
        .await
        .map_err(map_delete_catalog_error)?;
    Ok((StatusCode::OK, Json(json!({}))))
}
