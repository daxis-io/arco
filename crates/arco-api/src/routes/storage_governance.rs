//! Arco-native storage governance routes.

use std::sync::Arc;

use arco_catalog::authz::decision::{AuthzDecision, AuthzRequest, DecisionOutcome};
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::metastore::events::ManagedRootRecord;
use arco_catalog::storage_governance::managed_roots::{self, ManagedRootRevocationGuard};
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use axum::routing::put;
use axum::{Json, Router};

use crate::context::RequestContext;
use crate::error::{ApiError, ApiErrorBody, ApiResult};
use crate::server::AppState;

pub(super) fn routes() -> Router<Arc<AppState>> {
    Router::new().route(
        "/workspaces/:workspace/storage-governance/managed-roots/:root_id",
        put(create_managed_root).delete(revoke_managed_root),
    )
}

#[utoipa::path(
    put,
    path = "/api/v1/workspaces/{workspace}/storage-governance/managed-roots/{root_id}",
    tag = "Storage Governance",
    params(
        ("workspace" = String, Path, description = "Authenticated workspace ID"),
        ("root_id" = String, Path, description = "Canonical UUIDv7 managed root ID")
    ),
    responses(
        (status = 200, description = "Identical replay of the active managed root", body = Object),
        (status = 201, description = "Configured managed root registered", body = Object),
        (status = 400, description = "Invalid managed root ID", body = ApiErrorBody),
        (status = 401, description = "Missing or invalid authentication", body = ApiErrorBody),
        (status = 403, description = "Metastore MANAGE permission required", body = ApiErrorBody),
        (status = 404, description = "Workspace not found", body = ApiErrorBody),
        (status = 409, description = "Managed root conflicts with current catalog state", body = ApiErrorBody),
        (status = 503, description = "Managed root configuration or catalog state unavailable", body = ApiErrorBody)
    ),
    security(("bearerAuth" = []))
)]
pub async fn create_managed_root(
    State(state): State<Arc<AppState>>,
    Extension(ctx): Extension<RequestContext>,
    Path((workspace, root_id)): Path<(String, String)>,
) -> ApiResult<(StatusCode, Json<ManagedRootRecord>)> {
    let owner = require_storage_governance_admin(&state, &ctx, &workspace).await?;
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let (record, created) = managed_roots::create_managed_root(
        &storage,
        state.managed_delta_storage.as_ref(),
        &root_id,
        owner,
    )
    .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(record)))
}

#[utoipa::path(
    delete,
    path = "/api/v1/workspaces/{workspace}/storage-governance/managed-roots/{root_id}",
    tag = "Storage Governance",
    params(
        ("workspace" = String, Path, description = "Authenticated workspace ID"),
        ("root_id" = String, Path, description = "Canonical UUIDv7 managed root ID")
    ),
    responses(
        (status = 200, description = "Revoked managed root record or identical replay", body = Object),
        (status = 400, description = "Invalid managed root ID", body = ApiErrorBody),
        (status = 401, description = "Missing or invalid authentication", body = ApiErrorBody),
        (status = 403, description = "Metastore MANAGE permission required", body = ApiErrorBody),
        (status = 404, description = "Managed root or workspace not found", body = ApiErrorBody),
        (status = 409, description = "Accepted publication still draining or catalog state changed", body = ApiErrorBody),
        (status = 503, description = "Publication drain or catalog state temporarily unavailable", body = ApiErrorBody)
    ),
    security(("bearerAuth" = []))
)]
pub async fn revoke_managed_root(
    State(state): State<Arc<AppState>>,
    Extension(ctx): Extension<RequestContext>,
    Path((workspace, root_id)): Path<(String, String)>,
) -> ApiResult<Json<ManagedRootRecord>> {
    require_storage_governance_admin(&state, &ctx, &workspace).await?;
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let guard = state
        .worker_pull_pilot()
        .map(|pilot| -> &dyn ManagedRootRevocationGuard { pilot });
    let root = managed_roots::revoke_managed_root(&storage, &root_id, guard).await?;
    Ok(Json(root))
}

async fn require_storage_governance_admin<'a>(
    state: &AppState,
    ctx: &'a RequestContext,
    workspace: &str,
) -> ApiResult<&'a str> {
    if workspace != ctx.workspace {
        return Err(ApiError::not_found("workspace not found"));
    }
    let denied = || ApiError::forbidden("storage_governance_denied");
    let principal = ctx
        .user_id
        .as_deref()
        .filter(|principal| !principal.is_empty())
        .ok_or_else(denied)?;
    let source = &state.catalog_permissions;
    let permissions = source
        .compiled_permissions(&ctx.tenant, &ctx.workspace)
        .await
        .map_err(|error| {
            tracing::warn!(
                internal_error = %error,
                request_id = %ctx.request_id,
                "storage governance permissions unavailable"
            );
            denied()
        })?;
    let identity_required = source.requires_tenant_identity_cut(&ctx.tenant, &ctx.workspace);
    // Workspace-scoped catalogs use the workspace ID as their metastore ID.
    let request = AuthzRequest::new(principal, &ctx.workspace, "METASTORE", Privilege::Manage)
        .with_request_id(&ctx.request_id);
    if !permissions.admits_tenant_identity_cut(&ctx.tenant, identity_required)
        || AuthzDecision::evaluate(&request, &permissions).outcome != DecisionOutcome::Allow
    {
        return Err(denied());
    }

    Ok(principal)
}
