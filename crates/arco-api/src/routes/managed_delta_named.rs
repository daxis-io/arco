//! Named managed Delta allocation:
//! `POST /api/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/managed-delta/ensure`.
//!
//! The caller names a qualified target and supplies an operation key and a
//! provisioning fingerprint. Arco derives the owner from the trusted principal,
//! selects the table UUID and the location under the approved managed root, and
//! records the allocation in the catalog.
//!
//! The supported allocation profile is the v1 fixed shape: non-null `id` and
//! `amount` BIGINT columns, the same profile the placement schema digest covers.
//! The request carries no column, location, format, or owner fields, so any other
//! shape is refused as an unknown field before any effect.
//!
//! The receipt is a catalog-visible allocation only. It does not publish an
//! initial Delta commit, register the table as a securable, or grant the creator
//! read or commit rights.

use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path, State};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use serde::Deserialize;
use uuid::Uuid;

use arco_catalog::managed_delta::{self, ManagedDeltaAllocation};
use arco_uc::catalog_access::CatalogAccess;

use crate::context::RequestContext;
use crate::error::{ApiError, ApiErrorBody};
use crate::routes::{catalog_authority, catalog_authz};
use crate::server::AppState;

/// Operation name carried by this route's admission refusals.
const OPERATION: &str = "managed_delta_create_table";

/// Creates the named managed Delta allocation route.
pub fn routes() -> Router<Arc<AppState>> {
    Router::new().route(
        "/catalogs/:catalog/schemas/:schema/tables/:table/managed-delta/ensure",
        post(ensure_named_managed_delta).layer(DefaultBodyLimit::max(4096)),
    )
}

/// Allocation intent for a named target. The owner and every table shape are
/// derived by Arco, so they are not accepted here.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NamedManagedDeltaEnsureRequest {
    /// Caller operation `UUIDv7`, reused for an identical retry.
    operation_id: Uuid,
    /// Stable caller fingerprint for the provisioning intent.
    provisioning_fingerprint: String,
}

/// Allocates, or replays, a managed Delta table under a caller-named target.
///
/// Order of effects: the control/v1 refusal, the configured root, CREATE
/// admission on the qualified schema, target and intent validation, the format
/// gate, and only then the catalog authority, which opens the writer. The
/// receipt is exposed only after admission is rechecked.
#[utoipa::path(
    post,
    path = "/api/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/managed-delta/ensure",
    tag = "Delta",
    params(
        ("catalog" = String, Path, description = "Catalog name"),
        ("schema" = String, Path, description = "Schema name"),
        ("table" = String, Path, description = "Table name to allocate"),
    ),
    request_body(content = Object, description = "UUIDv7 operation_id and provisioning_fingerprint; no owner, location, columns, or format"),
    responses(
        (status = 200, description = "Allocated managed Delta table or identical replay"),
        (status = 400, description = "Invalid allocation intent or target name", body = ApiErrorBody),
        (status = 401, description = "Missing or invalid authentication", body = ApiErrorBody),
        (status = 403, description = "Create-table privilege or managed root denied", body = ApiErrorBody),
        (status = 409, description = "Intent, table incarnation, or idempotency conflict", body = ApiErrorBody),
        (status = 503, description = "Approved analytical storage or governance unavailable", body = ApiErrorBody),
    ),
    security(("bearerAuth" = []))
)]
pub(crate) async fn ensure_named_managed_delta(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path((catalog, schema, table)): Path<(String, String, String)>,
    Json(request): Json<NamedManagedDeltaEnsureRequest>,
) -> Result<impl IntoResponse, ApiError> {
    catalog_authority::reject_table_commit_for_control_v1(&state, &ctx)?;
    let root = state.managed_delta_storage.as_ref().ok_or_else(|| {
        ApiError::from_status_and_message(503, "managed_delta_storage_unavailable")
    })?;
    // Same USE_CATALOG, USE_SCHEMA, and CREATE_TABLE admission as native table create.
    let access = CatalogAccess::create_table(&catalog, &schema);
    catalog_authz::require(&state, &ctx, &access, OPERATION).await?;
    // The owner is the admitted principal, never a body field.
    let owner = ctx
        .user_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| ApiError::forbidden(format!("{OPERATION}:unauthenticated_principal")))?;
    let allocation = ManagedDeltaAllocation {
        operation_id: request.operation_id,
        owner: owner.to_string(),
        provisioning_fingerprint: request.provisioning_fingerprint,
    };
    managed_delta::validate_named_allocation(&catalog, &schema, &table, &allocation)?;
    catalog_authority::require_format_writes(&state, &ctx).await?;
    let authority = catalog_authority::resolve(&state, &ctx).await?;
    let placement = authority
        .allocate_named_managed_delta(
            &catalog,
            &schema,
            &table,
            root,
            &allocation,
            crate::context::catalog_write_options(&state, &ctx)
                .with_actor(owner)
                .with_request_id(&ctx.request_id),
        )
        .await?;
    // A replay or fresh receipt is exposed only while the caller still holds CREATE_TABLE.
    catalog_authz::require(&state, &ctx, &access, OPERATION).await?;
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({
            "id": placement.table_id,
            "catalog": catalog,
            "schema": schema,
            "table": table,
            "location": placement.location,
            "table_type": "MANAGED",
            "format": "delta",
            "schema_digest": placement.schema_digest,
            "properties": {
                "table_type": "MANAGED",
                "format": "delta",
                "owner": placement.allocation.owner,
                "schema_digest": placement.schema_digest,
                "provisioning_fingerprint": placement.allocation.provisioning_fingerprint
            }
        })),
    ))
}
