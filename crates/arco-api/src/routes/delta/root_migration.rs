//! Operator-only migration of Delta coordinator state written before root binding.
//!
//! `POST /internal/delta/tables/{table_id}/root-migration` is mounted with the
//! control-store operator routes, so it exists only when
//! `ARCO_CONTROL_STORE_OPERATOR_ENDPOINTS` is enabled outside a public posture,
//! and every call needs the operator group named by
//! `ARCO_CONTROL_STORE_OPERATOR_GROUP`. The route resolves the table's root
//! exactly as native stage and commit do, so it can bind no other root. It
//! verifies the committed history and, with `apply`, binds the coordinator to
//! that root. An apply records a control-store mutation audit event before its
//! first write and another, naming what changed or that it failed, when it
//! returns, so every apply that may have written leaves a record. The operator
//! procedure is `docs/runbooks/delta-coordinator-root-migration.md`.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::header::CACHE_CONTROL;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use chrono::Utc;
use serde::Deserialize;
use uuid::Uuid;

use arco_core::DeltaPaths;
use arco_delta::coordinator::{
    InflightResolution, RootMigrationOptions, RootMigrationOutcome, RootMigrationReport,
};

use crate::context::RequestContext;
use crate::error::ApiError;
use crate::routes::catalog_authority;
use crate::routes::control_store::authorize_operator;
use crate::server::AppState;

/// Audit resource of the route. Mutation records append the table id and the
/// changes the call made.
const RESOURCE: &str = "delta/root-migration";
const OWNER_ROOT_MISMATCH: &str = "delta_root_migration_owner_root_mismatch";
const MAX_REQUEST_BYTES: usize = 4096;

/// Returns the operator-only Delta root migration route, mounted under `/internal`.
pub(in crate::routes) fn routes() -> Router<Arc<AppState>> {
    Router::new().route(
        "/delta/tables/:table_id/root-migration",
        post(migrate_root).layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES)),
    )
}

/// One migration call. An empty body or `{}` is a dry run.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RootMigrationRequest {
    apply: bool,
    relocate_legacy_logs: bool,
    abandon_unrecoverable_inflight: bool,
}

async fn migrate_root(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(table_id): Path<String>,
    body: Bytes,
) -> Result<impl IntoResponse, ApiError> {
    // Authority comes first, so a caller without it learns nothing about the target.
    authorize_operator(&state, &ctx, RESOURCE)?;
    let table_id =
        Uuid::parse_str(&table_id).map_err(|_| ApiError::bad_request("table_id must be a UUID"))?;
    let request = if body.is_empty() {
        RootMigrationRequest::default()
    } else {
        serde_json::from_slice::<RootMigrationRequest>(&body)
            .map_err(|_| ApiError::bad_request("invalid root migration request"))?
    };
    catalog_authority::reject_table_commit_for_control_v1(&state, &ctx)?;
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let owner = super::owner_api(&state, &ctx, &storage, table_id).await?;
    // The production activation check (ADR-045 section 14.3): an applying
    // migration writes coordinator state, so it needs write capability before
    // any durable effect; a dry run needs only read capability. An applying
    // migration can also recover a native client commit left in flight, and
    // after the scope's marker that commit's receipt records the in-flight's
    // own request fingerprint, under the permit the write check issues.
    let permit = if request.apply {
        arco_catalog::authz::formats::new_format_permit_if_active(&storage)
            .await
            .map_err(ApiError::from)?
    } else {
        None
    };
    let authority = catalog_authority::resolve_read(&state, &ctx).await?;
    let table = super::resolve_delta_table(&authority, table_id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("table not found: {table_id}")))?;
    let mut bound = super::bind_delta_table(&state, &ctx, storage, &table, table_id).await?;
    if let Some(permit) = &permit {
        bound.coordinator = bound.coordinator.with_new_format_permit(permit)?;
    }
    // Event-stream and Usage owners always commit at `tables/{table_id}` in
    // catalog storage, and a bound root never changes, so binding any other
    // root would lock the owner out of its table.
    if owner.is_some()
        && (bound.paths != DeltaPaths::legacy(table_id) || bound.analytical_location.is_some())
    {
        return Err(ApiError::conflict(OWNER_ROOT_MISMATCH));
    }

    let options = RootMigrationOptions {
        apply: request.apply,
        relocate_legacy_logs: request.relocate_legacy_logs,
        abandon_unrecoverable_inflight: request.abandon_unrecoverable_inflight,
    };
    let resource = format!("{RESOURCE}:{table_id}");
    // Recorded before the first write starts, so a call that the platform cuts
    // off, or that fails part-way, still leaves a record that it may have
    // written. The outcome record follows when the call returns.
    let announce_apply = || {
        crate::audit::emit_control_store_mutation(&state, &ctx, &format!("{resource}:apply"));
    };
    match bound
        .coordinator
        .migrate_unbound_root_with_hook(options, Utc::now(), announce_apply)
        .await
    {
        Ok(report) => {
            if let Some(changes) = applied_changes(&report) {
                crate::audit::emit_control_store_mutation(
                    &state,
                    &ctx,
                    &format!("{resource}:{changes}"),
                );
            }
            tracing::info!(
                request_id = %ctx.request_id,
                %table_id,
                apply = options.apply,
                outcome = ?report.outcome,
                latest_version = report.latest_version,
                finalized_version = report.finalized_version,
                verified_versions = report.verified_versions,
                relocated_versions = report.relocated_versions,
                "Delta coordinator root migration"
            );
            Ok(([(CACHE_CONTROL, "no-store")], Json(report)))
        }
        Err(failure) => {
            if failure.wrote {
                crate::audit::emit_control_store_mutation(
                    &state,
                    &ctx,
                    &format!("{resource}:failed"),
                );
            }
            tracing::warn!(
                request_id = %ctx.request_id,
                %table_id,
                apply = options.apply,
                wrote = failure.wrote,
                "Delta coordinator root migration stopped"
            );
            Err(failure.error.into())
        }
    }
}

/// Names what an applied migration changed, in the order it changed it, or
/// `None` when the call wrote nothing.
fn applied_changes(report: &RootMigrationReport) -> Option<String> {
    let mut changes = Vec::new();
    match report.outcome {
        RootMigrationOutcome::Bound => {
            if report.relocated_versions > 0 {
                changes.push("relocate");
            }
            changes.push("bind");
        }
        RootMigrationOutcome::Recovered => {}
        RootMigrationOutcome::NotRequired
        | RootMigrationOutcome::AlreadyBound
        | RootMigrationOutcome::Ready => return None,
    }
    match report.inflight.as_ref().map(|inflight| inflight.resolution) {
        Some(InflightResolution::Finalize) => changes.push("finalize"),
        Some(InflightResolution::Abandon) => changes.push("abandon"),
        Some(InflightResolution::Live) | None => {}
    }
    Some(changes.join(":"))
}
