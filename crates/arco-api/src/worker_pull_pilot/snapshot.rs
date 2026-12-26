//! Admission and worker reads for one pre-pinned managed Delta snapshot.

use std::sync::Arc;

use arco_catalog::managed_delta_snapshot::{R2ReaderHoldProfile, reader_hold_for_disclosure};
use arco_core::ScopedStorage;
use arco_core::managed_delta_snapshot::{
    MANAGED_DELTA_SNAPSHOT_PAYLOAD, MAX_PINNED_DELTA_VERSION, ManagedDeltaSnapshotBinding,
    ManagedDeltaSnapshotKey, is_snapshot_digest,
};
use arco_flow::orchestration::worker_pull::{ManagedSnapshotRead, PullError, SnapshotReadRequest};
use arco_uc::{UnityCatalogConfig, UnityCatalogState, context::UnityCatalogRequestContext};
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::HeaderMap;
use axum::response::{Response, Result as HttpResult};
use axum::{Json, Router, routing::post};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::context::{RequestContext, bearer_token};
use crate::error::{ApiError, ApiResult};
use crate::server::{AppState, Server, table_read_storage_root, unity_catalog_context};

pub fn routes(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/v1/tasks/:task_id/managed-snapshot/read", post(read))
        .layer(DefaultBodyLimit::max(8 * 1024))
        .with_state(state)
}

async fn read(
    State(state): State<Arc<AppState>>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<SnapshotReadRequest>,
) -> HttpResult<Response> {
    let pilot = state.worker_pull_pilot().ok_or(PullError::Unauthorized)?;
    let token = bearer_token(&headers)
        .filter(|token| !token.is_empty() && token.len() <= 128)
        .ok_or(PullError::Unauthorized)?;
    let backend = state.storage_backend().map_err(ApiError::from)?;
    let storage =
        ScopedStorage::new(backend, &pilot.tenant, &pilot.workspace).map_err(ApiError::from)?;
    pilot
        .host
        .read_managed_snapshot(&task_id, &token, &request, async |input| {
            read_held_bundle(
                &state,
                &storage,
                input,
                pilot.snapshot_retention_r2.as_deref(),
            )
            .await
        })
        .await
}

async fn read_held_bundle(
    state: &AppState,
    storage: &ScopedStorage,
    input: ManagedSnapshotRead,
    retention: Option<&R2ReaderHoldProfile>,
) -> HttpResult<(Response, DateTime<Utc>)> {
    let reference = input
        .binding
        .arco_reference(storage)
        .ok_or(PullError::Conflict(
            "invalid accepted managed Delta reader binding",
        ))?;
    let observe_hold = async || {
        reader_hold_for_disclosure(
            storage,
            &input.plan_id,
            &input.binding.reader_lease_ref,
            &reference,
            retention,
        )
        .await
        .map_err(|_| PullError::Retryable("managed Delta reader hold could not be verified"))?
        .ok_or_else(ended_hold)
    };
    let (until, epoch) = observe_hold().await?;
    let remaining = (until - Utc::now()).to_std().map_err(|_| ended_hold())?;
    let uc = table_read_state(state);
    let ctx = UnityCatalogRequestContext {
        tenant: reference.tenant.clone(),
        workspace: reference.workspace.clone(),
        request_id: ulid::Ulid::new().to_string(),
        user_id: Some(input.principal),
        idempotency_key: None,
    };
    let response = tokio::time::timeout(
        remaining,
        arco_uc::routes::table_reads::read_managed_delta_input(&uc, &ctx, &reference, retention),
    )
    .await
    .map_err(|_| ended_hold())??;
    if observe_hold().await? != (until, epoch) {
        return Err(PullError::Retryable("managed Delta retention authority changed").into());
    }
    Ok((response, until))
}

fn ended_hold() -> PullError {
    PullError::Conflict("managed Delta reader hold ended")
}

fn table_read_state(state: &AppState) -> UnityCatalogState {
    Server::unity_catalog_state(
        state,
        UnityCatalogConfig {
            table_reads_enabled: state.config.unity_catalog.table_reads_enabled,
            table_read_storage_root: table_read_storage_root(
                state.config.storage.bucket.as_deref(),
            ),
            ..Default::default()
        },
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SnapshotInput {
    table_id: Uuid,
    delta_version: i64,
    expected_snapshot_id: String,
}

pub fn declaration(io: &Value, read_only: bool) -> ApiResult<Option<SnapshotInput>> {
    let Some(input) = io.get(MANAGED_DELTA_SNAPSHOT_PAYLOAD) else {
        return Ok(None);
    };
    let invalid =
        || ApiError::bad_request("managed Delta input requires one read-only explicit pin");
    if !read_only || io.as_object().is_none_or(|io| io.len() != 1) {
        return Err(invalid());
    }
    let pin: SnapshotInput = serde_json::from_value(input.clone()).map_err(|_| invalid())?;
    if !(0..=MAX_PINNED_DELTA_VERSION).contains(&pin.delta_version)
        || !is_snapshot_digest(&pin.expected_snapshot_id)
    {
        return Err(invalid());
    }
    Ok(Some(pin))
}

pub async fn bind(
    state: &AppState,
    ctx: &RequestContext,
    storage: &ScopedStorage,
    plan_id: &str,
    input: SnapshotInput,
) -> ApiResult<ManagedDeltaSnapshotBinding> {
    if ctx.user_id.as_deref().is_none_or(|id| id.trim().is_empty()) {
        return Err(ApiError::unauthorized(
            "managed Delta snapshot admission requires an authenticated submitter",
        ));
    }
    let (pilot, workspace) = state
        .worker_pull_pilot()
        .filter(|pilot| pilot.matches(&ctx.tenant, &ctx.workspace))
        .and_then(|pilot| Some((pilot, pilot.snapshot_workspace.clone()?)))
        .ok_or_else(|| {
            ApiError::from_status_and_message(
                503,
                "managed_delta_snapshot_workspace_mapping_unavailable",
            )
        })?;
    super::require_submission_pointer(storage, pilot.host.pointer_claims_enabled()).await?;
    let uc = table_read_state(state);
    let (snapshot, reader_lease_ref) = arco_uc::routes::table_reads::retain_managed_delta_input(
        &uc,
        &unity_catalog_context(ctx),
        input.table_id,
        input.delta_version,
        &input.expected_snapshot_id,
        plan_id,
        pilot.snapshot_retention_r2.as_deref(),
    )
    .await
    .map_err(|error| {
        use axum::response::IntoResponse as _;
        let status = error.into_response().status().as_u16();
        let message = match status {
            400 | 413 => "managed_delta_snapshot_input_unsupported",
            401 | 403 => "managed_delta_snapshot_access_denied",
            404 => "managed_delta_snapshot_not_found",
            409 => "managed_delta_snapshot_conflict",
            _ => "managed_delta_snapshot_unavailable",
        };
        ApiError::from_status_and_message(status, message)
    })?;
    Ok(ManagedDeltaSnapshotBinding {
        key: ManagedDeltaSnapshotKey {
            workspace,
            catalog_id: snapshot.catalog_id.to_string(),
            table_id: snapshot.table_id.to_string(),
            snapshot_id: snapshot.snapshot_id,
            delta_version: u64::try_from(snapshot.delta_version)
                .map_err(|_| ApiError::internal("verified Delta version is negative"))?,
        },
        reader_lease_ref,
        descriptor_sha256: snapshot.descriptor_sha256,
    })
}

// Only call after a different reservation winner is observed, never on ambiguous writes.
pub async fn release_unselected(
    storage: &ScopedStorage,
    plan_id: &str,
    binding: &ManagedDeltaSnapshotBinding,
    retention: Option<&R2ReaderHoldProfile>,
) {
    if let Some(reference) = binding.arco_reference(storage)
        && arco_catalog::managed_delta_snapshot::release_reader_hold(
            storage,
            plan_id,
            &binding.reader_lease_ref,
            &reference,
            retention,
        )
        .await
        .is_ok()
    {
        return;
    }
    tracing::warn!(%plan_id, "unselected managed Delta hold could not be released");
}

pub(super) fn check_hold<'a>(
    storage: &'a ScopedStorage,
    plan_id: &'a str,
    input: &'a ManagedDeltaSnapshotBinding,
    now: DateTime<Utc>,
    retention: Option<Arc<R2ReaderHoldProfile>>,
) -> futures::future::BoxFuture<'a, Result<Option<DateTime<Utc>>, PullError>> {
    Box::pin(async move {
        let Some(reference) = input.arco_reference(storage) else {
            return Err(PullError::Conflict(
                "invalid accepted managed Delta reader binding",
            ));
        };
        arco_catalog::managed_delta_snapshot::reader_hold_deadline(
            storage,
            plan_id,
            &input.reader_lease_ref,
            &reference,
            now,
            retention.as_deref(),
        )
        .await
        .map_err(|_| PullError::Retryable("managed Delta reader hold could not be verified"))
    })
}
