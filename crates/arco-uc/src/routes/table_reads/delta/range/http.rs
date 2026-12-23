//! Private, explicitly admitted HTTP adapter for the verified Delta pin.

use std::sync::Arc;
use std::time::Duration;

use arco_core::audit::{AuditAction, AuditEvent};
use arco_core::managed_delta_snapshot::ManagedDeltaSnapshotObject;
use axum::extract::{DefaultBodyLimit, Extension, Path, State};
use axum::response::Response;
use axum::routing::post;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Mutex;
use tokio::time::Instant;
use uuid::Uuid;

use super::{
    DeltaObjectRangeRequest, VerifiedDeltaRangeSnapshot, binding_denied, json_response,
    object_not_in_snapshot, prepare_delta_range_snapshot, sha256_hex,
};
use crate::context::UnityCatalogRequestContext;
use crate::error::{UnityCatalogError, UnityCatalogResult};
use crate::state::{GovernedCatalogReadConfig, UnityCatalogState};

const PREPARATION_TTL: Duration = Duration::from_mins(1);
const MAX_PREPARATIONS: usize = 8;

#[derive(Default)]
struct Preparations {
    preparing: Mutex<()>,
    entries: Mutex<Vec<Arc<Preparation>>>,
}

struct Preparation {
    id: Uuid,
    expires: Instant,
    snapshot: VerifiedDeltaRangeSnapshot,
}

pub fn preview_routes() -> Router<UnityCatalogState> {
    Router::new()
        .route("/extensions/delta-preview/:table_id/prepare", post(prepare))
        .route("/extensions/delta-preview/:table_id/objects", post(objects))
        .layer(DefaultBodyLimit::max(1024))
        .layer(Extension(Arc::new(Preparations::default())))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PrepareRequest {
    delta_version: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObjectRequest {
    preparation_id: Uuid,
    delta_version: i64,
    expected_snapshot_id: String,
    request: ObjectAction,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum ObjectAction {
    List { prefix: Option<String> },
    Head { path: String },
    Range { path: String, start: u64, end: u64 },
}

fn admit(
    profile: &GovernedCatalogReadConfig,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
) -> UnityCatalogResult<Uuid> {
    profile.require_table(ctx, table_id)?;
    if ctx.user_id.as_deref().is_none_or(str::is_empty)
        || !profile
            .delta_preview_table_ids
            .iter()
            .any(|id| id == table_id)
    {
        return Err(binding_denied());
    }
    Uuid::parse_str(table_id).map_err(|_| binding_denied())
}

async fn prepare(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Extension(profile): Extension<Arc<GovernedCatalogReadConfig>>,
    Extension(preparations): Extension<Arc<Preparations>>,
    Path(table_id): Path<String>,
    Json(request): Json<PrepareRequest>,
) -> UnityCatalogResult<Response> {
    let table_id = admit(&profile, &ctx, &table_id)?;
    let _prepare = preparations.preparing.try_lock().map_err(|_| capacity())?;
    {
        let mut entries = preparations.entries.lock().await;
        let now = Instant::now();
        entries.retain(|entry| now < entry.expires);
        if entries.len() >= MAX_PREPARATIONS {
            return Err(capacity());
        }
    }
    let snapshot =
        prepare_delta_range_snapshot(&state, &ctx, table_id, request.delta_version).await?;
    let entry = Preparation {
        id: Uuid::new_v4(),
        expires: Instant::now() + PREPARATION_TTL,
        snapshot,
    };
    let response = json_response(&json!({
        "preparation_id": entry.id,
        "expires_in_seconds": PREPARATION_TTL.as_secs(),
        "input_identity": entry.snapshot.input_identity(),
    }))?;
    preparations.entries.lock().await.push(Arc::new(entry));
    Ok(response)
}

async fn objects(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Extension(profile): Extension<Arc<GovernedCatalogReadConfig>>,
    Extension(preparations): Extension<Arc<Preparations>>,
    Path(table_id): Path<String>,
    Json(request): Json<ObjectRequest>,
) -> UnityCatalogResult<Response> {
    let table_uuid = admit(&profile, &ctx, &table_id);
    let entry = preparations
        .entries
        .lock()
        .await
        .iter()
        .find(|entry| entry.id == request.preparation_id && Instant::now() < entry.expires)
        .cloned();
    let Some(entry) = entry else {
        return Err(table_uuid.err().unwrap_or_else(preparation_miss));
    };
    let snapshot = &entry.snapshot;
    let binding = snapshot.require_match(
        &ctx,
        &table_id,
        request.delta_version,
        &request.expected_snapshot_id,
    );
    // Keep admission errors authoritative even when a live binding is found.
    if matches!(binding, Err(UnityCatalogError::Forbidden { .. })) || snapshot.table_id != table_id
    {
        emit_preparation_deny(&state, &ctx, table_uuid.as_ref().ok());
    }
    let table_uuid = table_uuid?;
    binding?;

    let response = match request.request {
        ObjectAction::Range { path, start, end } => {
            snapshot
                .read_range(
                    &state,
                    &ctx,
                    &DeltaObjectRangeRequest {
                        table_id: table_uuid,
                        delta_version: request.delta_version,
                        expected_snapshot_id: request.expected_snapshot_id,
                        path,
                        start,
                        end,
                    },
                )
                .await?
        }
        ObjectAction::List { prefix } => {
            let selected = snapshot.objects().filter(|object| {
                prefix
                    .as_ref()
                    .is_none_or(|prefix| object.path.starts_with(prefix))
            });
            metadata(snapshot, &state, &ctx, selected, false).await?
        }
        ObjectAction::Head { path } => {
            let selected = snapshot.objects().filter(|object| object.path == path);
            metadata(snapshot, &state, &ctx, selected, true).await?
        }
    };
    if Instant::now() >= entry.expires {
        return Err(preparation_miss());
    }
    Ok(response)
}

fn emit_preparation_deny(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    admitted_table: Option<&Uuid>,
) {
    let Some(emitter) = state.audit_emitter.as_ref() else {
        return;
    };
    let actor = ctx.user_id.as_deref().map_or_else(
        || "anonymous".to_string(),
        |id| format!("user:{}", sha256_hex(id.as_bytes())),
    );
    if let Ok(event) = AuditEvent::builder()
        .action(AuditAction::AuthDeny)
        .actor(actor)
        .tenant_id(&ctx.tenant)
        .workspace_id(&ctx.workspace)
        .resource(admitted_table.map_or_else(
            || "uc_table_read".to_string(),
            |id| format!("uc_table_read:{id}"),
        ))
        .decision_reason("delta_read_preparation_binding_denied")
        .request_id(&ctx.request_id)
        .try_build()
    {
        emitter.emit(event);
    }
}

async fn metadata<'a>(
    snapshot: &VerifiedDeltaRangeSnapshot,
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    selected: impl Iterator<Item = &'a ManagedDeltaSnapshotObject>,
    require_match: bool,
) -> UnityCatalogResult<Response> {
    let authority = snapshot.authorize_source(state, ctx).await?;
    let selected: Vec<_> = selected.collect();
    if require_match && selected.is_empty() {
        return Err(object_not_in_snapshot());
    }
    let response = json_response(&json!({
        "input_identity": snapshot.input_identity(),
        "objects": selected,
    }))?;
    snapshot
        .authorize_disclosure(
            state,
            ctx,
            authority,
            selected.into_iter().map(|object| &object.path),
        )
        .await?;
    Ok(response)
}

fn capacity() -> UnityCatalogError {
    UnityCatalogError::ServiceUnavailable {
        message: "delta_preview_prepare_busy".into(),
    }
}

fn preparation_miss() -> UnityCatalogError {
    UnityCatalogError::Conflict {
        message: "delta_preview_preparation_missing_or_expired".into(),
    }
}
