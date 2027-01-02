//! The table owner stages immutable data and consumes selected Flow publication intents.

use std::sync::Arc;
use std::time::Duration;

use arco_catalog::storage_governance::managed_roots::ManagedRootRevocationGuard;
use arco_catalog::{CatalogError, Result as CatalogResult};
use arco_core::storage::{ObjectMeta, StorageBackend as _};
use arco_core::{DeltaPaths, ScopedStorage, WritePrecondition, WriteResult};
use arco_flow::orchestration::accepted_plan::NativeDeltaTarget;
use arco_flow::orchestration::worker_pull::{
    AdvanceReply, DeltaLogIdentity, NativeDeltaIntent, NativeDeltaReceipt, NativeDeltaStage,
    PullError,
};
use arco_worker_contract::TaskStartedRequest;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::{Json, Router, routing::post};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::Utc;
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use ulid::Ulid;
use uuid::Uuid;

use super::WorkerPullPilot;
use crate::context::{RequestContext, bearer_token};
use crate::error::{ApiError, ApiResult};
use crate::routes::{
    delta::{BoundDeltaTable, DeltaPublicationAccess, resolve_native_delta_table},
    orchestration::pilot_acceptance_error,
};
use crate::server::AppState;

const MAX_DATA_BYTES: u64 = 1024 * 1024;
const OWNER_TIMEOUT: Duration = Duration::from_secs(10);

#[async_trait::async_trait]
impl ManagedRootRevocationGuard for WorkerPullPilot {
    async fn prepare_revocation(
        &self,
        storage: &ScopedStorage,
        root_id: &str,
    ) -> CatalogResult<()> {
        let Some(table_id) = self
            .native_delta_table_id
            .filter(|_| self.matches(storage.tenant_id(), storage.workspace_id()))
        else {
            return Ok(());
        };
        if arco_catalog::managed_delta::is_placed_under_managed_root(storage, table_id, root_id)
            .await
            .map_err(retry_revocation)?
            && !self
                .host
                .close_native_delta_admission()
                .await
                .map_err(|error| {
                    error.workspace_refusal_message().map_or_else(
                        || retry_revocation(error),
                        |message| CatalogError::RequestFailed {
                            http_status: 409,
                            message,
                        },
                    )
                })?
        {
            return Err(CatalogError::RequestFailed {
                http_status: 409,
                message: "managed_root_native_delta_draining".into(),
            });
        }
        Ok(())
    }
}

fn retry_revocation(error: impl std::fmt::Display) -> CatalogError {
    tracing::warn!(%error, "managed root native Delta drain needs recovery");
    CatalogError::RequestFailed {
        http_status: 503,
        message: "managed_root_native_delta_drain_unavailable".into(),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StageRequest {
    #[serde(flatten)]
    claim: TaskStartedRequest,
    data_base64: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CommitRequest {
    #[serde(flatten)]
    claim: TaskStartedRequest,
    staged_sha256: String,
}

pub fn routes(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/v1/tasks/:task_id/delta/stage", post(stage))
        .route("/api/v1/tasks/:task_id/delta/commit", post(commit))
        .route("/run", post(advance))
        .layer(DefaultBodyLimit::max(2 * 1024 * 1024))
        .with_state(state)
}

async fn stage(
    State(state): State<Arc<AppState>>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<StageRequest>,
) -> ApiResult<Json<NativeDeltaStage>> {
    let pilot = configured_pilot(&state)?;
    let token = credential(&headers)?;
    let claim = pilot
        .host
        .native_delta_claim(&task_id, &token, &request.claim)
        .await
        .map_err(flow_error)?;
    if claim.intent.is_some() {
        return Err(ApiError::conflict(
            "native Delta stage is already selected for publication",
        ));
    }
    let bytes = Bytes::from(
        STANDARD
            .decode(request.data_base64)
            .map_err(|_| ApiError::bad_request("invalid native Delta file encoding"))?,
    );
    if bytes.is_empty() || bytes.len() as u64 > MAX_DATA_BYTES {
        return Err(ApiError::bad_request(
            "native Delta file exceeds the stage limit",
        ));
    }
    let target = bound_target(
        &state,
        pilot,
        &claim.target,
        DeltaPublicationAccess::Authorize,
    )
    .await?;
    let name = file_name(claim.generation);
    compatible_head(&target, &name, &bytes).await?;
    let path = data_path(&target.paths, &name);
    let digest = sha256(&bytes);
    let byte_size = bytes.len() as u64;
    match target
        .data
        .put_raw(&path, bytes.clone(), WritePrecondition::DoesNotExist)
        .await?
    {
        WriteResult::Success { version } => Ok(Json(NativeDeltaStage {
            sha256: digest,
            byte_size,
            object_version: version,
        })),
        WriteResult::PreconditionFailed { .. } => {
            let (existing, stored) = read_stage(&target.data, &path).await?;
            if stored != bytes {
                return Err(ApiError::conflict(
                    "native Delta claim already has a different staged file",
                ));
            }
            Ok(Json(existing))
        }
    }
}

async fn commit(
    State(state): State<Arc<AppState>>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<CommitRequest>,
) -> ApiResult<Json<NativeDeltaReceipt>> {
    let pilot = configured_pilot(&state)?;
    let token = credential(&headers)?;
    let claim = pilot
        .host
        .native_delta_claim(&task_id, &token, &request.claim)
        .await
        .map_err(flow_error)?;
    if let Some(receipt) = claim.receipt {
        require_digest(&request, &receipt.stage)?;
        return Ok(Json(receipt));
    }
    let intent = if let Some(intent) = claim.intent {
        require_digest(&request, &intent.stage)?;
        intent
    } else {
        let target = bound_target(
            &state,
            pilot,
            &claim.target,
            DeltaPublicationAccess::Authorize,
        )
        .await?;
        let name = file_name(claim.generation);
        let (prepared_file, bytes) =
            read_stage(&target.data, &data_path(&target.paths, &name)).await?;
        require_digest(&request, &prepared_file)?;
        compatible_head(&target, &name, &bytes).await?;
        pilot
            .host
            .authorize_native_delta(
                &task_id,
                &token,
                &request.claim,
                &prepared_file,
                &Uuid::now_v7().to_string(),
            )
            .await
            .map_err(flow_error)?
    };
    complete_publication(&state, pilot, &intent).await.map(Json)
}

async fn advance(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> ApiResult<Json<AdvanceReply>> {
    let pilot = configured_pilot(&state)?;
    pilot
        .host
        .authorize_control(&credential(&headers)?)
        .map_err(flow_error)?;
    let recovered = if let Some(intent) = pilot
        .host
        .pending_native_delta()
        .await
        .map_err(flow_error)?
    {
        complete_publication(&state, pilot, &intent).await?;
        1
    } else {
        0
    };
    let mut reply = pilot.host.advance().await.map_err(flow_error)?;
    reply.advanced += recovered;
    Ok(Json(reply))
}

async fn complete_publication(
    state: &AppState,
    pilot: &WorkerPullPilot,
    intent: &NativeDeltaIntent,
) -> ApiResult<NativeDeltaReceipt> {
    let log = tokio::time::timeout(OWNER_TIMEOUT, publish(state, pilot, intent))
        .await.map_err(|_| retry_publication())?
        .map_err(|err| {
            tracing::warn!(error = ?err, generation = intent.generation, "native Delta publication needs recovery");
            retry_publication()
        })?;
    pilot
        .host
        .finish_native_delta(intent, &log)
        .await
        .map_err(flow_error)
}

async fn publish(
    state: &AppState,
    pilot: &WorkerPullPilot,
    intent: &NativeDeltaIntent,
) -> ApiResult<DeltaLogIdentity> {
    let target = bound_target(
        state,
        pilot,
        &intent.target,
        DeltaPublicationAccess::ResumeSelected,
    )
    .await?;
    let name = file_name(intent.generation);
    let (prepared_file, bytes) = read_stage(&target.data, &data_path(&target.paths, &name)).await?;
    if prepared_file != intent.stage {
        return Err(ApiError::conflict(
            "selected native Delta data file changed",
        ));
    }
    let mut payload = serde_json::to_vec(&json!({
        "add": {
            "path": name, "size": prepared_file.byte_size, "partitionValues": {},
            "modificationTime": intent.authorized_at.timestamp_millis(), "dataChange": true,
            "tags": {"arco.content.sha256": prepared_file.sha256}
        }
    }))
    .map_err(|_| ApiError::internal("cannot encode native Delta append"))?;
    payload.push(b'\n');
    let payload = Bytes::from(payload);
    let coordinator = &target.coordinator;
    let version = if let Some((version, recovered)) = coordinator
        .recover_owner_replacement(&intent.commit_key)
        .await?
    {
        if recovered != payload {
            return Err(ApiError::conflict(
                "recovered Delta log does not match the intent",
            ));
        }
        version
    } else {
        let read_version = compatible_head(&target, &name, &bytes).await?;
        coordinator
            .commit_owner_replacement(
                &intent.commit_key,
                read_version,
                payload.clone(),
                Utc::now(),
            )
            .await?
            .version
    };
    coordinator
        .verify_owner_replacement(&intent.commit_key, version, &payload)
        .await?;
    let path = target.paths.delta_log_json(version)?;
    let storage = &target.data;
    let meta = storage
        .head_raw(&path)
        .await?
        .filter(|meta| meta.size == payload.len() as u64)
        .ok_or_else(|| {
            ApiError::conflict("native Delta log metadata does not match its receipt")
        })?;
    let actual = storage.get_range(&path, 0..meta.size).await?;
    if actual != payload || !same_object(storage.head_raw(&path).await?, &meta) {
        return Err(ApiError::conflict(
            "native Delta log changed during receipt verification",
        ));
    }
    Ok(DeltaLogIdentity {
        version,
        path,
        object_version: meta.version,
        etag: meta.etag,
        sha256: sha256(&payload),
    })
}

async fn compatible_head(target: &BoundDeltaTable, name: &str, bytes: &Bytes) -> ApiResult<i64> {
    let head = target.coordinator.finalized_version().await?;
    if head < 0 {
        return Err(ApiError::conflict(
            "native Delta table requires a finalized metadata commit",
        ));
    }
    arco_uc::routes::table_reads::validate_native_delta_append(
        &target.coordinator,
        &target.data,
        &target.paths,
        head,
        name,
        bytes,
    )
    .await
    .map_err(|error| ApiError::conflict(error.to_string()))?;
    Ok(head)
}

async fn bound_target(
    state: &AppState,
    pilot: &WorkerPullPilot,
    target: &NativeDeltaTarget,
    access: DeltaPublicationAccess,
) -> ApiResult<BoundDeltaTable> {
    let table_id = Uuid::parse_str(&target.table_id)
        .map_err(|_| ApiError::internal("invalid accepted Delta table identity"))?;
    let ctx = owner_context(pilot, &target.principal);
    let bound = resolve_native_delta_table(state, &ctx, table_id, access).await?;
    if bound.paths.table_root() != target.table_root
        || bound.analytical_location != target.analytical_location
    {
        return Err(ApiError::conflict(
            "registered Delta root changed since Flow acceptance",
        ));
    }
    Ok(bound)
}

fn owner_context(pilot: &WorkerPullPilot, principal: &str) -> RequestContext {
    RequestContext {
        tenant: pilot.tenant.clone(),
        workspace: pilot.workspace.clone(),
        user_id: Some(principal.to_owned()),
        groups: Vec::new(),
        request_id: Ulid::new().to_string(),
        idempotency_key: None,
    }
}

async fn read_stage(storage: &ScopedStorage, path: &str) -> ApiResult<(NativeDeltaStage, Bytes)> {
    let meta = storage
        .head_raw(path)
        .await?
        .filter(|meta| (1..=MAX_DATA_BYTES).contains(&meta.size))
        .ok_or_else(|| ApiError::conflict("native Delta claim has no staged file"))?;
    let bytes = storage.get_range(path, 0..meta.size).await?;
    if bytes.len() as u64 != meta.size || !same_object(storage.head_raw(path).await?, &meta) {
        return Err(ApiError::conflict(
            "native Delta staged file changed during readback",
        ));
    }
    Ok((
        NativeDeltaStage {
            sha256: sha256(&bytes),
            object_version: meta.version,
            byte_size: meta.size,
        },
        bytes,
    ))
}

fn same_object(actual: Option<ObjectMeta>, expected: &ObjectMeta) -> bool {
    actual.is_some_and(|object| {
        object.version == expected.version
            && object.size == expected.size
            && object.etag == expected.etag
    })
}

fn file_name(generation: u64) -> String {
    format!("arco-flow-{generation}.parquet")
}

fn data_path(paths: &DeltaPaths, name: &str) -> String {
    format!("{}/{name}", paths.table_root())
}

fn sha256(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn require_digest(request: &CommitRequest, stage: &NativeDeltaStage) -> ApiResult<()> {
    if request.staged_sha256 != stage.sha256 {
        return Err(ApiError::conflict(
            "native Delta staged digest does not match",
        ));
    }
    Ok(())
}

fn configured_pilot(state: &AppState) -> ApiResult<&WorkerPullPilot> {
    state
        .worker_pull_pilot()
        .filter(|pilot| pilot.native_delta_table_id.is_some())
        .ok_or_else(|| ApiError::not_found("native Delta publication is disabled"))
}

fn credential(headers: &HeaderMap) -> ApiResult<String> {
    bearer_token(headers)
        .filter(|token| token.len() <= 128)
        .ok_or_else(|| ApiError::unauthorized("invalid worker-pull credential"))
}

fn flow_error(error: PullError) -> ApiError {
    match error {
        PullError::Retryable(_) => retry_publication(),
        PullError::Authority(error) => error
            .workspace_refusal_message()
            .map_or_else(retry_publication, |message| {
                ApiError::flow_workspace_conflict(error.workspace_conflict_code(), message)
            }),
        error => pilot_acceptance_error(&error),
    }
}

fn retry_publication() -> ApiError {
    ApiError::from_status_and_message(
        StatusCode::SERVICE_UNAVAILABLE.as_u16(),
        "native Delta publication needs recovery",
    )
}
