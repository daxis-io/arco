//! Delta Lake APIs (Arco-native).
//!
//! This module provides a minimal, Arco-native surface for coordinating Delta
//! commits for managed tables (Mode B). It is intentionally small and maps to
//! Arco's file-native control plane.

use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use bytes::Bytes;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use arco_catalog::CatalogAuthority;
use arco_catalog::authz::object_access::{CatalogAccess, ObjectPath};
use arco_catalog::authz::ownership::request_replay_bindings;
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::delta_replay_index::{
    DELTA_COMMIT_OPERATION_FAMILY, DeltaReplayEntryState, DeltaReplayIndexEntryV1,
    DeltaReplayReservation, VersionedDeltaReplayEntry, complete_delta_replay_index,
    load_delta_replay_index, reserve_delta_replay_index,
};
use arco_catalog::idempotency::canonical_request_hash;
use arco_catalog::managed_delta::{self, ManagedDeltaAllocation};
use arco_core::storage::WritePrecondition;
use arco_core::{DeltaPaths, Redacted, ScopedStorage, TableFormat};
use arco_uc::is_event_stream_table;

use crate::context::RequestContext;
use crate::error::{ApiError, ApiErrorBody};
use crate::redaction::redact_diagnostic;
use crate::routes::{catalog_authority, catalog_authz};
use crate::server::AppState;

const MAX_DELTA_STAGE_BYTES: usize = 5 * 1024 * 1024;

#[cfg(test)]
mod probe_tests;
pub(super) mod root_migration;

/// Creates Delta routes.
pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route(
            "/delta/tables/:table_id/commits/stage",
            post(stage_commit_payload),
        )
        .route("/delta/tables/:table_id/commits", post(commit_staged))
        .layer(DefaultBodyLimit::max(MAX_DELTA_STAGE_BYTES))
        .route(
            "/managed-delta/ensure",
            post(ensure_managed_delta).layer(DefaultBodyLimit::max(4096)),
        )
        .route(
            "/managed-delta/storage",
            post(probe_managed_delta_storage).layer(DefaultBodyLimit::max(4096)),
        )
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManagedDeltaStorageProbeRequest {
    /// Original `UUIDv7` operation identity.
    operation_id: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct ManagedDeltaStorageProbeResponse {
    /// Passed after the scoped write, metadata read, payload read, and cleanup.
    state: &'static str,
}

#[utoipa::path(
    post,
    path = "/api/v1/managed-delta/storage",
    tag = "Delta",
    request_body = ManagedDeltaStorageProbeRequest,
    responses(
        (status = 200, description = "Analytical storage access verified", body = ManagedDeltaStorageProbeResponse),
        (status = 400, description = "Invalid operation identity", body = ApiErrorBody),
        (status = 401, description = "Missing or invalid authentication", body = ApiErrorBody),
        (status = 403, description = "Allocation privilege or managed root denied", body = ApiErrorBody),
        (status = 500, description = "Storage access or integrity check failed", body = ApiErrorBody),
        (status = 503, description = "Storage unavailable or probe contention exhausted retries", body = ApiErrorBody),
    ),
    security(("bearerAuth" = []))
)]
pub(crate) async fn probe_managed_delta_storage(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Json(request): Json<ManagedDeltaStorageProbeRequest>,
) -> Result<impl IntoResponse, ApiError> {
    catalog_authority::reject_table_commit_for_control_v1(&state, &ctx)?;
    let operation_id = request
        .operation_id
        .parse::<Uuid>()
        .ok()
        .filter(|id| id.get_version_num() == 7)
        .ok_or_else(|| ApiError::bad_request("operation_id must be a UUIDv7"))?;
    let schema = managed_delta_schema(&state, &ctx).await?;
    require_managed_delta_create_table(&state, &ctx, &schema).await?;
    let root = state.managed_delta_storage.as_ref().ok_or_else(|| {
        ApiError::from_status_and_message(503, "managed_delta_storage_unavailable")
    })?;
    let catalog = ctx.scoped_storage(state.storage_backend()?)?;
    let (storage, path) = root.probe_target(&catalog, operation_id).await?;
    let backend_failure = |error: arco_core::Error| {
        tracing::warn!(%error, "managed Delta storage probe failed");
        ApiError::internal("managed storage probe failed")
    };
    let payload = Bytes::from_static(b"arco-managed-delta-storage-probe-v1");

    for _ in 0..3 {
        storage
            .put_raw(&path, payload.clone(), WritePrecondition::DoesNotExist)
            .await
            .map_err(backend_failure)?;
        let observed = async {
            let Some(meta) = storage.head_raw(&path).await.map_err(backend_failure)? else {
                return Ok(false);
            };
            if meta.size != payload.len() as u64 {
                return Err(ApiError::internal("managed storage probe size mismatch"));
            }
            match storage.get_raw(&path).await {
                Ok(bytes) if bytes == payload => Ok(true),
                Ok(_) => Err(ApiError::internal("managed storage probe payload mismatch")),
                Err(arco_core::Error::NotFound(_)) => Ok(false),
                Err(error) => Err(backend_failure(error)),
            }
        }
        .await;
        match observed {
            // Another request can delete the key while this request is reading it.
            Ok(false) => {}
            result => {
                storage.delete(&path).await.map_err(backend_failure)?;
                result?;
                return Ok((
                    [(axum::http::header::CACHE_CONTROL, "no-store")],
                    Json(ManagedDeltaStorageProbeResponse { state: "passed" }),
                ));
            }
        }
    }
    Err(ApiError::managed_storage_probe_busy())
}

#[utoipa::path(
    post,
    path = "/api/v1/managed-delta/ensure",
    tag = "Delta",
    request_body(content = Object, description = "UUIDv7 operation_id, authenticated owner, and provisioning_fingerprint"),
    responses(
        (status = 200, description = "Allocated managed Delta fixture or identical replay"),
        (status = 400, description = "Invalid allocation intent"),
        (status = 401, description = "Missing or invalid authentication"),
        (status = 403, description = "Allocation privilege or managed root denied"),
        (status = 409, description = "Intent or table incarnation conflict"),
        (status = 503, description = "Approved analytical storage or governance unavailable"),
    ),
    security(("bearerAuth" = []))
)]
pub(crate) async fn ensure_managed_delta(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Json(intent): Json<ManagedDeltaAllocation>,
) -> Result<impl IntoResponse, ApiError> {
    catalog_authority::reject_table_commit_for_control_v1(&state, &ctx)?;
    let root = state.managed_delta_storage.as_ref().ok_or_else(|| {
        ApiError::from_status_and_message(503, "managed_delta_storage_unavailable")
    })?;
    if ctx.user_id.as_deref() != Some(&intent.owner) {
        return Err(ApiError::forbidden(
            "managed_delta_owner_must_match_principal",
        ));
    }
    let schema = managed_delta_schema(&state, &ctx).await?;
    require_managed_delta_create_table(&state, &ctx, &schema).await?;
    let CatalogAuthority::Legacy { writer, .. } = catalog_authority::resolve(&state, &ctx).await?
    else {
        return Err(ApiError::catalog_table_commit_disabled());
    };
    let placement = writer
        .allocate_managed_delta(
            root,
            &intent,
            crate::context::catalog_write_options(&state, &ctx)
                .with_actor(&intent.owner)
                .with_request_id(&ctx.request_id)
                .with_expected_path(schema.clone()),
        )
        .await?;
    require_managed_delta_create_table(&state, &ctx, &schema).await?;
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({
            "id": placement.table_id,
            "catalog": managed_delta::CATALOG,
            "schema": managed_delta::SCHEMA,
            "table": managed_delta::TABLE,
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

#[derive(Debug, Deserialize, ToSchema)]
pub(crate) struct StageCommitRequest {
    /// Delta commit payload to store (JSON lines).
    payload: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct StageCommitResponse {
    staged_path: String,
    staged_version: String,
}

/// Stage a Delta commit payload with current table MODIFY.
///
/// POST `/api/v1/delta/tables/{table_id}/commits/stage`
#[utoipa::path(
    post,
    path = "/api/v1/delta/tables/{table_id}/commits/stage",
    tag = "delta",
    params(
        ("table_id" = String, Path, description = "Table ID (UUID)"),
    ),
    request_body = StageCommitRequest,
    responses(
        (status = 200, description = "Payload staged", body = StageCommitResponse),
        (status = 400, description = "Bad request", body = ApiErrorBody),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 403, description = "Delta write permission denied", body = ApiErrorBody),
        (status = 409, description = "Conflict", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn stage_commit_payload(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path(table_id): Path<String>,
    Json(req): Json<StageCommitRequest>,
) -> Result<impl IntoResponse, ApiError> {
    catalog_authority::reject_table_commit_for_control_v1(&state, &ctx)?;
    catalog_authority::require_format_writes(&state, &ctx).await?;
    let table_id =
        Uuid::parse_str(&table_id).map_err(|_| ApiError::bad_request("table_id must be a UUID"))?;
    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    let authority = catalog_authority::resolve_read(&state, &ctx).await?;
    require_delta_modify(&state, &ctx, &authority, table_id).await?;
    reject_event_stream_target(&state, &ctx, &storage, table_id).await?;
    let table = resolve_delta_table(&authority, table_id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("table not found: {table_id}")))?;

    let coordinator = bind_delta_table(&state, &ctx, storage, &table, table_id)
        .await?
        .coordinator;
    let staged = coordinator
        .stage_commit_payload(Bytes::from(req.payload))
        .await
        .map_err(ApiError::from)?;

    Ok((
        StatusCode::OK,
        Json(StageCommitResponse {
            staged_path: staged.staged_path,
            staged_version: staged.staged_version,
        }),
    ))
}

#[derive(Debug, Deserialize, ToSchema)]
pub(crate) struct CommitRequest {
    /// Optimistic concurrency token: the version the client read.
    read_version: i64,
    /// Path returned by the stage endpoint.
    staged_path: String,
    /// Version returned by the stage endpoint.
    staged_version: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct CommitResponse {
    /// The committed Delta version.
    version: i64,
    /// The committed Delta log path. Absent in a status-only replay.
    #[serde(skip_serializing_if = "Option::is_none")]
    delta_log_path: Option<String>,
    /// `"committed"` in a status-only replay (ADR-045 section 7.3): the key's
    /// commit is durable, and its table or placement is gone, so no current
    /// read authorization can admit the protected fields.
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<String>,
}

/// Commit a staged Delta payload with current table MODIFY.
///
/// POST `/api/v1/delta/tables/{table_id}/commits`
#[utoipa::path(
    post,
    path = "/api/v1/delta/tables/{table_id}/commits",
    tag = "delta",
    params(
        ("table_id" = String, Path, description = "Table ID (UUID)"),
        ("Idempotency-Key" = String, Header, description = "Idempotency key (UUIDv7)"),
    ),
    request_body = CommitRequest,
    responses(
        (status = 200, description = "Commit succeeded", body = CommitResponse),
        (status = 400, description = "Bad request", body = ApiErrorBody),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 403, description = "Delta write permission denied", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody),
        (status = 409, description = "Conflict", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
#[allow(clippy::too_many_lines)]
pub(crate) async fn commit_staged(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Path(table_id): Path<String>,
    Json(req): Json<CommitRequest>,
) -> Result<impl IntoResponse, ApiError> {
    catalog_authority::reject_table_commit_for_control_v1(&state, &ctx)?;
    catalog_authority::require_format_writes(&state, &ctx).await?;
    let table_id =
        Uuid::parse_str(&table_id).map_err(|_| ApiError::bad_request("table_id must be a UUID"))?;
    let Some(idempotency_key) = ctx.idempotency_key.clone() else {
        return Err(ApiError::bad_request("Idempotency-Key is required"));
    };

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    let authority = catalog_authority::resolve_read(&state, &ctx).await?;
    require_delta_modify(&state, &ctx, &authority, table_id).await?;
    reject_event_stream_target(&state, &ctx, &storage, table_id).await?;
    let request_digest = canonical_request_hash(&serde_json::json!({
        "read_version": req.read_version,
        "staged_path": &req.staged_path,
        "staged_version": req.staged_version,
    }))
    .map_err(|error| ApiError::internal(format!("Failed to compute request hash: {error}")))?;
    let commit_request = arco_delta::CommitDeltaRequest {
        read_version: req.read_version,
        staged_path: req.staged_path,
        staged_version: req.staged_version,
        idempotency_key: idempotency_key.clone(),
    };

    let replay = DeltaReplayBinding {
        storage: storage.clone(),
        table_id: table_id.to_string(),
        idempotency_key,
        bindings: request_replay_bindings(
            &storage,
            ctx.catalog_caller().as_ref(),
            DELTA_COMMIT_OPERATION_FAMILY,
            &request_digest,
        )
        .await?,
    };
    let committed = if let Some(table) = resolve_delta_table(&authority, table_id).await? {
        // Validate everything cheap before anything durable: placement
        // resolution and the request's key and staged path. A malformed
        // request never leaves a reservation behind.
        let mut coordinator =
            match bind_delta_table(&state, &ctx, storage.clone(), &table, table_id).await {
                Ok(bound) => bound.coordinator,
                Err(error) => {
                    // A managed placement removed while the catalog table remains:
                    // the replay index answers alone, as for a dropped table
                    // (ADR-045 section 7.2).
                    if claims_managed_placement(&table)
                        && !managed_delta::has_placement(&storage, table_id).await?
                        && let Some(IndexAnswer::Committed(replayed)) =
                            replay.answer_from_index().await?
                    {
                        return Ok((StatusCode::OK, Json(replayed)));
                    }
                    return Err(error);
                }
            };
        if let Some(record) = &replay.bindings.record {
            coordinator = coordinator.with_new_format_permit(record.permit())?;
        }
        coordinator.validate_commit_request(&commit_request)?;
        // The binding is durable before any result can be committed or
        // replayed: a key reserved by another request is refused here.
        let reserved = replay.reserve().await?;
        match drive_commit(&coordinator, commit_request.clone()).await {
            Ok(committed) => {
                replay
                    .complete(reserved.as_ref(), committed.version)
                    .await?;
                committed
            }
            Err(error) => {
                if let Some(committed) = replay
                    .settle_failure(&coordinator, &commit_request, reserved.as_ref())
                    .await?
                {
                    committed
                } else {
                    return Err(DeltaReplayBinding::failure_response(
                        reserved.as_ref(),
                        error,
                    ));
                }
            }
        }
    } else {
        let not_found = || ApiError::not_found(format!("table not found: {table_id}"));
        // The table is gone: the replay index answers from catalog scope
        // storage alone (ADR-045 section 7.2).
        match replay.answer_from_index().await? {
            Some(IndexAnswer::Committed(replayed)) => {
                return Ok((StatusCode::OK, Json(replayed)));
            }
            Some(IndexAnswer::Aborted) => return Err(not_found()),
            None => {}
        }
        if managed_delta::has_placement(&storage, table_id).await? {
            return Err(not_found());
        }
        arco_delta::DeltaCommitCoordinator::new(storage, table_id)
            .replay_finalized_commit(&commit_request)
            .await?
            .ok_or_else(not_found)?
    };

    Ok((
        StatusCode::OK,
        Json(CommitResponse {
            version: committed.version,
            delta_log_path: Some(committed.delta_log_path),
            status: None,
        }),
    ))
}

/// Replays the key's commit receipt, or commits.
async fn drive_commit(
    coordinator: &arco_delta::DeltaCommitCoordinator,
    request: arco_delta::CommitDeltaRequest,
) -> arco_delta::Result<arco_delta::CommitDeltaResponse> {
    if let Some(replayed) = coordinator.replay_committed(&request).await? {
        return Ok(replayed);
    }
    coordinator.commit(request, Utc::now()).await
}

/// Whether the coordinator refused the request itself (bad request, not
/// found, conflict), as opposed to an ambiguous failure (storage or
/// serialization). A refusal seen by one attempt is still no proof that
/// nothing commits under the key: another attempt holding it can be writing
/// or recovering the Delta log, and the coordinator also refuses with a
/// conflict during recovery and finalization.
const fn is_refusal(error: &arco_delta::DeltaError) -> bool {
    matches!(
        error,
        arco_delta::DeltaError::BadRequest { .. }
            | arco_delta::DeltaError::NotFound { .. }
            | arco_delta::DeltaError::Conflict { .. }
    )
}

/// Whether the catalog table claims a managed Delta placement.
fn claims_managed_placement(table: &arco_catalog::writer::Table) -> bool {
    table
        .properties
        .as_ref()
        .is_some_and(|properties| properties.contains_key(managed_delta::PLACEMENT_PROPERTY))
}

/// Caller binding of one keyed native Delta commit (ADR-045 sections 7.1
/// and 8.2), through the placement-independent replay index.
///
/// After the scope's format-capability marker, a request with a principal
/// reserves the key, bound to itself, *before* the coordinator commits or
/// replays, and settles the reservation afterwards (the entry lifecycle is
/// documented in [`arco_catalog::delta_replay_index`]):
///
/// - **committed:** the reservation is completed with the committed version
///   (also when the commit fails but a commit receipt for the key exists:
///   another attempt committed it);
/// - **any failure:** the reservation stays pending. A refusal seen by one
///   attempt does not prove that nothing commits under the key, because
///   another attempt holding the key can still publish, and the Delta
///   coordinator has no per-key terminal-failure state that fences it, so
///   the route never aborts an entry. A pending entry is never reclaimed
///   because of its age: an identical retry by the same principal re-drives
///   the coordinator, which is idempotent by key, and a committed result
///   completes the entry. When such a retry is refused again, the answer is
///   409 `DELTA_IDEMPOTENCY_KEY_UNSETTLED`: the client sends a corrected
///   request under a new Idempotency-Key (a different payload under this key
///   stays an idempotency conflict). Fenced cleanup of pending entries is
///   ADR-045 P3 maintenance work.
///
/// A crash, a failed completion or a concurrent request therefore never
/// leaves a committed result that another principal can replay. A failed
/// reservation or completion write fails the request with 503
/// `DELTA_REPLAY_INDEX_UNAVAILABLE`.
///
/// When the table is gone, or its managed placement is gone while the catalog
/// table remains, the index answers alone after the caller's binding is
/// admitted: a completed entry replays status only (`{"version", "status":
/// "committed"}`, without the log path, since no current read authorization
/// can admit it); a pending entry is 409 `DELTA_COMMIT_OUTCOME_UNAVAILABLE`,
/// because whether it committed cannot be proven; an aborted entry (fenced
/// only, see [`arco_catalog::delta_replay_index`]) is the table's 404, or
/// the placement error.
///
/// It changes no allow or deny decision: it runs after today's `MODIFY`
/// check, and only refuses a request whose key is bound to another request.
struct DeltaReplayBinding {
    storage: ScopedStorage,
    table_id: String,
    idempotency_key: String,
    bindings: arco_catalog::ReplayBindings,
}

/// What the replay index alone says about a key whose table or managed
/// placement is gone.
enum IndexAnswer {
    /// The commit is durable: a status-only replay.
    Committed(CommitResponse),
    /// A fenced terminal failure: nothing committed under the key.
    Aborted,
}

/// The key's entry as this request holds it after [`DeltaReplayBinding::reserve`].
#[derive(Debug)]
struct ReservedKey {
    held: VersionedDeltaReplayEntry,
    /// The same binding already held the key: this request is an identical
    /// retry, or a concurrent attempt, of an earlier request.
    joined: bool,
}

impl DeltaReplayBinding {
    /// Binds the key to this request before the commit runs, or, without a
    /// record binding (before the marker, or without a principal), only
    /// checks an existing binding.
    async fn reserve(&self) -> Result<Option<ReservedKey>, ApiError> {
        let Some(record) = self.bindings.record.as_ref() else {
            self.lookup().await?;
            return Ok(None);
        };
        let pending = DeltaReplayIndexEntryV1::reserve(
            record.binding().clone(),
            self.table_id.clone(),
            &self.idempotency_key,
            Utc::now().timestamp_millis(),
        )
        .map_err(|error| self.index_unavailable("reservation", &error))?;
        match reserve_delta_replay_index(
            &self.storage,
            &pending,
            &self.idempotency_key,
            record.permit(),
        )
        .await
        .map_err(|error| self.index_unavailable("reservation", &error))?
        {
            DeltaReplayReservation::Reserved(held) => Ok(Some(ReservedKey {
                held: *held,
                joined: false,
            })),
            DeltaReplayReservation::Joined(held) => Ok(Some(ReservedKey {
                held: *held,
                joined: true,
            })),
            DeltaReplayReservation::Mismatch(_) => Err(replay_conflict()),
        }
    }

    /// The state of the key's entry, if any, after replay admission: a key
    /// bound by another request answers only the same scope, principal,
    /// operation family and request. Every mismatch is the same conflict as a
    /// reused key with another body, and discloses no status.
    async fn lookup(&self) -> Result<Option<DeltaReplayEntryState>, ApiError> {
        let entry = load_delta_replay_index(&self.storage, &self.table_id, &self.idempotency_key)
            .await
            .map_err(|error| self.index_unavailable("lookup", &error))?;
        let Some(entry) = entry else {
            return Ok(None);
        };
        entry
            .admit_replay(self.bindings.request.as_ref())
            .map_err(|_| replay_conflict())?;
        Ok(Some(entry.state()))
    }

    /// Answers the request from the index alone, when its table or managed
    /// placement is gone: `None` when the key has no entry, and 409
    /// `DELTA_COMMIT_OUTCOME_UNAVAILABLE` for a pending one.
    async fn answer_from_index(&self) -> Result<Option<IndexAnswer>, ApiError> {
        match self.lookup().await? {
            Some(DeltaReplayEntryState::Completed { committed_version }) => {
                Ok(Some(IndexAnswer::Committed(CommitResponse {
                    version: committed_version,
                    delta_log_path: None,
                    status: Some("committed".to_string()),
                })))
            }
            Some(DeltaReplayEntryState::Pending) => {
                Err(ApiError::delta_commit_outcome_unavailable())
            }
            Some(DeltaReplayEntryState::Aborted { .. }) => Ok(Some(IndexAnswer::Aborted)),
            None => Ok(None),
        }
    }

    /// Completes the reservation with the committed version. The commit is
    /// durable, and the pending reservation keeps the key bound to this
    /// principal, so a failure fails the request and a retry by the same
    /// principal completes it; another principal is still refused.
    async fn complete(
        &self,
        reserved: Option<&ReservedKey>,
        committed_version: i64,
    ) -> Result<(), ApiError> {
        let (Some(reserved), Some(record)) = (reserved, self.bindings.record.as_ref()) else {
            return Ok(());
        };
        complete_delta_replay_index(
            &self.storage,
            &reserved.held,
            &self.idempotency_key,
            committed_version,
            Utc::now().timestamp_millis(),
            record.permit(),
        )
        .await
        .map_err(|error| self.index_unavailable("completion", &error))
    }

    /// Settles the reservation after a failed commit. Returns the commit when
    /// the key turns out to be committed (another attempt committed it), so
    /// the caller answers with it and the entry is completed.
    ///
    /// Otherwise the reservation stays pending, whatever the failure: a
    /// refusal seen by this attempt does not prove that nothing commits
    /// under the key (see [`DeltaReplayBinding`]).
    async fn settle_failure(
        &self,
        coordinator: &arco_delta::DeltaCommitCoordinator,
        request: &arco_delta::CommitDeltaRequest,
        reserved: Option<&ReservedKey>,
    ) -> Result<Option<arco_delta::CommitDeltaResponse>, ApiError> {
        let Some(reserved) = reserved else {
            return Ok(None);
        };
        if reserved.held.entry().state() != DeltaReplayEntryState::Pending {
            return Ok(None);
        }
        match coordinator.replay_committed(request).await {
            Ok(Some(committed)) => {
                self.complete(Some(reserved), committed.version).await?;
                Ok(Some(committed))
            }
            Ok(None) | Err(_) => Ok(None),
        }
    }

    /// The answer to a failed commit whose key stays pending: an identical
    /// retry (the request joined its own earlier reservation) that the
    /// coordinator refused again is 409 `DELTA_IDEMPOTENCY_KEY_UNSETTLED`;
    /// anything else is the coordinator's own error.
    fn failure_response(reserved: Option<&ReservedKey>, error: arco_delta::DeltaError) -> ApiError {
        if reserved.is_some_and(|reserved| reserved.joined) && is_refusal(&error) {
            ApiError::delta_idempotency_key_unsettled()
        } else {
            error.into()
        }
    }

    fn index_unavailable(&self, step: &str, error: &arco_catalog::CatalogError) -> ApiError {
        // A storage error's source text can carry a provider URL or a
        // credential-bearing message, so it is logged only through the
        // diagnostic redactor.
        tracing::warn!(
            table_id = %self.table_id,
            step,
            internal_error = %redact_diagnostic(&error.to_string()),
            "Delta replay index unavailable"
        );
        ApiError::delta_replay_index_unavailable()
    }
}

fn replay_conflict() -> ApiError {
    ApiError::conflict("Idempotency-Key already used with different request body")
}

/// Authorizes a commit to the table with `table_id` before anything else about
/// the table decides the answer. See [`CatalogAccess::table_by_id`].
async fn require_delta_modify(
    state: &AppState,
    ctx: &RequestContext,
    authority: &CatalogAuthority,
    table_id: Uuid,
) -> Result<(), ApiError> {
    let required = || ApiError::forbidden("delta_modify_required");
    catalog_authz::require_principal(ctx, "commit_table_denied").map_err(|_| required())?;
    let table_id = table_id.to_string();
    let path = authority.table_path(&table_id).await?;
    let access = CatalogAccess::table_by_id(path.as_ref(), &table_id, Privilege::Modify);
    catalog_authz::require(state, ctx, &access, "commit_table_denied")
        .await
        .map_err(|_| required())
}

/// The schema that holds the managed Delta table, for
/// [`require_managed_delta_create_table`].
async fn managed_delta_schema(
    state: &AppState,
    ctx: &RequestContext,
) -> Result<ObjectPath, ApiError> {
    catalog_authz::require_principal(ctx, "create_table_denied")
        .map_err(|_| ApiError::forbidden("managed_delta_create_table_required"))?;
    catalog_authz::resolve_path(
        state,
        ctx,
        managed_delta::CATALOG,
        Some(managed_delta::SCHEMA),
        "create_table_denied",
    )
    .await
}

async fn require_managed_delta_create_table(
    state: &AppState,
    ctx: &RequestContext,
    schema: &ObjectPath,
) -> Result<(), ApiError> {
    let access = CatalogAccess::create_table(schema);
    catalog_authz::require(state, ctx, &access, "create_table_denied")
        .await
        .map_err(|_| ApiError::forbidden("managed_delta_create_table_required"))
}

async fn reject_event_stream_target(
    state: &AppState,
    ctx: &RequestContext,
    storage: &ScopedStorage,
    table_id: Uuid,
) -> Result<(), ApiError> {
    owner_api(state, ctx, storage, table_id)
        .await?
        .map_or(Ok(()), |owner| Err(ApiError::forbidden(owner)))
}

/// Names the owner API of a table that a Usage or event-stream binding, or its
/// durable ownership marker, assigns to that owner.
async fn owner_api(
    state: &AppState,
    ctx: &RequestContext,
    storage: &ScopedStorage,
    table_id: Uuid,
) -> Result<Option<&'static str>, ApiError> {
    if state
        .config
        .usage_bindings
        .table_id(&ctx.tenant, &ctx.workspace)
        == Some(table_id)
        || arco_uc::is_usage_table(storage, table_id).await?
    {
        return Ok(Some("usage_table_requires_owner_api"));
    }
    let configured = state
        .config
        .event_tables_in_scope(&ctx.tenant, &ctx.workspace)
        .any(|bound| bound == table_id);
    if configured || is_event_stream_table(storage, table_id).await? {
        return Ok(Some("event_stream_table_requires_owner_api"));
    }
    Ok(None)
}

async fn reject_stream_table_alias(
    state: &AppState,
    ctx: &RequestContext,
    storage: &ScopedStorage,
    paths: &DeltaPaths,
) -> Result<(), ApiError> {
    if let Some(table_id) = paths.canonical_root_table_id()
        && table_id != paths.table_id()
    {
        reject_event_stream_target(state, ctx, storage, table_id).await?;
    }
    Ok(())
}

async fn resolve_delta_table(
    authority: &CatalogAuthority,
    table_id: Uuid,
) -> Result<Option<arco_catalog::writer::Table>, ApiError> {
    let Some(table) = authority
        .get_table_by_id(&table_id.to_string())
        .await
        .map_err(ApiError::from)?
    else {
        return Ok(None);
    };

    let format = TableFormat::effective(table.format.as_deref()).map_err(|err| {
        ApiError::internal(format!(
            "invalid persisted table format for {table_id}: {err}"
        ))
    })?;

    if format != TableFormat::Delta {
        return Err(ApiError::conflict(format!(
            "table {table_id} is format '{format}', expected 'delta'"
        )));
    }

    Ok(Some(table))
}

pub(crate) struct BoundDeltaTable {
    pub(crate) paths: DeltaPaths,
    pub(crate) data: ScopedStorage,
    pub(crate) coordinator: arco_delta::DeltaCommitCoordinator,
    pub(crate) analytical_location: Option<Redacted<String>>,
}

pub(crate) enum DeltaPublicationAccess {
    Authorize,
    ResumeSelected,
}

pub(crate) async fn resolve_native_delta_table(
    state: &AppState,
    ctx: &RequestContext,
    table_id: Uuid,
    access: DeltaPublicationAccess,
) -> Result<BoundDeltaTable, ApiError> {
    catalog_authority::reject_table_commit_for_control_v1(state, ctx)?;
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    // Selected intents skip the permission source, which normally checks
    // the bootstrap. Their prior grant cannot serve as an indexed pin.
    if matches!(access, DeltaPublicationAccess::ResumeSelected) {
        arco_catalog::metastore::ledger::MetastoreLedger::new(storage.clone())?
            .require_legacy_bootstrap()
            .await
            .map_err(|_| ApiError::from_status_and_message(503, "scope_not_ready"))?;
    }
    let authority = match access {
        DeltaPublicationAccess::ResumeSelected => {
            catalog_authority::resolve_delta_resume(state, ctx).await?
        }
        DeltaPublicationAccess::Authorize => catalog_authority::resolve_read(state, ctx).await?,
    };
    // The selected Flow intent already carries the authority for this append.
    // Root governance and placement are resolved on every owner invocation.
    if matches!(access, DeltaPublicationAccess::Authorize) {
        require_delta_modify(state, ctx, &authority, table_id).await?;
    }
    reject_event_stream_target(state, ctx, &storage, table_id).await?;
    let table = resolve_delta_table(&authority, table_id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("table not found: {table_id}")))?;
    if !table
        .table_type
        .as_deref()
        .is_some_and(|kind| kind.eq_ignore_ascii_case("managed"))
    {
        return Err(ApiError::conflict(
            "worker-pull output requires a managed Delta table",
        ));
    }

    // Worker-pull publication writes Delta receipts, and its coordinator can
    // recover a native client commit left in flight: after the scope's marker
    // those receipts record the request fingerprint, under the permit from
    // the write activation check (ADR-045 section 14.3).
    let permit = arco_catalog::authz::formats::new_format_permit_if_active(&storage)
        .await
        .map_err(ApiError::from)?;
    let mut bound = bind_delta_table(state, ctx, storage, &table, table_id).await?;
    if bound.paths != DeltaPaths::legacy(table_id) {
        return Err(ApiError::conflict(
            "worker-pull output requires the canonical managed Delta root",
        ));
    }
    if let Some(permit) = &permit {
        bound.coordinator = bound.coordinator.with_new_format_permit(permit)?;
    }
    Ok(bound)
}

async fn bind_delta_table(
    state: &AppState,
    ctx: &RequestContext,
    storage: ScopedStorage,
    table: &arco_catalog::writer::Table,
    table_id: Uuid,
) -> Result<BoundDeltaTable, ApiError> {
    let analytical = managed_delta::resolve_analytical_storage(
        state.managed_delta_storage.as_ref(),
        &storage,
        table,
    )
    .await?;
    let paths = if analytical.is_some() {
        DeltaPaths::legacy(table_id)
    } else {
        DeltaPaths::from_table_location(
            table_id,
            table.location.as_deref(),
            &ctx.tenant,
            &ctx.workspace,
        )?
    };
    reject_stream_table_alias(state, ctx, &storage, &paths).await?;
    let analytical_location =
        if analytical.is_some() {
            Some(table.location.clone().map(Redacted::new).ok_or_else(|| {
                ApiError::conflict("verified Delta placement has no table location")
            })?)
        } else {
            None
        };
    let data = analytical.unwrap_or_else(|| storage.clone());
    let coordinator = arco_delta::DeltaCommitCoordinator::with_paths(storage, paths.clone())
        .with_log_storage(data.clone());
    Ok(BoundDeltaTable {
        paths,
        data,
        coordinator,
        analytical_location,
    })
}

impl From<arco_delta::DeltaError> for ApiError {
    fn from(value: arco_delta::DeltaError) -> Self {
        match value {
            arco_delta::DeltaError::BadRequest { message } => Self::bad_request(message),
            arco_delta::DeltaError::Conflict { message } => Self::conflict(message),
            arco_delta::DeltaError::NotFound { message } => Self::not_found(message),
            arco_delta::DeltaError::Storage(e) => Self::from(e),
            arco_delta::DeltaError::Serialization { message } => Self::internal(message),
            error => Self::internal(error.to_string()),
        }
    }
}

#[cfg(test)]
mod adr045_replay_binding_tests {
    use std::sync::Arc;

    use arco_catalog::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
    };
    use arco_catalog::authz::ownership::workspace_request_caller;
    use arco_core::storage::MemoryBackend;

    use super::*;

    const TABLE: &str = "0190d2a0-0000-7000-8000-000000000001";
    const KEY: &str = "0190d2a0-0000-7000-8000-0000000000d1";

    fn storage() -> ScopedStorage {
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "analytics").expect("storage")
    }

    async fn publish_marker(storage: &ScopedStorage) {
        let marker = FormatCapabilityMarkerV1::new(
            storage.scope(),
            MarkerAttestation {
                attested_by: "operator".into(),
                drain_attestation: "drained".into(),
                attested_at_ms: 1,
            },
        )
        .expect("marker");
        publish_format_marker(storage, &marker)
            .await
            .expect("publish");
    }

    async fn replay(storage: &ScopedStorage, principal: Option<&str>) -> DeltaReplayBinding {
        let caller = workspace_request_caller("acme", "analytics", principal, "req");
        DeltaReplayBinding {
            storage: storage.clone(),
            table_id: TABLE.to_string(),
            idempotency_key: KEY.to_string(),
            bindings: request_replay_bindings(
                storage,
                caller.as_ref(),
                DELTA_COMMIT_OPERATION_FAMILY,
                "digest",
            )
            .await
            .expect("bindings"),
        }
    }

    /// Contract item 4 for native Delta commits: the reservation binds the
    /// key before the commit, so another principal is refused while the
    /// commit is pending and after it completes.
    #[tokio::test]
    async fn after_the_marker_the_key_is_bound_before_the_commit() {
        let storage = storage();
        publish_marker(&storage).await;
        let alice = replay(&storage, Some("alice")).await;
        let reserved = alice.reserve().await.expect("reserve").expect("reserved");
        let pending = load_delta_replay_index(&storage, TABLE, KEY)
            .await
            .expect("load")
            .expect("entry");
        assert_eq!(pending.binding.principal_id, "alice");
        assert_eq!(pending.committed_version, None);

        // Pending: another principal, or none, is refused before the
        // coordinator can replay anything.
        for principal in [Some("bob"), None] {
            let error = replay(&storage, principal)
                .await
                .reserve()
                .await
                .expect_err("binding mismatch");
            assert_eq!(error.status(), StatusCode::CONFLICT);
        }

        alice.complete(Some(&reserved), 4).await.expect("complete");
        let completed = load_delta_replay_index(&storage, TABLE, KEY)
            .await
            .expect("load")
            .expect("entry");
        assert_eq!(completed.committed_version, Some(4));
        replay(&storage, Some("alice"))
            .await
            .reserve()
            .await
            .expect("same principal");
        for principal in [Some("bob"), None] {
            let error = replay(&storage, principal)
                .await
                .reserve()
                .await
                .expect_err("binding mismatch");
            assert_eq!(error.status(), StatusCode::CONFLICT);
        }
    }

    /// Contract item 2 for native Delta commits.
    #[tokio::test]
    async fn before_the_marker_nothing_is_reserved_and_replays_are_unchanged() {
        let storage = storage();
        let alice = replay(&storage, Some("alice")).await;
        let reserved = alice.reserve().await.expect("admit");
        assert!(reserved.is_none());
        alice.complete(reserved.as_ref(), 4).await.expect("noop");
        assert!(
            load_delta_replay_index(&storage, TABLE, KEY)
                .await
                .expect("load")
                .is_none()
        );
        replay(&storage, Some("bob"))
            .await
            .reserve()
            .await
            .expect("no binding before the marker");
    }
}
