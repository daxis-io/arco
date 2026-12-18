//! Test-mounted recovery handler for the format-9001 qualification cut.

use std::sync::Arc;

use arco_catalog::qualification_inline::{
    CAP, CreateBinding, HEAD, Head, RecoveryAction, has_create_receipt, next_permit, pointer_sha256,
};
use arco_catalog::{CatalogAuthority, StateScope};
use arco_core::AuthorityScope;
use arco_core::audit::{
    DecisionAuditClass, DecisionAuditFields, DecisionAuditKind, DecisionAuditOutcome,
    DecisionAuditRecord, DecisionAuditScope, DecisionAuditSubmission,
};
use arco_core::storage::{WritePrecondition, WriteResult};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Extension, Json, Router};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::json;
use ulid::Ulid;

use crate::context::RequestContext;
use crate::error::ApiError;
use crate::server::AppState;

const OPERATION: &str = "catalog/test/reopen-head-cas";

pub(in crate::routes::control_store) fn routes() -> Router<Arc<AppState>> {
    Router::new().route("/control-store/test/catalog-reopen-cas", post(recover))
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RecoveryRequest {
    approval_id: Ulid,
    action: RecoveryAction,
    expected_version: String,
    pointer_sha256: String,
    create: CreateBinding,
    generation: u64,
    decision: String,
}

// The test server provisions these grants independently of the HTTP caller.
#[derive(Clone)]
struct Approvals(Arc<[Approval]>);

struct Approval {
    scope: AuthorityScope,
    operator: String,
    request: RecoveryRequest,
}

async fn recover(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Extension(approvals): Extension<Approvals>,
    Json(request): Json<RecoveryRequest>,
) -> Result<Response, ApiError> {
    if state.config.debug && state.config.posture.is_dev() {
        return Err(ApiError::forbidden(
            "recovery requires a verified operator token",
        ));
    }
    super::authorize_operator(&state, &ctx, OPERATION)?;
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let scope = StateScope::new(&ctx.tenant, &ctx.workspace, "catalog");
    CatalogAuthority::control_v1_bound(
        storage.clone(),
        scope,
        &state.catalog_authority_bindings(),
    )?;
    let principal = ctx.user_id.ok_or_else(ApiError::invalid_token)?;
    if !approvals.0.iter().any(|approval| {
        &approval.scope == storage.scope()
            && approval.operator == principal
            && approval.request == request
    }) {
        return Err(ApiError::forbidden("no exact recovery approval"));
    }
    if request.decision.trim().is_empty()
        || request.approval_id == Ulid::nil()
        || request.expected_version.trim().is_empty()
        || request.generation != request.action.source().1
        || request.pointer_sha256.len() != 64
        || !request
            .pointer_sha256
            .bytes()
            .all(|b| b.is_ascii_hexdigit())
    {
        return Err(ApiError::bad_request("malformed recovery approval"));
    }

    let (bytes, meta) = storage.get_bounded_with_meta(HEAD, CAP).await?;
    let mut head: Head = serde_json::from_slice(&bytes)
        .map_err(|_| ApiError::conflict("invalid selected catalog recovery HEAD"))?;
    if has_create_receipt(&storage, &head, &request.create)
        .await
        .map_err(|_| ApiError::conflict("selected catalog recovery evidence is invalid"))?
    {
        return Ok(Json(json!({
            "disposition": "receipt_committed",
            "requestId": ctx.request_id,
        }))
        .into_response());
    }
    if meta.version != request.expected_version
        || pointer_sha256(&head.pointer)? != request.pointer_sha256
    {
        return Err(ApiError::precondition_failed("catalog HEAD pin changed"));
    }
    head.native_create_retry = Some(
        next_permit(
            &head,
            request.action,
            request.action.source(),
            &request.pointer_sha256,
            &request.create,
            &request.decision,
        )
        .map_err(ApiError::conflict)?,
    );
    let image = serde_json::to_vec(&head)
        .map_err(|_| ApiError::conflict("could not encode catalog recovery HEAD"))?;
    if image.len() > CAP {
        return Err(ApiError::conflict(
            "catalog recovery HEAD exceeds its byte cap",
        ));
    }
    apply(
        &state,
        &storage,
        ctx.request_id,
        principal,
        &request,
        image.into(),
    )
    .await
}

async fn apply(
    state: &AppState,
    storage: &arco_core::ScopedStorage,
    request_id: String,
    principal: String,
    request: &RecoveryRequest,
    image: Bytes,
) -> Result<Response, ApiError> {
    let attempt = DecisionAuditRecord::new(
        DecisionAuditKind::Attempt,
        DecisionAuditFields {
            scope: DecisionAuditScope::new(storage.scope()),
            request_id,
            principal,
            securable: "catalog".into(),
            privilege: "recovery".into(),
            reason: format!(
                "{:?} approval {} decision {} pointer {}",
                request.action, request.approval_id, request.decision, request.pointer_sha256
            ),
            allow_via: Some(crate::audit::REASON_OPERATOR_GROUP.into()),
            watermark: request.expected_version.clone(),
            identity_cut: None,
            operation: OPERATION.into(),
        },
    );
    let claim = format!("test-recovery/approvals/{}", request.approval_id);
    if !matches!(
        storage
            .put_raw(
                &claim,
                Bytes::copy_from_slice(attempt.id().as_bytes()),
                WritePrecondition::DoesNotExist
            )
            .await?,
        WriteResult::Success { .. }
    ) {
        return Err(ApiError::conflict("recovery approval was already consumed"));
    }
    let sink = state.durable_audit();
    if !matches!(
        sink.submit(DecisionAuditClass::A, &attempt).await,
        Ok(DecisionAuditSubmission::Accepted)
    ) {
        return Err(ApiError::audit_unavailable().with_details(json!({"attemptId": attempt.id()})));
    }

    let (outcome, disposition) = match storage
        .put_raw(
            HEAD,
            image,
            WritePrecondition::MatchesVersion(request.expected_version.clone()),
        )
        .await
    {
        Ok(WriteResult::Success { version })
            if !version.is_empty() && version != request.expected_version =>
        {
            (DecisionAuditOutcome::Committed, "committed")
        }
        Ok(WriteResult::PreconditionFailed { .. }) => (DecisionAuditOutcome::Conflict, "stale"),
        _ => {
            return Ok((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "attemptId": attempt.id(), "disposition": "unresolved",
                })),
            )
                .into_response());
        }
    };

    if sink.record_outcome(&attempt, outcome).await.is_err() {
        return Ok((StatusCode::SERVICE_UNAVAILABLE, Json(json!({
            "attemptId": attempt.id(), "disposition": disposition, "auditOutcome": "unacknowledged",
        }))).into_response());
    }
    if outcome == DecisionAuditOutcome::Conflict {
        return Err(
            ApiError::precondition_failed("catalog HEAD version changed")
                .with_details(json!({"attemptId": attempt.id()})),
        );
    }
    Ok(Json(json!({"attemptId": attempt.id(), "disposition": disposition})).into_response())
}

mod tests;
