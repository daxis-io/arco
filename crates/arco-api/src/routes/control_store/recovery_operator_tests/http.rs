//! Test-mounted recovery handler for the format-9001 qualification cut.

use std::sync::Arc;

use arco_catalog::qualification_inline::{
    CAP, CreateBinding, HEAD, Head, RecoveryAction, has_create_receipt, next_permit, pointer_sha256,
};
use arco_catalog::{CatalogAuthority, StateScope};
use arco_core::audit::{
    DecisionAuditClass, DecisionAuditFields, DecisionAuditKind, DecisionAuditOutcome,
    DecisionAuditRecord, DecisionAuditScope, DecisionAuditSubmission,
};
use arco_core::storage::{WritePrecondition, WriteResult};
use arco_core::{AuthorityScope, ScopedStorage};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Extension, Json, Router};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use ulid::Ulid;

use crate::context::RequestContext;
use crate::error::ApiError;
use crate::server::AppState;

const OPERATION: &str = "catalog/test/reopen-head-cas";

pub(in crate::routes::control_store) fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/control-store/test/catalog-reopen-cas", post(recover))
        .route(
            "/control-store/test/catalog-reopen-reconcile",
            post(reconcile),
        )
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
    let (storage, principal) = admit(&state, &ctx, &approvals, &request)?;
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
    storage: &ScopedStorage,
    request_id: String,
    principal: String,
    request: &RecoveryRequest,
    image: Bytes,
) -> Result<Response, ApiError> {
    let scope = DecisionAuditScope::new(storage.scope());
    let binding = request_binding(&scope, &principal, request)?;
    let attempt = DecisionAuditRecord::new(
        DecisionAuditKind::Attempt,
        DecisionAuditFields {
            scope,
            request_id,
            principal,
            securable: "catalog".into(),
            privilege: "recovery".into(),
            reason: attempt_reason(request, &binding),
            allow_via: Some(crate::audit::REASON_OPERATOR_GROUP.into()),
            watermark: request.expected_version.clone(),
            identity_cut: None,
            operation: OPERATION.into(),
        },
    );
    let claim = ApprovalClaim {
        attempt_id: attempt.id().to_owned(),
        binding,
    };
    if !matches!(
        storage
            .put_raw(
                &claim_path(request),
                evidence_bytes(&claim)?,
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

    let image_sha256 = sha256(&image);
    let (outcome, disposition, version) = match storage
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
            (DecisionAuditOutcome::Committed, "committed", Some(version))
        }
        Ok(WriteResult::PreconditionFailed { .. }) => {
            (DecisionAuditOutcome::Conflict, "stale", None)
        }
        _ => return Ok(reconciliation_reply("unresolved", Some(attempt.id()))),
    };

    if sink.record_outcome(&attempt, outcome).await.is_err() {
        if let Some(version) = version {
            // Preserve a test-local witness only when the CAS was acknowledged
            // and the linked audit outcome could not be confirmed.
            let effect = AcknowledgedEffect {
                claim,
                version,
                image_sha256,
            };
            let _ = storage
                .put_raw(
                    &effect_path(attempt.id()),
                    evidence_bytes(&effect)?,
                    WritePrecondition::DoesNotExist,
                )
                .await;
        }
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

fn attempt_reason(request: &RecoveryRequest, binding: &str) -> String {
    format!(
        "{:?} approval {} binding {binding}",
        request.action, request.approval_id
    )
}

fn admit(
    state: &AppState,
    ctx: &RequestContext,
    approvals: &Approvals,
    request: &RecoveryRequest,
) -> Result<(ScopedStorage, String), ApiError> {
    if state.config.debug && state.config.posture.is_dev() {
        return Err(ApiError::forbidden(
            "recovery requires a verified operator token",
        ));
    }
    super::authorize_operator(state, ctx, OPERATION)?;
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let scope = StateScope::new(&ctx.tenant, &ctx.workspace, "catalog");
    CatalogAuthority::control_v1_bound(
        storage.clone(),
        scope,
        &state.catalog_authority_bindings(),
    )?;
    let principal = ctx.user_id.clone().ok_or_else(ApiError::invalid_token)?;
    if !approvals.0.iter().any(|approval| {
        &approval.scope == storage.scope()
            && approval.operator == principal
            && &approval.request == request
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

    Ok((storage, principal))
}

#[derive(PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ApprovalClaim {
    attempt_id: String,
    binding: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AcknowledgedEffect {
    claim: ApprovalClaim,
    version: String,
    image_sha256: String,
}

fn claim_path(request: &RecoveryRequest) -> String {
    format!("test-recovery/approvals/{}", request.approval_id)
}

fn effect_path(attempt_id: &str) -> String {
    format!("test-recovery/acknowledged-effects/{attempt_id}.json")
}

fn sha256(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn evidence_bytes(evidence: &impl Serialize) -> Result<Bytes, ApiError> {
    serde_json::to_vec(evidence)
        .map(Bytes::from)
        .map_err(|_| ApiError::audit_unavailable())
}

fn request_binding(
    scope: &DecisionAuditScope,
    principal: &str,
    request: &RecoveryRequest,
) -> Result<String, ApiError> {
    Ok(sha256(&evidence_bytes(&(scope, principal, request))?))
}

async fn read_evidence<T: serde::de::DeserializeOwned>(
    storage: &ScopedStorage,
    path: &str,
) -> Result<Option<T>, ApiError> {
    match storage.get_bounded_with_meta(path, CAP).await {
        Ok((bytes, _)) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| ApiError::audit_unavailable()),
        Err(arco_core::Error::NotFound(_)) => Ok(None),
        Err(_) => Err(ApiError::audit_unavailable()),
    }
}

fn reconciliation_reply(disposition: &str, attempt_id: Option<&str>) -> Response {
    let mut reply = json!({"disposition": disposition});
    if let Some(id) = attempt_id {
        reply["attemptId"] = json!(id);
    }
    let status = match disposition {
        "committed" | "stale" | "failed" => StatusCode::OK,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    };
    (status, Json(reply)).into_response()
}

async fn reconcile(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Extension(approvals): Extension<Approvals>,
    Json(request): Json<RecoveryRequest>,
) -> Result<Response, ApiError> {
    let (storage, principal) = admit(&state, &ctx, &approvals, &request)?;
    let scope = DecisionAuditScope::new(storage.scope());
    let binding = request_binding(&scope, &principal, &request)?;
    let Some(claim) = read_evidence::<ApprovalClaim>(&storage, &claim_path(&request)).await? else {
        return Ok(reconciliation_reply("unresolved", None));
    };
    if claim.binding != binding || claim.attempt_id.parse::<Ulid>().is_err() {
        return Err(ApiError::audit_unavailable());
    }
    let sink = state.durable_audit();
    let attempt = match sink.load_attempt(&scope, &claim.attempt_id).await {
        Ok(attempt) => attempt,
        Err(arco_core::Error::NotFound(_)) => {
            return Ok(reconciliation_reply("claimed_attempt_missing", None));
        }
        Err(_) => return Err(ApiError::audit_unavailable()),
    };
    let fields = attempt.fields();
    if fields.operation != OPERATION
        || fields.principal != principal
        || fields.watermark != request.expected_version
        || fields.reason != attempt_reason(&request, &binding)
    {
        return Err(ApiError::audit_unavailable());
    }
    let outcome = sink
        .attempt_outcome(&attempt)
        .await
        .map_err(|_| ApiError::audit_unavailable())?;
    if let Some(outcome) = outcome {
        let disposition = match outcome {
            DecisionAuditOutcome::Committed => "committed",
            DecisionAuditOutcome::Conflict => "stale",
            DecisionAuditOutcome::Failed => "failed",
        };
        return Ok(reconciliation_reply(disposition, Some(attempt.id())));
    }

    if !selected_acknowledged_effect(&storage, &claim, &request).await? {
        return Ok(reconciliation_reply("unresolved", Some(attempt.id())));
    }
    sink.record_outcome(&attempt, DecisionAuditOutcome::Committed)
        .await
        .map_err(|_| ApiError::audit_unavailable())?;
    Ok(reconciliation_reply("committed", Some(attempt.id())))
}

async fn selected_acknowledged_effect(
    storage: &ScopedStorage,
    claim: &ApprovalClaim,
    request: &RecoveryRequest,
) -> Result<bool, ApiError> {
    let Some(effect) =
        read_evidence::<AcknowledgedEffect>(storage, &effect_path(&claim.attempt_id)).await?
    else {
        return Ok(false);
    };
    if &effect.claim != claim
        || effect.version.is_empty()
        || effect.version == request.expected_version
    {
        return Err(ApiError::audit_unavailable());
    }
    let (bytes, meta) = match storage.get_bounded_with_meta(HEAD, CAP).await {
        Ok(selected) => selected,
        Err(arco_core::Error::NotFound(_)) => return Ok(false),
        Err(_) => return Err(ApiError::audit_unavailable()),
    };
    // There is no authoritative history here. A successor or republished image
    // cannot substitute for the exact acknowledged version.
    if effect.version != meta.version || effect.image_sha256 != sha256(&bytes) {
        return Ok(false);
    }
    let head = serde_json::from_slice(&bytes).map_err(|_| ApiError::audit_unavailable())?;
    has_create_receipt(storage, &head, &request.create)
        .await
        .map(|has_receipt| !has_receipt)
        .map_err(|_| ApiError::audit_unavailable())
}

mod tests;
