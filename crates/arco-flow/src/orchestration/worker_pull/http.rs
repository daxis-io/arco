use super::{
    AcceptedWake, AdvanceReply, ClaimReply, PullError, PullResult, WakeActivation, WakeDelivery,
    WakeRepairPlan, WorkerPull, hmac,
};
use arco_worker_contract::{
    HeartbeatRequest, HeartbeatResponse, TaskCompletedRequest, TaskCompletedResponse,
    TaskStartedRequest, TaskStartedResponse,
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State},
    http::{
        HeaderMap, StatusCode,
        header::{AUTHORIZATION, CACHE_CONTROL},
    },
    response::{IntoResponse, Response},
    routing::{get, post},
};
use hmac::Mac;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ClaimRequest {
    request_id: String,
}

impl WorkerPull {
    /// Serves the pull, worker callback, and manual control routes.
    pub fn router(&self) -> Router {
        self.execution_routes()
            .route("/run", post(advance))
            .with_state(self.clone())
    }

    /// Serves execution routes for a host that handles owner recovery before advancing.
    pub fn execution_router(&self) -> Router {
        self.execution_routes().with_state(self.clone())
    }

    fn execution_routes(&self) -> Router<Self> {
        let routes = Router::new();
        // Only the wake draft serves its delivery routes.
        let routes = if self.durable_wake_draft {
            routes
                .route("/wakes", get(pending_wakes))
                .route("/wakes/repair-plan", get(wake_repair_plan))
                .route("/wakes/activate", post(activate_wake_delivery))
                .route("/wakes/deliver", post(deliver_wake))
        } else {
            routes
        };
        routes
            .route("/api/v1/tasks/claim", post(claim))
            .route("/api/v1/tasks/:task_id/started", post(started))
            .route("/api/v1/tasks/:task_id/heartbeat", post(heartbeat))
            .route("/api/v1/tasks/:task_id/completed", post(completed))
            .layer(DefaultBodyLimit::max(64 * 1024))
    }

    /// Checks the configured control credential before owner reconciliation.
    ///
    /// # Errors
    ///
    /// Returns an authorization error for a different credential.
    pub fn authorize_control(&self, token: &str) -> PullResult<()> {
        if self.credential_matches(self.config.control_token.expose_str(), token) {
            Ok(())
        } else {
            Err(PullError::Unauthorized)
        }
    }
    fn credential_matches(&self, expected: &str, actual: &str) -> bool {
        let mut verifier = hmac(self.config.claim_key.expose());
        verifier.update(b"arco/flow/worker-pull/session/v1");
        let mut signer = verifier.clone();
        signer.update(expected.as_bytes());
        verifier.update(actual.as_bytes());
        verifier
            .verify_slice(&signer.finalize().into_bytes())
            .is_ok()
    }
}

impl IntoResponse for PullError {
    fn into_response(self) -> Response {
        if let Some(message) = self.workspace_refusal_message() {
            return crate::service::flow_conflict_response_with_code(
                self.workspace_conflict_code(),
                &message,
            );
        }
        let (status, message) = match self {
            Self::Invalid(message) => (StatusCode::BAD_REQUEST, message),
            Self::Unauthorized => (StatusCode::UNAUTHORIZED, "invalid worker-pull credential"),
            Self::RunNotFound => (StatusCode::NOT_FOUND, "run not found"),
            Self::Conflict(message) => (StatusCode::CONFLICT, message),
            Self::Retryable(message) => (StatusCode::SERVICE_UNAVAILABLE, message),
            Self::Authority(error) => {
                tracing::warn!(%error, "worker-pull authority needs retry");
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "worker-pull authority needs retry",
                )
            }
        };
        (status, Json(serde_json::json!({ "error": message }))).into_response()
    }
}

fn bearer(headers: &HeaderMap) -> PullResult<&str> {
    let (scheme, token) = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .ok_or(PullError::Unauthorized)?;
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() || token.len() > 128 {
        return Err(PullError::Unauthorized);
    }
    Ok(token)
}

async fn advance(
    State(host): State<WorkerPull>,
    headers: HeaderMap,
) -> PullResult<Json<AdvanceReply>> {
    host.authorize_control(bearer(&headers)?)?;
    host.advance().await.map(Json)
}

async fn pending_wakes(
    State(host): State<WorkerPull>,
    headers: HeaderMap,
) -> PullResult<Json<Vec<AcceptedWake>>> {
    host.authorize_control(bearer(&headers)?)?;
    host.pending_wakes().await.map(Json)
}

async fn wake_repair_plan(
    State(host): State<WorkerPull>,
    headers: HeaderMap,
) -> PullResult<impl IntoResponse> {
    host.authorize_control(bearer(&headers)?)?;
    let plan: WakeRepairPlan = host.wake_repair_plan().await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(plan)))
}

async fn activate_wake_delivery(
    State(host): State<WorkerPull>,
    headers: HeaderMap,
) -> PullResult<Json<WakeActivation>> {
    host.authorize_control(bearer(&headers)?)?;
    host.activate_wake_delivery().await.map(Json)
}

async fn deliver_wake(
    State(host): State<WorkerPull>,
    headers: HeaderMap,
    Json(delivery): Json<AcceptedWake>,
) -> PullResult<Json<WakeDelivery>> {
    host.authorize_control(bearer(&headers)?)?;
    host.deliver_wake(&delivery).await.map(Json)
}

async fn claim(
    State(host): State<WorkerPull>,
    headers: HeaderMap,
    Json(body): Json<ClaimRequest>,
) -> PullResult<Json<ClaimReply>> {
    let token = bearer(&headers)?;
    let session = host
        .config
        .sessions
        .iter()
        .find_map(|(id, key)| {
            host.credential_matches(key.expose_str(), token)
                .then_some(id)
        })
        .ok_or(PullError::Unauthorized)?;
    host.claim(session, &body.request_id).await.map(Json)
}

async fn started(
    State(host): State<WorkerPull>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<TaskStartedRequest>,
) -> PullResult<Json<TaskStartedResponse>> {
    host.started(&task_id, bearer(&headers)?, &body)
        .await
        .map(Json)
}

async fn heartbeat(
    State(host): State<WorkerPull>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<HeartbeatRequest>,
) -> PullResult<Json<HeartbeatResponse>> {
    host.heartbeat(&task_id, bearer(&headers)?, &body)
        .await
        .map(Json)
}

async fn completed(
    State(host): State<WorkerPull>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<TaskCompletedRequest>,
) -> PullResult<Json<TaskCompletedResponse>> {
    host.completed(&task_id, bearer(&headers)?, &body)
        .await
        .map(Json)
}
