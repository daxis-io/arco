//! HTTP admission proof with a real local HEAD CAS. Stock catalog transactions
//! prepare compatible pointers for the fixture. The CAS does not encode the
//! experimental fence/reopen state machine.

use std::sync::Arc;
use std::time::Duration;

use arco_catalog::state_store::ControlMvpPaths;
use arco_catalog::{
    CatalogAuthority, CatalogProjectionNotifier, ControlCatalogAuthority, ProjectionIntentV1,
    StateScope, WriteOptions,
};
use arco_core::audit::{
    DecisionAuditClass, DecisionAuditFields, DecisionAuditKind, DecisionAuditOutcome,
    DecisionAuditRecord, DecisionAuditScope, DecisionAuditSubmission, DurableAuditSink,
};
use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};
use arco_core::{AuthorityScope, ScopedStorage};
use arco_test_utils::storage::TracingMemoryBackend;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use axum::routing::post;
use axum::{Extension, Json, Router};
use bytes::Bytes;
use serde::Deserialize;
use serde_json::{Value, json};
use tower::ServiceExt;

use super::{
    AttemptAckGate, AuditStorage, OPERATOR_GROUP, TENANT, WORKSPACE, bearer, config, puts,
};
use crate::context::RequestContext;
use crate::error::ApiError;
use crate::server::{AppState, Server};

const URI: &str = "/internal/control-store/test/catalog-reopen-cas";
const OPERATION: &str = "catalog/test/reopen-head-cas";
const TIMEOUT: Duration = Duration::from_secs(5);

pub(in crate::routes::control_store) fn routes() -> Router<Arc<AppState>> {
    Router::new().route(
        "/control-store/test/catalog-reopen-cas",
        post(local_head_cas),
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LocalCasRequest {
    expected_version: String,
}

#[derive(Clone)]
struct PreparedHead(Bytes);

async fn local_head_cas(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Extension(prepared): Extension<PreparedHead>,
    Json(request): Json<LocalCasRequest>,
) -> Result<Json<Value>, ApiError> {
    super::authorize_operator(&state, &ctx, OPERATION)?;
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let scope = StateScope::new(&ctx.tenant, &ctx.workspace, "catalog");
    let _authority = CatalogAuthority::control_v1_bound(
        storage.clone(),
        scope,
        &state.catalog_authority_bindings(),
    )?;
    let scope = AuthorityScope::workspace(&ctx.tenant, &ctx.workspace)?;
    let attempt = DecisionAuditRecord::new(
        DecisionAuditKind::Attempt,
        DecisionAuditFields {
            scope: DecisionAuditScope::new(&scope),
            request_id: ctx.request_id,
            principal: ctx.user_id.ok_or_else(ApiError::invalid_token)?,
            securable: "catalog".into(),
            privilege: "recovery".into(),
            reason: "local HEAD CAS proof".into(),
            allow_via: Some(crate::audit::REASON_OPERATOR_GROUP.into()),
            watermark: request.expected_version.clone(),
            identity_cut: None,
            operation: OPERATION.into(),
        },
    );
    let sink = state.durable_audit();
    if sink.submit(DecisionAuditClass::A, &attempt).await? != DecisionAuditSubmission::Accepted {
        return Err(ApiError::audit_unavailable());
    }

    match storage
        .put_raw(
            &ControlMvpPaths::new("catalog").current_pointer(),
            prepared.0,
            WritePrecondition::MatchesVersion(request.expected_version),
        )
        .await?
    {
        WriteResult::Success { version } => {
            sink.record_outcome(&attempt, DecisionAuditOutcome::Committed)
                .await?;
            Ok(Json(json!({"attemptId": attempt.id(), "version": version})))
        }
        WriteResult::PreconditionFailed { .. } => {
            sink.record_outcome(&attempt, DecisionAuditOutcome::Conflict)
                .await?;
            Err(
                ApiError::precondition_failed("catalog HEAD version changed")
                    .with_details(json!({"attemptId": attempt.id()})),
            )
        }
    }
}

struct QuietProjectionNotifier;

impl CatalogProjectionNotifier for QuietProjectionNotifier {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

struct Fixture {
    router: Router,
    trace: TracingMemoryBackend,
    gate: Arc<AttemptAckGate>,
    scope: AuthorityScope,
    head: String,
    original: Bytes,
    version: String,
    prepared: Bytes,
}

impl Fixture {
    async fn new(lose_attempt_ack: bool) -> Self {
        let scope = AuthorityScope::workspace(TENANT, WORKSPACE).expect("fixture scope");
        let trace = TracingMemoryBackend::new();
        let storage = ScopedStorage::new(Arc::new(trace.clone()), TENANT, WORKSPACE)
            .expect("fixture storage");
        let authority = ControlCatalogAuthority::new(
            storage.clone(),
            StateScope::new(TENANT, WORKSPACE, "catalog"),
        )
        .expect("fixture authority")
        .with_projection_notifier(Arc::new(QuietProjectionNotifier));
        let path = ControlMvpPaths::new("catalog").current_pointer();
        let mut heads = Vec::new();
        for name in ["initial", "prepared"] {
            authority
                .create_catalog(name, None, WriteOptions::default())
                .await
                .expect("stock catalog create");
            heads.push(storage.get_raw(&path).await.expect("stock catalog HEAD"));
        }
        let [original, prepared]: [Bytes; 2] = heads.try_into().expect("two stock HEADs");
        assert_ne!(original, prepared);
        let WriteResult::Success { version } = storage
            .put_raw(&path, original.clone(), WritePrecondition::None)
            .await
            .expect("reset fixture to the initial pointer")
        else {
            panic!("fixture reset must succeed");
        };
        let gate = Arc::new(AttemptAckGate::default());
        let backend = Arc::new(AuditStorage {
            trace: trace.clone(),
            lose_attempt_ack,
            attempt_ack_gate: Some(Arc::clone(&gate)),
        });
        let router = Server::with_storage_backend(
            crate::config::Config {
                control_store_operator_endpoints: true,
                ..config()
            },
            backend,
        )
        .test_router()
        .layer(Extension(PreparedHead(prepared.clone())));
        trace.clear_operations();
        Self {
            router,
            trace,
            gate,
            head: format!("{}/{path}", scope.prefix()),
            scope,
            original,
            version,
            prepared,
        }
    }

    async fn post(&self, workspace: &str, group: &str) -> Response {
        let request = Request::post(URI)
            .header("authorization", bearer(workspace, group))
            .header("x-request-id", "http-reopen-proof")
            .header("x-workspace-id", WORKSPACE)
            .header("x-groups", OPERATOR_GROUP)
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"expectedVersion": self.version}).to_string(),
            ))
            .expect("build HTTP request");
        tokio::time::timeout(TIMEOUT, self.router.clone().oneshot(request))
            .await
            .expect("HTTP request completed")
            .expect("dispatch HTTP request")
    }

    async fn assert_head(&self, bytes: &Bytes, version: &str) {
        assert_eq!(
            &self.trace.get(&self.head).await.expect("HEAD bytes"),
            bytes
        );
        let meta = self
            .trace
            .head(&self.head)
            .await
            .expect("read HEAD metadata")
            .expect("HEAD exists");
        assert_eq!(meta.version, version);
    }

    fn attempt_before_authority_write(&self) -> String {
        let writes = puts(&self.trace);
        let [(path, WritePrecondition::DoesNotExist)] = writes.as_slice() else {
            panic!("only the audit attempt PUT may precede acknowledgement: {writes:?}");
        };
        path.strip_prefix(&format!(
            "{}/decision-audit/v1/attempts/",
            self.scope.prefix()
        ))
        .and_then(|name| name.strip_suffix(".json"))
        .expect("same-scope audit attempt path")
        .to_owned()
    }

    async fn wait_for_persisted_attempt(&self) -> String {
        tokio::time::timeout(TIMEOUT, self.gate.persisted.notified())
            .await
            .expect("request reached audit storage before acknowledgement");
        self.assert_head(&self.original, &self.version).await;
        self.attempt_before_authority_write()
    }

    async fn assert_outcome(&self, id: &str, outcome: Option<DecisionAuditOutcome>) {
        let sink = DurableAuditSink::new(Arc::new(self.trace.clone()));
        let attempt = sink
            .load_attempt(&DecisionAuditScope::new(&self.scope), id)
            .await
            .expect("read durable attempt from a fresh sink");
        assert_eq!(attempt.fields().principal, "recovery-operator");
        assert_eq!(attempt.fields().request_id, "http-reopen-proof");
        assert_eq!(attempt.fields().operation, OPERATION);
        assert_eq!(attempt.fields().watermark, self.version);
        assert_eq!(
            sink.attempt_outcome(&attempt)
                .await
                .expect("read linked outcome"),
            outcome
        );
    }

    fn assert_final_writes(&self, id: &str, authority_puts: usize) {
        let prefix = self.scope.prefix();
        let writes = puts(&self.trace);
        let [
            (attempt, WritePrecondition::DoesNotExist),
            head_puts @ ..,
            (outcome, WritePrecondition::DoesNotExist),
        ] = writes.as_slice()
        else {
            panic!("expected audit attempt, authority PUTs and linked outcome: {writes:?}");
        };
        assert_eq!(
            attempt,
            &format!("{prefix}/decision-audit/v1/attempts/{id}.json")
        );
        assert_eq!(
            head_puts.len(),
            authority_puts,
            "unexpected authority PUTs: {head_puts:?}"
        );
        assert!(head_puts.iter().all(|(path, condition)|
            path == &self.head && matches!(condition, WritePrecondition::MatchesVersion(version) if version == &self.version)
        ), "unexpected authority PUTs: {head_puts:?}");
        assert_eq!(
            outcome,
            &format!("{prefix}/decision-audit/v1/outcomes/{id}.json")
        );
    }
}

async fn body(response: Response) -> Value {
    serde_json::from_slice(
        &to_bytes(response.into_body(), 8192)
            .await
            .expect("HTTP body"),
    )
    .expect("JSON body")
}

#[tokio::test]
async fn wrong_verified_group_leaves_authority_unchanged() {
    let fixture = Fixture::new(false).await;
    let response = fixture.post(WORKSPACE, "ordinary").await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(
        body(response).await["message"]
            .as_str()
            .expect("error message")
            .contains("require operator authority")
    );
    assert!(puts(&fixture.trace).is_empty());
    fixture
        .assert_head(&fixture.original, &fixture.version)
        .await;
}

#[tokio::test]
async fn wrong_verified_workspace_leaves_authority_unchanged() {
    let fixture = Fixture::new(false).await;
    let response = fixture.post("other", OPERATOR_GROUP).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(
        body(response).await["message"]
            .as_str()
            .expect("error message")
            .contains("control catalog authority requires an exact control/v1 root binding")
    );
    assert!(puts(&fixture.trace).is_empty());
    fixture
        .assert_head(&fixture.original, &fixture.version)
        .await;
}

#[tokio::test]
async fn persisted_attempt_without_acknowledgement_leaves_authority_unchanged() {
    let fixture = Fixture::new(true).await;
    let response = fixture.post(WORKSPACE, OPERATOR_GROUP).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body(response).await["code"], "audit_unavailable");
    let id = fixture.attempt_before_authority_write();
    fixture
        .assert_head(&fixture.original, &fixture.version)
        .await;
    fixture.assert_outcome(&id, None).await;
}

#[tokio::test]
async fn acknowledged_attempt_precedes_one_same_scope_cas_and_committed_outcome() {
    let fixture = Fixture::new(false).await;
    let (response, id) = tokio::join!(fixture.post(WORKSPACE, OPERATOR_GROUP), async {
        let id = fixture.wait_for_persisted_attempt().await;
        fixture.assert_outcome(&id, None).await;
        fixture.gate.release.notify_one();
        id
    });
    assert_eq!(response.status(), StatusCode::OK);
    let reply = body(response).await;
    assert_eq!(reply["attemptId"], id);
    let version = reply["version"].as_str().expect("committed version");
    assert_ne!(version, fixture.version);
    fixture.assert_head(&fixture.prepared, version).await;
    fixture.assert_final_writes(&id, 1);
    fixture
        .assert_outcome(&id, Some(DecisionAuditOutcome::Committed))
        .await;
}

#[tokio::test]
async fn stale_cas_leaves_intervening_authority_version_and_records_conflict() {
    let fixture = Fixture::new(false).await;
    let (response, (id, winning_version)) =
        tokio::join!(fixture.post(WORKSPACE, OPERATOR_GROUP), async {
            let id = fixture.wait_for_persisted_attempt().await;
            // Republish the same valid pointer to isolate storage version fencing from byte equality.
            let WriteResult::Success { version } = fixture
                .trace
                .put(
                    &fixture.head,
                    fixture.original.clone(),
                    WritePrecondition::MatchesVersion(fixture.version.clone()),
                )
                .await
                .expect("intervening writer")
            else {
                panic!("intervening writer must win");
            };
            assert_ne!(version, fixture.version);
            fixture.gate.release.notify_one();
            (id, version)
        });
    assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
    assert_eq!(body(response).await["details"]["attemptId"], id);
    fixture
        .assert_head(&fixture.original, &winning_version)
        .await;
    fixture.assert_final_writes(&id, 2);
    fixture
        .assert_outcome(&id, Some(DecisionAuditOutcome::Conflict))
        .await;
}
