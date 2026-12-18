use std::collections::BTreeMap;
use std::time::Duration;

use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::authz::ownership::workspace_request_caller;
use arco_catalog::qualification_inline::{CreateRetry, VERSION};
use arco_catalog::{
    ArcoStateReader, CatalogProjectionNotifier, ControlCatalogAuthority, ControlMvpPaths,
    ControlMvpStateStore, ProjectionIntentV1, ScanRequest, WriteOptions,
};
use arco_core::audit::DurableAuditSink;
use arco_core::storage::StorageBackend;
use arco_core::{ReplayBinding, ScopedStorage};
use arco_test_utils::storage::TracingMemoryBackend;
use axum::body::{Body, to_bytes};
use axum::http::Request;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use tower::ServiceExt;

use super::super::{
    AuditStorage, OPERATOR_GROUP, PutGate, TENANT, WORKSPACE, bearer_for, config, puts,
};
use super::*;
use crate::server::Server;

mod process_restart;

const URI: &str = "/internal/control-store/test/catalog-reopen-cas";
const RECONCILE_URI: &str = "/internal/control-store/test/catalog-reopen-reconcile";
const OPERATOR: &str = "recovery-operator";
const TIMEOUT: Duration = Duration::from_secs(5);

struct QuietProjectionNotifier;

impl CatalogProjectionNotifier for QuietProjectionNotifier {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

struct Fixture {
    trace: TracingMemoryBackend,
    storage: ScopedStorage,
    head: String,
    original: Bytes,
    winner: Bytes,
    fence: RecoveryRequest,
}

struct Seed {
    storage: ScopedStorage,
    head: String,
    original: Bytes,
    winner: Bytes,
    fence: RecoveryRequest,
}

impl Seed {
    async fn new(backend: Arc<dyn StorageBackend>) -> Self {
        let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
        let scope = StateScope::new(TENANT, WORKSPACE, "catalog");
        let authority = ControlCatalogAuthority::new(storage.clone(), scope.clone())
            .unwrap()
            .with_projection_notifier(Arc::new(QuietProjectionNotifier));
        let marker = FormatCapabilityMarkerV1::new(
            storage.scope(),
            MarkerAttestation {
                attested_by: "fixture".into(),
                drain_attestation: "fixture".into(),
                attested_at_ms: 1,
            },
        )
        .unwrap();
        publish_format_marker(&storage, &marker).await.unwrap();
        authority
            .create_catalog("initial", None, WriteOptions::default())
            .await
            .unwrap();
        let pointer = serde_json::from_slice(&storage.get_raw(HEAD).await.unwrap()).unwrap();
        let paths = ControlMvpPaths::new("catalog");
        let before = storage.list(&paths.base_prefix()).await.unwrap();
        let caller =
            workspace_request_caller(TENANT, WORKSPACE, Some("create-caller"), "create").unwrap();
        authority
            .create_catalog(
                "private_create_response",
                Some("private description"),
                WriteOptions::default()
                    .with_idempotency_key("create-key")
                    .with_caller(caller),
            )
            .await
            .unwrap();

        let store = ControlMvpStateStore::new(storage.clone(), scope).unwrap();
        let receipts = store.scan(ScanRequest::new(vec![3])).await.unwrap();
        let receipt = receipts
            .entries()
            .iter()
            .find_map(|entry| {
                let value: Value = serde_json::from_slice(entry.value().bytes()).unwrap();
                value.get("binding").map(|binding| CreateBinding {
                    receipt_key: entry.key().to_vec(),
                    caller: serde_json::from_value(binding.clone()).unwrap(),
                })
            })
            .unwrap();
        let prefix = storage.scope().prefix();
        let mut inline = BTreeMap::new();
        for path in storage.list(&paths.base_prefix()).await.unwrap() {
            if path.as_str() != HEAD && !before.contains(&path) {
                inline.insert(
                    path.as_str().to_owned(),
                    STANDARD.encode(storage.get_raw(path.as_str()).await.unwrap()),
                );
                backend.delete(&format!("{prefix}/{path}")).await.unwrap();
            }
        }
        assert_eq!(inline.len(), 4);
        let winner = encode(&Head {
            format_version: VERSION,
            pointer: serde_json::from_slice(&storage.get_raw(HEAD).await.unwrap()).unwrap(),
            inline,
            native_create_retry: None,
        });
        let digest = pointer_sha256(&pointer).unwrap();
        let original = encode(&Head {
            format_version: VERSION,
            pointer,
            inline: BTreeMap::new(),
            native_create_retry: Some(CreateRetry::Spent {
                pointer_sha256: Some(digest.clone()),
                request: Some(receipt.clone()),
                generation: Some(2),
                decision: None,
            }),
        });
        let head = format!("{prefix}/{HEAD}");
        let version = put_head(
            backend.as_ref(),
            &head,
            original.clone(),
            WritePrecondition::None,
        )
        .await;
        Self {
            storage,
            head,
            original,
            winner,
            fence: RecoveryRequest {
                approval_id: Ulid::new(),
                action: RecoveryAction::Fence,
                expected_version: version,
                pointer_sha256: digest,
                create: receipt,
                generation: 2,
                decision: "fixture-recovery-decision".into(),
            },
        }
    }
}

impl Fixture {
    async fn new() -> Self {
        let trace = TracingMemoryBackend::new();
        let Seed {
            storage,
            head,
            original,
            winner,
            fence,
        } = Seed::new(Arc::new(trace.clone())).await;
        trace.clear_operations();
        Self {
            trace,
            storage,
            head,
            original,
            winner,
            fence,
        }
    }

    fn router(
        &self,
        requests: &[RecoveryRequest],
        gate: Option<Arc<PutGate>>,
        lose_attempt_ack: bool,
        lose_head_ack: bool,
    ) -> Router {
        self.router_with_faults(
            requests,
            AuditStorage {
                lose_attempt_ack,
                lose_head_ack,
                attempt_ack_gate: gate,
                ..AuditStorage::default()
            },
        )
    }

    fn router_with_faults(&self, requests: &[RecoveryRequest], faults: AuditStorage) -> Router {
        operator_router(
            Arc::new(AuditStorage {
                trace: self.trace.clone(),
                ..faults
            }),
            self.storage.scope(),
            requests,
        )
    }

    async fn assert_head(&self, bytes: &Bytes, version: &str) {
        assert_eq!(&self.trace.get(&self.head).await.unwrap(), bytes);
        assert_eq!(self.trace.version(&self.head).unwrap(), version);
    }

    fn assert_no_authority_writes(&self) {
        assert!(
            !puts(&self.trace)
                .iter()
                .any(|(path, _)| path.contains("/control/v1/"))
        );
    }

    fn attempt_before_authority_write(&self, request: &RecoveryRequest) -> String {
        let writes = puts(&self.trace);
        let [
            (claim, WritePrecondition::DoesNotExist),
            (attempt, WritePrecondition::DoesNotExist),
        ] = writes.as_slice()
        else {
            panic!(
                "only approval consumption and the attempt may precede acknowledgement: {writes:?}"
            );
        };
        let prefix = self.storage.scope().prefix();
        assert_eq!(
            claim,
            &format!("{prefix}/test-recovery/approvals/{}", request.approval_id)
        );
        attempt
            .strip_prefix(&format!("{prefix}/decision-audit/v1/attempts/"))
            .and_then(|name| name.strip_suffix(".json"))
            .unwrap()
            .to_owned()
    }

    async fn assert_outcome(
        &self,
        request: &RecoveryRequest,
        id: &str,
        outcome: Option<DecisionAuditOutcome>,
    ) {
        let sink = DurableAuditSink::new(Arc::new(self.trace.clone()));
        let attempt = sink
            .load_attempt(&DecisionAuditScope::new(self.storage.scope()), id)
            .await
            .unwrap();
        assert_eq!(attempt.fields().principal, OPERATOR);
        assert_eq!(attempt.fields().request_id, "http-reopen-proof");
        assert_eq!(attempt.fields().operation, OPERATION);
        assert_eq!(attempt.fields().watermark, request.expected_version);
        assert!(
            attempt
                .fields()
                .reason
                .contains(&request.approval_id.to_string())
        );
        assert_eq!(sink.attempt_outcome(&attempt).await.unwrap(), outcome);
    }

    fn assert_final_writes(&self, request: &RecoveryRequest, id: &str, authority_puts: usize) {
        let prefix = self.storage.scope().prefix();
        let writes = puts(&self.trace);
        let [
            (claim, WritePrecondition::DoesNotExist),
            (attempt, WritePrecondition::DoesNotExist),
            head_puts @ ..,
            (outcome, WritePrecondition::DoesNotExist),
        ] = writes.as_slice()
        else {
            panic!(
                "expected approval claim, audit attempt, authority PUTs and linked outcome: {writes:?}"
            );
        };
        assert_eq!(
            claim,
            &format!("{prefix}/test-recovery/approvals/{}", request.approval_id)
        );
        assert_eq!(
            attempt,
            &format!("{prefix}/decision-audit/v1/attempts/{id}.json")
        );
        assert_eq!(head_puts.len(), authority_puts);
        assert!(head_puts.iter().all(|(path, condition)|
            path == &self.head && matches!(condition, WritePrecondition::MatchesVersion(version) if version == &request.expected_version)
        ));
        assert_eq!(
            outcome,
            &format!("{prefix}/decision-audit/v1/outcomes/{id}.json")
        );
    }

    async fn cas(&self, bytes: Bytes, expected: String) -> String {
        put_head(
            &self.trace,
            &self.head,
            bytes,
            WritePrecondition::MatchesVersion(expected),
        )
        .await
    }
}

fn operator_router(
    backend: Arc<dyn StorageBackend>,
    scope: &AuthorityScope,
    requests: &[RecoveryRequest],
) -> Router {
    let approvals = requests
        .iter()
        .map(|request| Approval {
            scope: scope.clone(),
            operator: OPERATOR.into(),
            request: request.clone(),
        })
        .collect();
    Server::with_storage_backend(
        crate::config::Config {
            control_store_operator_endpoints: true,
            ..config()
        },
        backend,
    )
    .test_router()
    .layer(Extension(Approvals(approvals)))
}

fn encode(head: &Head) -> Bytes {
    serde_json::to_vec(head).unwrap().into()
}

async fn put_head(
    trace: &dyn StorageBackend,
    path: &str,
    bytes: Bytes,
    condition: WritePrecondition,
) -> String {
    let WriteResult::Success { version } = trace.put(path, bytes, condition).await.unwrap() else {
        panic!("fixture HEAD PUT lost");
    };
    version
}

async fn post_as(
    router: Router,
    uri: &str,
    request: Value,
    workspace: &str,
    group: &str,
    principal: &str,
) -> Response {
    let request = Request::post(uri)
        .header("authorization", bearer_for(workspace, group, principal))
        .header("x-request-id", "http-reopen-proof")
        .header("x-workspace-id", WORKSPACE)
        .header("x-groups", OPERATOR_GROUP)
        .header("content-type", "application/json")
        .body(Body::from(request.to_string()))
        .unwrap();
    tokio::time::timeout(TIMEOUT, router.oneshot(request))
        .await
        .unwrap()
        .unwrap()
}

async fn post(router: Router, request: &RecoveryRequest) -> Response {
    post_as(
        router,
        URI,
        json!(request),
        WORKSPACE,
        OPERATOR_GROUP,
        OPERATOR,
    )
    .await
}

async fn body(response: Response) -> Value {
    serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap()
}

#[tokio::test]
async fn wrong_verified_group_workspace_and_subject_leave_authority_unchanged() {
    let fixture = Fixture::new().await;
    let router = fixture.router(std::slice::from_ref(&fixture.fence), None, false, false);
    for (workspace, group, principal, status, reason) in [
        (
            WORKSPACE,
            "ordinary",
            OPERATOR,
            StatusCode::FORBIDDEN,
            "require operator authority",
        ),
        (
            "other",
            OPERATOR_GROUP,
            OPERATOR,
            StatusCode::BAD_REQUEST,
            "requires an exact control/v1 root binding",
        ),
        (
            WORKSPACE,
            OPERATOR_GROUP,
            "other-operator",
            StatusCode::FORBIDDEN,
            "no exact recovery approval",
        ),
    ] {
        let response = post_as(
            router.clone(),
            URI,
            json!(fixture.fence),
            workspace,
            group,
            principal,
        )
        .await;
        assert_eq!(response.status(), status);
        assert!(
            body(response).await["message"]
                .as_str()
                .unwrap()
                .contains(reason)
        );
        assert!(puts(&fixture.trace).is_empty());
        fixture
            .assert_head(&fixture.original, &fixture.fence.expected_version)
            .await;
    }
}

#[tokio::test]
async fn persisted_attempt_without_acknowledgement_leaves_authority_unchanged() {
    let fixture = Fixture::new().await;
    let router = fixture.router(std::slice::from_ref(&fixture.fence), None, true, false);
    let response = post(router.clone(), &fixture.fence).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let reply = body(response).await;
    let id = fixture.attempt_before_authority_write(&fixture.fence);
    assert_eq!(reply["code"], "audit_unavailable");
    assert_eq!(reply["details"]["attemptId"], id);
    fixture
        .assert_head(&fixture.original, &fixture.fence.expected_version)
        .await;
    fixture.assert_outcome(&fixture.fence, &id, None).await;

    fixture.trace.clear_operations();
    assert_eq!(
        post(router, &fixture.fence).await.status(),
        StatusCode::CONFLICT
    );
    fixture.assert_no_authority_writes();
    fixture
        .assert_head(&fixture.original, &fixture.fence.expected_version)
        .await;
}

#[tokio::test]
async fn fence_then_reopen_preserve_the_cut_and_old_create_loses() {
    let fixture = Fixture::new().await;
    let gate = Arc::new(PutGate::default());
    let router = fixture.router(
        std::slice::from_ref(&fixture.fence),
        Some(gate.clone()),
        false,
        false,
    );
    let (response, id) = tokio::join!(post(router, &fixture.fence), async {
        tokio::time::timeout(TIMEOUT, gate.reached.notified())
            .await
            .unwrap();
        fixture
            .assert_head(&fixture.original, &fixture.fence.expected_version)
            .await;
        let id = fixture.attempt_before_authority_write(&fixture.fence);
        fixture.assert_outcome(&fixture.fence, &id, None).await;
        gate.release.notify_one();
        id
    });
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        body(response).await,
        json!({"attemptId": id, "disposition": "committed"})
    );
    fixture.assert_final_writes(&fixture.fence, &id, 1);
    fixture
        .assert_outcome(&fixture.fence, &id, Some(DecisionAuditOutcome::Committed))
        .await;
    let mut expected: Head = serde_json::from_slice(&fixture.original).unwrap();
    expected.native_create_retry = Some(CreateRetry::Fenced {
        pointer_sha256: fixture.fence.pointer_sha256.clone(),
        request: fixture.fence.create.clone(),
        generation: 3,
        decision: fixture.fence.decision.clone(),
    });
    let fenced_version = fixture.trace.version(&fixture.head).unwrap();
    fixture
        .assert_head(&encode(&expected), &fenced_version)
        .await;

    let reopen = RecoveryRequest {
        approval_id: Ulid::new(),
        action: RecoveryAction::Reopen,
        expected_version: fenced_version,
        generation: 3,
        ..fixture.fence.clone()
    };
    let router = fixture.router(&[reopen.clone(), fixture.fence.clone()], None, false, false);
    fixture.trace.clear_operations();
    let response = post(router.clone(), &reopen).await;
    assert_eq!(response.status(), StatusCode::OK);
    let id = body(response).await["attemptId"]
        .as_str()
        .unwrap()
        .to_owned();
    fixture.assert_final_writes(&reopen, &id, 1);
    fixture
        .assert_outcome(&reopen, &id, Some(DecisionAuditOutcome::Committed))
        .await;
    expected.native_create_retry = Some(CreateRetry::Ready {
        pointer_sha256: reopen.pointer_sha256.clone(),
        request: reopen.create.clone(),
        generation: 4,
        decision: Some(reopen.decision.clone()),
    });
    let reopened = encode(&expected);
    let version = fixture.trace.version(&fixture.head).unwrap();
    fixture.assert_head(&reopened, &version).await;
    fixture.trace.clear_operations();
    assert_eq!(
        post(router, &reopen).await.status(),
        StatusCode::PRECONDITION_FAILED
    );
    let second_reopen = RecoveryRequest {
        approval_id: Ulid::new(),
        expected_version: version.clone(),
        ..reopen
    };
    let router = fixture.router(std::slice::from_ref(&second_reopen), None, false, false);
    assert_eq!(
        post(router, &second_reopen).await.status(),
        StatusCode::CONFLICT
    );
    assert!(puts(&fixture.trace).is_empty());
    assert!(matches!(
        fixture
            .trace
            .put(
                &fixture.head,
                fixture.winner.clone(),
                WritePrecondition::MatchesVersion(fixture.fence.expected_version.clone())
            )
            .await
            .unwrap(),
        WriteResult::PreconditionFailed { .. }
    ));
    fixture.assert_head(&reopened, &version).await;
}

async fn interleaved_winner(winner_is_create: bool) {
    let fixture = Fixture::new().await;
    let gate = Arc::new(PutGate::default());
    let router = fixture.router(
        std::slice::from_ref(&fixture.fence),
        Some(gate.clone()),
        false,
        false,
    );
    let winner = if winner_is_create {
        &fixture.winner
    } else {
        &fixture.original
    };
    let (response, (id, version)) = tokio::join!(post(router.clone(), &fixture.fence), async {
        tokio::time::timeout(TIMEOUT, gate.reached.notified())
            .await
            .unwrap();
        let id = fixture.attempt_before_authority_write(&fixture.fence);
        let version = fixture
            .cas(winner.clone(), fixture.fence.expected_version.clone())
            .await;
        gate.release.notify_one();
        (id, version)
    });
    assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
    assert_eq!(body(response).await["details"]["attemptId"], id);
    assert_ne!(version, fixture.fence.expected_version);
    fixture.assert_head(winner, &version).await;
    fixture.assert_final_writes(&fixture.fence, &id, 2);
    fixture
        .assert_outcome(&fixture.fence, &id, Some(DecisionAuditOutcome::Conflict))
        .await;

    if winner_is_create {
        fixture.trace.clear_operations();
        let response = post(router, &fixture.fence).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            body(response).await,
            json!({"disposition": "receipt_committed", "requestId": "http-reopen-proof"})
        );
        assert!(puts(&fixture.trace).is_empty());
        fixture.assert_head(winner, &version).await;
    }
}

#[tokio::test]
async fn same_head_bytes_with_a_new_version_win_over_the_stale_fence() {
    interleaved_winner(false).await;
}

#[tokio::test]
async fn old_create_wins_and_its_exact_receipt_takes_precedence() {
    interleaved_winner(true).await;
}

#[tokio::test]
async fn foreign_binding_unreadable_cut_and_malformed_approval_make_no_authority_writes() {
    let fixture = Fixture::new().await;
    let mut foreign = fixture.fence.clone();
    foreign.create.caller = ReplayBinding::new(
        fixture.storage.scope(),
        "foreign-create-caller",
        "create_catalog",
        &foreign.create.caller.request_digest,
    )
    .unwrap();
    let mut malformed = fixture.fence.clone();
    malformed.decision = " ".into();
    let mut stale = fixture.fence.clone();
    stale.expected_version = "not-the-version".into();
    let mut wrong_digest = fixture.fence.clone();
    wrong_digest.pointer_sha256 = "0".repeat(64);
    let mut wrong_key = fixture.fence.clone();
    let last_digest_byte = wrong_key
        .create
        .receipt_key
        .iter_mut()
        .rev()
        .nth(2)
        .unwrap();
    *last_digest_byte = if *last_digest_byte == b'0' {
        b'1'
    } else {
        b'0'
    };
    let router = fixture.router(
        &[
            foreign.clone(),
            malformed.clone(),
            stale.clone(),
            wrong_digest.clone(),
            wrong_key.clone(),
        ],
        None,
        false,
        false,
    );
    for (request, status) in [
        (&foreign, StatusCode::CONFLICT),
        (&malformed, StatusCode::BAD_REQUEST),
        (&stale, StatusCode::PRECONDITION_FAILED),
        (&wrong_digest, StatusCode::PRECONDITION_FAILED),
        (&wrong_key, StatusCode::CONFLICT),
        (&fixture.fence, StatusCode::FORBIDDEN),
    ] {
        assert_eq!(post(router.clone(), request).await.status(), status);
        assert!(puts(&fixture.trace).is_empty());
        fixture
            .assert_head(&fixture.original, &fixture.fence.expected_version)
            .await;
    }

    let mut unreadable: Head = serde_json::from_slice(&fixture.winner).unwrap();
    unreadable.inline.values_mut().next().unwrap().clear();
    for (winner, mut request) in [
        (&fixture.winner, foreign),
        (&fixture.winner, wrong_key),
        (&encode(&unreadable), fixture.fence.clone()),
    ] {
        request.expected_version = put_head(
            &fixture.trace,
            &fixture.head,
            winner.clone(),
            WritePrecondition::None,
        )
        .await;
        let head: Head = serde_json::from_slice(winner).unwrap();
        request.pointer_sha256 = pointer_sha256(&head.pointer).unwrap();
        fixture.trace.clear_operations();
        let router = fixture.router(std::slice::from_ref(&request), None, false, false);
        assert_eq!(post(router, &request).await.status(), StatusCode::CONFLICT);
        assert!(puts(&fixture.trace).is_empty());
        fixture.assert_head(winner, &request.expected_version).await;
    }
}

#[tokio::test]
async fn lost_head_ack_keeps_audit_unresolved_and_replay_cannot_write() {
    let fixture = Fixture::new().await;
    let request = &fixture.fence;
    let gate = Arc::new(PutGate::default());
    let router = fixture.router_with_faults(
        std::slice::from_ref(request),
        AuditStorage {
            lose_head_ack: true,
            head_apply_gate: Some(gate.clone()),
            ..AuditStorage::default()
        },
    );
    let pending = tokio::spawn({
        let request = request.clone();
        async move { post(router, &request).await }
    });
    tokio::time::timeout(TIMEOUT, gate.reached.notified())
        .await
        .unwrap();
    let id = fixture.attempt_before_authority_write(request);
    assert_unresolved(&fixture, request, &id).await;
    gate.release.notify_one();
    let response = pending.await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body(response).await,
        json!({"disposition": "unresolved", "attemptId": id})
    );
    fixture.assert_outcome(request, &id, None).await;
    assert!(matches!(
        puts(&fixture.trace).as_slice(),
        [(path, WritePrecondition::MatchesVersion(version))]
            if path == &fixture.head && version == &request.expected_version
    ));
    let mut expected: Head = serde_json::from_slice(&fixture.original).unwrap();
    expected.native_create_retry = Some(CreateRetry::Fenced {
        pointer_sha256: fixture.fence.pointer_sha256.clone(),
        request: fixture.fence.create.clone(),
        generation: 3,
        decision: fixture.fence.decision.clone(),
    });
    let version = fixture.trace.version(&fixture.head).unwrap();
    fixture.trace.clear_operations();
    let fresh = fixture.router(std::slice::from_ref(&fixture.fence), None, false, false);
    assert_eq!(
        post(fresh, &fixture.fence).await.status(),
        StatusCode::PRECONDITION_FAILED
    );
    assert!(puts(&fixture.trace).is_empty());
    fixture.assert_head(&encode(&expected), &version).await;
    assert_unresolved(&fixture, request, &id).await;
    fixture.cas(fixture.winner.clone(), version).await;
    assert_unresolved(&fixture, request, &id).await;
    fixture.assert_outcome(request, &id, None).await;
}

// All reconciliation requests, including refusals, account for the backing authority.
async fn reconcile_as(
    fixture: &Fixture,
    router: Router,
    request: &RecoveryRequest,
    workspace: &str,
    group: &str,
    principal: &str,
) -> Response {
    let version = fixture.trace.version(&fixture.head);
    let bytes = match &version {
        Some(_) => Some(fixture.trace.get(&fixture.head).await.unwrap()),
        None => None,
    };
    fixture.trace.clear_operations();
    let response = post_as(
        router,
        RECONCILE_URI,
        json!(request),
        workspace,
        group,
        principal,
    )
    .await;
    fixture.assert_no_authority_writes();
    match (bytes, version) {
        (Some(bytes), Some(version)) => fixture.assert_head(&bytes, &version).await,
        _ => assert!(matches!(
            fixture.trace.get(&fixture.head).await,
            Err(arco_core::Error::NotFound(_))
        )),
    }
    response
}

async fn reconcile(fixture: &Fixture, request: &RecoveryRequest) -> Response {
    reconcile_as(
        fixture,
        fixture.router(std::slice::from_ref(request), None, false, false),
        request,
        WORKSPACE,
        OPERATOR_GROUP,
        OPERATOR,
    )
    .await
}

fn assert_create_only_write(trace: &TracingMemoryBackend, path: &str) {
    assert!(matches!(
        puts(trace).as_slice(),
        [(key, WritePrecondition::DoesNotExist)] if key == path
    ));
}

async fn assert_reconciliation(
    fixture: &Fixture,
    request: &RecoveryRequest,
    status: StatusCode,
    expected: Value,
) {
    let response = reconcile(fixture, request).await;
    assert_eq!(response.status(), status);
    // Exact response shape excludes receipt data, the request binding and HEAD bytes.
    assert_eq!(body(response).await, expected);
}

async fn assert_evidence_unavailable(fixture: &Fixture, request: &RecoveryRequest) {
    let response = reconcile(fixture, request).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body(response).await["code"], "audit_unavailable");
    assert!(puts(&fixture.trace).is_empty());
}

async fn assert_unresolved(fixture: &Fixture, request: &RecoveryRequest, id: &str) {
    assert_reconciliation(
        fixture,
        request,
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"disposition": "unresolved", "attemptId": id}),
    )
    .await;
    assert!(puts(&fixture.trace).is_empty());
}

#[tokio::test]
async fn restart_after_claim_persistence_cannot_create_an_attempt_or_reuse_approval() {
    let fixture = Fixture::new().await;
    let request = &fixture.fence;
    let gate = Arc::new(PutGate::default());
    let router = fixture.router_with_faults(
        std::slice::from_ref(request),
        AuditStorage {
            claim_ack_gate: Some(gate.clone()),
            ..AuditStorage::default()
        },
    );
    let interrupted = tokio::spawn({
        let request = request.clone();
        async move { post(router, &request).await }
    });
    tokio::time::timeout(TIMEOUT, gate.reached.notified())
        .await
        .unwrap();
    interrupted.abort();
    assert!(interrupted.await.unwrap_err().is_cancelled());

    let claim_key = claim_path(request);
    let claim_bytes = fixture.storage.get_raw(&claim_key).await.unwrap();
    let claim: ApprovalClaim = serde_json::from_slice(&claim_bytes).unwrap();
    let scoped_claim = format!("{}/{}", fixture.storage.scope().prefix(), claim_key);
    let claim_version = fixture.trace.version(&scoped_claim).unwrap();
    assert_create_only_write(&fixture.trace, &scoped_claim);
    for _ in 0..2 {
        assert_reconciliation(
            &fixture,
            request,
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"disposition": "claimed_attempt_missing"}),
        )
        .await;
        assert!(puts(&fixture.trace).is_empty());
    }
    let fresh = fixture.router(std::slice::from_ref(request), None, false, false);
    assert_eq!(post(fresh, request).await.status(), StatusCode::CONFLICT);
    assert_create_only_write(&fixture.trace, &scoped_claim);
    assert_eq!(
        fixture.storage.get_raw(&claim_key).await.unwrap(),
        claim_bytes
    );
    assert_eq!(
        fixture.trace.version(&scoped_claim).as_deref(),
        Some(claim_version.as_str())
    );
    fixture
        .assert_head(&fixture.original, &request.expected_version)
        .await;
    let paths = fixture.trace.paths();
    assert!(
        !paths
            .iter()
            .any(|p| p.contains(&claim.attempt_id) || p.contains("/decision-audit/"))
    );
}

#[tokio::test]
async fn pending_then_unapplied_cas_and_identical_effect_of_another_approval_stay_unresolved() {
    let fixture = Fixture::new().await;
    let request = &fixture.fence;
    let gate = Arc::new(PutGate::default());
    let router = fixture.router_with_faults(
        std::slice::from_ref(request),
        AuditStorage {
            head_apply_gate: Some(gate.clone()),
            drop_head_before_apply: true,
            ..AuditStorage::default()
        },
    );
    let pending = tokio::spawn({
        let request = request.clone();
        async move { post(router, &request).await }
    });
    tokio::time::timeout(TIMEOUT, gate.reached.notified())
        .await
        .unwrap();
    let id = fixture.attempt_before_authority_write(request);
    let unresolved = json!({"disposition": "unresolved", "attemptId": id});
    assert_unresolved(&fixture, request, &id).await;
    gate.release.notify_one();
    let response = pending.await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body(response).await, unresolved);
    fixture
        .assert_head(&fixture.original, &request.expected_version)
        .await;
    assert_unresolved(&fixture, request, &id).await;

    // Independent valid approval has the same action, decision, pin and candidate bytes.
    let other = RecoveryRequest {
        approval_id: Ulid::new(),
        ..request.clone()
    };
    let other_id = acknowledged_without_outcome(&fixture, &other).await;
    assert_unresolved(&fixture, request, &id).await;

    let foreign = fixture
        .storage
        .get_raw(&effect_path(&other_id))
        .await
        .unwrap();
    fixture
        .storage
        .put_raw(&effect_path(&id), foreign, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    assert_evidence_unavailable(&fixture, request).await;
    fixture.assert_outcome(request, &id, None).await;
}

async fn acknowledged_without_outcome(fixture: &Fixture, request: &RecoveryRequest) -> String {
    fixture.trace.inject_failure(format!(
        "{}/decision-audit/v1/outcomes/",
        fixture.storage.scope().prefix()
    ));
    let router = fixture.router(std::slice::from_ref(request), None, false, false);
    let response = post(router, request).await;
    fixture.trace.clear_failures();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let reply = body(response).await;
    let id = reply["attemptId"].as_str().unwrap().to_owned();
    assert_eq!(
        reply,
        json!({"attemptId": id, "disposition": "committed", "auditOutcome": "unacknowledged"})
    );
    fixture.assert_outcome(request, &id, None).await;
    id
}

#[tokio::test]
async fn exact_acknowledged_version_recovers_one_linked_audit_outcome_on_restart() {
    let fixture = Fixture::new().await;
    let router = fixture.router(std::slice::from_ref(&fixture.fence), None, false, false);
    assert_eq!(post(router, &fixture.fence).await.status(), StatusCode::OK);
    let reopen = RecoveryRequest {
        approval_id: Ulid::new(),
        action: RecoveryAction::Reopen,
        expected_version: fixture.trace.version(&fixture.head).unwrap(),
        generation: 3,
        ..fixture.fence.clone()
    };
    let request = &reopen;
    let id = acknowledged_without_outcome(&fixture, request).await;
    let prefix = fixture.storage.scope().prefix();
    let witness_path = format!("{prefix}/{}", effect_path(&id));
    let witness: AcknowledgedEffect =
        serde_json::from_slice(&fixture.trace.get(&witness_path).await.unwrap()).unwrap();
    assert_ne!(witness.version, request.expected_version);
    assert_eq!(
        fixture.trace.version(&fixture.head).as_deref(),
        Some(witness.version.as_str())
    );
    assert_eq!(
        witness.image_sha256,
        sha256(&fixture.trace.get(&fixture.head).await.unwrap())
    );

    for path in [
        format!("{prefix}/{}", claim_path(request)),
        format!("{prefix}/decision-audit/v1/attempts/{id}.json"),
        format!("{prefix}/decision-audit/v1/outcomes/{id}.json"),
        witness_path,
    ] {
        fixture.trace.inject_failure(path);
        assert_evidence_unavailable(&fixture, request).await;
        fixture.trace.clear_failures();
    }
    let outcome = format!("{prefix}/decision-audit/v1/outcomes/{id}.json");
    let committed = json!({"attemptId": id, "disposition": "committed"});
    assert_reconciliation(&fixture, request, StatusCode::OK, committed.clone()).await;
    assert_create_only_write(&fixture.trace, &outcome);
    fixture
        .assert_outcome(request, &id, Some(DecisionAuditOutcome::Committed))
        .await;
    let version = fixture.trace.version(&outcome);
    let bytes = fixture.trace.get(&outcome).await.unwrap();

    assert_reconciliation(&fixture, request, StatusCode::OK, committed).await;
    assert!(puts(&fixture.trace).is_empty());
    assert_eq!(fixture.trace.version(&outcome), version);
    assert_eq!(fixture.trace.get(&outcome).await.unwrap(), bytes);
}

#[tokio::test]
async fn superseded_or_recreated_head_cannot_substitute_for_acknowledged_version() {
    let fixture = Fixture::new().await;
    let request = &fixture.fence;
    let id = acknowledged_without_outcome(&fixture, request).await;
    let bytes = fixture.trace.get(&fixture.head).await.unwrap();
    let version = fixture.trace.version(&fixture.head).unwrap();
    let successor = fixture.cas(fixture.winner.clone(), version.clone()).await;
    assert_unresolved(&fixture, request, &id).await;

    let lookalike = fixture.cas(bytes.clone(), successor).await;
    assert_ne!(lookalike, version);
    assert_unresolved(&fixture, request, &id).await;

    fixture.trace.delete(&fixture.head).await.unwrap();
    assert_unresolved(&fixture, request, &id).await;
    let recreated = put_head(
        &fixture.trace,
        &fixture.head,
        bytes,
        WritePrecondition::DoesNotExist,
    )
    .await;
    assert_ne!(recreated, version);
    assert_unresolved(&fixture, request, &id).await;
    fixture.assert_outcome(request, &id, None).await;
}

#[tokio::test]
async fn reconciliation_requires_verified_scope_approval_and_durable_binding() {
    let fixture = Fixture::new().await;
    let request = &fixture.fence;
    // A provisioned grant alone does not show that it was ever claimed.
    assert_reconciliation(
        &fixture,
        request,
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"disposition": "unresolved"}),
    )
    .await;
    assert!(puts(&fixture.trace).is_empty());

    acknowledged_without_outcome(&fixture, request).await;
    let fresh = fixture.router(std::slice::from_ref(request), None, false, false);
    for (workspace, group, principal, status) in [
        ("other", OPERATOR_GROUP, OPERATOR, StatusCode::BAD_REQUEST),
        (WORKSPACE, "ordinary", OPERATOR, StatusCode::FORBIDDEN),
        (
            WORKSPACE,
            OPERATOR_GROUP,
            "other-operator",
            StatusCode::FORBIDDEN,
        ),
    ] {
        let response = reconcile_as(
            &fixture,
            fresh.clone(),
            request,
            workspace,
            group,
            principal,
        )
        .await;
        assert_eq!(response.status(), status);
        assert!(puts(&fixture.trace).is_empty());
    }

    let mut changed = request.clone();
    changed.create.caller = ReplayBinding::new(
        fixture.storage.scope(),
        "unrelated-caller",
        "create_catalog",
        &request.create.caller.request_digest,
    )
    .unwrap();
    let response = reconcile_as(
        &fixture,
        fresh,
        &changed,
        WORKSPACE,
        OPERATOR_GROUP,
        OPERATOR,
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(puts(&fixture.trace).is_empty());
    assert_evidence_unavailable(&fixture, &changed).await;
}
