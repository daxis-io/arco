use std::future::Future;
use std::io::Write as _;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::time::Duration;

use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_flow::orchestration::accepted_plan::AcceptedRunPlan;
use arco_flow::orchestration::events::OrchestrationEventData;
use arco_flow::orchestration::fold_capabilities::WORKER_PULL_IMMEDIATE_WAKE_V1;
use arco_flow::orchestration::run_key::{RunKeyReservation, get_reservation, reservation_path};
use arco_flow::orchestration::state::test_support::{has_selected_manifest, load_selected_fold};
use arco_flow::{orchestration_compaction_lock_path, orchestration_manifest_pointer_path};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use jsonwebtoken::{EncodingKey, Header, encode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use tower::ServiceExt;

use crate::config::Config;
use crate::server::Server;

const TENANT: &str = "pilot-tenant";
const WORKSPACE: &str = "pilot-workspace";
const PREFIX: &str = "conformance/s3/api-pilot/test";
const MANIFESTS: &str = "/api/v1/workspaces/pilot-workspace/manifests";
const RUNS: &str = "/api/v1/workspaces/pilot-workspace/runs";
const JWT_KEY: &str = "synthetic-api-pilot-jwt-secret-32";
const CONTROL: &str = "synthetic-api-pilot-controller-32";
const SESSION: &str = "synthetic-api-pilot-session-key-32";
const TASK_KEY: &str = "synthetic-legacy-task-signing-key-32";

#[path = "worker_pull_pilot_tests/capacity_refusal.rs"]
mod capacity_refusal;

#[cfg(feature = "test-utils")]
#[path = "worker_pull_pilot_tests/selected_terminal.rs"]
mod selected_terminal;

#[cfg(all(unix, feature = "test-utils"))]
#[path = "worker_pull_pilot_tests/wake_process_restart.rs"]
mod wake_process_restart;

#[cfg(feature = "test-utils")]
tokio::task_local! {
    pub(crate) static REPLAY_STATUS_LOOKUP: ();
}

/// One-shot hold on the first create-only write of one exact reservation object.
struct RunKeyCreateHold {
    object: String,
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

/// Test-side ends of a [`RunKeyCreateHold`].
struct RunKeyCreateGate {
    reached: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

#[derive(Default)]
struct PointerFaultBackend {
    r2: bool,
    inner: MemoryBackend,
    fault: AtomicU8,
    pointer_reply_dropped: AtomicBool,
    miss_next_reservation_read: AtomicBool,
    #[cfg(feature = "test-utils")]
    fail_next_pointer_read: AtomicBool,
    #[cfg(feature = "test-utils")]
    fail_next_replay_status_read: AtomicBool,
    state_writes: AtomicUsize,
    /// Exact scoped object path whose next successful write loses its reply (one shot).
    lose_reply_after_put: std::sync::Mutex<Option<String>>,
    bind_pointer_reads: AtomicBool,
    pause_reservation: std::sync::Mutex<Option<capacity_refusal::ReservationPause>>,
    /// Exact scoped reservation object whose next create-only write parks until released.
    hold_next_run_key_create: std::sync::Mutex<Option<RunKeyCreateHold>>,
}

impl PointerFaultBackend {
    fn hold_next_run_key_create(&self, object: &str) -> RunKeyCreateGate {
        let (reached_tx, reached_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *self.hold_next_run_key_create.lock().unwrap() = Some(RunKeyCreateHold {
            object: object.to_owned(),
            reached: reached_tx,
            release: release_rx,
        });
        RunKeyCreateGate {
            reached: reached_rx,
            release: release_tx,
        }
    }

    fn take_run_key_create_hold(
        &self,
        path: &str,
        condition: &WritePrecondition,
    ) -> Option<RunKeyCreateHold> {
        let mut armed = self.hold_next_run_key_create.lock().unwrap();
        if matches!(condition, WritePrecondition::DoesNotExist)
            && armed.as_ref().is_some_and(|hold| hold.object == path)
        {
            armed.take()
        } else {
            None
        }
    }
}

impl PointerFaultBackend {
    /// A claim CAS keeps the stored logical pointer and changes only its envelope.
    async fn is_claim_write(&self, path: &str, data: &Bytes) -> bool {
        let Ok(stored) = self.inner.get(path).await else {
            return false;
        };
        serde_json::from_slice::<Value>(data).is_ok_and(|value| value.get("claim").is_some())
            && logical_pointer(&stored) == logical_pointer(data)
    }
}

#[async_trait::async_trait]
impl StorageBackend for PointerFaultBackend {
    fn is_r2(&self) -> bool {
        self.r2
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        if self.bind_pointer_reads.load(Ordering::SeqCst) {
            self.inner.get_bounded_with_meta(path, max_bytes).await
        } else {
            Err(arco_core::Error::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            })
        }
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        if path.contains("/run_keys/")
            && self
                .miss_next_reservation_read
                .swap(false, Ordering::SeqCst)
        {
            return Err(arco_core::Error::NotFound(path.to_owned()));
        }
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        if let Some(hold) = self.take_run_key_create_hold(path, &condition) {
            // Park this create-only write until the test releases it. The inner store then decides
            // the outcome, so the held request meets the real reservation precondition failure.
            let _ = hold.reached.send(());
            let _ = hold.release.await;
        }
        let pointer_key = format!(
            "{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}/{}",
            orchestration_manifest_pointer_path()
        );
        // The armed fault targets the selection write, not the claim CAS that precedes it.
        let armed = path == pointer_key
            && self.fault.load(Ordering::SeqCst) != 0
            && !self.is_claim_write(path, &data).await;
        let fault = if armed {
            self.fault.swap(0, Ordering::SeqCst)
        } else {
            0
        };
        if fault == 1 {
            return Err(arco_core::Error::storage("fixture rejected pointer write"));
        }
        let result = self.inner.put(path, data, condition).await?;
        if matches!(&result, WriteResult::Success { .. })
            && !path.ends_with(orchestration_compaction_lock_path())
        {
            self.state_writes.fetch_add(1, Ordering::SeqCst);
        }
        if fault == 2 && matches!(&result, WriteResult::Success { .. }) {
            self.pointer_reply_dropped.store(true, Ordering::SeqCst);
            return Err(arco_core::Error::storage(
                "fixture dropped pointer write reply",
            ));
        }
        // Lose the reply of the one armed object, but only after it applied. The armed path
        // must be an exact run-key reservation object and must not be the Flow manifest pointer.
        let lose_reply = matches!(&result, WriteResult::Success { .. })
            && self
                .lose_reply_after_put
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|armed| {
                    armed == path
                        && path.contains("/run_keys/")
                        && !path.ends_with(orchestration_manifest_pointer_path())
                });
        if lose_reply {
            *self.lose_reply_after_put.lock().unwrap() = None;
            return Err(arco_core::Error::storage(
                "fixture dropped run key reservation reply",
            ));
        }
        if matches!(&result, WriteResult::Success { .. }) {
            self.pause_after_reservation(path).await?;
        }
        Ok(result)
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await?;
        self.state_writes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        #[cfg(feature = "test-utils")]
        if path.ends_with(orchestration_manifest_pointer_path())
            && (self.fail_next_pointer_read.swap(false, Ordering::SeqCst)
                || (REPLAY_STATUS_LOOKUP.try_with(|()| ()).is_ok()
                    && self
                        .fail_next_replay_status_read
                        .swap(false, Ordering::SeqCst)))
        {
            return Err(arco_core::Error::storage("fixture rejected pointer read"));
        }
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

struct Fixture {
    backend: Arc<PointerFaultBackend>,
    file: tempfile::NamedTempFile,
}

impl Fixture {
    fn new() -> Self {
        let file = pilot_config_file();
        let backend = Arc::new(PointerFaultBackend::default());
        let storage = arco_core::ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)
            .unwrap()
            .with_storage_prefix(PREFIX)
            .unwrap();
        crate::orchestration_compaction::provision_test_workspace(&storage).unwrap();
        Self { backend, file }
    }

    fn storage(&self) -> arco_core::ScopedStorage {
        arco_core::ScopedStorage::new(self.backend.clone(), TENANT, WORKSPACE)
            .unwrap()
            .with_storage_prefix(PREFIX)
            .unwrap()
    }

    /// Opts the pilot file into the draft immediate-wake binding, as a deploy-time config would.
    fn enable_durable_wake_draft(&self) {
        let mut config: Value =
            serde_json::from_slice(&std::fs::read(self.file.path()).unwrap()).unwrap();
        config["durableWakeDraft"] = json!(true);
        std::fs::write(self.file.path(), serde_json::to_vec(&config).unwrap()).unwrap();
    }

    fn configure_native_delta(&self, table: &str) {
        let mut config: Value =
            serde_json::from_slice(&std::fs::read(self.file.path()).unwrap()).unwrap();
        config["nativeDeltaTableId"] = json!(table);
        std::fs::write(self.file.path(), serde_json::to_vec(&config).unwrap()).unwrap();
    }

    fn router(&self, pilot: bool) -> Router {
        self.server(pilot).test_router()
    }

    fn server(&self, pilot: bool) -> Server {
        pilot_server(pilot.then(|| self.file.path()), self.backend.clone())
    }
}

fn pilot_config_file() -> tempfile::NamedTempFile {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    write!(
        file,
        "{}",
        json!({
            "tenant": TENANT, "workspace": WORKSPACE, "storagePrefix": PREFIX,
            "host": {
                "permits": 2, "callbackBaseUrl": "http://127.0.0.1:8011/worker-pull",
                "claimKey": vec![10_u8; 32], "controlToken": CONTROL,
                "sessions": {"first": SESSION},
            }
        })
    )
    .unwrap();
    file
}

#[test]
fn pilot_prefix_forwards_the_backing_r2_profile() {
    let file = pilot_config_file();
    for r2 in [false, true] {
        let backend: Arc<dyn StorageBackend> = Arc::new(PointerFaultBackend {
            r2,
            ..PointerFaultBackend::default()
        });
        let (prefixed, _) = crate::worker_pull_pilot::WorkerPullPilot::load(
            file.path(),
            backend.clone(),
            &Config::default(),
        )
        .unwrap();
        assert!(!Arc::ptr_eq(&prefixed, &backend));
        assert_eq!(prefixed.is_r2(), r2);
    }
}

fn pilot_server(path: Option<&std::path::Path>, backend: Arc<dyn StorageBackend>) -> Server {
    let mut config = Config {
        debug: false,
        ..Config::default()
    };
    config.jwt.hs256_secret = Some(JWT_KEY.into());
    config.task_token.hs256_secret = TASK_KEY.into();
    config.storage.bucket = Some("s3://test-pilot".into());
    config.worker_pull_pilot_path = path.map(std::path::Path::to_path_buf);
    if let Some(path) = path {
        let mut input = serde_json::to_value(&config).unwrap();
        input["worker_pull_pilot_path"] = json!(path);
        assert_eq!(
            serde_json::from_value::<Config>(input)
                .unwrap()
                .worker_pull_pilot_path,
            config.worker_pull_pilot_path
        );
    }
    Server::with_storage_backend(config, backend)
}

fn jwt(workspace: &str) -> String {
    encode(
        &Header::default(),
        &json!({"tenant": TENANT, "workspace": workspace, "sub": "pilot-fixture", "exp": Utc::now().timestamp() + 600}),
        &EncodingKey::from_secret(JWT_KEY.as_bytes())
    ).unwrap()
}

fn manifest() -> Value {
    json!({
        "manifestVersion": "1.0", "codeVersionId": "pilot-fixture-v1",
        "assets": [{
            "key": {"namespace": "proof", "name": "alpha"},
            "id": "00000000-0000-4000-8000-000000000001",
            "publishesOutput": false,
            "execution": {"maxAttempts": 2, "heartbeatTimeoutSec": 60}
        }],
    })
}

async fn call(
    router: &Router,
    method: Method,
    path: &str,
    token: &str,
    key: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json");
    if let Some(key) = key {
        request = request.header("idempotency-key", key);
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

#[tokio::test]
async fn pilot_rejects_schedule_and_backfill_creation() {
    let fixture = Fixture::new();
    let router = fixture.router(true);
    let user = jwt(WORKSPACE);
    let schedule = json!({"cronExpression":"0 * * * *", "timezone":"UTC", "catchupWindowMinutes":60, "maxCatchupTicks":1, "assetSelection":["proof.alpha"], "enabled":true});
    let (schedule_status, _) = call(
        &router,
        Method::PUT,
        "/api/v1/workspaces/pilot-workspace/schedules/daily",
        &user,
        None,
        schedule,
    )
    .await;
    assert_eq!(schedule_status, StatusCode::CONFLICT);
    let backfill = json!({"assetSelection":["proof.alpha"], "partitionSelector":{"type":"explicit", "partitions":["region=s:YQ"]}, "clientRequestId":"pilot-backfill"});
    let (backfill_status, _) = call(
        &router,
        Method::POST,
        "/api/v1/workspaces/pilot-workspace/backfills",
        &user,
        None,
        backfill,
    )
    .await;
    assert_eq!(backfill_status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn pilot_requires_explicit_opt_out_at_deploy_and_trigger() {
    let fixture = Fixture::new();
    let router = fixture.router(true);
    let user = jwt(WORKSPACE);
    let mut old = manifest();
    old["assets"][0]
        .as_object_mut()
        .unwrap()
        .remove("publishesOutput");
    let (status, body) = call(&router, Method::POST, MANIFESTS, &user, None, old).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["message"],
        "worker-pull pilot assets without a native Delta output must declare publishesOutput: false"
    );

    let (status, deployed) = call(&router, Method::POST, MANIFESTS, &user, None, manifest()).await;
    assert_eq!(status, StatusCode::CREATED);
    let path = format!(
        "{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}/{}",
        arco_core::ApiPaths::manifest_path(deployed["manifestId"].as_str().unwrap())
    );
    let mut stored: Value =
        serde_json::from_slice(&fixture.backend.inner.get(&path).await.unwrap()).unwrap();
    stored["assets"][0]
        .as_object_mut()
        .unwrap()
        .remove("publishesOutput");
    fixture
        .backend
        .inner
        .put(
            &path,
            Bytes::from(serde_json::to_vec(&stored).unwrap()),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    let (status, body) = call(
        &router,
        Method::POST,
        RUNS,
        &user,
        Some("old-run"),
        json!({"selection":["proof/alpha"]}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["message"],
        "worker-pull pilot assets without a native Delta output must declare publishesOutput: false"
    );
}

#[tokio::test]
async fn pilot_accepts_native_asset_with_opted_out_upstream_and_rejects_conflict_on_trigger() {
    let fixture = Fixture::new();
    let table = "00000000-0000-4000-8000-000000000010";
    let mut config: Value =
        serde_json::from_slice(&std::fs::read(fixture.file.path()).unwrap()).unwrap();
    config["nativeDeltaTableId"] = json!(table);
    std::fs::write(fixture.file.path(), serde_json::to_vec(&config).unwrap()).unwrap();
    let router = fixture.router(true);
    let user = jwt(WORKSPACE);
    let mut request = manifest();
    let upstream = request["assets"][0].clone();
    request["assets"][0]["key"]["name"] = json!("native");
    request["assets"][0]["id"] = json!("00000000-0000-4000-8000-000000000002");
    request["assets"][0]
        .as_object_mut()
        .unwrap()
        .remove("publishesOutput");
    request["assets"][0]["io"] = json!({"format":"delta", "tableId":table});
    request["assets"][0]["dependencies"] =
        json!([{"upstreamKey":{"namespace":"proof","name":"alpha"}}]);
    request["assets"].as_array_mut().unwrap().push(upstream);
    let (status, deployed) = call(&router, Method::POST, MANIFESTS, &user, None, request).await;
    assert_eq!(status, StatusCode::CREATED, "{deployed}");
    let path = format!(
        "{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}/{}",
        arco_core::ApiPaths::manifest_path(deployed["manifestId"].as_str().unwrap())
    );
    let mut stored: Value =
        serde_json::from_slice(&fixture.backend.inner.get(&path).await.unwrap()).unwrap();
    stored["assets"][0]["publishesOutput"] = json!(false);
    fixture
        .backend
        .inner
        .put(
            &path,
            Bytes::from(serde_json::to_vec(&stored).unwrap()),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    let (status, body) = call(
        &router,
        Method::POST,
        RUNS,
        &user,
        Some("conflicting-run"),
        json!({"selection":["proof/native"]}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["message"],
        "publishesOutput=false conflicts with a native publication destination"
    );
}

#[tokio::test]
async fn opted_in_mount_and_scope_enforce_separate_credentials() {
    let fixture = Fixture::new();
    let legacy = fixture.router(false);
    assert_eq!(
        call(
            &legacy,
            Method::POST,
            "/worker-pull/run",
            CONTROL,
            None,
            Value::Null
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    let router = fixture.router(true);
    let jwt = jwt(WORKSPACE);
    assert_eq!(
        call(
            &router,
            Method::POST,
            "/worker-pull/run",
            &jwt,
            None,
            Value::Null
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(
            &router,
            Method::POST,
            "/worker-pull/run",
            CONTROL,
            None,
            Value::Null
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        call(
            &router,
            Method::POST,
            "/worker-pull/api/v1/tasks/claim",
            CONTROL,
            None,
            json!({"requestId": "bad"})
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(
            &router,
            Method::GET,
            "/api/v1/workspaces/other/runs",
            &jwt_for_other_workspace(),
            None,
            Value::Null
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn pilot_submission_cancellation_and_native_control_report_missing_pointer() {
    let fixture = Fixture::new();
    let mut config: Value =
        serde_json::from_slice(&std::fs::read(fixture.file.path()).unwrap()).unwrap();
    config["nativeDeltaTableId"] = json!("00000000-0000-4000-8000-000000000010");
    std::fs::write(fixture.file.path(), serde_json::to_vec(&config).unwrap()).unwrap();
    let router = fixture.router(true);
    let user = jwt(WORKSPACE);
    let (status, body) = call(&router, Method::POST, MANIFESTS, &user, None, manifest()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    fixture
        .backend
        .delete(&format!(
            "{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}/{}",
            orchestration_manifest_pointer_path()
        ))
        .await
        .unwrap();

    let cancel_path = format!("{RUNS}/missing/cancel");
    for (path, token, key, payload) in [
        (
            RUNS,
            user.as_str(),
            Some("missing"),
            json!({"selection": ["proof/alpha"]}),
        ),
        (
            cancel_path.as_str(),
            user.as_str(),
            None,
            json!({"reason": "test"}),
        ),
        ("/worker-pull/run", CONTROL, None, Value::Null),
    ] {
        let (status, body) = call(&router, Method::POST, path, token, key, payload).await;
        assert_eq!(status, StatusCode::CONFLICT, "{path}: {body}");
        assert_eq!(body["code"], "CONFLICT");
        assert_eq!(
            body["message"],
            "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [])"
        );
    }
}

#[tokio::test]
async fn fresh_pilot_submission_with_missing_pointer_does_not_stage_effects() {
    for selected in [false, true] {
        let fixture = Fixture::new();
        let router = fixture.router(true);
        let user = jwt(WORKSPACE);
        let (status, body) = call(&router, Method::POST, MANIFESTS, &user, None, manifest()).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        if selected {
            submit(&router, &user, "selected", &["proof/alpha"]).await;
        }

        let storage = fixture.storage();
        storage
            .delete(orchestration_manifest_pointer_path())
            .await
            .unwrap();
        let refusal = arco_flow::orchestration::state::require_workspace_pointer(&storage)
            .await
            .unwrap_err()
            .to_string();
        let versions = || async {
            fixture
                .backend
                .inner
                .list("")
                .await
                .unwrap()
                .into_iter()
                .map(|meta| (meta.path, meta.version))
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        let before = versions().await;
        let (status, body) = call(
            &router,
            Method::POST,
            RUNS,
            &user,
            Some("fresh"),
            json!({"selection": ["proof/alpha"]}),
        )
        .await;
        assert_missing_pointer(status, &body, &refusal);
        assert_eq!(versions().await, before);
    }
}

const EMPTY_SCOPE_REFUSAL: &str = "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [])";

fn assert_missing_pointer(status: StatusCode, body: &Value, message: &str) {
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "CONFLICT");
    assert_eq!(body["message"], message);
}

#[tokio::test]
async fn pilot_rerun_reports_pointer_loss_before_legacy_writer_refusal() {
    let fixture = Fixture::new();
    let router = fixture.router(true);
    let user = jwt(WORKSPACE);
    let path = format!("{RUNS}/parent/rerun");
    let request = json!({"mode":"subset", "selection":["proof/alpha"]});
    let (status, body) = call(&router, Method::POST, &path, &user, None, request.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body["message"],
        "legacy orchestration writes are disabled for the worker-pull pilot"
    );

    fixture
        .storage()
        .delete(orchestration_manifest_pointer_path())
        .await
        .unwrap();
    let (status, body) = call(&router, Method::POST, &path, &user, None, request).await;
    assert_missing_pointer(status, &body, EMPTY_SCOPE_REFUSAL);
}

#[tokio::test]
async fn pilot_callbacks_and_native_delta_routes_report_missing_pointer() {
    let fixture = Fixture::new();
    fixture.configure_native_delta("00000000-0000-4000-8000-000000000010");
    let router = fixture.router(true);
    let user = jwt(WORKSPACE);
    let (status, body) = call(&router, Method::POST, MANIFESTS, &user, None, manifest()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    submit(&router, &user, "callback-pointer-loss", &["proof/alpha"]).await;
    let reply = claim(&router, "pointer-loss").await;
    let envelope = &reply["grant"]["envelope"];
    let task_id = envelope["taskId"].as_str().unwrap();
    let token = envelope["taskToken"].as_str().unwrap();
    let storage = fixture.storage();
    let mut keys: Vec<_> = storage
        .list("state/orchestration/manifests/")
        .await
        .unwrap()
        .into_iter()
        .map(|key| key.to_string())
        .collect();
    keys.sort_unstable();
    assert!(!keys.is_empty());
    storage
        .delete(orchestration_manifest_pointer_path())
        .await
        .unwrap();
    let message = format!(
        "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: {keys:?})"
    );

    for action in ["started", "heartbeat", "completed"] {
        let (status, body) = callback(&router, &reply, action).await;
        assert_missing_pointer(status, &body, &message);
    }
    for (action, field, value) in [
        ("stage", "dataBase64", "YQ=="),
        ("commit", "stagedSha256", "fixture-digest"),
    ] {
        let mut request = json!({
            "attempt": envelope["attempt"],
            "attemptId": envelope["attemptId"],
            "workerId": "first",
        });
        request[field] = json!(value);
        let (status, body) = call(
            &router,
            Method::POST,
            &format!("/worker-pull/api/v1/tasks/{task_id}/delta/{action}"),
            token,
            None,
            request,
        )
        .await;
        assert_missing_pointer(status, &body, &message);
    }
}

async fn seed_pilot_managed_root(storage: &arco_core::ScopedStorage, table: &str) -> String {
    use arco_catalog::metastore::events::{
        CatalogObjectRecord, GrantRecord, LifecycleState, ManagedRootRecord, MetastoreEvent,
        MetastoreMutation, PrincipalKind, PrincipalRecord,
    };
    use arco_catalog::metastore::ledger::MetastoreLedger;
    use arco_catalog::metastore::projections::ProjectionRegistry;
    use arco_catalog::metastore::publish::publish_current_metastore_projection;
    use arco_core::ControlPlaneScope;

    let ledger = MetastoreLedger::new(storage.clone()).unwrap();
    let scope = ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).unwrap();
    let root_id = uuid::Uuid::now_v7().to_string();
    let root = "s3://pilot-analytical/managed/tenant=pilot-tenant/workspace=pilot-workspace/";
    let principal = "pilot-fixture";
    for (index, mutation) in [
        MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: principal.into(),
            name: principal.into(),
            principal_kind: PrincipalKind::User,
            owner: principal.into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: std::collections::BTreeMap::new(),
        }),
        MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
            object_id: WORKSPACE.into(),
            object_type: "METASTORE".into(),
            qualified_name: WORKSPACE.into(),
            owner: principal.into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: std::collections::BTreeMap::new(),
        }),
        MetastoreMutation::GrantUpserted(GrantRecord {
            grant_id: "pilot-manage".into(),
            object_id: WORKSPACE.into(),
            object_type: "METASTORE".into(),
            principal_id: principal.into(),
            privilege: "MANAGE".into(),
            owner: principal.into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 2,
            properties: std::collections::BTreeMap::new(),
            identity_cut: None,
        }),
        MetastoreMutation::ManagedRootUpserted(ManagedRootRecord {
            root_id: root_id.clone(),
            name: "pilot-root".into(),
            workspace_id: WORKSPACE.into(),
            url: root.into(),
            owner: principal.into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 3,
            properties: std::collections::BTreeMap::new(),
        }),
    ]
    .into_iter()
    .enumerate()
    {
        let sequence = u64::try_from(index).unwrap() + 1;
        let event = MetastoreEvent::new_scoped(
            &scope,
            format!("pilot_revoke_{sequence}"),
            sequence,
            mutation,
        );
        ledger.append_event(&event).await.unwrap();
    }
    publish_current_metastore_projection(storage, &ProjectionRegistry::default())
        .await
        .unwrap();
    let placement: arco_catalog::managed_delta::ManagedDeltaPlacement = serde_json::from_value(json!({
        "table_id": table, "location": format!("{root}tables/{table}/"), "schema_digest": "fixture",
        "allocation": {"operation_id": uuid::Uuid::now_v7(), "owner": principal, "provisioning_fingerprint": "fixture"},
        "approved_root": root, "tenant": TENANT, "workspace": WORKSPACE, "managed_root_id": root_id,
    })).unwrap();
    storage
        .put_raw(
            &format!("delta/placements/{table}.json"),
            Bytes::from(serde_json::to_vec(&placement).unwrap()),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();

    root_id
}

#[tokio::test]
async fn managed_root_revocation_reports_missing_pilot_pointer() {
    let fixture = Fixture::new();
    let table = "00000000-0000-4000-8000-000000000010";
    fixture.configure_native_delta(table);
    let storage = fixture.storage();
    let root_id = seed_pilot_managed_root(&storage, table).await;
    storage
        .delete(orchestration_manifest_pointer_path())
        .await
        .unwrap();
    let router = fixture.router(true);
    let path = format!("/api/v1/workspaces/{WORKSPACE}/storage-governance/managed-roots/{root_id}");
    let (status, body) = call(
        &router,
        Method::DELETE,
        &path,
        &jwt(WORKSPACE),
        None,
        Value::Null,
    )
    .await;
    assert_missing_pointer(status, &body, EMPTY_SCOPE_REFUSAL);
}

fn jwt_for_other_workspace() -> String {
    jwt("other")
}

async fn submit(router: &Router, user: &str, key: &str, selection: &[&str]) -> String {
    let (status, body) = call(
        router,
        Method::POST,
        RUNS,
        user,
        Some(key),
        json!({"selection": selection}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["runId"].as_str().unwrap().to_owned()
}

async fn claim(router: &Router, request_id: &str) -> Value {
    let (status, body) = call(
        router,
        Method::POST,
        "/worker-pull/api/v1/tasks/claim",
        SESSION,
        None,
        json!({"requestId": request_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

async fn callback(router: &Router, reply: &Value, action: &str) -> (StatusCode, Value) {
    let envelope = &reply["grant"]["envelope"];
    let task_id = envelope["taskId"].as_str().unwrap();
    let mut body = json!({
        "attempt": envelope["attempt"],
        "attemptId": envelope["attemptId"],
        "workerId": "first",
    });
    if action == "completed" {
        body["outcome"] = json!("SUCCEEDED");
    }
    call(
        router,
        Method::POST,
        &format!("/worker-pull/api/v1/tasks/{task_id}/{action}"),
        envelope["taskToken"].as_str().unwrap(),
        None,
        body,
    )
    .await
}

async fn cancel(router: &Router, token: &str, run_id: &str, reason: &str) -> (StatusCode, Value) {
    call(
        router,
        Method::POST,
        &format!("{RUNS}/{run_id}/cancel"),
        token,
        None,
        json!({"reason": reason}),
    )
    .await
}

/// Returns the logical pointer, unwrapping the claim envelope when the bytes carry one.
fn logical_pointer(bytes: &[u8]) -> Value {
    let value: Value = serde_json::from_slice(bytes).unwrap();
    let Some(encoded) = value.get("logical_pointer_base64") else {
        return value;
    };
    let inner = STANDARD.decode(encoded.as_str().unwrap()).unwrap();
    serde_json::from_slice(&inner).unwrap()
}

/// Asserts that the stored pointer bytes carry a claim, which only a claim CAS or a
/// claimed selection writes.
fn assert_claim(bytes: &[u8]) {
    let value: Value = serde_json::from_slice(bytes).unwrap();
    assert_eq!(value["envelope_version"], 1, "pointer carries no claim");
    assert!(value["claim"]["lease_sequence"].as_u64().unwrap() > 0);
    assert!(
        !value["claim"]["acquisition_id"]
            .as_str()
            .unwrap()
            .is_empty()
    );
}

async fn selected_manifest(fixture: &Fixture) -> Value {
    let scope = format!("{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}");
    let backend = &fixture.backend.inner;
    let pointer_path = format!("{scope}/{}", orchestration_manifest_pointer_path());
    let pointer = logical_pointer(&backend.get(&pointer_path).await.unwrap());
    let manifest_path = pointer["manifest_path"].as_str().unwrap();
    serde_json::from_slice(
        &backend
            .get(&format!("{scope}/{manifest_path}"))
            .await
            .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn pilot_cancel_releases_unstarted_permit_and_keeps_running_permit_through_completion() {
    let fixture = Fixture::new();
    let router = fixture.router(true);
    let user = jwt(WORKSPACE);
    let mut manifest = manifest();
    let mut beta = manifest["assets"][0].clone();
    beta["key"]["name"] = json!("beta");
    beta["id"] = json!("00000000-0000-4000-8000-000000000002");
    manifest["assets"].as_array_mut().unwrap().push(beta);
    assert_eq!(
        call(&router, Method::POST, MANIFESTS, &user, None, manifest)
            .await
            .0,
        StatusCode::CREATED
    );
    let selection = ["proof/alpha", "proof/beta"];
    let run_id = submit(&router, &user, "stop", &selection).await;
    let running = claim(&router, "running").await;
    assert_eq!(
        callback(&router, &running, "started").await.0,
        StatusCode::OK
    );
    let unstarted = claim(&router, "unstarted").await;
    assert_eq!(unstarted["status"], "granted");
    let other_run = submit(&router, &user, "continue", &selection).await;
    assert_eq!(claim(&router, "wait").await["status"], "busy");

    let (status, response) = cancel(&router, &user, &run_id, "pause pipeline").await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["runId"], run_id);
    assert_eq!(response["state"], "CANCELLING");
    assert_eq!(
        callback(&router, &unstarted, "started").await.0,
        StatusCode::CONFLICT
    );
    assert_eq!(claim(&router, "unstarted").await["status"], "cancelled");
    let replacement = claim(&router, "wait").await;
    assert_eq!(replacement["grant"]["envelope"]["runId"], other_run);
    assert_eq!(replacement["grant"]["permit"], unstarted["grant"]["permit"]);
    assert_eq!(claim(&router, "still-waiting").await["status"], "busy");
    let (status, heartbeat) = callback(&router, &running, "heartbeat").await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
    assert_eq!(heartbeat["shouldCancel"], true);
    let (status, completed) = callback(&router, &running, "completed").await;
    assert_eq!(status, StatusCode::OK, "{completed}");
    assert_eq!(completed["finalState"], "CANCELLED");
    let next = claim(&router, "still-waiting").await;
    assert_eq!(next["grant"]["envelope"]["runId"], other_run);
    assert_eq!(next["grant"]["permit"], running["grant"]["permit"]);
    let (status, replay) = cancel(&router, &user, &run_id, "try again").await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["state"], "CANCELLED");

    for grant in [replacement, next] {
        assert_eq!(callback(&router, &grant, "started").await.0, StatusCode::OK);
        let (status, completed) = callback(&router, &grant, "completed").await;
        assert_eq!(status, StatusCode::OK, "{completed}");
        assert_eq!(completed["finalState"], "SUCCEEDED");
    }
    assert_eq!(
        cancel(&router, &user, &other_run, "too late").await.0,
        StatusCode::CONFLICT
    );
    assert_eq!(claim(&router, "done").await["status"], "empty");
}

#[tokio::test]
async fn pilot_cancel_recovers_before_and_after_publication_and_keeps_the_operator_fact() {
    for fault in [1, 2] {
        let fixture = Fixture::new();
        let first = fixture.router(true);
        let scope = format!("{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}/");
        let inventory = || async {
            fixture
                .backend
                .inner
                .list(&scope)
                .await
                .unwrap()
                .into_iter()
                .map(|m| (m.path, m.version))
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        let before = inventory().await;
        let user = jwt(WORKSPACE);
        assert_eq!(
            cancel(&first, &user, "missing", "unknown run").await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(inventory().await, before);
        assert_eq!(
            call(&first, Method::POST, MANIFESTS, &user, None, manifest())
                .await
                .0,
            StatusCode::CREATED
        );
        let run_id = submit(&first, &user, "durable-cancel", &["proof/alpha"]).await;
        let before = selected_manifest(&fixture).await;
        assert_eq!(
            cancel(&first, &jwt_for_other_workspace(), &run_id, "wrong tenant")
                .await
                .0,
            StatusCode::NOT_FOUND
        );
        fixture.backend.fault.store(fault, Ordering::SeqCst);
        let (status, body) = cancel(&first, &user, &run_id, "first reason").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        let after_fault = selected_manifest(&fixture).await;
        assert_eq!(after_fault == before, fault == 1);
        drop(first);
        let restarted = fixture.router(true);
        let (status, body) = cancel(&restarted, &user, &run_id, "recovery reason").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["state"], "CANCELLED");
        assert!(body["cancelledAt"].is_string());
        let committed = selected_manifest(&fixture).await;
        let events = committed["worker_pull"]["events"].as_array().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["data"]["type"], "run_cancel_requested");
        assert_eq!(events[0]["data"]["requested_by"], "pilot-fixture");
        assert_eq!(
            events[0]["data"]["reason"],
            if fault == 1 {
                "recovery reason"
            } else {
                "first reason"
            }
        );
        assert_eq!(committed == after_fault, fault == 2);
        let (status, replay) = cancel(&restarted, &user, &run_id, "ignored").await;
        assert_eq!(status, StatusCode::OK, "{replay}");
        assert_eq!(replay["state"], "CANCELLED");
        assert_eq!(committed, selected_manifest(&fixture).await);
    }
}

#[tokio::test]
async fn keyed_recovery_uses_one_bound_plan_across_both_publication_boundaries() {
    for (fault, bound_pointer_reads) in [(1, true), (1, false), (2, true), (2, false)] {
        let fixture = Fixture::new();
        fixture
            .backend
            .bind_pointer_reads
            .store(bound_pointer_reads, Ordering::SeqCst);
        let first = fixture.router(true);
        let jwt = jwt(WORKSPACE);
        assert_eq!(
            call(&first, Method::POST, MANIFESTS, &jwt, None, manifest())
                .await
                .0,
            StatusCode::CREATED
        );
        fixture.backend.fault.store(fault, Ordering::SeqCst);
        let submission = json!({"selection": ["proof/alpha"]});
        let (status, body) = call(
            &first,
            Method::POST,
            RUNS,
            &jwt,
            Some("stable-key"),
            submission.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        let scope = format!("{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}");
        let reservation: RunKeyReservation = serde_json::from_slice(
            &fixture
                .backend
                .inner
                .get(&format!("{scope}/{}", reservation_path("stable-key")))
                .await
                .unwrap(),
        )
        .unwrap();
        drop(first);
        let restarted = fixture.router(true);
        let path = format!("{RUNS}/{}", reservation.run_id);
        let before = call(&restarted, Method::GET, &path, &jwt, None, Value::Null)
            .await
            .0;
        assert_eq!(
            before,
            if fault == 1 {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::OK
            }
        );
        assert_reserved_retry_pointer_refusals(&fixture, &restarted, &jwt, &submission, fault == 1)
            .await;
        let (status, reply) = call(
            &restarted,
            Method::POST,
            RUNS,
            &jwt,
            Some("stable-key"),
            submission,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_eq!(reply["runId"], reservation.run_id);
        assert_eq!(reply["planId"], reservation.plan_id);
        assert_eq!(reply["created"], false);
        let (_, run) = call(&restarted, Method::GET, &path, &jwt, None, Value::Null).await;
        assert_eq!(run["runId"], reservation.run_id);
        assert_recovered_plan_storage(&fixture, &scope, &reservation).await;
        if fault == 2 {
            fixture
                .backend
                .inner
                .put(
                    &format!("{scope}/accepted_plans/{}.json", reservation.plan_id),
                    Bytes::from_static(b"corrupted proof"),
                    WritePrecondition::None,
                )
                .await
                .unwrap();
            assert_eq!(
                call(
                    &restarted,
                    Method::POST,
                    RUNS,
                    &jwt,
                    Some("stable-key"),
                    json!({"selection": ["proof/alpha"]})
                )
                .await
                .0,
                StatusCode::CONFLICT
            );
        }
    }
}

#[tokio::test]
#[allow(clippy::print_stdout, clippy::too_many_lines)]
async fn keyed_acceptance_without_selected_workspace_arm() {
    let fixture = Fixture::new();
    fixture
        .backend
        .bind_pointer_reads
        .store(true, Ordering::SeqCst);
    let user = jwt(WORKSPACE);
    let key = "wake-baseline";
    let submit = async |router: &Router| {
        call(
            router,
            Method::POST,
            RUNS,
            &user,
            Some(key),
            json!({"selection": ["proof/alpha"], "labels": {"intent": "fixture label"}}),
        )
        .await
    };
    let first = fixture.router(true);
    assert_eq!(
        call(&first, Method::POST, MANIFESTS, &user, None, manifest())
            .await
            .0,
        StatusCode::CREATED
    );
    let storage = fixture.storage();
    let pointer_path = orchestration_manifest_pointer_path();
    let pending = storage.get_raw(pointer_path).await.unwrap();
    let pending_pointer: Value = serde_json::from_slice(&pending).unwrap();
    assert_eq!(pending_pointer, json!({"bootstrap": "pending-v1"}));

    fixture.backend.fault.store(1, Ordering::SeqCst);
    let (status, body) = submit(&first).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    drop(first);
    let reservation = get_reservation(&fixture.storage(), key)
        .await
        .unwrap()
        .unwrap();
    let scope = format!("{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}");
    let staged_digest = assert_recovered_plan_storage(&fixture, &scope, &reservation).await;
    assert_eq!(
        fixture.storage().get_raw(pointer_path).await.unwrap(),
        pending
    );
    assert!(!has_selected_manifest(fixture.storage()).await.unwrap());
    assert!(!fixture.backend.pointer_reply_dropped.load(Ordering::SeqCst));

    fixture.backend.fault.store(2, Ordering::SeqCst);
    let second = fixture.router(true);
    let (status, body) = submit(&second).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let pointer_reply_dropped = fixture.backend.pointer_reply_dropped.load(Ordering::SeqCst);
    assert!(pointer_reply_dropped);
    drop(second);
    let restarted = fixture.router(true);
    let selected_pointer_bytes = fixture.storage().get_raw(pointer_path).await.unwrap();
    assert_ne!(selected_pointer_bytes, pending);
    let selected_pointer: Value = serde_json::from_slice(&selected_pointer_bytes).unwrap();
    let path = format!("{RUNS}/{}", reservation.run_id);
    let (status, run) = call(&restarted, Method::GET, &path, &user, None, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{run}");
    let fold = load_selected_fold(fixture.storage()).await.unwrap();
    let selected = selected_manifest(&fixture).await;
    let digest = assert_recovered_plan_storage(&fixture, &scope, &reservation).await;
    assert_eq!(digest, staged_digest);
    assert!(fold.uses_worker_pull);
    assert_eq!(selected["revision_ulid"], fold.revision_ulid);
    assert_eq!(selected["manifest_id"], fold.manifest_id);
    assert_eq!(selected_pointer["manifest_id"], fold.manifest_id);
    let pull = &selected["worker_pull"];
    let accepted = pull["accepted_runs"].as_object().unwrap();
    assert_eq!(accepted.len(), 1);
    let identity = &accepted[&reservation.run_id];
    assert_eq!(identity["plan_id"], reservation.plan_id);
    assert_eq!(identity["sha256"], digest);
    let [trigger, plan] = pull["events"].as_array().unwrap().as_slice() else {
        panic!("expected exactly one selected acceptance event pair");
    };
    assert_eq!(trigger["event_id"], reservation.event_id);
    assert_eq!(trigger["idempotency_key"], format!("run:{key}"));
    assert_eq!(identity["key"], trigger["idempotency_key"]);
    assert_eq!(
        plan["event_id"],
        reservation.plan_event_id.as_deref().unwrap()
    );
    assert_eq!(fold.only_run_key(&reservation.run_id), Some(key));
    assert!(fold.has_one_ready_task());
    assert_eq!(trigger["data"]["labels"]["intent"], "fixture label");
    let authority = json!({"pointer": &selected_pointer, "manifest": &selected});
    check_selected_acceptance_schema(&authority).unwrap();
    // This generation counts worker claims. Advance derives a deadline from leases and retries.
    assert_eq!(pull["last_generation"], 0);
    assert_eq!(pull["permits"], json!([null, null]));
    assert_eq!(pull["receipts"], json!({}));
    assert_eq!(fold.timer_count(), 0);
    assert_eq!(fold.dispatch_count(), 0);

    let (rejected_intent_paths, rejected_missing_paths) =
        assert_selected_acceptance_schema_controls(&authority, &reservation.run_id);

    let (status, reply) = submit(&restarted).await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["runId"], reservation.run_id);
    assert_eq!(reply["planId"], reservation.plan_id);
    assert_eq!(reply["created"], false);
    let replayed_fold = load_selected_fold(fixture.storage()).await.unwrap();
    assert_eq!(replayed_fold.revision_ulid, fold.revision_ulid);
    assert_eq!(
        fixture.storage().get_raw(pointer_path).await.unwrap(),
        selected_pointer_bytes
    );
    assert_eq!(selected_manifest(&fixture).await, selected);
    assert_eq!(replayed_fold, fold);
    assert_eq!(
        assert_recovered_plan_storage(&fixture, &scope, &reservation).await,
        digest
    );
    println!(
        "{}",
        json!({
            "beforeSelection": pending_pointer["bootstrap"], "manifestId": fold.manifest_id,
            "manifestPath": selected_pointer["manifest_path"], "pointerReplyDroppedAfterWrite": pointer_reply_dropped,
            "acceptedRevision": fold.revision_ulid, "replayedRevision": replayed_fold.revision_ulid,
            "runKey": key, "selectedIdempotencyKey": identity["key"],
            "requestFingerprint": reservation.request_fingerprint.as_ref().unwrap(),
            "runId": reservation.run_id, "planId": reservation.plan_id, "planSha256": digest,
            "taskState": "READY", "rejectedIntentPaths": rejected_intent_paths,
            "rejectedMissingFieldPaths": rejected_missing_paths,
            "taskTimers": fold.timer_count(), "dispatches": fold.dispatch_count()
        })
    );
}

/// One selected-authority corruption: label, edit, expected status and message, and
/// whether the reader must fail to decode it.
type Corruption = (
    &'static str,
    fn(&mut Value, &str),
    StatusCode,
    &'static str,
    bool,
);

/// Locates the selected manifest object so a test can corrupt it in place.
async fn selected_manifest_key(fixture: &Fixture) -> String {
    let scope = format!("{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}");
    let pointer = logical_pointer(
        &fixture
            .backend
            .inner
            .get(&format!(
                "{scope}/{}",
                orchestration_manifest_pointer_path()
            ))
            .await
            .unwrap(),
    );
    format!("{scope}/{}", pointer["manifest_path"].as_str().unwrap())
}

/// Returns every stored manifest snapshot whose entry for `run_id` carries a stamped wake.
async fn stamped_candidates(fixture: &Fixture, run_id: &str) -> Vec<Value> {
    let scope = format!("{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}");
    let backend = &fixture.backend.inner;
    let mut stamped = Vec::new();
    for object in backend
        .list(&format!("{scope}/state/orchestration/manifests/"))
        .await
        .unwrap()
    {
        let snapshot: Value =
            serde_json::from_slice(&backend.get(&object.path).await.unwrap()).unwrap();
        if snapshot["worker_pull"]["accepted_runs"][run_id]["wake"]["acceptance_revision"]
            .is_string()
        {
            stamped.push(snapshot);
        }
    }
    stamped
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn durable_wake_draft_binds_one_keyed_acceptance_across_lost_reply_and_newer_claim() {
    let fixture = Fixture::new();
    fixture
        .backend
        .bind_pointer_reads
        .store(true, Ordering::SeqCst);
    fixture.enable_durable_wake_draft();
    let user = jwt(WORKSPACE);
    let key = "durable-wake-draft";
    let submission = json!({"selection": ["proof/alpha"]});
    let scope = format!("{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}");
    let pointer_path = orchestration_manifest_pointer_path();
    let first = fixture.router(true);
    assert_eq!(
        call(&first, Method::POST, MANIFESTS, &user, None, manifest())
            .await
            .0,
        StatusCode::CREATED
    );

    // Precondition for assert_claim: before the first fault, the stored pointer is the plain
    // bootstrap, so any claim envelope seen later was written by this test's transactions.
    let bootstrap_bytes = fixture.storage().get_raw(pointer_path).await.unwrap();
    let bootstrap: Value = serde_json::from_slice(&bootstrap_bytes).unwrap();
    assert_eq!(bootstrap, json!({"bootstrap": "pending-v1"}));
    assert!(bootstrap.get("claim").is_none());
    assert!(bootstrap.get("logical_pointer_base64").is_none());

    // Staged proposal: the selection write fails, so no selected state exposes the acceptance.
    let pending = logical_pointer(&bootstrap_bytes);
    fixture.backend.fault.store(1, Ordering::SeqCst);
    let (status, body) = call(
        &first,
        Method::POST,
        RUNS,
        &user,
        Some(key),
        submission.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    drop(first);
    let reservation = get_reservation(&fixture.storage(), key)
        .await
        .unwrap()
        .unwrap();
    let staged_digest = assert_recovered_plan_storage(&fixture, &scope, &reservation).await;
    // The claim CAS landed before the failed selection write, so the envelope carries a claim.
    let staged_bytes = fixture.storage().get_raw(pointer_path).await.unwrap();
    assert_claim(&staged_bytes);
    assert_eq!(logical_pointer(&staged_bytes), pending);
    assert!(!has_selected_manifest(fixture.storage()).await.unwrap());
    assert!(!fixture.backend.pointer_reply_dropped.load(Ordering::SeqCst));
    // The failed selection write left its candidate snapshot behind, stamped with its own
    // revision and a valid binding, though the pointer never selected it.
    let abandoned = stamped_candidates(&fixture, &reservation.run_id).await;
    let [abandoned] = abandoned.as_slice() else {
        panic!("expected exactly one abandoned stamped candidate, got {abandoned:?}");
    };

    // Publication selects the proposal, and the reply is lost with the existing retryable failure.
    fixture.backend.fault.store(2, Ordering::SeqCst);
    let second = fixture.router(true);
    let (status, body) = call(
        &second,
        Method::POST,
        RUNS,
        &user,
        Some(key),
        submission.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(fixture.backend.pointer_reply_dropped.load(Ordering::SeqCst));
    drop(second);
    let restarted = fixture.router(true);
    let selected_pointer_bytes = fixture.storage().get_raw(pointer_path).await.unwrap();
    assert_claim(&selected_pointer_bytes);
    let selected_pointer = logical_pointer(&selected_pointer_bytes);
    assert_ne!(selected_pointer, pending);
    let selected = selected_manifest(&fixture).await;
    let fold = load_selected_fold(fixture.storage()).await.unwrap();
    assert_eq!(selected["revision_ulid"], fold.revision_ulid);
    assert!(
        fold.fold_capabilities
            .contains(WORKER_PULL_IMMEDIATE_WAKE_V1)
    );
    let run_id = reservation.run_id.clone();
    let identity = selected["worker_pull"]["accepted_runs"][run_id.as_str()].clone();
    let wake = identity["wake"].clone();
    assert_eq!(identity["wake_marked"], true);
    assert_eq!(identity["plan_id"], reservation.plan_id);
    assert_eq!(identity["sha256"], staged_digest);
    assert_eq!(wake["generation"], 1);
    assert_eq!(wake["delivery_id"], format!("wake:{run_id}:1"));
    assert_eq!(wake["acceptance_event_id"], reservation.event_id);
    assert_eq!(wake["pending"], true);
    // The entry names the fenced revision that first selected the acceptance.
    assert_eq!(wake["acceptance_revision"], selected["revision_ulid"]);
    // The stamp is bound to the entry by a MAC, so a stamp the publication did not mint fails.
    assert!(wake["binding_mac"].is_string());
    // The abandoned candidate accepted the same entry under another revision, with its own
    // valid binding and its own candidate proof.
    let abandoned_entry = &abandoned["worker_pull"]["accepted_runs"][run_id.as_str()];
    let abandoned_wake = abandoned_entry["wake"].clone();
    assert_ne!(abandoned["manifest_id"], selected["manifest_id"]);
    assert_ne!(abandoned["revision_ulid"], selected["revision_ulid"]);
    assert_eq!(
        abandoned_wake["acceptance_revision"],
        abandoned["revision_ulid"]
    );
    assert_ne!(abandoned_wake["binding_mac"], wake["binding_mac"]);
    let mut unstamped = abandoned_entry.clone();
    let mut selected_unstamped = identity.clone();
    for entry in [&mut unstamped, &mut selected_unstamped] {
        let wake = entry["wake"].as_object_mut().unwrap();
        wake.remove("acceptance_revision");
        wake.remove("binding_mac");
    }
    assert_eq!(unstamped, selected_unstamped);
    let abandoned_proof = abandoned["worker_pull"]["wake_selections"][run_id.as_str()].clone();
    let selected_proof = &selected["worker_pull"]["wake_selections"][run_id.as_str()];
    assert!(abandoned_proof.is_string());
    assert!(selected_proof.is_string());
    assert_ne!(abandoned_proof, *selected_proof);
    assert_eq!(
        selected["worker_pull"]["accepted_runs"]
            .as_object()
            .unwrap()
            .len(),
        1
    );
    let [trigger, plan] = selected["worker_pull"]["events"]
        .as_array()
        .unwrap()
        .as_slice()
    else {
        panic!("expected exactly one selected acceptance event pair");
    };
    assert_eq!(trigger["event_id"], reservation.event_id);
    let capability = json!(WORKER_PULL_IMMEDIATE_WAKE_V1);
    assert!(
        trigger["fold_capabilities"]
            .as_array()
            .unwrap()
            .contains(&capability)
    );
    assert_eq!(plan["fold_capabilities"], trigger["fold_capabilities"]);
    assert!(fold.has_one_ready_task());
    // No advance or dispatch has run, so the projection holds no timer or dispatch row.
    assert_eq!(fold.timer_count(), 0);
    assert_eq!(fold.dispatch_count(), 0);

    // Same-key retry after the lost reply: same IDs and digest, with no publication.
    let (status, reply) = call(
        &restarted,
        Method::POST,
        RUNS,
        &user,
        Some(key),
        submission.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["created"], false);
    assert_eq!(reply["runId"], reservation.run_id);
    assert_eq!(reply["planId"], reservation.plan_id);
    assert_eq!(selected_manifest(&fixture).await, selected);
    assert_eq!(
        logical_pointer(&fixture.storage().get_raw(pointer_path).await.unwrap()),
        selected_pointer
    );

    // A newer claim publishes a successor. The retry must still resolve the original entry.
    let newer = claim(&restarted, "newer-claim").await;
    assert_eq!(newer["status"], "granted");
    let successor = selected_manifest(&fixture).await;
    let successor_pointer_bytes = fixture.storage().get_raw(pointer_path).await.unwrap();
    assert_claim(&successor_pointer_bytes);
    let successor_pointer = logical_pointer(&successor_pointer_bytes);
    let first_pointer = &selected_pointer;
    assert_ne!(successor["revision_ulid"], selected["revision_ulid"]);
    // The recovered claim is fenced after the original selected publication.
    assert!(
        successor_pointer["epoch"].as_u64().unwrap() > first_pointer["epoch"].as_u64().unwrap()
    );
    assert!(successor["epoch"].as_u64().unwrap() > selected["epoch"].as_u64().unwrap());
    // The successor keeps the entry, its wake and the first selected acceptance revision.
    let successor_entry = &successor["worker_pull"]["accepted_runs"][run_id.as_str()];
    assert_eq!(*successor_entry, identity);
    assert_eq!(
        successor_entry["wake"]["acceptance_revision"],
        selected["revision_ulid"]
    );
    assert_eq!(successor_entry["wake"], wake);
    // The successor read the selecting candidate through the pointer, so it replaces the
    // candidate proof with a selected proof for the same stamp.
    let successor_proof = &successor["worker_pull"]["wake_selections"][run_id.as_str()];
    assert!(successor_proof.is_string());
    assert_ne!(*successor_proof, *selected_proof);

    let (status, reply) = call(
        &restarted,
        Method::POST,
        RUNS,
        &user,
        Some(key),
        submission.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["created"], false);
    assert_eq!(reply["runId"], reservation.run_id);
    assert_eq!(reply["planId"], reservation.plan_id);
    assert_eq!(selected_manifest(&fixture).await, successor);
    assert_eq!(
        logical_pointer(&fixture.storage().get_raw(pointer_path).await.unwrap()),
        successor_pointer
    );

    // A valid but different payload under the same key is refused before any transition.
    let different = json!({
        "selection": ["proof/alpha"],
        "labels": {"intent": "different payload"}
    });
    let (status, body) = call(&restarted, Method::POST, RUNS, &user, Some(key), different).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["message"],
        format!("run_key '{key}' already reserved with different trigger payload")
    );
    assert_eq!(
        logical_pointer(&fixture.storage().get_raw(pointer_path).await.unwrap()),
        successor_pointer
    );
    assert_eq!(selected_manifest(&fixture).await, successor);

    // Each corruption of the selected authority fails with its own validation message.
    let manifest_key = selected_manifest_key(&fixture).await;
    let original_manifest = fixture.backend.inner.get(&manifest_key).await.unwrap();
    // (label, corruption, expected status, expected message, undecodable at the reader)
    let cases: [Corruption; 13] = [
        (
            "both wake fields removed",
            |manifest: &mut Value, run: &str| {
                let entry = manifest["worker_pull"]["accepted_runs"][run]
                    .as_object_mut()
                    .unwrap();
                entry.remove("wake_marked");
                entry.remove("wake");
            },
            StatusCode::CONFLICT,
            "selected worker-pull acceptance lacks its wake marker",
            false,
        ),
        (
            "wrong nonempty trigger id",
            |manifest: &mut Value, run: &str| {
                manifest["worker_pull"]["accepted_runs"][run]["wake"]["acceptance_event_id"] =
                    json!("01ARZ3NDEKTSV4RRFFQ69G5FAV");
            },
            StatusCode::CONFLICT,
            "selected worker-pull wake binding does not match the accepted plan",
            false,
        ),
        (
            "mismatched delivery identity",
            |manifest: &mut Value, run: &str| {
                manifest["worker_pull"]["accepted_runs"][run]["wake"]["delivery_id"] =
                    json!("wake:other:1");
            },
            StatusCode::CONFLICT,
            "selected worker-pull wake binding does not match its acceptance",
            false,
        ),
        (
            "unselected wake capability",
            |manifest: &mut Value, _: &str| {
                manifest["fold_capabilities"] = json!(["lease_expiry.v1"]);
                // Without the proof map, so the entry's own wake fields meet the capability
                // guard rather than the map guard.
                manifest["worker_pull"]
                    .as_object_mut()
                    .unwrap()
                    .remove("wake_selections");
            },
            StatusCode::CONFLICT,
            "selected worker-pull wake capability is absent",
            false,
        ),
        (
            "selection proofs without the wake capability",
            |manifest: &mut Value, run: &str| {
                // The entry has no wake fields, so only the proof map meets the capability guard.
                manifest["fold_capabilities"] = json!(["lease_expiry.v1"]);
                let entry = manifest["worker_pull"]["accepted_runs"][run]
                    .as_object_mut()
                    .unwrap();
                entry.remove("wake_marked");
                entry.remove("wake");
                assert!(manifest["worker_pull"]["wake_selections"][run].is_string());
            },
            StatusCode::CONFLICT,
            "selected worker-pull wake capability is absent",
            false,
        ),
        (
            "unreadable wake binding",
            |manifest: &mut Value, run: &str| {
                manifest["worker_pull"]["accepted_runs"][run]["wake"] = json!("unreadable");
            },
            StatusCode::SERVICE_UNAVAILABLE,
            "worker-pull acceptance needs a retry with the same run key",
            true,
        ),
        (
            "marked acceptance without a wake binding",
            |manifest: &mut Value, run: &str| {
                manifest["worker_pull"]["accepted_runs"][run]
                    .as_object_mut()
                    .unwrap()
                    .remove("wake");
            },
            StatusCode::CONFLICT,
            "marked worker-pull acceptance lacks its wake binding",
            false,
        ),
        (
            "empty acceptance revision",
            |manifest: &mut Value, run: &str| {
                manifest["worker_pull"]["accepted_runs"][run]["wake"]["acceptance_revision"] =
                    json!("");
            },
            StatusCode::CONFLICT,
            "selected worker-pull wake binding is unstamped",
            false,
        ),
        (
            "empty acceptance event id",
            |manifest: &mut Value, run: &str| {
                manifest["worker_pull"]["accepted_runs"][run]["wake"]["acceptance_event_id"] =
                    json!("");
            },
            StatusCode::CONFLICT,
            "selected worker-pull wake binding is unstamped",
            false,
        ),
        (
            "wake generation other than one",
            |manifest: &mut Value, run: &str| {
                // The delivery ID also names generation 2, so only the generation check rejects it.
                let wake = &mut manifest["worker_pull"]["accepted_runs"][run]["wake"];
                wake["generation"] = json!(2);
                wake["delivery_id"] = json!(format!("wake:{run}:2"));
            },
            StatusCode::CONFLICT,
            "selected worker-pull wake binding does not match its acceptance",
            false,
        ),
        (
            "wake not pending",
            |manifest: &mut Value, run: &str| {
                manifest["worker_pull"]["accepted_runs"][run]["wake"]["pending"] = json!(false);
            },
            StatusCode::CONFLICT,
            "selected worker-pull wake binding does not match its acceptance",
            false,
        ),
        (
            "acceptance revision is the successor's own revision",
            |manifest: &mut Value, run: &str| {
                // The selected manifest is the successor, so its own revision is the wrong stamp.
                let successor = manifest["revision_ulid"].clone();
                manifest["worker_pull"]["accepted_runs"][run]["wake"]["acceptance_revision"] =
                    successor;
            },
            StatusCode::CONFLICT,
            "selected worker-pull wake revision is not bound to its acceptance",
            false,
        ),
        (
            "acceptance revision that never published",
            |manifest: &mut Value, run: &str| {
                manifest["worker_pull"]["accepted_runs"][run]["wake"]["acceptance_revision"] =
                    json!("01JZ5V8Q2KQ0M7A9B3C4D5E6F7");
            },
            StatusCode::CONFLICT,
            "selected worker-pull wake revision is not bound to its acceptance",
            false,
        ),
    ];
    for (label, corrupt, expected_status, expected_message, undecodable) in cases {
        let mut mutated: Value = serde_json::from_slice(&original_manifest).unwrap();
        corrupt(&mut mutated, &run_id);
        fixture
            .backend
            .inner
            .put(
                &manifest_key,
                Bytes::from(serde_json::to_vec(&mutated).unwrap()),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        if undecodable {
            // Only the unreadable binding fails to decode; the others are readable.
            assert!(
                load_selected_fold(fixture.storage()).await.is_err(),
                "{label} must not decode"
            );
        }
        let (status, body) = call(
            &restarted,
            Method::POST,
            RUNS,
            &user,
            Some(key),
            submission.clone(),
        )
        .await;
        assert_eq!(status, expected_status, "{label}: {body}");
        assert_eq!(body["message"], expected_message, "{label}");
        assert_eq!(
            logical_pointer(&fixture.storage().get_raw(pointer_path).await.unwrap()),
            successor_pointer,
            "{label} moved the pointer"
        );
        fixture
            .backend
            .inner
            .put(
                &manifest_key,
                original_manifest.clone(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
    }

    // The abandoned candidate's binding has a valid MAC for a revision that never crossed the
    // pointer CAS. Spliced into the selected manifest, alone or with that candidate's own
    // proof, it fails closed and the pointer stays put.
    for (label, with_proof) in [
        ("abandoned candidate binding", false),
        ("abandoned candidate binding and proof", true),
    ] {
        let mut mutated: Value = serde_json::from_slice(&original_manifest).unwrap();
        let spliced = &mut mutated["worker_pull"]["accepted_runs"][run_id.as_str()]["wake"];
        spliced["acceptance_revision"] = abandoned_wake["acceptance_revision"].clone();
        spliced["binding_mac"] = abandoned_wake["binding_mac"].clone();
        if with_proof {
            mutated["worker_pull"]["wake_selections"][run_id.as_str()] = abandoned_proof.clone();
        }
        fixture
            .backend
            .inner
            .put(
                &manifest_key,
                Bytes::from(serde_json::to_vec(&mutated).unwrap()),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let (status, body) = call(
            &restarted,
            Method::POST,
            RUNS,
            &user,
            Some(key),
            submission.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{label}: {body}");
        assert_eq!(
            body["message"], "selected worker-pull wake revision was never selected",
            "{label}"
        );
        assert_eq!(
            logical_pointer(&fixture.storage().get_raw(pointer_path).await.unwrap()),
            successor_pointer,
            "{label} moved the pointer"
        );
        fixture
            .backend
            .inner
            .put(
                &manifest_key,
                original_manifest.clone(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
    }

    // Once the selected authority is restored, the same-key retry resolves the original wake.
    let (status, reply) = call(
        &restarted,
        Method::POST,
        RUNS,
        &user,
        Some(key),
        submission.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["created"], false);
    assert_eq!(selected_manifest(&fixture).await, successor);
    assert_eq!(
        logical_pointer(&fixture.storage().get_raw(pointer_path).await.unwrap()),
        successor_pointer
    );
    assert_eq!(
        assert_recovered_plan_storage(&fixture, &scope, &reservation).await,
        staged_digest
    );
}

fn assert_selected_acceptance_schema_controls(
    authority: &Value,
    run_id: &str,
) -> (Vec<String>, Vec<String>) {
    let identity_path = format!("/manifest/worker_pull/accepted_runs/{run_id}");
    let mut extra_paths = Vec::new();
    let mut missing_paths = Vec::new();
    for (object, path, field) in [
        ("pointer", "/pointer", "updated_at"),
        ("manifest root", "/manifest", "published_at"),
        ("worker_pull", "/manifest/worker_pull", "config_id"),
        ("accepted identity", &identity_path, "snapshot_bound"),
        (
            "RunTriggered envelope",
            "/manifest/worker_pull/events/0",
            "fold_capabilities",
        ),
        (
            "RunTriggered data",
            "/manifest/worker_pull/events/0/data",
            "labels",
        ),
        (
            "manual trigger",
            "/manifest/worker_pull/events/0/data/trigger",
            "user_id",
        ),
        (
            "PlanCreated envelope",
            "/manifest/worker_pull/events/1",
            "correlation_id",
        ),
        (
            "PlanCreated data",
            "/manifest/worker_pull/events/1/data",
            "tasks",
        ),
        (
            "PlanCreated task",
            "/manifest/worker_pull/events/1/data/tasks/0",
            "asset_key",
        ),
    ] {
        let mut extra = authority.clone();
        extra.pointer_mut(path).unwrap()["intent"] = json!({"generation": 1});
        assert_eq!(
            check_selected_acceptance_schema(&extra),
            Err(format!("{object}: unexpected field intent")),
            "negative witness must reject added structural intent at {path}"
        );
        extra_paths.push(path.to_owned());

        let mut missing = authority.clone();
        let fields = missing.pointer_mut(path).unwrap().as_object_mut().unwrap();
        assert!(fields.remove(field).is_some());
        assert_eq!(
            check_selected_acceptance_schema(&missing),
            Err(format!("{object}: missing field {field}")),
            "negative witness must reject missing field at {path}/{field}"
        );
        missing_paths.push(format!("{path}/{field}"));
    }
    (extra_paths, missing_paths)
}

fn check_closed_fields(object: &Value, path: &str, fields: &[&str]) -> Result<(), String> {
    let object = object
        .as_object()
        .ok_or_else(|| format!("{path}: expected object"))?;
    if let Some(extra) = object.keys().find(|key| !fields.contains(&key.as_str())) {
        return Err(format!("{path}: unexpected field {extra}"));
    }
    if let Some(missing) = fields.iter().find(|field| !object.contains_key(**field)) {
        return Err(format!("{path}: missing field {missing}"));
    }
    Ok(())
}

fn check_selected_acceptance_schema(authority: &Value) -> Result<(), String> {
    // The first selected revision has no predecessor; the bound plan supplies the fold capability.
    // These are exact sets for this fixture's raw objects, where serde omits unpopulated fields.
    check_closed_fields(
        &authority["pointer"],
        "pointer",
        &["manifest_id", "manifest_path", "epoch", "updated_at"],
    )?;
    let selected = &authority["manifest"];
    let manifest_fields = [
        "manifest_id",
        "epoch",
        "schema_version",
        "fold_capabilities",
        "fold_capability_base_schema_version",
        "revision_ulid",
        "published_at",
        "watermarks",
        "base_snapshot",
        "l0_deltas",
        "l0_count",
        "l0_limits",
        "worker_pull",
    ];
    check_closed_fields(selected, "manifest root", &manifest_fields)?;
    let pull = &selected["worker_pull"];
    let pull_fields = [
        "config_id",
        "permits",
        "last_generation",
        "accepted_runs",
        "receipts",
        "events",
    ];
    check_closed_fields(pull, "worker_pull", &pull_fields)?;
    let accepted = pull["accepted_runs"]
        .as_object()
        .ok_or("expected accepted_runs object")?;
    for identity in accepted.values() {
        check_closed_fields(
            identity,
            "accepted identity",
            &[
                "plan_id",
                "sha256",
                "key",
                "tasks",
                "retry_policy",
                "snapshot_bound",
            ],
        )?;
    }

    check_selected_acceptance_events(&pull["events"])
}

fn check_selected_acceptance_events(events: &Value) -> Result<(), String> {
    let events = events.as_array().ok_or("expected selected events array")?;
    let [trigger, plan] = events.as_slice() else {
        return Err("expected exactly one selected acceptance event pair".into());
    };
    // Both events carry a run correlation and a release capability, with no cause or snapshot.
    let envelope_fields = [
        "event_id",
        "event_type",
        "event_version",
        "timestamp",
        "source",
        "tenant_id",
        "workspace_id",
        "idempotency_key",
        "correlation_id",
        "fold_capabilities",
        "data",
    ];
    check_closed_fields(trigger, "RunTriggered envelope", &envelope_fields)?;
    check_closed_fields(plan, "PlanCreated envelope", &envelope_fields)?;
    let trigger = &trigger["data"];
    let plan = &plan["data"];
    if trigger["type"] != "run_triggered"
        || trigger["trigger"]["type"] != "manual"
        || plan["type"] != "plan_created"
    {
        return Err("expected manual RunTriggered and PlanCreated".into());
    }
    check_closed_fields(
        trigger,
        "RunTriggered data",
        &[
            "type",
            "run_id",
            "plan_id",
            "trigger",
            "root_assets",
            "run_key",
            "labels",
            "code_version",
        ],
    )?;
    check_closed_fields(&trigger["trigger"], "manual trigger", &["type", "user_id"])?;
    check_closed_fields(
        plan,
        "PlanCreated data",
        &["type", "run_id", "plan_id", "tasks"],
    )?;
    for task in plan["tasks"]
        .as_array()
        .ok_or("expected plan tasks array")?
    {
        // The fixture plans an asset task without a partition key.
        check_closed_fields(
            task,
            "PlanCreated task",
            &[
                "key",
                "depends_on",
                "asset_key",
                "max_attempts",
                "heartbeat_timeout_sec",
                "requires_visible_output",
            ],
        )?;
    }
    Ok(())
}

async fn deploy_partitioned_manifest(router: &Router, jwt: &str, regions: &[&str]) {
    let mut deployed = manifest();
    deployed["assets"][0]["partitioning"] =
        json!({"dimensions": [{"name": "region", "kind": "static", "values": regions}]});
    let (status, body) = call(router, Method::POST, MANIFESTS, jwt, None, deployed).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
async fn keyed_reservation_lost_reply_replays_frozen_east_plan_after_b_deploy() {
    const KEY: &str = "lost-reply-key";
    const EAST: &str = "region=s:ZWFzdA";
    let fixture = Fixture::new();
    let first = fixture.router(true);
    let jwt = jwt(WORKSPACE);
    let scope = format!("{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}");
    let reservation_object = format!("{scope}/{}", reservation_path(KEY));
    let pointer_object = format!("{scope}/{}", orchestration_manifest_pointer_path());
    let submission = json!({"selection": ["proof/alpha"], "partitionKey": EAST});

    // Deployment A: the static region dimension admits east.
    deploy_partitioned_manifest(&first, &jwt, &["east"]).await;
    let pointer_before = fixture.backend.inner.get(&pointer_object).await.unwrap();

    assert_reservation_reply_lost(
        &fixture,
        &first,
        &jwt,
        KEY,
        &reservation_object,
        &submission,
    )
    .await;

    let reservation_bytes = fixture
        .backend
        .inner
        .get(&reservation_object)
        .await
        .unwrap();
    let reservation: RunKeyReservation = serde_json::from_slice(&reservation_bytes).unwrap();
    let plan_path = format!("{scope}/accepted_plans/{}.json", reservation.plan_id);
    let plan_bytes = fixture.backend.inner.get(&plan_path).await.unwrap();
    let plan_sha = hex::encode(Sha256::digest(&plan_bytes));
    assert_eq!(
        reservation.accepted_plan_sha256.as_deref(),
        Some(plan_sha.as_str())
    );

    // The reservation is committed, but nothing is selected and the run is not visible.
    assert_eq!(
        fixture.backend.inner.get(&pointer_object).await.unwrap(),
        pointer_before
    );
    let run_path = format!("{RUNS}/{}", reservation.run_id);
    assert_eq!(
        call(&first, Method::GET, &run_path, &jwt, None, Value::Null)
            .await
            .0,
        StatusCode::NOT_FOUND
    );

    assert_fresh_east_rejected_after_b_deploy(&fixture, &first, &jwt, &scope, &submission).await;
    assert_eq!(
        fixture.backend.inner.get(&pointer_object).await.unwrap(),
        pointer_before
    );

    // Reopen over the same store and resubmit the same key and body.
    drop(first);
    let restarted = fixture.router(true);
    let replay =
        assert_reserved_run_replay(&restarted, &jwt, KEY, submission.clone(), &reservation).await;
    let selected = fixture.backend.inner.get(&pointer_object).await.unwrap();
    assert_ne!(
        selected, pointer_before,
        "the replay selects the reserved plan"
    );
    let (status, run) = call(&restarted, Method::GET, &run_path, &jwt, None, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{run}");
    assert_eq!(run["runId"], reservation.run_id);

    assert_frozen_partition_proof(
        &fixture,
        &reservation_object,
        &reservation_bytes,
        &plan_path,
        &plan_bytes,
        EAST,
    )
    .await;

    // Repeating the replay keeps the same identity, proof and selected pointer.
    let (status, repeat) = call(&restarted, Method::POST, RUNS, &jwt, Some(KEY), submission).await;
    assert_eq!(status, StatusCode::OK, "{repeat}");
    assert_eq!(repeat["created"], false);
    assert_eq!(repeat["runId"], replay["runId"]);
    assert_eq!(repeat["planId"], replay["planId"]);
    assert_eq!(repeat["createdAt"], replay["createdAt"]);
    assert_eq!(
        fixture.backend.inner.get(&pointer_object).await.unwrap(),
        selected
    );
    let accepted_plans = fixture
        .backend
        .inner
        .list(&format!("{scope}/accepted_plans/"))
        .await
        .unwrap();
    assert_eq!(accepted_plans.len(), 1, "one logical selected plan");
}

async fn assert_reservation_reply_lost(
    fixture: &Fixture,
    router: &Router,
    jwt: &str,
    key: &str,
    reservation_object: &str,
    submission: &Value,
) {
    // One shot: the exact scoped reservation object applies, then its reply is lost.
    *fixture.backend.lose_reply_after_put.lock().unwrap() = Some(reservation_object.to_owned());
    let (status, lost) = call(
        router,
        Method::POST,
        RUNS,
        jwt,
        Some(key),
        submission.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{lost}");
    assert!(
        fixture
            .backend
            .lose_reply_after_put
            .lock()
            .unwrap()
            .is_none(),
        "the armed reply loss fired exactly once"
    );
}

async fn assert_fresh_east_rejected_after_b_deploy(
    fixture: &Fixture,
    router: &Router,
    jwt: &str,
    scope: &str,
    submission: &Value,
) {
    // Deployment B: same asset, no east.
    deploy_partitioned_manifest(router, jwt, &["west"]).await;

    // B is incompatible for a fresh intent: rejected before any object is written.
    let objects =
        |list: Vec<ObjectMeta>| -> Vec<String> { list.into_iter().map(|meta| meta.path).collect() };
    let before_fresh = objects(fixture.backend.inner.list(scope).await.unwrap());
    let (status, rejected) = call(
        router,
        Method::POST,
        RUNS,
        jwt,
        Some("fresh-intent-after-b"),
        submission.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert_eq!(
        objects(fixture.backend.inner.list(scope).await.unwrap()),
        before_fresh
    );
}

async fn assert_reserved_run_replay(
    router: &Router,
    jwt: &str,
    key: &str,
    submission: Value,
    reservation: &RunKeyReservation,
) -> Value {
    let (status, replay) = call(router, Method::POST, RUNS, jwt, Some(key), submission).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["created"], false);
    assert_eq!(replay["runId"], reservation.run_id);
    assert_eq!(replay["planId"], reservation.plan_id);
    assert_eq!(replay["createdAt"], json!(reservation.created_at));
    replay
}

async fn assert_frozen_partition_proof(
    fixture: &Fixture,
    reservation_object: &str,
    reservation_bytes: &Bytes,
    plan_path: &str,
    plan_bytes: &Bytes,
    partition_key: &str,
) {
    // The frozen proof is unchanged and still carries the A east partition.
    assert_eq!(
        fixture.backend.inner.get(reservation_object).await.unwrap(),
        *reservation_bytes
    );
    assert_eq!(
        fixture.backend.inner.get(plan_path).await.unwrap(),
        *plan_bytes
    );
    let plan: AcceptedRunPlan = serde_json::from_slice(plan_bytes).unwrap();
    let [_, planned] = plan.events.as_slice() else {
        panic!("two accepted events");
    };
    let OrchestrationEventData::PlanCreated { tasks, .. } = &planned.data else {
        panic!("plan created");
    };
    assert_eq!(tasks[0].partition_key.as_deref(), Some(partition_key));
}

async fn assert_reserved_retry_pointer_refusals(
    fixture: &Fixture,
    router: &Router,
    user: &str,
    submission: &Value,
    expect_pending: bool,
) {
    let storage = fixture.storage();
    let path = orchestration_manifest_pointer_path();
    let raw = storage.get_raw(path).await.unwrap();
    if expect_pending {
        assert_eq!(raw.as_ref(), br#"{"bootstrap":"pending-v1"}"#);
    } else {
        let selected: Value = serde_json::from_slice(&raw).expect("valid pointer JSON");
        assert!(
            selected
                .get("manifest_path")
                .and_then(Value::as_str)
                .is_some_and(|path| !path.is_empty()),
            "the lost write reply must leave a selected pointer"
        );
    }
    let retry = || {
        call(
            router,
            Method::POST,
            RUNS,
            user,
            Some("stable-key"),
            submission.clone(),
        )
    };
    let envelope = json!({
        "envelope_version": 1,
        "logical_pointer_base64": STANDARD.encode(&raw),
        "claim": {"lease_sequence": 1, "acquisition_id": "reserved-plan-recovery"},
    });
    assert!(matches!(
        storage
            .put_raw(
                path,
                Bytes::from(envelope.to_string()),
                WritePrecondition::None
            )
            .await
            .unwrap(),
        WriteResult::Success { .. }
    ));
    // Include the pilot's compaction lock, which is outside the workspace key prefix.
    let versions = || async {
        fixture
            .backend
            .inner
            .list("")
            .await
            .unwrap()
            .into_iter()
            .map(|meta| (meta.path, meta.version))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let before = versions().await;
    let message = if fixture.backend.bind_pointer_reads.load(Ordering::SeqCst) {
        "claimed orchestration pointer"
    } else {
        "get_bounded_with_meta"
    };
    let (status, reply) = retry().await;
    assert_eq!(status, StatusCode::CONFLICT, "{reply}");
    assert_eq!(reply["code"], "CONFLICT");
    assert!(
        reply["message"].as_str().unwrap().contains(message),
        "{reply}"
    );
    assert_eq!(versions().await, before);

    storage.delete(path).await.unwrap();
    let refusal = arco_flow::orchestration::state::require_workspace_pointer(&storage)
        .await
        .unwrap_err();
    assert!(matches!(
        refusal,
        arco_flow::error::Error::MissingManifestPointer { .. }
    ));
    let before = versions().await;
    let (status, reply) = retry().await;
    assert_missing_pointer(status, &reply, &refusal.to_string());
    assert_eq!(versions().await, before);

    assert!(matches!(
        storage
            .put_raw(path, raw, WritePrecondition::None)
            .await
            .unwrap(),
        WriteResult::Success { .. }
    ));
}

async fn assert_recovered_plan_storage(
    fixture: &Fixture,
    scope: &str,
    reservation: &RunKeyReservation,
) -> String {
    let plan = fixture
        .backend
        .inner
        .get(&format!(
            "{scope}/accepted_plans/{}.json",
            reservation.plan_id
        ))
        .await
        .unwrap();
    let sha = hex::encode(Sha256::digest(&plan));
    assert_eq!(
        reservation.accepted_plan_sha256.as_deref(),
        Some(sha.as_str())
    );
    let plan: AcceptedRunPlan = serde_json::from_slice(&plan).unwrap();
    assert_eq!(plan.version, 2);
    let [run, planned] = plan.events.as_slice() else {
        panic!("two accepted events");
    };
    assert_eq!(run.event_id, reservation.event_id);
    assert_eq!(Some(&planned.event_id), reservation.plan_event_id.as_ref());
    let OrchestrationEventData::RunTriggered { labels, .. } = &run.data else {
        panic!("run trigger");
    };
    assert_eq!(labels["arco.retry_policy"], "rivers-d7cbc206-compat-v1");
    let OrchestrationEventData::PlanCreated { tasks, .. } = &planned.data else {
        panic!("plan created");
    };
    assert_eq!(
        (tasks[0].max_attempts, tasks[0].heartbeat_timeout_sec),
        (2, 60)
    );
    assert!(!tasks[0].requires_visible_output);
    let objects = fixture.backend.inner.list("").await.unwrap();
    assert!(
        objects
            .iter()
            .all(|meta| meta.path.starts_with(&format!("{PREFIX}/"))
                && !meta.path.contains("/ledger/orchestration/"))
    );
    assert!(
        objects
            .iter()
            .any(|meta| meta.path == format!("{PREFIX}/{}", orchestration_compaction_lock_path()))
    );
    sha
}

const CONFLICT_KEY: &str = "conflict-race-key";

#[derive(Debug, PartialEq)]
struct StoredObject {
    bytes: Bytes,
    version: String,
}

#[derive(Debug, PartialEq)]
struct Authority {
    reservation: StoredObject,
    pointer: StoredObject,
}

struct KeyedPaths {
    scope: String,
    reservation: String,
    pointer: String,
}

impl KeyedPaths {
    fn new(key: &str) -> Self {
        let scope = format!("{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}");
        Self {
            reservation: format!("{scope}/{}", reservation_path(key)),
            pointer: format!("{scope}/{}", orchestration_manifest_pointer_path()),
            scope,
        }
    }
}

fn conflict_submission(label: &str) -> Value {
    json!({"selection": ["proof/alpha"], "labels": {"ticket": label}})
}

/// Bounds a wait so a broken schedule fails the test instead of hanging it.
async fn bounded<T>(what: &str, future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), future)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

fn spawn_conflict_submission(
    router: &Router,
    jwt: &str,
    label: &str,
) -> tokio::task::JoinHandle<(StatusCode, Value)> {
    let router = router.clone();
    let jwt = jwt.to_owned();
    let body = conflict_submission(label);
    tokio::spawn(
        async move { call(&router, Method::POST, RUNS, &jwt, Some(CONFLICT_KEY), body).await },
    )
}

async fn stored(backend: &PointerFaultBackend, path: &str) -> StoredObject {
    let bytes = backend.inner.get(path).await.unwrap();
    let version = backend.inner.head(path).await.unwrap().unwrap().version;
    StoredObject { bytes, version }
}

async fn authority(backend: &PointerFaultBackend, paths: &KeyedPaths) -> Authority {
    Authority {
        reservation: stored(backend, &paths.reservation).await,
        pointer: stored(backend, &paths.pointer).await,
    }
}

/// Run ids named by every frozen accepted plan in the scope, selected or not.
async fn frozen_run_ids(backend: &PointerFaultBackend, scope: &str) -> Vec<String> {
    let mut run_ids = Vec::new();
    for meta in backend
        .inner
        .list(&format!("{scope}/accepted_plans/"))
        .await
        .unwrap()
    {
        let bytes = backend.inner.get(&meta.path).await.unwrap();
        let plan: AcceptedRunPlan = serde_json::from_slice(&bytes).unwrap();
        let [run, _] = plan.events.as_slice() else {
            panic!("two accepted events");
        };
        let OrchestrationEventData::RunTriggered { run_id, .. } = &run.data else {
            panic!("run trigger");
        };
        run_ids.push(run_id.clone());
    }
    run_ids
}

async fn assert_runs_not_visible(router: &Router, jwt: &str, run_ids: &[String]) {
    for run_id in run_ids {
        let (status, body) = call(
            router,
            Method::GET,
            &format!("{RUNS}/{run_id}"),
            jwt,
            None,
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    }
}

fn assert_fingerprint_conflict(status: StatusCode, body: &Value, winner: &RunKeyReservation) {
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let details = &body["details"];
    assert_eq!(
        details["conflictType"], "RUN_KEY_FINGERPRINT_MISMATCH",
        "{body}"
    );
    assert_eq!(details["runKey"], CONFLICT_KEY, "{body}");
    assert_eq!(details["existingRunId"], winner.run_id, "{body}");
    assert_eq!(details["existingPlanId"], winner.plan_id, "{body}");
    assert_eq!(
        details["existingFingerprint"],
        json!(winner.request_fingerprint),
        "{body}"
    );
    assert_ne!(
        details["requestedFingerprint"], details["existingFingerprint"],
        "{body}"
    );
    let created: DateTime<Utc> = details["existingCreatedAt"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(created, winner.created_at);
}

/// The selected pointer's authority names exactly the winner's identity and frozen digest.
async fn assert_selected_binding(fixture: &Fixture, winner: &RunKeyReservation, loser: &str) {
    let manifest = selected_manifest(fixture).await;
    let accepted = &manifest["worker_pull"]["accepted_runs"];
    assert_eq!(
        accepted.as_object().map(serde_json::Map::len),
        Some(1),
        "{accepted}"
    );
    let identity = &accepted[&winner.run_id];
    assert_eq!(identity["plan_id"], winner.plan_id, "{accepted}");
    assert_eq!(
        identity["sha256"],
        json!(winner.accepted_plan_sha256),
        "{accepted}"
    );
    let run_key = format!("run:{CONFLICT_KEY}");
    assert_eq!(identity["key"], run_key, "{accepted}");
    assert!(accepted.get(loser).is_none(), "{accepted}");
}

/// Runs request A to its durable reservation and its refused selection while B is parked at
/// its create-only write. Returns A's identity and the authority snapshot after the 503.
async fn winner_commits_then_selection_fails(
    fixture: &Fixture,
    router: &Router,
    jwt: &str,
    paths: &KeyedPaths,
    reached: oneshot::Receiver<()>,
) -> (RunKeyReservation, Authority) {
    bounded("the loser to reach the reservation write", reached)
        .await
        .expect("loser reached the reservation write");
    assert!(
        fixture
            .backend
            .inner
            .head(&paths.reservation)
            .await
            .unwrap()
            .is_none(),
        "no reservation exists while the loser is parked"
    );

    // A's real create-only write applies, then the pointer write is refused before selection.
    fixture.backend.fault.store(1, Ordering::SeqCst);
    let winner_call = call(
        router,
        Method::POST,
        RUNS,
        jwt,
        Some(CONFLICT_KEY),
        conflict_submission("request-a"),
    );
    let (status, reply) = bounded("the winner submission", winner_call).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{reply}");
    let durable = authority(&fixture.backend, paths).await;
    let winner: RunKeyReservation = serde_json::from_slice(&durable.reservation.bytes).unwrap();
    let run_path = format!("{RUNS}/{}", winner.run_id);
    assert_eq!(
        call(router, Method::GET, &run_path, jwt, None, Value::Null)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    (winner, durable)
}

/// After a cold reopen over the same store, replaying exact A selects only A's binding.
async fn assert_reopened_replay_binds_winner(
    fixture: &Fixture,
    jwt: &str,
    paths: &KeyedPaths,
    winner: &RunKeyReservation,
    durable: &Authority,
    loser_run: &str,
) {
    let restarted = fixture.router(true);
    let replay = assert_reserved_run_replay(
        &restarted,
        jwt,
        CONFLICT_KEY,
        conflict_submission("request-a"),
        winner,
    )
    .await;
    let selected = stored(&fixture.backend, &paths.pointer).await;
    assert_ne!(selected, durable.pointer, "the replay selects A's binding");
    let run_path = format!("{RUNS}/{}", winner.run_id);
    let (status, run) = call(&restarted, Method::GET, &run_path, jwt, None, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{run}");
    assert_eq!(run["runId"], winner.run_id);
    assert_selected_binding(fixture, winner, loser_run).await;
    assert_recovered_plan_storage(fixture, &paths.scope, winner).await;
    assert_runs_not_visible(&restarted, jwt, &[loser_run.to_owned()]).await;

    // A repeated replay keeps the identity and the selected pointer.
    let (status, repeat) = call(
        &restarted,
        Method::POST,
        RUNS,
        jwt,
        Some(CONFLICT_KEY),
        conflict_submission("request-a"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{repeat}");
    assert_eq!(repeat["created"], false);
    assert_eq!(repeat["runId"], replay["runId"]);
    assert_eq!(repeat["planId"], replay["planId"]);
    assert_eq!(repeat["createdAt"], replay["createdAt"]);
    assert_eq!(stored(&fixture.backend, &paths.pointer).await, selected);
}

/// Keyed submissions A and B share one run key and carry different labels, so their
/// request fingerprints differ. B clears its preflight and freeze, then parks at the exact
/// create-only reservation write. A wins that write and fails before selection (503). The
/// released B then meets A's reservation in the real store and returns the typed conflict.
#[tokio::test]
async fn keyed_reservation_conflict_loser_is_fenced_before_selection() {
    let fixture = Fixture::new();
    let first = fixture.router(true);
    let jwt = jwt(WORKSPACE);
    let paths = KeyedPaths::new(CONFLICT_KEY);
    assert_eq!(
        call(&first, Method::POST, MANIFESTS, &jwt, None, manifest())
            .await
            .0,
        StatusCode::CREATED
    );
    let pointer_before = stored(&fixture.backend, &paths.pointer).await;

    let gate = fixture.backend.hold_next_run_key_create(&paths.reservation);
    let loser = spawn_conflict_submission(&first, &jwt, "request-b");
    let (winner, durable) =
        winner_commits_then_selection_fails(&fixture, &first, &jwt, &paths, gate.reached).await;
    assert_eq!(durable.pointer, pointer_before, "nothing selected");

    // Release the loser. Its write now fails the real precondition against A's reservation.
    gate.release.send(()).expect("loser is parked");
    let (status, conflict) = bounded("the loser reply", loser)
        .await
        .expect("loser task completes");
    assert_fingerprint_conflict(status, &conflict, &winner);
    assert_eq!(authority(&fixture.backend, &paths).await, durable);
    let run_ids = frozen_run_ids(&fixture.backend, &paths.scope).await;
    assert_eq!(run_ids.len(), 2, "A's plan and B's unselected frozen plan");
    assert!(run_ids.contains(&winner.run_id));
    assert_runs_not_visible(&first, &jwt, &run_ids).await;
    let loser_run = run_ids
        .iter()
        .find(|run_id| **run_id != winner.run_id)
        .expect("loser's frozen plan")
        .clone();

    // Reopen over the same store and replay exact A.
    drop(first);
    assert_reopened_replay_binds_winner(&fixture, &jwt, &paths, &winner, &durable, &loser_run)
        .await;
}

#[tokio::test]
async fn pilot_rejects_unkeyed_and_legacy_writes_before_creating_objects() {
    let fixture = Fixture::new();
    let router = fixture.router(true);
    let jwt = jwt(WORKSPACE);
    assert_eq!(
        call(&router, Method::POST, MANIFESTS, &jwt, None, manifest())
            .await
            .0,
        StatusCode::CREATED
    );
    let objects = fixture.backend.inner.list("").await.unwrap().len();
    let (status, body) = call(
        &router,
        Method::POST,
        RUNS,
        &jwt,
        None,
        json!({"selection": ["proof/alpha"]}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.get("stateUnavailable").is_none());
    let mut native = manifest();
    native["assets"][0]["io"] = json!({"output": "managed-table"});
    assert_eq!(
        call(
            &router,
            Method::POST,
            MANIFESTS,
            &jwt,
            Some("native-key"),
            native
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    let mut scheduled = manifest();
    scheduled["schedules"] = json!([{"id": "s", "cron": "0 * * * *", "assets": ["proof/alpha"]}]);
    assert_eq!(
        call(
            &router,
            Method::POST,
            MANIFESTS,
            &jwt,
            Some("schedule-key"),
            scheduled
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    let task_token = arco_core::mint_task_token(
        &arco_core::TaskTokenConfig {
            hs256_secret: TASK_KEY.into(),
            ..Default::default()
        },
        "legacy-task",
        TENANT,
        WORKSPACE,
        Utc::now(),
    )
    .unwrap();
    assert_eq!(
        call(
            &router,
            Method::POST,
            "/api/v1/tasks/legacy-task/started",
            task_token.token.expose_str(),
            None,
            Value::Null
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    assert_eq!(fixture.backend.inner.list("").await.unwrap().len(), objects);
    submit(&router, &jwt, "same-key", &["proof/alpha"]).await;
    assert_eq!(
        call(
            &router,
            Method::POST,
            RUNS,
            &jwt,
            Some("same-key"),
            json!({"selection": ["proof/alpha"], "labels": {"changed": "1"}})
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
}
