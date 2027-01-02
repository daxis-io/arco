//! Turning on checked lease expiry with a remote compactor, where each service
//! may do only what the storage access contract grants it.
//!
//! The compactor routes, the sweeper route and the HTTP between them are real.
//! A test that needs `ARCO_FLOW_LEASE_EXPIRY_FOLD_READY` runs in a child
//! process: the sweeper reads it from the environment, and it attempts at most
//! one refresh a minute per process.

use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_core::lock::{DEFAULT_LOCK_TTL, DistributedLock, LockGuard, LockInfo};
use arco_core::storage::{ListPage, MemoryBackend, ObjectMeta, StorageBackend};
use arco_core::{ScopedStorage, TaskTokenConfig, WritePrecondition, WriteResult};
use arco_flow::dispatch::{EnqueueOptions, EnqueueResult, HttpTaskEnqueuer};
use arco_flow::orchestration::LedgerWriter;
use arco_flow::orchestration::compactor::fold::{RunState, TaskState};
use arco_flow::orchestration::compactor::manifest::{
    MANIFEST_SCHEMA_VERSION_WORKER_PULL, OrchestrationManifest, TableArtifact,
};
use arco_flow::orchestration::compactor::{
    DurabilityMode, FoldState, LEASE_EXPIRY_V1, MicroCompactor, manifest_supports,
};
use arco_flow::orchestration::controllers::{
    LedgerFreshness, ReadyDispatchAction, ReadyDispatchController,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, TaskDef, TaskOutcome, TriggerInfo,
};
use arco_flow::orchestration::flow_service::{
    LEASE_EXPIRY_REFRESH_HEADER, append_events_and_compact, fence_earlier_publishers,
    orchestration_ledger_freshness,
};
use arco_flow::orchestration::state::{
    CancelRunDisposition, CancelRunRequest, OrchestrationStateService,
};
use arco_flow::orchestration::sweeper_service::{self, SweeperServiceConfig, SweeperServiceState};
use arco_flow::{orchestration_compaction_lock_path, orchestration_manifest_pointer_path};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use bytes::Bytes;
use chrono::Utc;
use tower::util::ServiceExt;

use super::tests::{
    refresh_request, test_internal_auth_state, test_internal_authorization, test_state_with,
};
use super::{AppState, build_router};

const TENANT: &str = "acme";
const WORKSPACE: &str = "prod";
const RUN_ID: &str = "run_rollout";
const TASK_KEY: &str = "extract";
const REFRESH_ROUTE: &str = "/internal/refresh-fold-capability";
const CONTRACT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../docs/guide/src/reference/storage-access-contract.v1.json"
);

struct Grant {
    prefix: String,
    operations: BTreeSet<String>,
}

/// How one kind of write ends, whatever is granted.
#[derive(Clone, Copy)]
enum Fault {
    /// Storage does not say whether a manifest pointer write was applied.
    Unconfirmed,
    /// Another writer replaced the manifest pointer first.
    LostRace,
    /// Before each takeover of the expired lock, another holder takes it and
    /// its lease expires too.
    LostTakeover,
    /// Writes of the lock fail with this description and a detailed source.
    LockStorage(&'static str),
    /// Only the write that releases the lock fails, as above.
    Release(&'static str),
    /// Writes of the lock find nothing, as in a bucket that is gone.
    LockNotFound,
}

/// Text that a provider or a damaged object can put into an error.
const SENTINEL: &str = "sensitive-sentinel";

/// The record of a lease that has ended.
fn expired_lock(holder: &str, sequence: u64) -> Bytes {
    serde_json::to_vec(&LockInfo::new(holder, Duration::ZERO, sequence))
        .expect("encode lock")
        .into()
}

/// Storage as one component sees it: writes, deletes and listings that the
/// contract does not grant are refused. Reads are allowed, because the contract
/// tells operators to grant them on every root a component uses.
struct ContractBackend {
    inner: Arc<MemoryBackend>,
    grants: Vec<Grant>,
    denied: Mutex<Vec<String>>,
    fault: Option<Fault>,
    takeovers: AtomicU64,
}

impl ContractBackend {
    /// Grants from the published fixture, for remote compaction and no repair:
    /// a row that applies only under a gate is left out.
    fn new(inner: Arc<MemoryBackend>, component: &str) -> Arc<Self> {
        let contract: serde_json::Value =
            serde_json::from_slice(&std::fs::read(CONTRACT).expect("read contract"))
                .expect("parse contract");
        let mut grants = Vec::new();
        for family in contract["families"].as_array().expect("families") {
            let root = match family["root"].as_str().expect("root") {
                "bucket" => String::new(),
                "workspace" => format!("tenant={TENANT}/workspace={WORKSPACE}/"),
                _ => continue,
            };
            let operations: BTreeSet<String> = family["access"]
                .as_array()
                .expect("access")
                .iter()
                .filter(|row| {
                    row["component"] == component && row["when"].as_array().unwrap().is_empty()
                })
                .flat_map(|row| row["operations"].as_array().expect("operations"))
                .map(|operation| operation.as_str().expect("operation").to_owned())
                .collect();
            if !operations.is_empty() {
                grants.push(Grant {
                    prefix: format!("{root}{}", family["prefix"].as_str().expect("prefix")),
                    operations,
                });
            }
        }
        assert!(!grants.is_empty(), "the contract does not name {component}");
        Arc::new(Self {
            inner,
            grants,
            denied: Mutex::new(Vec::new()),
            fault: None,
            takeovers: AtomicU64::new(0),
        })
    }

    /// Everything is granted, and `fault` decides how its writes end.
    fn failing(inner: Arc<MemoryBackend>, fault: Fault) -> Arc<Self> {
        let operations = ["create", "overwrite", "delete", "list"];
        Arc::new(Self {
            inner,
            grants: vec![Grant {
                prefix: String::new(),
                operations: operations.into_iter().map(str::to_owned).collect(),
            }],
            denied: Mutex::new(Vec::new()),
            fault: Some(fault),
            takeovers: AtomicU64::new(0),
        })
    }

    fn check(&self, operation: &str, path: &str) -> arco_core::Result<()> {
        let granted = self
            .grants
            .iter()
            .filter(|grant| path.starts_with(&grant.prefix))
            .max_by_key(|grant| grant.prefix.len())
            .is_some_and(|grant| grant.operations.contains(operation));
        if granted {
            return Ok(());
        }
        let denied = format!("{operation} {path}");
        self.denied.lock().unwrap().push(denied.clone());
        // The shape the object store adapter gives a refusal.
        Err(arco_core::Error::storage_with_source(
            "permission denied",
            std::io::Error::other(format!("403: {denied}")),
        ))
    }

    fn denied(&self) -> Vec<String> {
        self.denied.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl StorageBackend for ContractBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.inner.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        match &precondition {
            WritePrecondition::DoesNotExist => self.check("create", path)?,
            WritePrecondition::MatchesVersion(_) => self.check("overwrite", path)?,
            WritePrecondition::None => {
                self.check("create", path)?;
                self.check("overwrite", path)?;
            }
        }
        if path.ends_with(orchestration_manifest_pointer_path()) {
            match self.fault {
                Some(Fault::Unconfirmed) => {
                    return Err(arco_core::Error::storage("connection reset"));
                }
                Some(Fault::LostRace) => {
                    return Ok(WriteResult::PreconditionFailed {
                        current_version: "newer".into(),
                    });
                }
                _ => {}
            }
        }
        if path == orchestration_compaction_lock_path() {
            match self.fault {
                Some(Fault::LostTakeover)
                    if matches!(precondition, WritePrecondition::MatchesVersion(_)) =>
                {
                    let rival = self.takeovers.fetch_add(1, Ordering::Relaxed) + 1;
                    let record = expired_lock(&format!("rival-{rival}"), 100 + rival);
                    self.inner
                        .put(path, record, WritePrecondition::None)
                        .await?;
                }
                Some(Fault::LockStorage(message)) => {
                    return Err(arco_core::Error::storage_with_source(
                        message,
                        std::io::Error::other(SENTINEL),
                    ));
                }
                Some(Fault::Release(message))
                    if serde_json::from_slice::<LockInfo>(&data)
                        .unwrap()
                        .is_expired() =>
                {
                    return Err(arco_core::Error::storage_with_source(
                        message,
                        std::io::Error::other(SENTINEL),
                    ));
                }
                Some(Fault::LockNotFound) => {
                    return Err(arco_core::Error::NotFound(SENTINEL.into()));
                }
                _ => {}
            }
        }
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.check("delete", path)?;
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.check("list", prefix)?;
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.check("list", prefix)?;
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// Runs the calling test alone in a child process with the setting at `ready`.
/// Returns true in the parent, once the child has passed.
fn ran_in_child(test: &str, ready: Option<&str>) -> bool {
    const CHILD: &str = "ARCO_TEST_LEASE_EXPIRY_ROLLOUT_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return false;
    }
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            &format!("lease_expiry_rollout_tests::{test}"),
            "--nocapture",
        ])
        .env(CHILD, "1")
        .env_remove("ARCO_FLOW_LEASE_EXPIRY_FOLD_READY");
    if let Some(ready) = ready {
        command.env("ARCO_FLOW_LEASE_EXPIRY_FOLD_READY", ready);
    }
    let output = command.output().expect("run isolated test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    true
}

/// One workspace, reached by an operator and by each service under its grants.
struct Deployment {
    objects: Arc<MemoryBackend>,
    operator: ScopedStorage,
    api: Arc<ContractBackend>,
    compactor: Arc<ContractBackend>,
    sweeper: Arc<ContractBackend>,
}

impl Deployment {
    async fn new() -> Self {
        let objects = Arc::new(MemoryBackend::new());
        let operator = ScopedStorage::new(objects.clone(), TENANT, WORKSPACE).unwrap();
        MicroCompactor::provision_workspace(&operator)
            .await
            .unwrap();
        Self {
            api: ContractBackend::new(objects.clone(), "api"),
            compactor: ContractBackend::new(objects.clone(), "flow-compactor"),
            sweeper: ContractBackend::new(objects.clone(), "flow-sweeper"),
            objects,
            operator,
        }
    }

    /// The compactor's state over `backend`, with the setting at `ready`.
    fn compactor_state(backend: Arc<dyn StorageBackend>, ready: bool) -> AppState {
        let mut state =
            test_state_with(ScopedStorage::new(backend, TENANT, WORKSPACE).expect("storage"));
        state.compactor = state.compactor.with_lease_expiry_fold_support(ready);
        state
    }

    fn compactor_router(&self, ready: bool) -> Router {
        build_router(
            Self::compactor_state(self.compactor.clone(), ready),
            test_internal_auth_state(),
        )
    }

    async fn acquire(&self) -> LockGuard<dyn StorageBackend> {
        let backend: Arc<dyn StorageBackend> = self.objects.clone();
        DistributedLock::new(backend, orchestration_compaction_lock_path())
            .acquire(DEFAULT_LOCK_TTL, 10)
            .await
            .expect("acquire lock")
    }

    /// Takes the shared lock and releases it without a publication here, as a
    /// writer of another workspace in the bucket does.
    async fn pass_the_lock_elsewhere(&self) {
        self.acquire().await.release().await.expect("release");
    }

    /// Publishes `events` before the rollout, with a compactor that is not ready.
    async fn publish(&self, events: Vec<OrchestrationEvent>) {
        let ledger = LedgerWriter::new(self.operator.clone());
        let guard = self.acquire().await;
        let mut paths = Vec::new();
        for event in events {
            paths.push(LedgerWriter::event_path(&event));
            ledger.append(event).await.expect("append");
        }
        MicroCompactor::new(self.operator.clone())
            .with_lease_expiry_fold_support(false)
            .compact_events_fenced(
                paths,
                guard.fencing_token().sequence(),
                orchestration_compaction_lock_path(),
            )
            .await
            .expect("compact");
        guard.release().await.expect("release");
    }

    async fn load(&self) -> (OrchestrationManifest, FoldState) {
        MicroCompactor::new(self.operator.clone())
            .load_state()
            .await
            .expect("load state")
    }

    async fn lock_record(&self) -> Bytes {
        self.objects
            .get(orchestration_compaction_lock_path())
            .await
            .expect("lock record")
    }

    /// Every stored object with its version.
    async fn stored(&self) -> BTreeSet<(String, String)> {
        self.objects
            .list("")
            .await
            .expect("list objects")
            .into_iter()
            .map(|object| (object.path, object.version))
            .collect()
    }

    fn api_storage(&self) -> ScopedStorage {
        ScopedStorage::new(self.api.clone(), TENANT, WORKSPACE).expect("storage")
    }

    /// Changes the selected manifest in place.
    async fn edit_manifest(&self, edit: impl FnOnce(&mut serde_json::Value)) {
        let pointer = self
            .operator
            .get_raw(orchestration_manifest_pointer_path())
            .await
            .expect("pointer");
        let pointer: serde_json::Value = serde_json::from_slice(&pointer).expect("parse pointer");
        let path = pointer["manifest_path"].as_str().expect("manifest path");
        let manifest = self.operator.get_raw(path).await.expect("manifest");
        let mut manifest: serde_json::Value = serde_json::from_slice(&manifest).expect("parse");
        edit(&mut manifest);
        self.operator
            .put_raw(
                path,
                serde_json::to_vec(&manifest).expect("encode").into(),
                WritePrecondition::None,
            )
            .await
            .expect("replace the manifest");
    }

    async fn has_marker(&self) -> bool {
        manifest_supports(&self.load().await.0, LEASE_EXPIRY_V1)
    }

    /// Cancels the run as the API's cancel route does.
    async fn cancel(&self, url: &str) -> CancelRunDisposition {
        OrchestrationStateService::new(self.api_storage())
            .with_orchestration_compactor_url(url.to_owned())
            .cancel_run(CancelRunRequest {
                run_id: RUN_ID.into(),
                reason: None,
                requested_by: "tester".into(),
            })
            .await
            .expect("cancel")
            .disposition
    }

    async fn freshness(&self) -> LedgerFreshness {
        let (manifest, _) = self.load().await;
        orchestration_ledger_freshness(&self.operator, &manifest).await
    }

    /// A run whose only task is RUNNING and has been silent past its deadline.
    async fn seed_silent_worker(&self) -> (u32, String) {
        self.publish(new_run()).await;
        let (manifest, state) = self.load().await;
        let (attempt, attempt_id, worker_queue, dispatch_id) =
            ReadyDispatchController::with_defaults()
                .reconcile(&manifest, &state)
                .into_iter()
                .find_map(|action| match action {
                    ReadyDispatchAction::EmitDispatchRequested {
                        attempt,
                        attempt_id,
                        worker_queue,
                        dispatch_id,
                        ..
                    } => Some((attempt, attempt_id, worker_queue, dispatch_id)),
                    ReadyDispatchAction::Skip { .. } => None,
                })
                .expect("first attempt");
        self.publish(vec![event(OrchestrationEventData::DispatchRequested {
            run_id: RUN_ID.into(),
            task_key: TASK_KEY.into(),
            attempt,
            attempt_id: attempt_id.clone(),
            worker_queue,
            dispatch_id,
        })])
        .await;
        self.publish(vec![OrchestrationEvent::new_with_timestamp(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::TaskStarted {
                run_id: RUN_ID.into(),
                task_key: TASK_KEY.into(),
                attempt,
                attempt_id: attempt_id.clone(),
                worker_id: "worker-1".into(),
            },
            Utc::now() - chrono::Duration::seconds(400),
        )])
        .await;
        assert_eq!(task_state(&self.load().await.1), TaskState::Running);
        (attempt, attempt_id)
    }

    async fn sweep(&self, url: &str) -> (StatusCode, serde_json::Value) {
        let state = SweeperServiceState::new(
            ScopedStorage::new(self.sweeper.clone(), TENANT, WORKSPACE).unwrap(),
            Arc::new(AcceptAll),
            SweeperServiceConfig {
                orch_compactor_url: Some(url.to_owned().into()),
                worker_dispatch_headers: HashMap::new().into(),
                dispatch_target_url: "https://worker.invalid/dispatch".into(),
                dispatch_target_audience: "https://worker.invalid".into(),
                callback_base_url: "https://api.invalid".into(),
                task_token_config: TaskTokenConfig {
                    hs256_secret: "test-task-token-secret-32-bytes!!".into(),
                    issuer: Some("issuer".into()),
                    audience: Some("audience".into()),
                    ttl_seconds: 3_600,
                },
                task_timeout_secs: 1_800,
            },
        )
        .expect("sweeper");
        let response = sweeper_service::router(state)
            .oneshot(Request::post("/run").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&body).expect("summary"))
    }
}

struct AcceptAll;

#[async_trait::async_trait]
impl HttpTaskEnqueuer for AcceptAll {
    async fn enqueue_http(
        &self,
        task_id: &str,
        _target_url: &str,
        _body: &[u8],
        _options: EnqueueOptions,
        _audience: Option<&str>,
        _extra_headers: Option<HashMap<String, String>>,
    ) -> arco_flow::error::Result<EnqueueResult> {
        Ok(EnqueueResult::Enqueued {
            message_id: task_id.to_owned(),
        })
    }
}

fn event(data: OrchestrationEventData) -> OrchestrationEvent {
    OrchestrationEvent::new(TENANT, WORKSPACE, data)
}

/// The events of one accepted run with one task.
fn new_run() -> Vec<OrchestrationEvent> {
    vec![
        event(OrchestrationEventData::RunTriggered {
            run_id: RUN_ID.into(),
            plan_id: "plan_rollout".into(),
            trigger: TriggerInfo::Manual {
                user_id: "tester".into(),
            },
            root_assets: vec![TASK_KEY.into()],
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
        }),
        event(OrchestrationEventData::PlanCreated {
            run_id: RUN_ID.into(),
            plan_id: "plan_rollout".into(),
            tasks: vec![TaskDef {
                key: TASK_KEY.into(),
                depends_on: Vec::new(),
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        }),
    ]
}

fn task_state(state: &FoldState) -> TaskState {
    state.tasks[&(RUN_ID.to_owned(), TASK_KEY.to_owned())].state
}

type Requests = Arc<Mutex<Vec<String>>>;

/// Serves the compactor over HTTP. Returns its URL, with the caller's token,
/// and the paths requested so far.
async fn serve(app: Router) -> (String, Requests) {
    let requests = Requests::default();
    let seen = requests.clone();
    let app = Router::new()
        .fallback_service(app)
        .layer(middleware::from_fn(move |request: Request, next: Next| {
            seen.lock().unwrap().push(request.uri().path().to_owned());
            next.run(request)
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let token = test_internal_authorization().replace("Bearer ", "");
    (format!("http://bearer:{token}@{address}"), requests)
}

fn refresh_failures(handle: &metrics_exporter_prometheus::PrometheusHandle) -> String {
    handle
        .render()
        .lines()
        .find(|line| line.starts_with("arco_flow_lease_expiry_refresh_failed_total"))
        .unwrap_or("none")
        .to_owned()
}

/// The answer to one authenticated refresh: status, codes and body.
async fn refresh(state: AppState) -> (StatusCode, Vec<String>, String) {
    let response = build_router(state, test_internal_auth_state())
        .oneshot(refresh_request(true))
        .await
        .unwrap();
    let status = response.status();
    let codes = response
        .headers()
        .get_all(LEASE_EXPIRY_REFRESH_HEADER)
        .iter()
        .map(|code| code.to_str().unwrap().to_owned())
        .collect();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, codes, String::from_utf8(body.to_vec()).unwrap())
}

/// Log lines written on this thread while the guard from `capture` lives.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(line);
        Ok(line.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Logs {
    fn capture(&self) -> tracing::subscriber::DefaultGuard {
        let logs = self.clone();
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || logs.clone())
                .finish(),
        )
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

#[tokio::test]
async fn a_refresh_says_whether_it_was_needed() {
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let state = |ready| Deployment::compactor_state(deployment.objects.clone(), ready);

    let before = deployment.stored().await;
    let (status, codes, body) = refresh(state(false)).await;
    assert_eq!((status, body.as_str()), (StatusCode::NO_CONTENT, ""));
    assert_eq!(codes, ["disabled"]);
    assert_eq!(deployment.stored().await, before);

    let (status, codes, body) = refresh(state(true)).await;
    assert_eq!((status, body.as_str()), (StatusCode::NO_CONTENT, ""));
    assert_eq!(codes, ["published"]);
    assert!(deployment.has_marker().await);

    let before = deployment.stored().await;
    let (status, codes, body) = refresh(state(true)).await;
    assert_eq!((status, body.as_str()), (StatusCode::NO_CONTENT, ""));
    assert_eq!(codes, ["already_selected"]);
    assert_eq!(deployment.stored().await, before);
}

#[tokio::test]
async fn a_refresh_that_cannot_load_the_manifest_takes_no_lock() {
    let deployment = Deployment::new().await;
    deployment
        .operator
        .put_raw(
            orchestration_manifest_pointer_path(),
            Bytes::from_static(b"not a pointer"),
            WritePrecondition::None,
        )
        .await
        .expect("damage the pointer");
    let before = deployment.stored().await;

    let (status, codes, _) = refresh(Deployment::compactor_state(
        deployment.objects.clone(),
        true,
    ))
    .await;

    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(codes, ["load_failed"]);
    assert_eq!(deployment.stored().await, before);
}

/// Each way a load can fail keeps the status its error always had.
#[tokio::test]
async fn a_failed_load_keeps_its_status() {
    for (status, manifest_path) in [
        (StatusCode::BAD_REQUEST, Some("../outside")),
        (
            StatusCode::NOT_FOUND,
            Some("state/orchestration/manifests/gone.json"),
        ),
        (StatusCode::CONFLICT, None),
    ] {
        let deployment = Deployment::new().await;
        deployment.publish(Vec::new()).await;
        let pointer_path = orchestration_manifest_pointer_path();
        if let Some(manifest_path) = manifest_path {
            let pointer = deployment.operator.get_raw(pointer_path).await.unwrap();
            let mut pointer: serde_json::Value = serde_json::from_slice(&pointer).unwrap();
            pointer["manifest_path"] = manifest_path.into();
            deployment
                .operator
                .put_raw(
                    pointer_path,
                    serde_json::to_vec(&pointer).unwrap().into(),
                    WritePrecondition::None,
                )
                .await
                .unwrap();
        } else {
            deployment.operator.delete(pointer_path).await.unwrap();
        }
        let before = deployment.stored().await;

        let (answered, codes, body) = refresh(Deployment::compactor_state(
            deployment.objects.clone(),
            true,
        ))
        .await;

        assert_eq!(answered, status, "{body}");
        assert_eq!(codes, ["load_failed"]);
        assert_eq!(deployment.stored().await, before);
    }
}

/// A parse error quotes the value it could not read. The caller's body keeps
/// it, and the log gets the kind of error only.
#[tokio::test]
async fn the_log_of_a_failed_load_does_not_quote_the_manifest() {
    if ran_in_child("the_log_of_a_failed_load_does_not_quote_the_manifest", None) {
        return;
    }
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    deployment
        .edit_manifest(|manifest| manifest["epoch"] = SENTINEL.into())
        .await;
    let logs = Logs::default();
    let guard = logs.capture();

    let (status, codes, body) = refresh(Deployment::compactor_state(
        deployment.objects.clone(),
        true,
    ))
    .await;

    drop(guard);
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(codes, ["load_failed"]);
    assert!(body.contains(SENTINEL), "{body}");
    let logs = logs.text();
    assert!(
        logs.contains("load_failed") && logs.contains("serialization error"),
        "{logs}"
    );
    assert!(!logs.contains(SENTINEL), "{logs}");
}

/// The selected manifest uses worker pull, so the refusal comes after the load.
#[tokio::test]
async fn a_refresh_refuses_a_selected_worker_pull_workspace() {
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    deployment
        .edit_manifest(|manifest| {
            manifest["schema_version"] = MANIFEST_SCHEMA_VERSION_WORKER_PULL.into();
            manifest["worker_pull"] = serde_json::json!({
                "config_id": "test",
                "permits": [],
                "last_generation": 0,
                "accepted_runs": {},
                "receipts": {},
                "events": [],
            });
        })
        .await;
    let before = deployment.stored().await;

    let (status, codes, body) = refresh(Deployment::compactor_state(
        deployment.objects.clone(),
        true,
    ))
    .await;

    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(codes, ["worker_pull"]);
    assert!(
        body.contains("not supported for worker-pull workspaces"),
        "{body}"
    );
    assert_eq!(deployment.stored().await, before);
}

/// Time is paused, so the ten attempts take no real time.
#[tokio::test(start_paused = true)]
async fn a_refresh_reports_a_lock_that_stays_held() {
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let guard = deployment.acquire().await;
    let before = deployment.stored().await;

    let (status, codes, _) = refresh(Deployment::compactor_state(
        deployment.objects.clone(),
        true,
    ))
    .await;

    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(codes, ["lock_contended"]);
    assert_eq!(deployment.stored().await, before);
    guard.release().await.expect("release");
}

/// The lock is never held for long here: each attempt finds an expired lease,
/// and another holder takes it first.
#[tokio::test(start_paused = true)]
async fn a_refresh_that_keeps_losing_the_takeover_reports_contention() {
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let backend = ContractBackend::failing(deployment.objects.clone(), Fault::LostTakeover);

    let (status, codes, _) = refresh(Deployment::compactor_state(backend.clone(), true)).await;

    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(codes, ["lock_contended"]);
    assert_eq!(backend.takeovers.load(Ordering::Relaxed), 10);
    let lock: LockInfo = serde_json::from_slice(&deployment.lock_record().await).unwrap();
    assert_eq!(lock.holder_id, "rival-10");
    assert!(!deployment.has_marker().await);
}

/// An expired lock whose fencing sequence cannot grow is a conflict, not a wait.
#[tokio::test]
async fn a_refresh_reports_a_used_up_lock_sequence() {
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    deployment
        .objects
        .put(
            orchestration_compaction_lock_path(),
            expired_lock("last", u64::MAX),
            WritePrecondition::None,
        )
        .await
        .expect("use up the sequence");
    let before = deployment.stored().await;

    let (status, codes, body) = refresh(Deployment::compactor_state(
        deployment.objects.clone(),
        true,
    ))
    .await;

    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(codes, ["lock_failed"]);
    assert!(body.contains("lock fencing sequence exhausted"), "{body}");
    assert_eq!(deployment.stored().await, before);
}

/// The log keeps a description from the object store adapter's fixed set and
/// drops everything else a storage error holds.
#[tokio::test]
async fn the_log_of_a_lock_failure_does_not_quote_storage() {
    if ran_in_child("the_log_of_a_lock_failure_does_not_quote_storage", None) {
        return;
    }
    let server_error = StatusCode::INTERNAL_SERVER_ERROR;
    for (fault, status, cause) in [
        (
            Fault::LockStorage("permission denied"),
            server_error,
            "storage error: permission denied",
        ),
        (
            Fault::LockStorage("unauthenticated"),
            server_error,
            "storage error: unauthenticated",
        ),
        (
            Fault::LockStorage("object store error"),
            server_error,
            "storage error: object store error",
        ),
        (Fault::LockStorage(SENTINEL), server_error, "storage error"),
        (Fault::LockNotFound, StatusCode::NOT_FOUND, "not found"),
    ] {
        let deployment = Deployment::new().await;
        deployment.publish(Vec::new()).await;
        let before = deployment.stored().await;
        let backend = ContractBackend::failing(deployment.objects.clone(), fault);
        let logs = Logs::default();
        let guard = logs.capture();

        let (answered, codes, _) = refresh(Deployment::compactor_state(backend, true)).await;

        drop(guard);
        assert_eq!(answered, status);
        assert_eq!(codes, ["lock_failed"]);
        assert_eq!(deployment.stored().await, before);
        let logs = logs.text();
        assert!(
            logs.contains("lock_failed") && logs.contains(&format!("cause=\"{cause}\"")),
            "{logs}"
        );
        assert!(!logs.contains(SENTINEL), "{logs}");
    }
}

/// The marker is published by then, so the refresh still succeeds.
#[tokio::test]
async fn the_log_of_a_failed_release_does_not_quote_storage() {
    if ran_in_child("the_log_of_a_failed_release_does_not_quote_storage", None) {
        return;
    }
    for (message, cause) in [
        ("permission denied", "storage error: permission denied"),
        (SENTINEL, "storage error"),
    ] {
        let deployment = Deployment::new().await;
        deployment.publish(Vec::new()).await;
        let backend = ContractBackend::failing(deployment.objects.clone(), Fault::Release(message));
        let logs = Logs::default();
        let guard = logs.capture();

        let (status, codes, _) = refresh(Deployment::compactor_state(backend, true)).await;

        drop(guard);
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert_eq!(codes, ["published"]);
        assert!(deployment.has_marker().await);
        let logs = logs.text();
        assert!(
            logs.contains("failed to release compaction lock")
                && logs.contains(&format!("cause=\"{cause}\"")),
            "{logs}"
        );
        assert!(!logs.contains(SENTINEL), "{logs}");
    }
}

/// The lock was taken each time. What the publication then met sets the status.
#[tokio::test]
async fn a_failed_publication_keeps_its_status() {
    // A schema this build cannot fold, and a base snapshot with a lost table.
    for (status, unfoldable) in [
        (StatusCode::BAD_REQUEST, true),
        (StatusCode::NOT_FOUND, false),
    ] {
        let deployment = Deployment::new().await;
        deployment.publish(Vec::new()).await;
        deployment
            .edit_manifest(|manifest| {
                if unfoldable {
                    manifest["schema_version"] = u32::MAX.into();
                } else {
                    let table = TableArtifact::legacy("state/orchestration/missing/runs.parquet");
                    manifest["base_snapshot"]["snapshot_id"] = "missing".into();
                    manifest["base_snapshot"]["tables"]["runs"] =
                        serde_json::to_value(table).unwrap();
                }
            })
            .await;
        let pointer_path = orchestration_manifest_pointer_path();
        let pointer = deployment.operator.get_raw(pointer_path).await.unwrap();

        let (answered, codes, body) = refresh(Deployment::compactor_state(
            deployment.objects.clone(),
            true,
        ))
        .await;

        assert_eq!(answered, status, "{body}");
        assert_eq!(codes, ["publish_unconfirmed"]);
        assert_eq!(
            deployment.operator.get_raw(pointer_path).await.unwrap(),
            pointer
        );
    }

    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let backend = ContractBackend::failing(deployment.objects.clone(), Fault::LostRace);
    let (status, codes, body) = refresh(Deployment::compactor_state(backend, true)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(codes, ["publish_unconfirmed"]);
}

#[tokio::test]
async fn a_refresh_reports_a_publication_it_cannot_confirm() {
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let backend = ContractBackend::failing(deployment.objects.clone(), Fault::Unconfirmed);

    let (status, codes, _) = refresh(Deployment::compactor_state(backend, true)).await;

    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(codes, ["publish_unconfirmed"]);
    assert!(!deployment.has_marker().await);
}

#[tokio::test]
async fn a_refresh_reports_a_publication_that_is_not_visible() {
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let backend = ContractBackend::failing(deployment.objects.clone(), Fault::LostRace);
    let mut state = Deployment::compactor_state(backend, true);
    state.compactor = state
        .compactor
        .with_durability_mode(DurabilityMode::Persisted);

    let (status, codes, _) = refresh(state).await;

    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(codes, ["not_visible"]);
    assert!(!deployment.has_marker().await);
}

/// The compactor may only read the lock. Its answer names the step that failed
/// and keeps the old body. The cause is in its own log.
#[tokio::test]
async fn under_the_documented_grants_a_refresh_fails_at_the_lock_and_writes_nothing() {
    // Alone in a process: a thread without a subscriber that logs the same line
    // first can switch that line off for every thread.
    if ran_in_child(
        "under_the_documented_grants_a_refresh_fails_at_the_lock_and_writes_nothing",
        None,
    ) {
        return;
    }
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let before = deployment.stored().await;
    let state = Deployment::compactor_state(deployment.compactor.clone(), true);
    let logs = Logs::default();
    let guard = logs.capture();

    let (status, codes, body) = refresh(state.clone()).await;

    drop(guard);
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(codes, ["lock_failed"]);
    assert_eq!(deployment.stored().await, before);
    let denied = format!("create {}", orchestration_compaction_lock_path());
    assert_eq!(deployment.compactor.denied(), [denied.as_str()]);
    let error = "core error: storage error: permission denied";
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({ "error": error })
    );
    let logs = logs.text();
    assert!(
        logs.contains("lock_failed") && logs.contains("storage error: permission denied"),
        "{logs}"
    );
    assert!(!logs.contains(&denied), "{logs}");

    // The other refresh fails the same way and gets no code.
    let mut request = refresh_request(true);
    *request.uri_mut() = "/internal/refresh-verified-output".parse().unwrap();
    let response = build_router(state, test_internal_auth_state())
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(!response.headers().contains_key(LEASE_EXPIRY_REFRESH_HEADER));
}

/// With the setting on the sweeper too, a sweep of an idle workspace asks once,
/// is refused, and takes no lock of its own.
#[tokio::test]
async fn a_refused_refresh_leaves_an_idle_workspace_untouched() {
    if ran_in_child(
        "a_refused_refresh_leaves_an_idle_workspace_untouched",
        Some("true"),
    ) {
        return;
    }
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let before = deployment.stored().await;
    let lock = deployment.lock_record().await;
    let (url, requests) = serve(deployment.compactor_router(true)).await;

    let (status, summary) = deployment.sweep(&url).await;

    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(*requests.lock().unwrap(), [REFRESH_ROUTE]);
    assert_eq!(deployment.lock_record().await, lock);
    assert_eq!(deployment.stored().await, before);
    assert_eq!(deployment.freshness().await, LedgerFreshness::Current);
}

#[tokio::test]
async fn one_new_run_selects_the_marker_under_the_documented_grants() {
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let (url, requests) = serve(deployment.compactor_router(true)).await;

    append_events_and_compact(
        &LedgerWriter::new(deployment.api_storage()),
        Some(&url),
        new_run(),
    )
    .await
    .expect("submit a run");

    assert!(deployment.has_marker().await);
    assert_eq!(*requests.lock().unwrap(), ["/compact"]);
    assert_eq!(deployment.api.denied(), Vec::<String>::new());
    assert_eq!(deployment.compactor.denied(), Vec::<String>::new());
    assert_eq!(deployment.freshness().await, LedgerFreshness::Current);
}

/// Every new deploy sends this fence under its lease, also when no schedule
/// changes. The API's own tests show that it does.
#[tokio::test]
async fn the_fence_of_a_new_deploy_selects_the_marker_under_the_documented_grants() {
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let (url, requests) = serve(deployment.compactor_router(true)).await;
    let api: Arc<dyn StorageBackend> = deployment.api.clone();
    let lease = DistributedLock::new(api, orchestration_compaction_lock_path())
        .acquire(DEFAULT_LOCK_TTL, 10)
        .await
        .expect("acquire lock");

    fence_earlier_publishers(
        &MicroCompactor::new(deployment.api_storage()),
        Some(&url),
        lease.fencing_token().sequence(),
    )
    .await
    .expect("fence");
    lease.release().await.expect("release");

    assert!(deployment.has_marker().await);
    assert_eq!(*requests.lock().unwrap(), ["/compact"]);
    assert_eq!(deployment.api.denied(), Vec::<String>::new());
    assert_eq!(deployment.compactor.denied(), Vec::<String>::new());
    assert_eq!(deployment.freshness().await, LedgerFreshness::Current);
}

/// A repeated cancel takes the lock and publishes nothing.
#[tokio::test]
async fn a_repeated_cancel_does_not_select_the_marker_and_leaves_the_workspace_stale() {
    let deployment = Deployment::new().await;
    deployment.seed_silent_worker().await;
    deployment
        .publish(vec![event(OrchestrationEventData::RunCancelRequested {
            run_id: RUN_ID.into(),
            requested_by: "tester".into(),
            reason: None,
        })])
        .await;
    assert_eq!(deployment.freshness().await, LedgerFreshness::Current);
    let (url, requests) = serve(deployment.compactor_router(true)).await;

    assert_eq!(
        deployment.cancel(&url).await,
        CancelRunDisposition::AlreadyRequested
    );

    assert!(!deployment.has_marker().await);
    assert_eq!(*requests.lock().unwrap(), Vec::<String>::new());
    assert_eq!(deployment.freshness().await, LedgerFreshness::Stale);
}

/// A run is cancelled while its worker is silent. The cancel is the publication
/// that selects the marker, so one sweep expires the attempt and settles the
/// run. The sweeper does not have the setting and asks for no refresh.
#[tokio::test]
async fn one_sweep_settles_a_cancelled_run_whose_worker_went_silent() {
    if ran_in_child(
        "one_sweep_settles_a_cancelled_run_whose_worker_went_silent",
        None,
    ) {
        return;
    }
    let deployment = Deployment::new().await;
    let (attempt, attempt_id) = deployment.seed_silent_worker().await;
    let (url, requests) = serve(deployment.compactor_router(true)).await;
    assert_eq!(
        deployment.cancel(&url).await,
        CancelRunDisposition::Requested
    );
    assert!(deployment.has_marker().await);
    assert_eq!(deployment.freshness().await, LedgerFreshness::Current);

    let (status, summary) = deployment.sweep(&url).await;

    assert_eq!(status, StatusCode::OK, "{summary}");
    assert!(
        !requests
            .lock()
            .unwrap()
            .iter()
            .any(|path| path == REFRESH_ROUTE)
    );
    let (_, settled) = deployment.load().await;
    assert_eq!(task_state(&settled), TaskState::Cancelled, "{summary}");
    assert_eq!(settled.runs[RUN_ID].state, RunState::Cancelled);

    // The worker was only slow. Its success for the expired attempt is recorded
    // in the ledger and changes nothing.
    append_events_and_compact(
        &LedgerWriter::new(deployment.operator.clone()),
        Some(&url),
        vec![event(OrchestrationEventData::TaskFinished {
            run_id: RUN_ID.into(),
            task_key: TASK_KEY.into(),
            attempt,
            attempt_id,
            worker_id: "worker-1".into(),
            outcome: TaskOutcome::Succeeded,
            materialization_id: None,
            error_message: None,
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: None,
            partition_key: None,
            code_version: None,
        })],
    )
    .await
    .expect("late success");
    let (_, after) = deployment.load().await;
    assert_eq!(task_state(&after), TaskState::Cancelled);
    assert_eq!(after.runs[RUN_ID].state, RunState::Cancelled);
}

/// Another workspace took the shared lock, so an append may be unpublished.
/// Checked expiry still acts, which legacy expiry never would. The settlement
/// waits for the next sweep.
#[tokio::test]
async fn a_stale_workspace_with_the_marker_settles_on_the_second_sweep() {
    if ran_in_child(
        "a_stale_workspace_with_the_marker_settles_on_the_second_sweep",
        None,
    ) {
        return;
    }
    let deployment = Deployment::new().await;
    deployment.seed_silent_worker().await;
    let (url, _) = serve(deployment.compactor_router(true)).await;
    deployment.cancel(&url).await;
    deployment.pass_the_lock_elsewhere().await;
    assert_eq!(deployment.freshness().await, LedgerFreshness::Stale);

    for expected in [TaskState::RetryWait, TaskState::Cancelled] {
        let (status, summary) = deployment.sweep(&url).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(task_state(&deployment.load().await.1), expected);
    }
    let (_, settled) = deployment.load().await;
    assert_eq!(settled.runs[RUN_ID].state, RunState::Cancelled);
}

/// Half-rolled-out compactor: the replica that answers the refresh has the
/// setting, and the replica that answers `/compact` does not.
fn mixed_replicas(deployment: &Deployment) -> Router {
    Router::new()
        .route(
            REFRESH_ROUTE,
            axum::routing::any_service(deployment.compactor_router(true)),
        )
        .fallback_service(deployment.compactor_router(false))
}

#[tokio::test]
async fn a_failed_refresh_is_counted_once_and_the_sweep_still_repairs() {
    if ran_in_child(
        "a_failed_refresh_is_counted_once_and_the_sweep_still_repairs",
        Some("true"),
    ) {
        return;
    }
    let deployment = Deployment::new().await;
    deployment.seed_silent_worker().await;
    let (url, requests) = serve(mixed_replicas(&deployment)).await;
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);

    let (status, summary) = deployment.sweep(&url).await;

    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(
        refresh_failures(&metrics),
        "arco_flow_lease_expiry_refresh_failed_total 1"
    );
    let (manifest, state) = deployment.load().await;
    assert!(!manifest_supports(&manifest, LEASE_EXPIRY_V1));
    // Legacy expiry needs a closed epoch, and the refresh did not open one.
    assert_eq!(task_state(&state), TaskState::RetryWait, "{summary}");
    assert_eq!(deployment.freshness().await, LedgerFreshness::Current);

    // The next sweep does not ask again right away.
    let (status, summary) = deployment.sweep(&url).await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    let refreshes = |requests: &Requests| {
        requests
            .lock()
            .unwrap()
            .iter()
            .filter(|path| *path == REFRESH_ROUTE)
            .count()
    };
    assert_eq!(refreshes(&requests), 1);
}

/// An append may be unpublished. Closing the epoch after a failed refresh would
/// let legacy expiry beat a lost completion, so nothing is published.
#[tokio::test]
async fn a_failed_refresh_does_not_hide_an_unpublished_append() {
    if ran_in_child(
        "a_failed_refresh_does_not_hide_an_unpublished_append",
        Some("true"),
    ) {
        return;
    }
    let deployment = Deployment::new().await;
    deployment.seed_silent_worker().await;
    deployment.pass_the_lock_elsewhere().await;
    let (before, _) = deployment.load().await;
    let (url, _) = serve(mixed_replicas(&deployment)).await;

    let (status, summary) = deployment.sweep(&url).await;

    assert_eq!(status, StatusCode::OK, "{summary}");
    let (after, state) = deployment.load().await;
    assert_eq!(after.revision_ulid, before.revision_ulid);
    assert_eq!(task_state(&state), TaskState::Running);
    assert_eq!(deployment.freshness().await, LedgerFreshness::Stale);
}

/// A deployment that already lets the compactor write the lock keeps working as
/// before: the compactor publishes the marker when the sweeper asks.
#[tokio::test]
async fn a_compactor_that_may_write_the_lock_still_publishes_by_itself() {
    if ran_in_child(
        "a_compactor_that_may_write_the_lock_still_publishes_by_itself",
        Some("true"),
    ) {
        return;
    }
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let (before, _) = deployment.load().await;
    let compactor = Deployment::compactor_state(deployment.objects.clone(), true);
    let (url, requests) = serve(build_router(compactor, test_internal_auth_state())).await;

    let (status, summary) = deployment.sweep(&url).await;

    assert_eq!(status, StatusCode::OK, "{summary}");
    let (after, _) = deployment.load().await;
    assert!(manifest_supports(&after, LEASE_EXPIRY_V1));
    assert_eq!(after.epoch, before.epoch + 1);
    assert_eq!(*requests.lock().unwrap(), [REFRESH_ROUTE]);
}

/// The compactor that answers does not have the setting: the sweeper reports it
/// without taking the lock.
#[tokio::test]
async fn a_compactor_without_the_setting_is_reported_without_taking_the_lock() {
    if ran_in_child(
        "a_compactor_without_the_setting_is_reported_without_taking_the_lock",
        Some("true"),
    ) {
        return;
    }
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let lock = deployment.lock_record().await;
    let (url, _) = serve(deployment.compactor_router(false)).await;
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);

    let (status, summary) = deployment.sweep(&url).await;

    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(
        refresh_failures(&metrics),
        "arco_flow_lease_expiry_refresh_failed_total 1"
    );
    assert_eq!(deployment.lock_record().await, lock);
}

#[tokio::test]
async fn nothing_changes_while_the_setting_is_off() {
    if ran_in_child("nothing_changes_while_the_setting_is_off", None) {
        return;
    }
    let deployment = Deployment::new().await;
    deployment.publish(Vec::new()).await;
    let (before, _) = deployment.load().await;
    let lock = deployment.lock_record().await;
    let (url, requests) = serve(deployment.compactor_router(false)).await;

    let (status, summary) = deployment.sweep(&url).await;

    assert_eq!(status, StatusCode::OK, "{summary}");
    let (after, _) = deployment.load().await;
    assert_eq!(after.revision_ulid, before.revision_ulid);
    assert_eq!(deployment.lock_record().await, lock);
    assert_eq!(*requests.lock().unwrap(), Vec::<String>::new());
}
