//! What a worker is told when its completion is published after a newer heartbeat.
//!
//! The API mints an event ID first and takes the compaction lock afterwards. In a workspace
//! without a fold capability, a completion that loses the lock to a heartbeat with a higher ID
//! keeps its receipt and loses its task row (`receipt_ordering` in the sweeper tests of
//! `arco-flow`). These tests send the same schedule through the real callback routes, whose
//! receipt lookup decides the answer. `known_fault_*` asserts the answers of today.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arco_api::config::{Config, JwtConfig, Posture, TaskTokenConfig};
use arco_api::server::ServerBuilder;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ScopedStorage, mint_task_token_for_attempt};
use arco_flow::orchestration::LedgerWriter;
use arco_flow::orchestration::compactor::MicroCompactor;
use arco_flow::orchestration::compactor::fold::{TaskRow, TaskState};
use arco_flow::orchestration::controllers::{ReadyDispatchAction, ReadyDispatchController};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, TaskDef, TriggerInfo,
};
use arco_flow::orchestration::flow_service::{
    append_events_and_compact, establish_fold_capability_barrier,
};
use arco_flow::orchestration::fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;
use arco_flow::orchestration_compaction_lock_path;
use arco_worker_contract::callback_task_id;
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use chrono::Utc;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tower::ServiceExt;

const TENANT: &str = "tenant-a";
const WORKSPACE: &str = "workspace-a";
const RUN_ID: &str = "run-1";
const TASK_KEY: &str = "extract";

/// Holds the next request that takes the compaction lock until `proceed`.
#[derive(Debug, Default)]
struct HeldLockBackend {
    objects: MemoryBackend,
    armed: AtomicBool,
    waiting: Notify,
    proceed: Notify,
}

#[async_trait]
impl StorageBackend for HeldLockBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.objects.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.objects.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.objects.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        if path == orchestration_compaction_lock_path() && self.armed.swap(false, Ordering::SeqCst)
        {
            self.waiting.notify_one();
            self.proceed.notified().await;
        }
        self.objects.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.objects.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.objects.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.objects.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.objects.signed_url(path, expiry).await
    }
}

fn config() -> Config {
    Config {
        debug: false,
        posture: Posture::Private,
        jwt: JwtConfig {
            hs256_secret: Some("user-jwt-secret-for-receipt-ordering-tests".into()),
            issuer: Some("https://issuer.user".to_string()),
            audience: Some("arco-api".to_string()),
            ..JwtConfig::default()
        },
        task_token: TaskTokenConfig {
            hs256_secret: "task-token-secret-for-receipt-ordering-tests".into(),
            issuer: Some("https://issuer.task".to_string()),
            audience: Some("arco-worker".to_string()),
            ttl_seconds: 900,
        },
        ..Config::default()
    }
}

/// A one-task run whose first attempt a worker has started.
struct Worker {
    backend: Arc<HeldLockBackend>,
    storage: ScopedStorage,
    router: axum::Router,
    attempt_id: String,
}

impl Worker {
    async fn start(capability: Option<&str>) -> Self {
        let backend = Arc::new(HeldLockBackend::default());
        let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("storage");
        let provisioned = MicroCompactor::provision_workspace(&storage).await;
        provisioned.expect("provision");
        let compactor = MicroCompactor::new(storage.clone());
        if let Some(capability) = capability {
            let requested = BTreeSet::from([capability.to_string()]);
            establish_fold_capability_barrier(&storage, &compactor, None, &requested)
                .await
                .expect("establish the barrier");
        }

        let triggered = OrchestrationEventData::RunTriggered {
            run_id: RUN_ID.to_string(),
            plan_id: "plan-1".to_string(),
            trigger: TriggerInfo::Manual {
                user_id: "operator".to_string(),
            },
            root_assets: vec![TASK_KEY.to_string()],
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
        };
        let planned = OrchestrationEventData::PlanCreated {
            run_id: RUN_ID.to_string(),
            plan_id: "plan-1".to_string(),
            tasks: vec![TaskDef {
                key: TASK_KEY.to_string(),
                depends_on: Vec::new(),
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        };
        publish(&storage, vec![triggered, planned]).await;
        let (manifest, state) = compactor.load_state().await.expect("load state");
        let dispatched = ReadyDispatchController::with_defaults()
            .reconcile(&manifest, &state)
            .into_iter()
            .filter_map(ReadyDispatchAction::into_event_data)
            .collect();
        publish(&storage, dispatched).await;

        let router = ServerBuilder::new()
            .config(config())
            .storage_backend(backend.clone())
            .build()
            .test_router();
        let mut worker = Self {
            backend,
            storage,
            router,
            attempt_id: String::new(),
        };
        worker.attempt_id = worker.task().await.attempt_id.expect("attempt");
        let (status, answer) = worker.post("started", json!({})).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        worker
    }

    /// Sends a callback of the first attempt with the task token of its dispatch.
    async fn post(&self, callback: &str, mut body: Value) -> (StatusCode, Value) {
        body.as_object_mut().expect("JSON object").extend([
            ("attempt".to_string(), json!(1)),
            ("attemptId".to_string(), json!(self.attempt_id)),
            ("workerId".to_string(), json!("worker-1")),
        ]);
        let task_id = callback_task_id(RUN_ID, TASK_KEY);
        let token = mint_task_token_for_attempt(
            &config().task_token,
            &task_id,
            TENANT,
            WORKSPACE,
            RUN_ID,
            1,
            &self.attempt_id,
            Utc::now(),
        )
        .expect("task token")
        .token;
        let request = Request::post(format!("/api/v1/tasks/{task_id}/{callback}"))
            .header("authorization", format!("Bearer {}", token.expose_str()))
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .expect("request");
        let response = self.router.clone().oneshot(request).await.expect("answer");
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024).await;
        let body = serde_json::from_slice(&body.expect("body")).expect("JSON body");
        (status, body)
    }

    /// Reports success. `cpu_ms` tells two reports of the attempt apart.
    async fn complete(&self, cpu_ms: u64) -> (StatusCode, Value) {
        let report = json!({"outcome": "SUCCEEDED", "metrics": {"cpuTimeMs": cpu_ms}});
        self.post("completed", report).await
    }

    /// Reports success, and sends a heartbeat that is minted and published while the
    /// completion, which already has its ID, waits for the lock.
    async fn complete_overtaken_by_heartbeat(&self) -> (StatusCode, Value) {
        self.backend.armed.store(true, Ordering::SeqCst);
        let mut completion = Box::pin(self.complete(1));
        tokio::select! {
            answer = &mut completion => panic!("answered before it was published: {answer:?}"),
            () = self.backend.waiting.notified() => {}
        }
        let (status, answer) = self.post("heartbeat", json!({})).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        self.backend.proceed.notify_one();
        let answer = completion.await;

        let ledger = self.ledger().await;
        let id_of = |event_type: &str| {
            let mut found = ledger.iter().filter(|event| event.event_type == event_type);
            let id = found.next().expect("event").event_id.clone();
            assert!(found.next().is_none(), "one {event_type}");
            id
        };
        assert!(id_of("TaskCompletionRecorded") < id_of("TaskHeartbeat"));
        answer
    }

    async fn task(&self) -> TaskRow {
        let compactor = MicroCompactor::new(self.storage.clone());
        let (_, state) = compactor.load_state().await.expect("load state");
        let key = (RUN_ID.to_string(), TASK_KEY.to_string());
        state.tasks.get(&key).cloned().expect("task row")
    }

    async fn ledger(&self) -> Vec<OrchestrationEvent> {
        let mut events = Vec::new();
        for path in self
            .storage
            .list("ledger/orchestration/")
            .await
            .expect("list")
        {
            let bytes = self.storage.get_raw(path.as_str()).await.expect("event");
            events.push(serde_json::from_slice(&bytes).expect("event JSON"));
        }
        events
    }
}

async fn publish(storage: &ScopedStorage, batch: Vec<OrchestrationEventData>) {
    let events = batch
        .into_iter()
        .map(|data| OrchestrationEvent::new(TENANT, WORKSPACE, data))
        .collect();
    append_events_and_compact(&LedgerWriter::new(storage.clone()), None, events)
        .await
        .expect("publish");
}

fn assert_accepted((status, answer): &(StatusCode, Value)) {
    assert_eq!(*status, StatusCode::OK, "{answer}");
    assert_eq!(answer["acknowledged"], true, "{answer}");
    assert_eq!(answer["finalState"], "SUCCEEDED", "{answer}");
}

#[tokio::test]
async fn known_fault_a_worker_is_told_that_its_dropped_completion_succeeded() {
    let worker = Worker::start(None).await;
    // The answer is right once the task is SUCCEEDED.
    assert_accepted(&worker.complete_overtaken_by_heartbeat().await);
    let dropped = worker.task().await;
    // Desired: TaskState::Succeeded, here and after each request below.
    assert_eq!(dropped.state, TaskState::Running);

    // The same report is appended again, and the first receipt answers for it.
    let before = worker.ledger().await.len();
    assert_accepted(&worker.complete(1).await);
    // Desired: nothing is appended, as in the control below.
    assert_eq!(worker.ledger().await.len(), before + 1);
    assert_eq!(worker.task().await, dropped);

    // A different report of the attempt gets a retryable error, however often it is sent.
    for _ in 0..2 {
        let (status, answer) = worker.complete(2).await;
        // Desired: StatusCode::CONFLICT, as in the control below.
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{answer}");
        assert_eq!(worker.task().await, dropped);
    }

    // The finished attempt still holds its lease.
    let (status, answer) = worker.post("heartbeat", json!({})).await;
    // Desired: StatusCode::GONE, as in the control below.
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(worker.task().await.state, TaskState::Running);
}

#[tokio::test]
async fn a_worker_gets_consistent_answers_with_a_capability() {
    let worker = Worker::start(Some(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)).await;
    assert_accepted(&worker.complete_overtaken_by_heartbeat().await);
    let completed = worker.task().await;
    assert_eq!(completed.state, TaskState::Succeeded);

    let before = worker.ledger().await.len();
    assert_accepted(&worker.complete(1).await);
    let (status, answer) = worker.complete(2).await;
    assert_eq!(status, StatusCode::CONFLICT, "{answer}");
    let (status, answer) = worker.post("heartbeat", json!({})).await;
    assert_eq!(status, StatusCode::GONE, "{answer}");
    assert_eq!(worker.ledger().await.len(), before);
    assert_eq!(worker.task().await, completed);
}
