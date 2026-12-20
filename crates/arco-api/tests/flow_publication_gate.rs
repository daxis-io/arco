//! Downstream dispatch waits for owner-verified upstream output.
//!
//! Each case drives small runs through the public API, the packaged
//! dispatcher route and the worker callbacks against one in-memory object
//! store, with a deterministic worker that publishes Parquet outputs. The store
//! can fail reads of published outputs on demand, to model transient
//! owner-verification I/O.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking.
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::StringArray;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use bytes::Bytes;
use chrono::Utc;
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tower::ServiceExt as _;

use arco_api::server::ServerBuilder;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ScopedStorage, TaskTokenConfig};
use arco_flow::dispatch::{EnqueueOptions, EnqueueResult, HttpTaskEnqueuer};
use arco_flow::orchestration::LedgerWriter;
use arco_flow::orchestration::compactor::{FoldState, MicroCompactor, RunState};
use arco_flow::orchestration::dispatcher_service::{
    self, DispatcherServiceConfig, DispatcherServiceState,
};
use arco_flow::orchestration::events::OrchestrationEvent;
use arco_flow::orchestration::fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;
use arco_flow::orchestration::sweeper_service::{self, SweeperServiceConfig, SweeperServiceState};
use arco_worker_contract::{
    ErrorCategory, PublicationDescriptor, TaskCompletedRequest, TaskError, TaskOutput,
    TaskStartedRequest, WorkerDispatchEnvelope, WorkerOutcome,
};

const TENANT: &str = "gate-tenant";
const WORKSPACE: &str = "gate-workspace";
const RAW: &str = "gate.raw";
const REPORT: &str = "gate.report";
const OTHER: &str = "gate.other";

/// Memory storage whose reads of published outputs, or writes of
/// orchestration manifest snapshots, fail while armed. While armed, the first
/// two writes of the orchestration compaction lock also wait for each other,
/// so two concurrent callbacks both finish their lookups before either one
/// writes a fact.
struct FlakyOutputs {
    inner: MemoryBackend,
    failing_reads: AtomicUsize,
    failing_manifest_writes: AtomicUsize,
    paused_lock_writes: AtomicUsize,
    lock_rendezvous: tokio::sync::Barrier,
}

impl Default for FlakyOutputs {
    fn default() -> Self {
        Self {
            inner: MemoryBackend::default(),
            failing_reads: AtomicUsize::new(0),
            failing_manifest_writes: AtomicUsize::new(0),
            paused_lock_writes: AtomicUsize::new(0),
            lock_rendezvous: tokio::sync::Barrier::new(2),
        }
    }
}

impl FlakyOutputs {
    fn fault(&self, path: &str) -> arco_core::Result<()> {
        if path.contains("/outputs/")
            && self
                .failing_reads
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
        {
            return Err(arco_core::Error::storage(format!(
                "injected transient read failure: {path}"
            )));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl StorageBackend for FlakyOutputs {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.fault(path)?;
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        if path.ends_with("orchestration.compaction.lock.json")
            && self
                .paused_lock_writes
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
        {
            self.lock_rendezvous.wait().await;
        }
        if path.contains("/state/orchestration/manifests/")
            && self
                .failing_manifest_writes
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
        {
            return Err(arco_core::Error::storage(format!(
                "injected manifest write failure: {path}"
            )));
        }
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<arco_core::storage::ListPage> {
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.fault(path)?;
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// Queue seam: keeps every worker envelope the dispatcher hands over.
#[derive(Default)]
struct Queue {
    task_ids: Mutex<Vec<String>>,
    pending: Mutex<VecDeque<WorkerDispatchEnvelope>>,
}

#[async_trait::async_trait]
impl HttpTaskEnqueuer for Queue {
    async fn enqueue_http(
        &self,
        task_id: &str,
        _target_url: &str,
        body: &[u8],
        _options: EnqueueOptions,
        _audience: Option<&str>,
        _extra_headers: Option<HashMap<String, String>>,
    ) -> arco_flow::error::Result<EnqueueResult> {
        let mut task_ids = self.task_ids.lock().unwrap();
        if task_ids.iter().any(|existing| existing == task_id) {
            return Ok(EnqueueResult::Deduplicated {
                existing_message_id: task_id.to_string(),
            });
        }
        task_ids.push(task_id.to_string());
        drop(task_ids);
        self.pending
            .lock()
            .unwrap()
            .push_back(serde_json::from_slice(body).expect("worker envelope"));
        Ok(EnqueueResult::Enqueued {
            message_id: task_id.to_string(),
        })
    }
}

struct Harness {
    api: axum::Router,
    backend: Arc<FlakyOutputs>,
    storage: ScopedStorage,
    queue: Arc<Queue>,
}

fn asset(name: &str, upstreams: &[&str]) -> Value {
    json!({
        "key": {"namespace": "gate", "name": name},
        "id": format!("gate-asset-{name}"),
        "description": "publication gate asset",
        "owners": ["flow-gate"],
        "tags": {},
        "partitioning": {},
        "dependencies": upstreams.iter().map(|upstream| json!({
            "upstreamKey": {"namespace": "gate", "name": upstream},
            "parameterName": upstream,
            "mapping": "identity",
        })).collect::<Vec<_>>(),
        "code": {"kind": "gate-worker", "entrypoint": name},
        "checks": [],
        "execution": {},
        "resources": {},
        "io": {"format": "parquet"},
        "transformFingerprint": name,
    })
}

fn task_token_config() -> TaskTokenConfig {
    TaskTokenConfig {
        hs256_secret: "gate-task-token-secret-at-least-32-bytes".into(),
        issuer: Some("https://issuer.gate".into()),
        audience: Some("arco-worker-callback".into()),
        ttl_seconds: 3600,
    }
}

fn api_router(backend: Arc<dyn StorageBackend>) -> axum::Router {
    ServerBuilder::new()
        .debug(true)
        .storage_backend(backend)
        .build()
        .test_router()
}

fn task_object_request(
    envelope: &WorkerDispatchEnvelope,
    method: Method,
    route: &str,
) -> axum::http::request::Builder {
    Request::builder()
        .method(method)
        .uri(format!(
            "/api/v1/tasks/{}/{route}?attempt={}&attemptId={}",
            envelope.task_id, envelope.attempt, envelope.attempt_id
        ))
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header(
            header::AUTHORIZATION,
            format!("Bearer {}", envelope.task_token),
        )
}

impl Harness {
    /// A workspace with `raw -> report` and an independent `other` asset.
    async fn new() -> Self {
        let backend = Arc::new(FlakyOutputs::default());
        let shared: Arc<dyn StorageBackend> = backend.clone();
        let api = api_router(Arc::clone(&shared));
        let h = Self {
            api,
            backend,
            storage: ScopedStorage::new(shared, TENANT, WORKSPACE).expect("scope"),
            queue: Arc::new(Queue::default()),
        };
        MicroCompactor::provision_workspace(&h.storage)
            .await
            .unwrap();
        let manifest = json!({
            "manifestVersion": "1.0",
            "codeVersionId": "gate-v1",
            "assets": [asset("raw", &[]), asset("report", &["raw"]), asset("other", &[])],
            "schedules": [],
            "deployedBy": "flow-gate",
            "metadata": {},
        });
        let (status, body) = h
            .request(
                Method::POST,
                &format!("/api/v1/workspaces/{WORKSPACE}/manifests"),
                Some(manifest),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "deploy: {body}");
        h
    }

    /// Publishes the workspace's first orchestration manifest with an empty
    /// compaction, so the workspace starts below the fold-capability barrier.
    async fn publish_initial_manifest(&self) {
        MicroCompactor::new(self.storage.clone())
            .compact_events(Vec::new())
            .await
            .expect("initial orchestration manifest");
    }

    async fn request(
        &self,
        method: Method,
        uri: &str,
        body: Option<Value>,
        token: Option<&str>,
    ) -> (StatusCode, Value) {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("X-Tenant-Id", TENANT)
            .header("X-Workspace-Id", WORKSPACE)
            .header("X-User-Id", "gate-operator")
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let body = body.map_or_else(Body::empty, |value| {
            Body::from(serde_json::to_vec(&value).unwrap())
        });
        let response = self
            .api
            .clone()
            .oneshot(builder.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 4 * 1024 * 1024)
            .await
            .unwrap();
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
        };
        (status, value)
    }

    async fn trigger(&self, selection: &[&str], run_key: &str) -> String {
        let (status, body) = self
            .request(
                Method::POST,
                &format!("/api/v1/workspaces/{WORKSPACE}/runs"),
                Some(json!({
                    "selection": selection,
                    "includeUpstream": true,
                    "includeDownstream": false,
                    "runKey": run_key,
                    "labels": {},
                })),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "trigger: {body}");
        body["runId"].as_str().unwrap().to_string()
    }

    async fn rerun_from_failure(&self, run_id: &str) -> (StatusCode, Value) {
        self.request(
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/runs/{run_id}/rerun"),
            Some(json!({"mode": "fromFailure"})),
            None,
        )
        .await
    }

    async fn run(&self, run_id: &str) -> Value {
        let (status, body) = self
            .request(
                Method::GET,
                &format!("/api/v1/workspaces/{WORKSPACE}/runs/{run_id}"),
                None,
                None,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "get run: {body}");
        body
    }

    async fn cancel(&self, run_id: &str) -> (StatusCode, Value) {
        self.request(
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/runs/{run_id}/cancel"),
            Some(json!({ "reason": "operator" })),
            None,
        )
        .await
    }

    async fn fold(&self) -> FoldState {
        MicroCompactor::new(self.storage.clone())
            .load_state()
            .await
            .expect("orchestration state")
            .1
    }

    /// Canonical ledger paths of `run_id`'s events that carry fold capabilities.
    async fn bound_ledger_paths(&self, run_id: &str) -> Vec<String> {
        let mut bound = Vec::new();
        for path in self.storage.list("ledger/orchestration/").await.unwrap() {
            let event: OrchestrationEvent =
                serde_json::from_slice(&self.storage.get_raw(path.as_str()).await.unwrap())
                    .unwrap();
            if event.correlation_id.as_deref() == Some(run_id)
                && !event.fold_capabilities.is_empty()
            {
                bound.push(LedgerWriter::event_path(&event));
            }
        }
        bound
    }

    /// Published manifests, newest first, following `previous_manifest_path`.
    async fn manifest_chain(&self) -> Vec<Value> {
        let pointer: Value = serde_json::from_slice(
            &self
                .storage
                .get_raw(arco_flow::orchestration_manifest_pointer_path())
                .await
                .unwrap(),
        )
        .unwrap();
        let mut next = pointer["manifest_path"].as_str().map(ToString::to_string);
        let mut chain = Vec::new();
        while let Some(path) = next {
            let manifest: Value =
                serde_json::from_slice(&self.storage.get_raw(&path).await.unwrap()).unwrap();
            next = manifest["previous_manifest_path"]
                .as_str()
                .map(ToString::to_string);
            chain.push(manifest);
        }
        chain
    }

    async fn bound(&self, run_id: &str) -> bool {
        self.fold().await.runs[run_id]
            .fold_capabilities
            .contains(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
    }

    /// Two dispatcher activations: record intent for READY tasks, then hand
    /// the intent to the queue. Returns the envelopes handed over.
    async fn dispatch_pass(&self) -> Vec<WorkerDispatchEnvelope> {
        for _ in 0..2 {
            let state = DispatcherServiceState::new(
                self.storage.clone(),
                self.queue.clone(),
                DispatcherServiceConfig {
                    orch_compactor_url: None,
                    worker_dispatch_headers: arco_core::Redacted::default(),
                    dispatch_target_url: "http://gate-worker.invalid/dispatch".into(),
                    dispatch_target_audience: "http://gate-worker.invalid".into(),
                    callback_base_url: "http://gate-api.invalid".into(),
                    task_token_config: task_token_config(),
                    task_timeout_secs: 1800,
                    timer_target_url: None,
                    timer_target_audience: None,
                    timer_queue: None,
                },
            )
            .unwrap();
            let response = dispatcher_service::router(state)
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/run")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }
        let mut handed: Vec<_> = self.queue.pending.lock().unwrap().drain(..).collect();
        handed.sort_by(|a, b| a.task_key.cmp(&b.task_key));
        handed
    }

    /// One activation of the packaged sweeper route, built fresh as after a
    /// process restart. Returns its status and summary.
    async fn sweep(&self) -> (StatusCode, Value) {
        let state = SweeperServiceState::new(
            self.storage.clone(),
            self.queue.clone(),
            SweeperServiceConfig {
                orch_compactor_url: None,
                worker_dispatch_headers: arco_core::Redacted::default(),
                dispatch_target_url: "http://gate-worker.invalid/dispatch".into(),
                dispatch_target_audience: "http://gate-worker.invalid".into(),
                callback_base_url: "http://gate-api.invalid".into(),
                task_token_config: task_token_config(),
                task_timeout_secs: 1800,
            },
        )
        .unwrap();
        let response = sweeper_service::router(state)
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/run")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    /// Replaces the API process: a new server over the same object store, with
    /// no in-process state carried over.
    fn restart_api(&mut self) {
        self.api = api_router(self.backend.clone());
    }

    /// Reads the input bound to `upstream` through the task input route.
    async fn read_input(
        &self,
        envelope: &WorkerDispatchEnvelope,
        upstream: &str,
    ) -> (StatusCode, Bytes) {
        let name = &envelope
            .inputs
            .as_ref()
            .expect("accepted input bindings")
            .bindings
            .iter()
            .find(|binding| binding.task_key == upstream)
            .expect("binding for the upstream")
            .name;
        let request = task_object_request(envelope, Method::GET, &format!("inputs/{name}"))
            .body(Body::empty())
            .unwrap();
        let response = self.api.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 4 * 1024 * 1024)
            .await
            .unwrap();
        (status, bytes)
    }

    async fn callback(
        &self,
        envelope: &WorkerDispatchEnvelope,
        kind: &str,
        body: Value,
    ) -> (StatusCode, Value) {
        self.request(
            Method::POST,
            &format!("/api/v1/tasks/{}/{kind}", envelope.task_id),
            Some(body),
            Some(&envelope.task_token),
        )
        .await
    }

    async fn start(&self, envelope: &WorkerDispatchEnvelope) {
        let started = TaskStartedRequest {
            attempt: envelope.attempt,
            attempt_id: envelope.attempt_id.clone(),
            worker_id: "gate-worker".into(),
            traceparent: None,
            started_at: Some(Utc::now()),
        };
        let (status, body) = self
            .callback(envelope, "started", serde_json::to_value(started).unwrap())
            .await;
        assert_eq!(status, StatusCode::OK, "started callback: {body}");
    }

    /// Reports success, optionally with a publication claim; returns the
    /// callback status.
    async fn complete(
        &self,
        envelope: &WorkerDispatchEnvelope,
        publication: Option<PublicationDescriptor>,
    ) -> StatusCode {
        let completed = TaskCompletedRequest {
            attempt: envelope.attempt,
            attempt_id: envelope.attempt_id.clone(),
            worker_id: "gate-worker".into(),
            traceparent: None,
            outcome: WorkerOutcome::Succeeded,
            completed_at: Some(Utc::now()),
            output: Some(TaskOutput {
                materialization_id: None,
                row_count: Some(1),
                byte_size: None,
                output_path: None,
                delta_table: None,
                delta_version: None,
                delta_partition: None,
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                publication,
            }),
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };
        self.callback(
            envelope,
            "completed",
            serde_json::to_value(completed).unwrap(),
        )
        .await
        .0
    }

    async fn fail(&self, envelope: &WorkerDispatchEnvelope, category: ErrorCategory) {
        let completed = TaskCompletedRequest {
            attempt: envelope.attempt,
            attempt_id: envelope.attempt_id.clone(),
            worker_id: "gate-worker".into(),
            traceparent: None,
            outcome: WorkerOutcome::Failed,
            completed_at: Some(Utc::now()),
            output: None,
            error: Some(TaskError {
                category,
                message: "gate injected failure".into(),
                stack_trace: None,
                retryable: None,
            }),
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };
        let (status, body) = self
            .callback(
                envelope,
                "completed",
                serde_json::to_value(completed).unwrap(),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "failed callback: {body}");
    }

    /// Uploads `body` as the attempt's output through the task output route.
    async fn upload(
        &self,
        envelope: &WorkerDispatchEnvelope,
        body: Vec<u8>,
    ) -> (StatusCode, Value) {
        let request = task_object_request(envelope, Method::PUT, "output")
            .header(header::CONTENT_TYPE, "application/vnd.apache.parquet")
            .body(Body::from(body))
            .unwrap();
        let response = self.api.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
        (status, value)
    }

    /// Writes the attempt's Parquet output and returns its publication claim.
    /// A forged claim names a checksum that does not match the object.
    async fn publish(
        &self,
        envelope: &WorkerDispatchEnvelope,
        forge: bool,
    ) -> PublicationDescriptor {
        let bytes = parquet_output(&envelope.task_key);
        let path = format!(
            "outputs/gate/{}/{}/attempt-{}.parquet",
            envelope.run_id, envelope.task_key, envelope.attempt
        );
        self.storage
            .put_raw(
                &path,
                Bytes::from(bytes.clone()),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let meta = self.storage.head_raw(&path).await.unwrap().unwrap();
        let mut claimed = bytes;
        if forge {
            let last = claimed.len() - 1;
            claimed[last] ^= 0x01;
        }
        let checksum = hex::encode(Sha256::digest(&claimed));
        PublicationDescriptor {
            version: 1,
            manifest_id: format!("sha256:{checksum}"),
            object_path: path,
            object_version: meta.version,
            checksum_sha256: checksum.clone(),
            byte_size: meta.size,
            format: "parquet".into(),
            schema_ref: format!("sha256:{checksum}#parquet-schema"),
            owner_evidence: None,
        }
    }

    /// Runs `raw` with a forged publication, which owner verification rejects.
    async fn run_raw_with_forged_output(&self, envelope: &WorkerDispatchEnvelope) {
        self.start(envelope).await;
        let forged = self.publish(envelope, true).await;
        assert_eq!(self.complete(envelope, Some(forged)).await, StatusCode::OK);
    }
}

/// One Parquet row naming `value`.
fn parquet_output(value: &str) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "task_key",
        DataType::Utf8,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from(vec![value]))],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn task<'a>(run: &'a Value, task_key: &str) -> &'a Value {
    run["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|task| task["taskKey"] == task_key)
        .unwrap_or_else(|| panic!("task {task_key} missing from run: {run}"))
}

fn keys(envelopes: &[WorkerDispatchEnvelope]) -> Vec<&str> {
    envelopes
        .iter()
        .map(|envelope| envelope.task_key.as_str())
        .collect()
}

fn planned_tasks(fold: &FoldState, run_id: &str) -> BTreeSet<String> {
    fold.tasks
        .values()
        .filter(|task| task.run_id == run_id)
        .map(|task| task.task_key.clone())
        .collect()
}

#[tokio::test]
async fn downstream_dispatches_only_after_late_upstream_publication_is_verified() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    let run_id = h.trigger(&[REPORT], "gate-late-publication").await;
    assert!(
        h.bound(&run_id).await,
        "new runs bind the verified-output rule"
    );

    let first = h.dispatch_pass().await;
    assert_eq!(keys(&first), [RAW]);
    let raw = &first[0];
    h.start(raw).await;
    // Computation succeeds, but the worker has not published yet.
    assert_eq!(h.complete(raw, None).await, StatusCode::OK);

    assert!(
        h.dispatch_pass().await.is_empty(),
        "downstream dispatched while upstream output was pending"
    );
    let run = h.run(&run_id).await;
    assert_eq!(run["state"], "RUNNING", "{run}");
    assert_eq!(task(&run, RAW)["state"], "SUCCEEDED", "{run}");
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "PENDING", "{run}");
    assert_eq!(task(&run, REPORT)["state"], "PENDING", "{run}");

    // The same attempt binds its publication late; owner verification marks
    // the output visible.
    let publication = h.publish(raw, false).await;
    assert_eq!(h.complete(raw, Some(publication)).await, StatusCode::OK);
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "VISIBLE", "{run}");
    assert_eq!(task(&run, REPORT)["state"], "QUEUED", "{run}");

    let second = h.dispatch_pass().await;
    assert_eq!(keys(&second), [REPORT]);
    let report = &second[0];
    h.start(report).await;
    let publication = h.publish(report, false).await;
    assert_eq!(h.complete(report, Some(publication)).await, StatusCode::OK);

    assert!(h.dispatch_pass().await.is_empty());
    let run = h.run(&run_id).await;
    assert_eq!(run["state"], "SUCCEEDED", "{run}");
    assert_eq!(
        task(&run, REPORT)["outputVisibilityState"],
        "VISIBLE",
        "{run}"
    );
    assert_eq!(h.fold().await.runs[&run_id].state, RunState::Succeeded);
}

/// A run whose writer cannot establish the fold-capability barrier keeps the
/// legacy rule: its dependents are released on computation success. Once the
/// barrier can be published, the next run is bound, and the earlier run stays
/// legacy.
#[tokio::test]
async fn run_keeps_the_legacy_rule_until_its_writer_establishes_the_barrier() {
    let h = Harness::new().await;
    // The first manifest publication fails, so this writer cannot publish the
    // barrier; the run's own compaction afterwards succeeds.
    h.backend.failing_manifest_writes.store(1, Ordering::SeqCst);
    let legacy = h.trigger(&[REPORT], "gate-barrier-unavailable").await;
    assert_eq!(h.backend.failing_manifest_writes.load(Ordering::SeqCst), 0);
    assert!(!h.bound(&legacy).await);
    assert!(h.bound_ledger_paths(&legacy).await.is_empty());

    // Legacy: raw's pending output does not hold report.
    let handed = h.dispatch_pass().await;
    let raw = handed
        .iter()
        .find(|envelope| envelope.run_id == legacy && envelope.task_key == RAW)
        .unwrap();
    h.start(raw).await;
    assert_eq!(h.complete(raw, None).await, StatusCode::OK);
    let handed = h.dispatch_pass().await;
    assert!(
        handed
            .iter()
            .any(|envelope| envelope.run_id == legacy && envelope.task_key == REPORT),
        "legacy runs release on computation success"
    );

    // With the compactor reachable again, the next writer establishes the
    // barrier and binds its run; the legacy run is unchanged.
    let bound = h.trigger(&[REPORT], "gate-barrier-available").await;
    assert!(h.bound(&bound).await);
    assert!(h.manifest_chain().await.iter().any(requires_gate));
    assert!(!h.bound(&legacy).await);
}

/// A failed verification fails the upstream task, so the run row, the
/// catalog run index and the API agree that the run FAILED, and
/// rerun-from-failure plans the upstream again with its skipped dependents.
#[tokio::test]
async fn rerun_from_failure_reruns_an_upstream_whose_output_failed_verification() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    let run_id = h.trigger(&[REPORT], "gate-forged-only").await;
    let handed = h.dispatch_pass().await;
    assert_eq!(keys(&handed), [RAW]);
    h.run_raw_with_forged_output(&handed[0]).await;
    assert!(h.dispatch_pass().await.is_empty());

    let run = h.run(&run_id).await;
    assert_eq!(run["state"], "FAILED", "{run}");
    assert_eq!(task(&run, RAW)["state"], "FAILED", "{run}");
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "FAILED", "{run}");
    assert_eq!(task(&run, REPORT)["state"], "SKIPPED", "{run}");
    let fold = h.fold().await;
    assert_eq!(fold.runs[&run_id].state, RunState::Failed);
    let index: Vec<_> = fold
        .catalog_run_index
        .values()
        .filter(|row| row.run_id == run_id)
        .collect();
    assert_eq!(index.len(), 2);
    assert!(index.iter().all(|row| row.run_status == RunState::Failed));

    let (status, rerun) = h.rerun_from_failure(&run_id).await;
    assert_eq!(status, StatusCode::CREATED, "{rerun}");
    let rerun_id = rerun["runId"].as_str().unwrap();
    assert_eq!(
        planned_tasks(&h.fold().await, rerun_id),
        BTreeSet::from([RAW.to_string(), REPORT.to_string()])
    );
}

/// When another task also failed, rerun-from-failure still includes the
/// upstream whose output failed verification, so its skipped dependents are
/// not rerun without recreating the output they read.
#[tokio::test]
async fn rerun_from_failure_includes_an_unverified_upstream_alongside_other_failures() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    let run_id = h.trigger(&[REPORT, OTHER], "gate-forged-and-failed").await;
    let handed = h.dispatch_pass().await;
    assert_eq!(keys(&handed), [OTHER, RAW]);
    h.start(&handed[0]).await;
    h.fail(&handed[0], ErrorCategory::Configuration).await;
    h.run_raw_with_forged_output(&handed[1]).await;

    let run = h.run(&run_id).await;
    assert_eq!(run["state"], "FAILED", "{run}");
    let (status, rerun) = h.rerun_from_failure(&run_id).await;
    assert_eq!(status, StatusCode::CREATED, "{rerun}");
    let rerun_id = rerun["runId"].as_str().unwrap();
    assert_eq!(
        planned_tasks(&h.fold().await, rerun_id),
        BTreeSet::from([OTHER.to_string(), RAW.to_string(), REPORT.to_string()])
    );
}

/// Transient owner I/O during verification records no verdict: the output
/// stays pending, the callback asks for a replay, and a replay of the same
/// immutable claim verifies it and releases the dependents.
#[tokio::test]
async fn transient_verification_failure_stays_pending_until_a_replay_verifies_it() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    let run_id = h.trigger(&[REPORT], "gate-transient").await;
    let handed = h.dispatch_pass().await;
    let raw = &handed[0];
    h.start(raw).await;
    let publication = h.publish(raw, false).await;

    h.backend.failing_reads.store(1, Ordering::SeqCst);
    let status = h.complete(raw, Some(publication.clone())).await;
    assert!(
        status.is_server_error(),
        "verification must ask for a replay: {status}"
    );
    assert_eq!(h.backend.failing_reads.load(Ordering::SeqCst), 0);
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["state"], "SUCCEEDED", "{run}");
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "PENDING", "{run}");
    assert_eq!(run["state"], "RUNNING", "{run}");
    assert!(h.dispatch_pass().await.is_empty());

    // The claim names an object outside the reserved task output keys, so the
    // sweeper does not read it: only a completion replay verifies it.
    let (status, summary) = h.sweep().await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "PENDING", "{run}");
    assert!(h.dispatch_pass().await.is_empty());

    assert_eq!(h.complete(raw, Some(publication)).await, StatusCode::OK);
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "VISIBLE", "{run}");
    assert_eq!(keys(&h.dispatch_pass().await), [REPORT]);
}

/// Restart over the same store after attempt two completes with verification unavailable.
#[tokio::test]
async fn sweeper_verifies_a_pending_winning_publication_without_a_completion_replay() {
    let mut h = Harness::new().await;
    h.publish_initial_manifest().await;
    let run_id = h.trigger(&[REPORT], "gate-autonomous-verification").await;
    assert!(h.bound(&run_id).await);
    let handed = h.dispatch_pass().await;
    assert_eq!(keys(&handed), [RAW]);
    let first = &handed[0];
    h.start(first).await;
    let (status, orphan) = h.upload(first, parquet_output("first attempt")).await;
    assert_eq!(status, StatusCode::CREATED, "{orphan}");
    h.fail(first, ErrorCategory::Infrastructure).await;
    let deadline = h.fold().await.tasks[&(run_id.clone(), RAW.to_owned())]
        .retry_not_before
        .expect("durable retry deadline");
    tokio::time::sleep((deadline - Utc::now()).to_std().unwrap_or_default()).await;
    assert_eq!(h.sweep().await.0, StatusCode::OK);
    let handed = h.dispatch_pass().await;
    assert_eq!(keys(&handed), [RAW]);
    let raw = &handed[0];
    assert_eq!(raw.attempt, 2);
    assert_ne!(raw.attempt_id, first.attempt_id);
    h.start(raw).await;
    let winner = parquet_output("winner");
    let (status, uploaded) = h.upload(raw, winner.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{uploaded}");
    let claim: PublicationDescriptor =
        serde_json::from_value(uploaded["publication"].clone()).unwrap();

    // Owner reads of task outputs fail until storage recovers.
    h.backend.failing_reads.store(usize::MAX, Ordering::SeqCst);
    let status = h.complete(raw, Some(claim.clone())).await;
    assert!(status.is_server_error(), "{status}");

    h.restart_api();
    for _ in 0..2 {
        let before = h.backend.failing_reads.load(Ordering::SeqCst);
        let (status, summary) = h.sweep().await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["errors"], json!([]), "{summary}");
        assert_eq!(
            summary["publication_verification_unavailable"], 1,
            "{summary}"
        );
        assert_eq!(summary["publication_verdicts_recorded"], 0, "{summary}");
        assert_eq!(h.backend.failing_reads.load(Ordering::SeqCst), before - 1);
        assert!(
            h.dispatch_pass().await.is_empty(),
            "the join waits for owner verification"
        );
    }
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["state"], "SUCCEEDED", "{run}");
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "PENDING", "{run}");
    assert_eq!(run["state"], "RUNNING", "{run}");
    assert_eq!(verdicts_for(&h, &claim).await, 0);

    // Storage recovers. No completion replay and no rerun: the next wake
    // verifies the bound claim and releases the join.
    h.backend.failing_reads.store(0, Ordering::SeqCst);
    h.backend.paused_lock_writes.store(2, Ordering::SeqCst);
    let wakes = tokio::time::timeout(
        Duration::from_secs(10),
        futures::future::join_all([h.sweep(), h.sweep()]),
    )
    .await
    .expect("both sweeps reach verdict admission");
    let mut recorded = 0;
    for (status, summary) in wakes {
        assert_eq!(status, StatusCode::OK, "{summary}");
        recorded += summary["publication_verdicts_recorded"].as_u64().unwrap();
    }
    assert_eq!(recorded, 1, "racing wakes record one verdict");
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "VISIBLE", "{run}");
    let fold = h.fold().await;
    let bound = fold.tasks[&(run_id.clone(), RAW.to_string())]
        .publication
        .clone()
        .expect("bound claim");
    assert!(bound.same_immutable_claim(&claim));
    assert!(bound.owner_evidence.is_some(), "{bound:?}");

    let handed = h.dispatch_pass().await;
    assert_eq!(keys(&handed), [REPORT]);
    for _ in 0..2 {
        let (status, summary) = h.sweep().await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["publication_verdicts_recorded"], 0, "{summary}");
        assert!(h.dispatch_pass().await.is_empty(), "the join runs once");
    }
    assert_eq!(verdicts_for(&h, &claim).await, 1);

    // The join reads exactly the winning bytes.
    let report = &handed[0];
    h.start(report).await;
    let (status, bytes) = h.read_input(report, RAW).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!(bytes, winner);
    let (status, uploaded) = h.upload(report, parquet_output("report")).await;
    assert_eq!(status, StatusCode::CREATED, "{uploaded}");
    let report_claim: PublicationDescriptor =
        serde_json::from_value(uploaded["publication"].clone()).unwrap();
    assert_eq!(h.complete(report, Some(report_claim)).await, StatusCode::OK);
    assert_eq!(h.run(&run_id).await["state"], "SUCCEEDED");
}

#[tokio::test]
async fn sweep_limits_owner_reads_and_records_definitive_rejections() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    let mut runs = Vec::new();
    for i in 0..5 {
        let run = h.trigger(&[RAW], &format!("gate-batch-{i}")).await;
        let handed = h.dispatch_pass().await;
        assert_eq!(keys(&handed), [RAW]);
        let raw = &handed[0];
        h.start(raw).await;
        let (status, uploaded) = h.upload(raw, parquet_output("batch")).await;
        assert_eq!(status, StatusCode::CREATED, "{uploaded}");
        let mut claim: PublicationDescriptor =
            serde_json::from_value(uploaded["publication"].clone()).unwrap();
        if i == 0 {
            claim.object_version = "wrong-version".into();
        }
        h.backend.failing_reads.store(1, Ordering::SeqCst);
        assert!(h.complete(raw, Some(claim)).await.is_server_error());
        runs.push(run);
    }
    h.backend.failing_reads.store(5, Ordering::SeqCst);
    let (status, summary) = h.sweep().await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(h.backend.failing_reads.load(Ordering::SeqCst), 1);
    assert_eq!(
        summary["publication_verification_unavailable"], 4,
        "{summary}"
    );
    assert_eq!(summary["publication_verdicts_recorded"], 0);

    // The remaining read fault defers one claim. Its three peers still get a verdict.
    let (status, summary) = h.sweep().await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(
        summary["publication_verification_unavailable"], 1,
        "{summary}"
    );
    assert_eq!(summary["publication_verdicts_recorded"], 3, "{summary}");

    // Failure to publish the verdict batch is a failed sweep.
    h.backend.failing_manifest_writes.store(1, Ordering::SeqCst);
    let (status, summary) = h.sweep().await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{summary}");
    assert!(
        summary["error"]
            .as_str()
            .unwrap()
            .contains("injected manifest write failure"),
        "{summary}"
    );
    for count in [2, 0] {
        let (status, summary) = h.sweep().await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["publication_verdicts_recorded"], count, "{summary}");
    }
    for (i, run) in runs.iter().enumerate() {
        let expected = if i == 0 { "FAILED" } else { "SUCCEEDED" };
        assert_eq!(h.run(run).await["state"], expected);
    }
}

/// A definitive rejection is final: replaying the same claim cannot turn the
/// failed task back into a success.
#[tokio::test]
async fn definitive_verification_failure_is_final() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    let run_id = h.trigger(&[REPORT], "gate-final").await;
    let handed = h.dispatch_pass().await;
    let raw = &handed[0];
    h.start(raw).await;
    let forged = h.publish(raw, true).await;
    assert_eq!(h.complete(raw, Some(forged.clone())).await, StatusCode::OK);
    assert_eq!(h.complete(raw, Some(forged)).await, StatusCode::CONFLICT);

    let run = h.run(&run_id).await;
    assert_eq!(run["state"], "FAILED", "{run}");
    assert_eq!(task(&run, RAW)["state"], "FAILED", "{run}");
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "FAILED", "{run}");
    assert!(
        task(&run, REPORT)["errorMessage"]
            .as_str()
            .is_some_and(|reason| reason.starts_with("upstream_output_unverified")),
        "{run}"
    );
    assert!(h.dispatch_pass().await.is_empty());
}

fn requires_gate(manifest: &Value) -> bool {
    manifest["fold_capabilities"]
        .as_array()
        .is_some_and(|required| {
            required
                .iter()
                .any(|capability| capability == DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
        })
}

/// The rollout barrier is published before the first bound event is written:
/// the manifest that first requires the capability folded no event, and every
/// manifest that folded a bound event already had a predecessor requiring it.
/// Compactors released before the barrier refuse its schema version on both
/// `/compact` and `/rebuild`, so no bound event can be folded by one of them.
#[tokio::test]
async fn barrier_is_published_before_the_first_bound_event() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    let run_id = h.trigger(&[REPORT], "gate-barrier-order").await;
    assert!(h.bound(&run_id).await);
    let bound_paths = h.bound_ledger_paths(&run_id).await;
    // The run event and the plan event both carry the binding, so a replay
    // that folds the plan's tasks before the run event still follows it.
    assert_eq!(bound_paths.len(), 2, "the run and plan events are bound");
    let mut bound_types: Vec<String> = Vec::new();
    for path in &bound_paths {
        let event: OrchestrationEvent =
            serde_json::from_slice(&h.storage.get_raw(path).await.unwrap()).unwrap();
        assert!(
            event
                .fold_capabilities
                .contains(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
        );
        bound_types.push(event.event_type);
    }
    bound_types.sort();
    assert_eq!(bound_types, ["PlanCreated", "RunTriggered"]);

    // The chain is newest first; each manifest's predecessor is the next entry.
    let chain = h.manifest_chain().await;
    let barrier_index = chain
        .iter()
        .rposition(requires_gate)
        .expect("a manifest requires the capability");
    let barrier = &chain[barrier_index];
    assert_eq!(barrier["schema_version"], 4, "{barrier}");
    assert_eq!(
        barrier["publication_witness"]["events"],
        json!([]),
        "{barrier}"
    );
    assert!(chain[barrier_index + 1..].iter().all(|m| !requires_gate(m)));
    let folded_at = chain
        .iter()
        .position(|manifest| {
            manifest["publication_witness"]["events"]
                .as_array()
                .is_some_and(|events| events.iter().any(|event| event["path"] == bound_paths[0]))
        })
        .expect("the bound event was folded");
    // Both bound events were appended and folded in one batch.
    let witnessed = chain[folded_at]["publication_witness"]["events"]
        .as_array()
        .unwrap();
    assert!(
        bound_paths
            .iter()
            .all(|path| witnessed.iter().any(|event| event["path"] == *path)),
        "the run and plan events were folded by one publication: {witnessed:?}"
    );
    assert!(
        folded_at < barrier_index,
        "the bound event was folded after the barrier"
    );
    assert!(
        requires_gate(&chain[folded_at + 1]),
        "the manifest the bound event was folded against already required the capability"
    );

    // Later runs reuse the barrier without publishing another one.
    let before = h.manifest_chain().await.len();
    let second = h.trigger(&[REPORT], "gate-barrier-reuse").await;
    assert!(h.bound(&second).await);
    assert_eq!(
        h.manifest_chain().await.len(),
        before + 1,
        "only the run is published"
    );
}

/// If the barrier cannot be published, the writer never writes bound events:
/// the run keeps the legacy rule and the head stays below the barrier.
#[tokio::test]
async fn failed_barrier_publication_keeps_the_legacy_rule() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    h.backend.failing_manifest_writes.store(1, Ordering::SeqCst);
    let run_id = h.trigger(&[REPORT], "gate-barrier-failed").await;
    assert_eq!(h.backend.failing_manifest_writes.load(Ordering::SeqCst), 0);
    assert!(!h.bound(&run_id).await);
    assert!(h.bound_ledger_paths(&run_id).await.is_empty());
    assert!(!h.manifest_chain().await.iter().any(requires_gate));
}

/// A late publication binds its claim, pending, before owner verification.
/// When the owner is unavailable the claim stays bound: the upload route
/// returns the bound claim for identical bytes and refuses different bytes, a
/// completion naming a different claim conflicts, and a replay of the same
/// claim verifies it and releases the dependents.
#[tokio::test]
async fn late_publication_claim_stays_bound_when_verification_is_unavailable() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    let run_id = h.trigger(&[REPORT], "gate-late-unavailable").await;
    let handed = h.dispatch_pass().await;
    let raw = &handed[0];
    h.start(raw).await;
    assert_eq!(h.complete(raw, None).await, StatusCode::OK);

    // The worker uploads its output late, through the task output route.
    let body = parquet_output("late");
    let (status, uploaded) = h.upload(raw, body.clone()).await;
    // The route answers a newly stored object with 201 and an identical,
    // already stored one with 200.
    assert_eq!(status, StatusCode::CREATED, "{uploaded}");
    assert_eq!(uploaded["created"], true);
    let claim: PublicationDescriptor =
        serde_json::from_value(uploaded["publication"].clone()).unwrap();

    // Owner verification is unavailable for the late completion replay.
    h.backend.failing_reads.store(1, Ordering::SeqCst);
    let status = h.complete(raw, Some(claim.clone())).await;
    assert!(status.is_server_error(), "{status}");
    assert_eq!(h.backend.failing_reads.load(Ordering::SeqCst), 0);
    let fold = h.fold().await;
    let upstream_row = &fold.tasks[&(run_id.clone(), RAW.to_string())];
    assert!(
        upstream_row
            .publication
            .as_ref()
            .is_some_and(|bound| bound.same_immutable_claim(&claim)),
        "the claim is bound before owner I/O"
    );
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "PENDING", "{run}");
    assert!(h.dispatch_pass().await.is_empty());

    // The upload route treats the bound pending claim as this attempt's own.
    let (status, again) = h.upload(raw, body).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["created"], false);
    let replayed: PublicationDescriptor =
        serde_json::from_value(again["publication"].clone()).unwrap();
    assert!(replayed.same_immutable_claim(&claim));
    let (status, refused) = h.upload(raw, parquet_output("different")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");

    // A completion naming a different claim conflicts with the bound one.
    let other = h.publish(raw, false).await;
    assert!(!other.same_immutable_claim(&claim));
    assert_eq!(h.complete(raw, Some(other)).await, StatusCode::CONFLICT);

    // Replaying the same claim verifies it and releases the dependent.
    assert_eq!(h.complete(raw, Some(claim)).await, StatusCode::OK);
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "VISIBLE", "{run}");
    assert_eq!(keys(&h.dispatch_pass().await), [REPORT]);
}

/// Sets up `raw` as a SUCCEEDED attempt with no bound claim and returns two
/// distinct valid claims for it: one uploaded through the task output route,
/// one written by the worker elsewhere in the workspace.
async fn unbound_attempt_with_two_claims(
    h: &Harness,
    run_key: &str,
) -> (
    String,
    WorkerDispatchEnvelope,
    PublicationDescriptor,
    PublicationDescriptor,
) {
    h.publish_initial_manifest().await;
    let run_id = h.trigger(&[REPORT], run_key).await;
    let raw = h.dispatch_pass().await.remove(0);
    h.start(&raw).await;
    assert_eq!(h.complete(&raw, None).await, StatusCode::OK);
    let (status, uploaded) = h.upload(&raw, parquet_output("uploaded")).await;
    assert_eq!(status, StatusCode::CREATED, "{uploaded}");
    let uploaded: PublicationDescriptor =
        serde_json::from_value(uploaded["publication"].clone()).unwrap();
    let written = h.publish(&raw, false).await;
    assert!(!uploaded.same_immutable_claim(&written));
    (run_id, raw, uploaded, written)
}

/// Visibility verdicts (Visible or Failed) recorded for `claim`.
async fn verdicts_for(h: &Harness, claim: &PublicationDescriptor) -> usize {
    let mut verdicts = 0;
    for path in h.storage.list("ledger/orchestration/").await.unwrap() {
        let event: OrchestrationEvent =
            serde_json::from_slice(&h.storage.get_raw(path.as_str()).await.unwrap()).unwrap();
        if let arco_flow::orchestration::events::OrchestrationEventData::TaskOutputVisibilityChanged {
            visibility_state,
            publication: Some(publication),
            ..
        } = &event.data
            && *visibility_state != arco_flow::orchestration::events::OutputVisibilityState::Pending
            && publication.same_immutable_claim(claim)
        {
            verdicts += 1;
        }
    }
    verdicts
}

fn bound_claim(fold: &FoldState, run_id: &str) -> Option<PublicationDescriptor> {
    fold.tasks[&(run_id.to_string(), RAW.to_string())]
        .publication
        .clone()
}

/// Two late completions of one attempt finish their lookups (nothing bound)
/// before either writes, then submit distinct valid claims. Exactly one claim
/// is bound and acknowledged; the other gets 409 before verification, so no
/// verdict is recorded for it and nothing is dispatched on its account.
#[tokio::test]
async fn concurrent_late_claims_bind_exactly_one_and_refuse_the_other() {
    let h = Harness::new().await;
    let (run_id, raw, uploaded, written) =
        unbound_attempt_with_two_claims(&h, "gate-race-distinct").await;

    h.backend.paused_lock_writes.store(2, Ordering::SeqCst);
    let (first, second) = tokio::join!(
        h.complete(&raw, Some(uploaded.clone())),
        h.complete(&raw, Some(written.clone()))
    );
    assert_eq!(h.backend.paused_lock_writes.load(Ordering::SeqCst), 0);
    let (winner, loser) = match (first, second) {
        (StatusCode::OK, StatusCode::CONFLICT) => (&uploaded, &written),
        (StatusCode::CONFLICT, StatusCode::OK) => (&written, &uploaded),
        other => panic!("expected one 200 and one 409, got {other:?}"),
    };
    let bound = bound_claim(&h.fold().await, &run_id).expect("a claim is bound");
    assert!(bound.same_immutable_claim(winner));
    assert_eq!(
        verdicts_for(&h, loser).await,
        0,
        "the loser is never verified"
    );
    assert_eq!(verdicts_for(&h, winner).await, 1);
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "VISIBLE", "{run}");
    assert_eq!(keys(&h.dispatch_pass().await), [REPORT]);
    assert!(h.dispatch_pass().await.is_empty());
}

/// The binding winner's owner verification is unavailable while the loser's
/// claim would verify. The loser still gets 409, the output stays pending on
/// the winner's claim and nothing dispatches, until the winner's same-claim
/// replay verifies it and releases the dependent.
#[tokio::test]
async fn binding_race_loser_cannot_complete_while_the_winner_is_pending() {
    let h = Harness::new().await;
    let (run_id, raw, uploaded, written) =
        unbound_attempt_with_two_claims(&h, "gate-race-unavailable").await;

    h.backend.paused_lock_writes.store(2, Ordering::SeqCst);
    // Only the binding winner reaches owner verification, so it alone sees the fault.
    h.backend.failing_reads.store(1, Ordering::SeqCst);
    let (first, second) = tokio::join!(
        h.complete(&raw, Some(uploaded.clone())),
        h.complete(&raw, Some(written.clone()))
    );
    assert_eq!(h.backend.paused_lock_writes.load(Ordering::SeqCst), 0);
    let (winner, loser) = match (first, second) {
        (status, StatusCode::CONFLICT) if status.is_server_error() => (&uploaded, &written),
        (StatusCode::CONFLICT, status) if status.is_server_error() => (&written, &uploaded),
        other => panic!("expected one 5xx and one 409, got {other:?}"),
    };
    assert_eq!(h.backend.failing_reads.load(Ordering::SeqCst), 0);
    let bound = bound_claim(&h.fold().await, &run_id).expect("a claim is bound");
    assert!(bound.same_immutable_claim(winner));
    assert_eq!(verdicts_for(&h, loser).await, 0);
    assert_eq!(verdicts_for(&h, winner).await, 0);
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "PENDING", "{run}");
    assert_eq!(run["state"], "RUNNING", "{run}");
    assert!(h.dispatch_pass().await.is_empty());

    // The loser's replay still conflicts; the winner's replay verifies.
    assert_eq!(
        h.complete(&raw, Some(loser.clone())).await,
        StatusCode::CONFLICT
    );
    assert_eq!(h.complete(&raw, Some(winner.clone())).await, StatusCode::OK);
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "VISIBLE", "{run}");
    assert_eq!(keys(&h.dispatch_pass().await), [REPORT]);
}

/// Concurrent late completions with the same claim both succeed.
#[tokio::test]
async fn concurrent_identical_late_claims_both_succeed() {
    let h = Harness::new().await;
    let (run_id, raw, uploaded, _) =
        unbound_attempt_with_two_claims(&h, "gate-race-identical").await;

    h.backend.paused_lock_writes.store(2, Ordering::SeqCst);
    let (first, second) = tokio::join!(
        h.complete(&raw, Some(uploaded.clone())),
        h.complete(&raw, Some(uploaded.clone()))
    );
    assert_eq!(h.backend.paused_lock_writes.load(Ordering::SeqCst), 0);
    assert_eq!((first, second), (StatusCode::OK, StatusCode::OK));
    let bound = bound_claim(&h.fold().await, &run_id).expect("a claim is bound");
    assert!(bound.same_immutable_claim(&uploaded));
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "VISIBLE", "{run}");
    assert_eq!(keys(&h.dispatch_pass().await), [REPORT]);
}

/// A run whose tasks have all finished and that only awaits owner
/// verification of its output has stopped executing, so it is not
/// cancellable. The cancel route refuses it with a distinct reason, records
/// nothing, and the verification settles the run.
async fn refused_cancel_of_a_run_awaiting_publication(
    h: &Harness,
    run_key: &str,
) -> (String, WorkerDispatchEnvelope) {
    let run_id = h.trigger(&[RAW], run_key).await;
    assert!(h.bound(&run_id).await);
    let handed = h.dispatch_pass().await;
    assert_eq!(keys(&handed), [RAW]);
    let raw = handed[0].clone();
    h.start(&raw).await;
    assert_eq!(h.complete(&raw, None).await, StatusCode::OK);
    let run = h.run(&run_id).await;
    assert_eq!(run["state"], "RUNNING", "{run}");
    assert_eq!(task(&run, RAW)["state"], "SUCCEEDED", "{run}");

    let (status, body) = h.cancel(&run_id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "run_awaiting_publication", "{body}");
    let fold = h.fold().await;
    assert!(!fold.runs[&run_id].cancel_requested);
    assert_eq!(fold.runs[&run_id].state, RunState::Running);
    assert_eq!(h.run(&run_id).await["state"], "RUNNING");
    (run_id, raw)
}

#[tokio::test]
async fn cancel_of_a_run_awaiting_publication_is_refused_and_verification_succeeds_it() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    let (run_id, raw) =
        refused_cancel_of_a_run_awaiting_publication(&h, "gate-cancel-visible").await;

    let publication = h.publish(&raw, false).await;
    assert_eq!(h.complete(&raw, Some(publication)).await, StatusCode::OK);
    let run = h.run(&run_id).await;
    assert_eq!(run["state"], "SUCCEEDED", "{run}");
    assert_eq!(h.fold().await.runs[&run_id].state, RunState::Succeeded);

    // A finished run refuses cancellation as before.
    let (status, body) = h.cancel(&run_id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "CONFLICT", "{body}");
}

#[tokio::test]
async fn cancel_of_a_run_awaiting_publication_then_failed_verification_fails_it() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    let (run_id, raw) =
        refused_cancel_of_a_run_awaiting_publication(&h, "gate-cancel-forged").await;

    let forged = h.publish(&raw, true).await;
    assert_eq!(h.complete(&raw, Some(forged)).await, StatusCode::OK);
    let run = h.run(&run_id).await;
    assert_eq!(run["state"], "FAILED", "{run}");
    let fold = h.fold().await;
    assert_eq!(fold.runs[&run_id].state, RunState::Failed);
    assert!(!fold.runs[&run_id].cancel_requested);
}

#[tokio::test]
async fn gated_run_with_an_executing_task_stays_cancellable() {
    let h = Harness::new().await;
    h.publish_initial_manifest().await;
    let run_id = h.trigger(&[REPORT], "gate-cancel-executing").await;
    assert!(h.bound(&run_id).await);
    let handed = h.dispatch_pass().await;
    assert_eq!(keys(&handed), [RAW]);
    h.start(&handed[0]).await;

    let (status, body) = h.cancel(&run_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["state"], "CANCELLING", "{body}");
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, REPORT)["state"], "CANCELLED", "{run}");
    assert!(h.fold().await.runs[&run_id].cancel_requested);
}
