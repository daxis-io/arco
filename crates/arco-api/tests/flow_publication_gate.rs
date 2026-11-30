//! Downstream dispatch waits for owner-verified upstream output.
//!
//! A two-step run (`gate.raw` then `gate.report`) is driven through the public
//! API, the packaged dispatcher route and the worker callbacks against one
//! in-memory object store. The upstream reports success without a publication,
//! so its required output stays pending and the downstream task is not handed
//! to the worker. The same attempt then replays its completion with a
//! publication. Owner verification marks the output visible, and only the next
//! dispatch pass hands the downstream task to the worker.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking.
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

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
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition};
use arco_core::{ScopedStorage, TaskTokenConfig};
use arco_flow::dispatch::{EnqueueOptions, EnqueueResult, HttpTaskEnqueuer};
use arco_flow::orchestration::accepted_plan::{DEPENDENCY_RELEASE_LABEL, VERIFIED_OUTPUT_RELEASE};
use arco_flow::orchestration::dispatcher_service::{
    self, DispatcherServiceConfig, DispatcherServiceState,
};
use arco_worker_contract::{
    PublicationDescriptor, TaskCompletedRequest, TaskOutput, TaskStartedRequest,
    WorkerDispatchEnvelope, WorkerOutcome,
};

const TENANT: &str = "gate-tenant";
const WORKSPACE: &str = "gate-workspace";
const RAW: &str = "gate.raw";
const REPORT: &str = "gate.report";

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
    storage: ScopedStorage,
    queue: Arc<Queue>,
}

impl Harness {
    fn new() -> Self {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let api = ServerBuilder::new()
            .debug(true)
            .storage_backend(Arc::clone(&backend))
            .build()
            .test_router();
        Self {
            api,
            storage: ScopedStorage::new(backend, TENANT, WORKSPACE).expect("scope"),
            queue: Arc::new(Queue::default()),
        }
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
            serde_json::from_slice(&bytes).unwrap()
        };
        (status, value)
    }

    async fn deploy_and_trigger(&self) -> String {
        let asset = |name: &str, upstreams: &[&str]| {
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
        };
        let manifest = json!({
            "manifestVersion": "1.0",
            "codeVersionId": "gate-v1",
            "assets": [asset("raw", &[]), asset("report", &["raw"])],
            "schedules": [],
            "deployedBy": "flow-gate",
            "metadata": {},
        });
        let (status, body) = self
            .request(
                Method::POST,
                &format!("/api/v1/workspaces/{WORKSPACE}/manifests"),
                Some(manifest),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "deploy: {body}");
        let (status, body) = self
            .request(
                Method::POST,
                &format!("/api/v1/workspaces/{WORKSPACE}/runs"),
                Some(json!({
                    "selection": [REPORT],
                    "includeUpstream": true,
                    "includeDownstream": false,
                    "runKey": "gate-late-publication",
                    "labels": {},
                })),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "trigger: {body}");
        body["runId"].as_str().unwrap().to_string()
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
                    task_token_config: TaskTokenConfig {
                        hs256_secret: "gate-task-token-secret-at-least-32-bytes".into(),
                        issuer: Some("https://issuer.gate".into()),
                        audience: Some("arco-worker-callback".into()),
                        ttl_seconds: 3600,
                    },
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
        self.queue.pending.lock().unwrap().drain(..).collect()
    }

    async fn callback(&self, envelope: &WorkerDispatchEnvelope, kind: &str, body: Value) {
        let (status, response) = self
            .request(
                Method::POST,
                &format!("/api/v1/tasks/{}/{kind}", envelope.task_id),
                Some(body),
                Some(&envelope.task_token),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{kind} callback: {response}");
    }

    async fn start(&self, envelope: &WorkerDispatchEnvelope) {
        let started = TaskStartedRequest {
            attempt: envelope.attempt,
            attempt_id: envelope.attempt_id.clone(),
            worker_id: "gate-worker".into(),
            traceparent: None,
            started_at: Some(Utc::now()),
        };
        self.callback(envelope, "started", serde_json::to_value(started).unwrap())
            .await;
    }

    async fn complete(
        &self,
        envelope: &WorkerDispatchEnvelope,
        publication: Option<PublicationDescriptor>,
    ) {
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
        .await;
    }

    /// Writes the attempt's Parquet output and returns its publication claim.
    async fn publish(&self, envelope: &WorkerDispatchEnvelope) -> PublicationDescriptor {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "task_key",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec![
                envelope.task_key.as_str(),
            ]))],
        )
        .unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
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
        let checksum = hex::encode(Sha256::digest(&bytes));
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

#[tokio::test]
async fn downstream_dispatches_only_after_late_upstream_publication_is_verified() {
    let h = Harness::new();
    let run_id = h.deploy_and_trigger().await;
    let run = h.run(&run_id).await;
    assert_eq!(
        run["labels"][DEPENDENCY_RELEASE_LABEL], VERIFIED_OUTPUT_RELEASE,
        "new runs bind the verified-output rule: {run}"
    );

    let first = h.dispatch_pass().await;
    assert_eq!(keys(&first), [RAW]);
    let raw = &first[0];
    h.start(raw).await;
    // Computation succeeds, but the worker has not published yet.
    h.complete(raw, None).await;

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
    let publication = h.publish(raw).await;
    h.complete(raw, Some(publication)).await;
    let run = h.run(&run_id).await;
    assert_eq!(task(&run, RAW)["outputVisibilityState"], "VISIBLE", "{run}");
    assert_eq!(task(&run, REPORT)["state"], "QUEUED", "{run}");

    let second = h.dispatch_pass().await;
    assert_eq!(keys(&second), [REPORT]);
    let report = &second[0];
    h.start(report).await;
    let publication = h.publish(report).await;
    h.complete(report, Some(publication)).await;

    assert!(h.dispatch_pass().await.is_empty());
    let run = h.run(&run_id).await;
    assert_eq!(run["state"], "SUCCEEDED", "{run}");
    assert_eq!(
        task(&run, REPORT)["outputVisibilityState"],
        "VISIBLE",
        "{run}"
    );
}
