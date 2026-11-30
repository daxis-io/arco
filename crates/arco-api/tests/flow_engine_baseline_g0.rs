//! Arco Flow gate G0: representative-workflow acceptance harness.
//!
//! One representative workflow, defined as test data in this file:
//!
//! ```text
//! g0.src_a --+
//!            +--> g0.joined --> g0.region_totals[region = east | north | west]
//! g0.src_b --+
//! ```
//!
//! Every successful task publishes an owner-verified Parquet object through
//! the same publication descriptor the API verifies for production workers.
//!
//! The cases drive the public API router, the packaged dispatcher and sweeper
//! routes, and the automation controllers against one in-memory object store.
//! A deterministic in-process worker receives dispatch envelopes from the
//! queue seam and answers through the API task callbacks. The cases state
//! what the orchestration engine must decide, not how it decides, so the same
//! cases apply to the current engine and to any replacement behind these
//! surfaces.
//!
//! Every case asserts the correct behaviour. A case that fails on the current
//! engine is `#[ignore]`d with a `G0 known gap <id>` reason; run it with
//! `--ignored` to reproduce the observation recorded in
//! `docs/reports/2026-11-30-flow-engine-adoption-baseline.md`.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking. clippy.toml scopes the restriction lints out of #[test] fns;
// this header extends the same policy to this file's shared helpers.
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing
)]
// Advisory lint scope for test code (#331): the scenario-shaped cases below
// read top to bottom as one workflow each.
#![allow(clippy::too_many_lines)]

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use arrow::array::{Int64Array, StringArray};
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
use arco_core::partition::{PartitionKey, ScalarValue};
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition};
use arco_core::{ScopedStorage, TaskTokenConfig};
use arco_flow::dispatch::{EnqueueOptions, EnqueueResult, HttpTaskEnqueuer};
use arco_flow::orchestration::LedgerWriter;
use arco_flow::orchestration::accepted_plan::{
    ACCEPTED_PLAN_SHA256_LABEL, RETRY_POLICY_LABEL, load_accepted_run_plan,
};
use arco_flow::orchestration::compactor::{FoldState, MicroCompactor, TaskState};
use arco_flow::orchestration::controllers::{
    BackfillController, PartitionResolver, RunRequestProcessor, ScheduleController,
};
use arco_flow::orchestration::dispatcher_service::{
    self, DispatcherServiceConfig, DispatcherServiceState,
};
use arco_flow::orchestration::flow_service::append_events_and_compact;
use arco_flow::orchestration::sweeper_service::{self, SweeperServiceConfig, SweeperServiceState};
use arco_worker_contract::{
    ErrorCategory, PublicationDescriptor, TaskCompletedRequest, TaskError, TaskOutput,
    TaskStartedRequest, WorkerDispatchEnvelope, WorkerOutcome,
};

// ============================================================================
// Representative workflow (test data)
// ============================================================================

const TENANT: &str = "g0-tenant";
const WORKSPACE: &str = "g0-workspace";
const NAMESPACE: &str = "g0";
const SRC_A: &str = "g0.src_a";
const SRC_B: &str = "g0.src_b";
const JOINED: &str = "g0.joined";
const TOTALS: &str = "g0.region_totals";
const ALL_ASSETS: [&str; 4] = [SRC_A, SRC_B, JOINED, TOTALS];
const PARTITION_DIMENSION: &str = "region";
const REGIONS: [&str; 3] = ["east", "north", "west"];
const SCHEDULE_ID: &str = "g0-hourly";

/// Deployed definition version. A is the representative workflow; B is a
/// later deployment that changes the graph and the aggregate's code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Definition {
    A,
    B,
}

impl Definition {
    const fn joined_upstreams(self) -> &'static [&'static str] {
        match self {
            Self::A => &["src_a", "src_b"],
            Self::B => &["src_a"],
        }
    }

    const fn totals_entrypoint(self) -> &'static str {
        match self {
            Self::A => "region_totals_v1",
            Self::B => "region_totals_v2",
        }
    }
}

fn asset_entry(name: &str, upstreams: &[&str], partitioned: bool, entrypoint: &str) -> Value {
    let partitioning = if partitioned {
        json!({
            "is_partitioned": true,
            "dimensions": [{
                "name": PARTITION_DIMENSION,
                "kind": "static",
                "values": REGIONS,
            }],
        })
    } else {
        json!({})
    };
    let dependencies: Vec<Value> = upstreams
        .iter()
        .map(|upstream| {
            json!({
                "upstreamKey": {"namespace": NAMESPACE, "name": upstream},
                "parameterName": upstream,
                "mapping": "identity",
            })
        })
        .collect();
    json!({
        "key": {"namespace": NAMESPACE, "name": name},
        "id": format!("g0-asset-{name}"),
        "description": "G0 representative workflow asset",
        "owners": ["flow-g0"],
        "tags": {},
        "partitioning": partitioning,
        "dependencies": dependencies,
        "code": {"kind": "g0-deterministic-worker", "entrypoint": entrypoint},
        "checks": [],
        "execution": {},
        "resources": {},
        "io": {"format": "parquet"},
        "transformFingerprint": entrypoint,
    })
}

fn representative_manifest(definition: Definition, with_schedule: bool) -> Value {
    let schedules = if with_schedule {
        json!([{
            "id": SCHEDULE_ID,
            "cron": "0 * * * *",
            "assets": ALL_ASSETS,
            "timezone": "UTC",
        }])
    } else {
        json!([])
    };
    json!({
        "manifestVersion": "1.0",
        "codeVersionId": format!("g0-definition-{definition:?}"),
        "assets": [
            asset_entry("src_a", &[], false, "src_a_v1"),
            asset_entry("src_b", &[], false, "src_b_v1"),
            asset_entry("joined", definition.joined_upstreams(), false, "joined_v1"),
            asset_entry("region_totals", &["joined"], true, definition.totals_entrypoint()),
        ],
        "schedules": schedules,
        "deployedBy": "flow-g0",
        "metadata": {"purpose": "flow-engine-adoption-g0"},
    })
}

/// Expected task graph for the representative workflow: task key to sorted
/// upstream task keys.
fn expected_graph() -> BTreeMap<String, Vec<String>> {
    BTreeMap::from([
        (SRC_A.to_string(), Vec::new()),
        (SRC_B.to_string(), Vec::new()),
        (
            JOINED.to_string(),
            vec![SRC_A.to_string(), SRC_B.to_string()],
        ),
        (TOTALS.to_string(), vec![JOINED.to_string()]),
    ])
}

/// Canonical partition key the engine must plan for one region.
fn partition_key(region: &str) -> String {
    let mut key = PartitionKey::new();
    key.insert(PARTITION_DIMENSION, ScalarValue::String(region.to_string()));
    key.canonical_string()
}

fn expected_partition_keys() -> BTreeSet<String> {
    REGIONS.iter().map(|region| partition_key(region)).collect()
}

// ============================================================================
// Deterministic worker
// ============================================================================

/// What the deterministic worker does with one delivered attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Behavior {
    /// Writes Parquet and reports a matching publication descriptor.
    Succeed,
    /// Reports success with no publication descriptor.
    SucceedWithoutPublication,
    /// Writes Parquet and reports a descriptor whose checksum is forged.
    SucceedWithForgedPublication,
    /// Fails with a retryable infrastructure error.
    FailRetryable,
    /// Fails with a non-retryable configuration error.
    FailTerminal,
}

/// Ordered observations made at the queue seam and the callback surface.
#[derive(Debug, Clone, PartialEq, Eq)]
enum TraceEvent {
    Dispatched {
        run_id: String,
        task_key: String,
    },
    Completed {
        run_id: String,
        task_key: String,
        succeeded: bool,
    },
}

#[derive(Default)]
struct QueueState {
    queue_task_ids: BTreeSet<String>,
    pending: VecDeque<WorkerDispatchEnvelope>,
    delivered: Vec<WorkerDispatchEnvelope>,
    trace: Vec<TraceEvent>,
}

/// Operator queue seam: receives the dispatcher's worker envelopes and holds
/// them for the deterministic worker. Duplicate queue task ids deduplicate,
/// as a production queue does.
#[derive(Default)]
struct WorkerQueue {
    state: Mutex<QueueState>,
}

#[async_trait::async_trait]
impl HttpTaskEnqueuer for WorkerQueue {
    async fn enqueue_http(
        &self,
        task_id: &str,
        _target_url: &str,
        body: &[u8],
        _options: EnqueueOptions,
        _audience: Option<&str>,
        _extra_headers: Option<HashMap<String, String>>,
    ) -> arco_flow::error::Result<EnqueueResult> {
        let envelope: WorkerDispatchEnvelope =
            serde_json::from_slice(body).expect("dispatch body is a worker envelope");
        let mut state = self.state.lock().expect("queue lock");
        if !state.queue_task_ids.insert(task_id.to_string()) {
            return Ok(EnqueueResult::Deduplicated {
                existing_message_id: task_id.to_string(),
            });
        }
        state.trace.push(TraceEvent::Dispatched {
            run_id: envelope.run_id.clone(),
            task_key: envelope.task_key.clone(),
        });
        state.delivered.push(envelope.clone());
        state.pending.push_back(envelope);
        drop(state);
        Ok(EnqueueResult::Enqueued {
            message_id: task_id.to_string(),
        })
    }
}

#[derive(Default)]
struct WorkerScript {
    behaviors: HashMap<(String, u32), Behavior>,
    held: BTreeSet<String>,
}

// ============================================================================
// Harness
// ============================================================================

struct Harness {
    api: axum::Router,
    storage: ScopedStorage,
    queue: Arc<WorkerQueue>,
    script: Mutex<WorkerScript>,
}

#[derive(Debug)]
struct NoRangeResolver;

/// Mirrors the resolver packaged with the automation reconciler, which
/// resolves explicit partition lists only.
impl PartitionResolver for NoRangeResolver {
    fn count_range(&self, _asset_key: &str, _start: &str, _end: &str) -> u32 {
        0
    }

    fn list_range_chunk(
        &self,
        _asset_key: &str,
        _start: &str,
        _end: &str,
        _offset: u32,
        _limit: u32,
    ) -> Vec<String> {
        Vec::new()
    }
}

fn task_token_config() -> TaskTokenConfig {
    TaskTokenConfig {
        hs256_secret: "g0-task-token-secret-at-least-32-bytes".into(),
        issuer: Some("https://issuer.g0".into()),
        audience: Some("arco-worker-callback".into()),
        ttl_seconds: 3600,
    }
}

impl Harness {
    fn new() -> Self {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let api = ServerBuilder::new()
            .debug(true)
            .storage_backend(Arc::clone(&backend))
            .build()
            .test_router();
        let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).expect("workspace scope");
        Self {
            api,
            storage,
            queue: Arc::new(WorkerQueue::default()),
            script: Mutex::new(WorkerScript::default()),
        }
    }

    // ---- API surface -------------------------------------------------------

    async fn request(
        &self,
        method: Method,
        uri: &str,
        body: Option<Value>,
        headers: &[(&str, String)],
    ) -> (StatusCode, Value) {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("X-Tenant-Id", TENANT)
            .header("X-Workspace-Id", WORKSPACE)
            .header("X-User-Id", "flow-g0-operator")
            .header(header::CONTENT_TYPE, "application/json");
        for (name, value) in headers {
            builder = builder.header(*name, value.as_str());
        }
        let body = body.map_or_else(Body::empty, |value| {
            Body::from(serde_json::to_vec(&value).expect("request json"))
        });
        let response = self
            .api
            .clone()
            .oneshot(builder.body(body).expect("request"))
            .await
            .expect("router is infallible");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 4 * 1024 * 1024)
            .await
            .expect("response body");
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
        };
        (status, value)
    }

    async fn deploy(&self, definition: Definition, with_schedule: bool) -> String {
        let (status, body) = self
            .request(
                Method::POST,
                &format!("/api/v1/workspaces/{WORKSPACE}/manifests"),
                Some(representative_manifest(definition, with_schedule)),
                &[(
                    "Idempotency-Key",
                    format!("g0-deploy-{definition:?}-{}", ulid::Ulid::new()),
                )],
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "deploy manifest: {body}");
        body["manifestId"]
            .as_str()
            .expect("manifest id")
            .to_string()
    }

    async fn trigger(&self, request: Value) -> (StatusCode, Value) {
        self.request(
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/runs"),
            Some(request),
            &[],
        )
        .await
    }

    /// Manual run of the aggregate for one region, planning its upstreams.
    async fn trigger_region_run(&self, region: &str, run_key: &str) -> String {
        let (status, body) = self
            .trigger(json!({
                "selection": [TOTALS],
                "includeUpstream": true,
                "includeDownstream": false,
                "partitions": [{"key": PARTITION_DIMENSION, "value": region}],
                "runKey": run_key,
                "labels": {},
            }))
            .await;
        assert_eq!(status, StatusCode::CREATED, "trigger run: {body}");
        body["runId"].as_str().expect("run id").to_string()
    }

    async fn api_run(&self, run_id: &str) -> Value {
        let (status, body) = self
            .request(
                Method::GET,
                &format!("/api/v1/workspaces/{WORKSPACE}/runs/{run_id}"),
                None,
                &[],
            )
            .await;
        assert_eq!(status, StatusCode::OK, "get run: {body}");
        body
    }

    async fn fold(&self) -> FoldState {
        MicroCompactor::new(self.storage.clone())
            .load_state()
            .await
            .expect("load orchestration state")
            .1
    }

    // ---- Packaged controller routes ----------------------------------------

    /// One dispatcher activation, constructed fresh as a new process would be.
    async fn dispatcher_activation(&self) -> Value {
        let state = DispatcherServiceState::new(
            self.storage.clone(),
            self.queue.clone(),
            DispatcherServiceConfig {
                orch_compactor_url: None,
                worker_dispatch_headers: arco_core::Redacted::default(),
                dispatch_target_url: "http://g0-worker.invalid/dispatch".into(),
                dispatch_target_audience: "http://g0-worker.invalid".into(),
                callback_base_url: "http://g0-api.invalid".into(),
                task_token_config: task_token_config(),
                task_timeout_secs: 1800,
                timer_target_url: None,
                timer_target_audience: None,
                timer_queue: None,
            },
        )
        .expect("dispatcher state");
        post_run(dispatcher_service::router(state)).await
    }

    /// One sweeper (anti-entropy) activation.
    async fn sweeper_activation(&self) -> Value {
        let state = SweeperServiceState::new(
            self.storage.clone(),
            self.queue.clone(),
            SweeperServiceConfig {
                orch_compactor_url: None,
                worker_dispatch_headers: arco_core::Redacted::default(),
                dispatch_target_url: "http://g0-worker.invalid/dispatch".into(),
                dispatch_target_audience: "http://g0-worker.invalid".into(),
                callback_base_url: "http://g0-api.invalid".into(),
                task_token_config: task_token_config(),
                task_timeout_secs: 1800,
            },
        )
        .expect("sweeper state");
        post_run(sweeper_service::router(state)).await
    }

    /// Two dispatcher activations: the first records dispatch intent for
    /// ready tasks, the second hands the intent to the queue. Returns the
    /// envelopes newly handed to the queue.
    async fn dispatch_pass(&self) -> Vec<WorkerDispatchEnvelope> {
        let before = self.queue.state.lock().expect("queue lock").delivered.len();
        self.dispatcher_activation().await;
        self.dispatcher_activation().await;
        let state = self.queue.state.lock().expect("queue lock");
        state.delivered[before..].to_vec()
    }

    /// One automation activation. The automation reconciler's request handler
    /// is private to its binary, so this composes the same controllers in the
    /// same order against one loaded state: schedules, backfills, then run
    /// requests. Sensors are omitted (every packaged evaluator is a no-op) and
    /// no timers fire in these cases.
    async fn automation_activation(&self) -> usize {
        let compactor = MicroCompactor::new(self.storage.clone());
        let (manifest, fold) = compactor.load_state().await.expect("load state");
        let now = Utc::now();
        let mut events = Vec::new();
        let definitions: Vec<_> = fold.schedule_definitions.values().cloned().collect();
        let schedule_state: Vec<_> = fold.schedule_state.values().cloned().collect();
        events.extend(ScheduleController::new().reconcile(&definitions, &schedule_state, now));
        events.extend(
            BackfillController::new(Arc::new(NoRangeResolver)).reconcile(
                &manifest.watermarks,
                &fold.backfills,
                &fold.backfill_chunks,
                &fold.runs,
            ),
        );
        events.extend(RunRequestProcessor::new().reconcile(&fold));
        let emitted = events.len();
        if emitted > 0 {
            append_events_and_compact(&LedgerWriter::new(self.storage.clone()), None, events)
                .await
                .expect("append automation events");
        }
        emitted
    }

    // ---- Deterministic worker ----------------------------------------------

    fn script(&self, task_key: &str, attempt: u32, behavior: Behavior) {
        self.script
            .lock()
            .expect("script lock")
            .behaviors
            .insert((task_key.to_string(), attempt), behavior);
    }

    fn hold(&self, task_key: &str) {
        self.script
            .lock()
            .expect("script lock")
            .held
            .insert(task_key.to_string());
    }

    fn release(&self, task_key: &str) {
        self.script
            .lock()
            .expect("script lock")
            .held
            .remove(task_key);
    }

    /// Executes every queued attempt whose task is not held, in queue order.
    async fn deliver(&self) -> usize {
        let mut delivered = 0;
        loop {
            let next = {
                let held = self.script.lock().expect("script lock").held.clone();
                let mut state = self.queue.state.lock().expect("queue lock");
                let position = state
                    .pending
                    .iter()
                    .position(|envelope| !held.contains(&envelope.task_key));
                let next = position.and_then(|index| state.pending.remove(index));
                drop(state);
                next
            };
            let Some(envelope) = next else {
                return delivered;
            };
            let behavior = self
                .script
                .lock()
                .expect("script lock")
                .behaviors
                .get(&(envelope.task_key.clone(), envelope.attempt))
                .copied()
                .unwrap_or(Behavior::Succeed);
            self.execute(&envelope, behavior).await;
            delivered += 1;
        }
    }

    /// Alternates dispatch and delivery until neither makes progress.
    async fn drive(&self) {
        for _ in 0..16 {
            let dispatched = self.dispatch_pass().await.len();
            let delivered = self.deliver().await;
            if dispatched == 0 && delivered == 0 {
                return;
            }
        }
        panic!("workflow did not quiesce within 16 dispatch rounds");
    }

    async fn execute(&self, envelope: &WorkerDispatchEnvelope, behavior: Behavior) {
        let auth = [("Authorization", format!("Bearer {}", envelope.task_token))];
        let started = TaskStartedRequest {
            attempt: envelope.attempt,
            attempt_id: envelope.attempt_id.clone(),
            worker_id: "g0-worker".into(),
            traceparent: None,
            started_at: Some(Utc::now()),
        };
        let (status, body) = self
            .request(
                Method::POST,
                &format!("/api/v1/tasks/{}/started", envelope.task_id),
                Some(serde_json::to_value(started).expect("started json")),
                &auth,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "started callback: {body}");

        let (outcome, output, error) = match behavior {
            Behavior::Succeed => (
                WorkerOutcome::Succeeded,
                Some(self.publish(envelope, false).await),
                None,
            ),
            Behavior::SucceedWithForgedPublication => (
                WorkerOutcome::Succeeded,
                Some(self.publish(envelope, true).await),
                None,
            ),
            Behavior::SucceedWithoutPublication => {
                let mut output = self.publish(envelope, false).await;
                output.publication = None;
                (WorkerOutcome::Succeeded, Some(output), None)
            }
            Behavior::FailRetryable => (
                WorkerOutcome::Failed,
                None,
                Some(TaskError {
                    category: ErrorCategory::Infrastructure,
                    message: "g0 injected transient failure".into(),
                    stack_trace: None,
                    retryable: Some(true),
                }),
            ),
            Behavior::FailTerminal => (
                WorkerOutcome::Failed,
                None,
                Some(TaskError {
                    category: ErrorCategory::Configuration,
                    message: "g0 injected terminal failure".into(),
                    stack_trace: None,
                    retryable: Some(false),
                }),
            ),
        };
        let completed = TaskCompletedRequest {
            attempt: envelope.attempt,
            attempt_id: envelope.attempt_id.clone(),
            worker_id: "g0-worker".into(),
            traceparent: None,
            outcome,
            completed_at: Some(Utc::now()),
            output,
            error,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };
        let (status, body) = self
            .request(
                Method::POST,
                &format!("/api/v1/tasks/{}/completed", envelope.task_id),
                Some(serde_json::to_value(completed).expect("completed json")),
                &auth,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "completed callback: {body}");
        self.queue
            .state
            .lock()
            .expect("queue lock")
            .trace
            .push(TraceEvent::Completed {
                run_id: envelope.run_id.clone(),
                task_key: envelope.task_key.clone(),
                succeeded: outcome == WorkerOutcome::Succeeded,
            });
    }

    /// Writes this attempt's Parquet output into the workspace scope and
    /// returns the worker's output claim.
    async fn publish(&self, envelope: &WorkerDispatchEnvelope, forge: bool) -> TaskOutput {
        let path = format!(
            "outputs/g0/{}/{}/attempt-{}.parquet",
            envelope.run_id, envelope.task_key, envelope.attempt
        );
        let bytes = output_parquet(envelope);
        self.storage
            .put_raw(
                &path,
                Bytes::from(bytes.clone()),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("write task output");
        let meta = self
            .storage
            .head_raw(&path)
            .await
            .expect("stat task output")
            .expect("task output exists");
        let mut claimed = bytes;
        if forge {
            let last = claimed.len() - 1;
            claimed[last] ^= 0x01;
        }
        let checksum = hex::encode(Sha256::digest(&claimed));
        TaskOutput {
            materialization_id: Some(format!(
                "g0-{}-{}-{}",
                envelope.run_id, envelope.task_key, envelope.attempt
            )),
            row_count: Some(1),
            byte_size: Some(meta.size),
            output_path: Some(path.clone()),
            delta_table: None,
            delta_version: None,
            delta_partition: None,
            output_visibility_state: None,
            published_at: None,
            publish_error: None,
            publication: Some(PublicationDescriptor {
                version: 1,
                manifest_id: format!("sha256:{checksum}"),
                object_path: path,
                object_version: meta.version,
                checksum_sha256: checksum.clone(),
                byte_size: meta.size,
                format: "parquet".into(),
                schema_ref: format!("sha256:{checksum}#parquet-schema"),
                owner_evidence: None,
            }),
        }
    }

    // ---- Observations ------------------------------------------------------

    fn trace(&self) -> Vec<TraceEvent> {
        self.queue.state.lock().expect("queue lock").trace.clone()
    }

    fn delivered(&self) -> Vec<WorkerDispatchEnvelope> {
        self.queue
            .state
            .lock()
            .expect("queue lock")
            .delivered
            .clone()
    }
}

async fn post_run(router: axum::Router) -> Value {
    let response = router
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/run")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("router is infallible");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("summary body");
    let summary: Value = serde_json::from_slice(&bytes).expect("summary json");
    assert_eq!(status, StatusCode::OK, "controller activation: {summary}");
    summary
}

fn output_parquet(envelope: &WorkerDispatchEnvelope) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("task_key", DataType::Utf8, false),
        Field::new("partition_key", DataType::Utf8, true),
        Field::new("attempt", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![envelope.task_key.as_str()])),
            Arc::new(StringArray::from(vec![envelope.partition_key.as_deref()])),
            Arc::new(Int64Array::from(vec![i64::from(envelope.attempt)])),
        ],
    )
    .expect("record batch");
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).expect("parquet writer");
    writer.write(&batch).expect("write batch");
    writer.into_inner().expect("finish parquet")
}

/// Task graph recorded for one run: task key to sorted upstream task keys.
fn run_graph(fold: &FoldState, run_id: &str) -> BTreeMap<String, Vec<String>> {
    let mut graph: BTreeMap<String, Vec<String>> = fold
        .tasks
        .values()
        .filter(|task| task.run_id == run_id)
        .map(|task| (task.task_key.clone(), Vec::new()))
        .collect();
    for (edge_run, upstream, downstream) in fold.dep_satisfaction.keys() {
        if edge_run == run_id {
            graph
                .entry(downstream.clone())
                .or_default()
                .push(upstream.clone());
        }
    }
    for upstreams in graph.values_mut() {
        upstreams.sort();
    }
    graph
}

fn api_task<'a>(run: &'a Value, task_key: &str) -> &'a Value {
    run["tasks"]
        .as_array()
        .expect("run tasks")
        .iter()
        .find(|task| task["taskKey"] == task_key)
        .unwrap_or_else(|| panic!("task {task_key} missing from run: {run}"))
}

fn dispatched_keys(envelopes: &[WorkerDispatchEnvelope]) -> BTreeSet<String> {
    envelopes
        .iter()
        .map(|envelope| envelope.task_key.clone())
        .collect()
}

fn keys(values: &[&str]) -> BTreeSet<String> {
    values.iter().map(ToString::to_string).collect()
}

/// Asserts no task of `run_id` was handed to the queue before every upstream
/// in `graph` had a successful completion acknowledged.
fn assert_dispatch_order(
    trace: &[TraceEvent],
    run_id: &str,
    graph: &BTreeMap<String, Vec<String>>,
) {
    for (seq, event) in trace.iter().enumerate() {
        let TraceEvent::Dispatched {
            run_id: dispatched_run,
            task_key,
        } = event
        else {
            continue;
        };
        if dispatched_run != run_id {
            continue;
        }
        for upstream in graph.get(task_key).map_or(&[][..], Vec::as_slice) {
            let upstream_succeeded = trace[..seq].iter().any(|earlier| {
                matches!(
                    earlier,
                    TraceEvent::Completed { run_id: r, task_key: t, succeeded: true }
                        if r == run_id && t == upstream
                )
            });
            assert!(
                upstream_succeeded,
                "{task_key} was dispatched (trace #{seq}) before upstream {upstream} succeeded; trace: {trace:#?}"
            );
        }
    }
}

fn runs_since(fold: &FoldState, before: &BTreeSet<String>) -> BTreeSet<String> {
    fold.runs
        .keys()
        .filter(|run_id| !before.contains(*run_id))
        .cloned()
        .collect()
}

// ============================================================================
// (a) Dependency order
// ============================================================================

/// The join never dispatches before both sources succeed, and the aggregate
/// partition never dispatches before the join.
#[tokio::test]
async fn g0_a_dependency_order_join_waits_for_both_sources() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let run_id = h.trigger_region_run("east", "g0-a-east").await;

    let fold = h.fold().await;
    assert_eq!(run_graph(&fold, &run_id), expected_graph());

    let first = h.dispatch_pass().await;
    assert_eq!(dispatched_keys(&first), keys(&[SRC_A, SRC_B]));

    // src_a succeeds while src_b is still running: the join must wait.
    h.hold(SRC_B);
    assert_eq!(h.deliver().await, 1);
    let while_b_running = h.dispatch_pass().await;
    assert!(
        while_b_running.is_empty(),
        "nothing may dispatch while src_b is running; dispatched {:?}",
        dispatched_keys(&while_b_running)
    );

    h.release(SRC_B);
    assert_eq!(h.deliver().await, 1);
    assert_eq!(dispatched_keys(&h.dispatch_pass().await), keys(&[JOINED]));
    assert_eq!(h.deliver().await, 1);
    let aggregate = h.dispatch_pass().await;
    assert_eq!(dispatched_keys(&aggregate), keys(&[TOTALS]));
    assert_eq!(
        aggregate[0].partition_key.as_deref(),
        Some(partition_key("east").as_str())
    );
    assert_eq!(h.deliver().await, 1);
    assert!(h.dispatch_pass().await.is_empty());

    assert_dispatch_order(&h.trace(), &run_id, &expected_graph());
    let run = h.api_run(&run_id).await;
    assert_eq!(run["state"], "SUCCEEDED", "run: {run}");
    for task_key in ALL_ASSETS {
        let task = api_task(&run, task_key);
        assert_eq!(task["state"], "SUCCEEDED", "{task_key}: {task}");
        assert_eq!(
            task["outputVisibilityState"], "VISIBLE",
            "{task_key}: {task}"
        );
    }
}

// ============================================================================
// (b) Selected partitions
// ============================================================================

/// Per-partition runs plan exactly one aggregate task per selected key, each
/// downstream of the join, and the worker receives that key.
#[tokio::test]
async fn g0_b_partition_runs_plan_one_aggregate_task_per_key() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let mut run_ids = Vec::new();
    for region in REGIONS {
        run_ids.push(
            h.trigger_region_run(region, &format!("g0-b-{region}"))
                .await,
        );
    }
    h.drive().await;

    let fold = h.fold().await;
    let mut planned = BTreeMap::<String, usize>::new();
    for run_id in &run_ids {
        let graph = run_graph(&fold, run_id);
        assert_eq!(
            graph.get(TOTALS),
            Some(&vec![JOINED.to_string()]),
            "run {run_id}"
        );
        for task in fold.tasks.values() {
            if &task.run_id == run_id && task.task_key == TOTALS {
                *planned
                    .entry(task.partition_key.clone().expect("aggregate partition"))
                    .or_default() += 1;
            }
        }
        assert_eq!(h.api_run(run_id).await["state"], "SUCCEEDED");
    }
    assert_eq!(
        planned.keys().cloned().collect::<BTreeSet<_>>(),
        expected_partition_keys()
    );
    assert!(planned.values().all(|count| *count == 1), "{planned:?}");

    let aggregate_keys: BTreeSet<_> = h
        .delivered()
        .into_iter()
        .filter(|envelope| envelope.task_key == TOTALS)
        .map(|envelope| {
            envelope
                .partition_key
                .expect("aggregate envelope partition")
        })
        .collect();
    assert_eq!(aggregate_keys, expected_partition_keys());
}

/// One run selecting the three partitions plans three aggregate tasks, one
/// per key, under a single join.
///
/// The run API exposes no partition-set selector, so the harness submits the
/// set through the only multi-valued partition input the request accepts.
#[tokio::test]
#[ignore = "G0 known gap G0-PARTITION-SET: a manual run carries at most one partition key"]
async fn g0_b_one_run_selects_the_partition_set() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let partitions: Vec<Value> = REGIONS
        .iter()
        .map(|region| json!({"key": PARTITION_DIMENSION, "value": region}))
        .collect();
    let (status, body) = h
        .trigger(json!({
            "selection": [TOTALS],
            "includeUpstream": true,
            "includeDownstream": false,
            "partitions": partitions,
            "runKey": "g0-b-partition-set",
            "labels": {},
        }))
        .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "observed: one run cannot select a partition set: {body}"
    );
    let run_id = body["runId"].as_str().expect("run id");
    let fold = h.fold().await;
    let aggregate_keys: Vec<_> = fold
        .tasks
        .values()
        .filter(|task| task.run_id == run_id && task.asset_key.as_deref() == Some(TOTALS))
        .map(|task| task.partition_key.clone())
        .collect();
    assert_eq!(aggregate_keys.len(), REGIONS.len(), "{aggregate_keys:?}");
    assert_eq!(
        aggregate_keys
            .into_iter()
            .flatten()
            .collect::<BTreeSet<_>>(),
        expected_partition_keys()
    );
}

/// Unpartitioned upstream assets are planned, dispatched and recorded without
/// a partition key when a downstream partition is selected.
#[tokio::test]
#[ignore = "G0 known gap G0-UPSTREAM-PARTITION-STAMP: the selected partition key is stamped on unpartitioned upstream tasks"]
async fn g0_b_unpartitioned_upstreams_carry_no_partition_key() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let run_id = h.trigger_region_run("east", "g0-b-stamp-east").await;
    h.drive().await;

    let fold = h.fold().await;
    let stamped: BTreeMap<_, _> = fold
        .tasks
        .values()
        .filter(|task| task.run_id == run_id && task.task_key != TOTALS)
        .map(|task| (task.task_key.clone(), task.partition_key.clone()))
        .collect();
    let envelope_keys: BTreeMap<_, _> = h
        .delivered()
        .into_iter()
        .filter(|envelope| envelope.task_key != TOTALS)
        .map(|envelope| (envelope.task_key, envelope.partition_key))
        .collect();
    let partition_rows: BTreeSet<_> = fold
        .partition_status
        .keys()
        .filter(|(asset_key, _)| asset_key != TOTALS)
        .cloned()
        .collect();
    assert!(
        stamped.values().all(Option::is_none)
            && envelope_keys.values().all(Option::is_none)
            && partition_rows.is_empty(),
        "observed: planned upstream keys {stamped:?}; envelope keys {envelope_keys:?}; \
         partition-status rows for unpartitioned assets {partition_rows:?}"
    );
}

// ============================================================================
// (c) Failure propagation
// ============================================================================

/// A terminally failing source leaves the join and the aggregate not run.
/// Current contract: the failed source is FAILED, its dependents SKIPPED,
/// the other source SUCCEEDED, and the run FAILED.
#[tokio::test]
async fn g0_c_failing_source_leaves_downstream_not_run() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let run_id = h.trigger_region_run("east", "g0-c-east").await;
    h.script(SRC_A, 1, Behavior::FailTerminal);
    h.drive().await;
    // Anti-entropy must not resurrect skipped work.
    let sweep = h.sweeper_activation().await;
    assert_eq!(sweep["repairs_created"], 0, "sweeper: {sweep}");
    h.drive().await;

    let dispatched = dispatched_keys(&h.delivered());
    assert_eq!(
        dispatched,
        keys(&[SRC_A, SRC_B]),
        "only the sources may run"
    );

    let run = h.api_run(&run_id).await;
    assert_eq!(run["state"], "FAILED", "run: {run}");
    assert_eq!(api_task(&run, SRC_A)["state"], "FAILED");
    assert_eq!(api_task(&run, SRC_B)["state"], "SUCCEEDED");
    assert_eq!(api_task(&run, JOINED)["state"], "SKIPPED");
    assert_eq!(api_task(&run, TOTALS)["state"], "SKIPPED");
}

// ============================================================================
// (d) Retry ownership
// ============================================================================

/// One injected retryable failure is retried exactly once and the run
/// succeeds. Records which code decides: the accepted plan carries no Rivers
/// retry profile and the workspace is not worker-pull, so the legacy fold
/// policy schedules the retry and the sweeper's anti-entropy pass creates the
/// next attempt once the durable deadline passes.
#[tokio::test]
async fn g0_d_one_injected_failure_is_retried_exactly_once() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let run_id = h.trigger_region_run("east", "g0-d-east").await;
    h.script(SRC_B, 1, Behavior::FailRetryable);

    assert_eq!(
        dispatched_keys(&h.dispatch_pass().await),
        keys(&[SRC_A, SRC_B])
    );
    assert_eq!(h.deliver().await, 2);
    let failure_acknowledged_at = Utc::now();

    let (manifest, fold) = MicroCompactor::new(h.storage.clone())
        .load_state()
        .await
        .expect("load state");
    let src_b = &fold.tasks[&(run_id.clone(), SRC_B.to_string())];
    assert_eq!(src_b.state, TaskState::RetryWait);
    assert_eq!(src_b.attempt, 1);
    let deadline = src_b.retry_not_before.expect("durable retry deadline");
    println!(
        "observed: src_b RETRY_WAIT attempt 1, retry deadline {} ms after the failure \
         callback was acknowledged",
        (deadline - failure_acknowledged_at).num_milliseconds()
    );

    // Retry ownership evidence.
    let run_row = &fold.runs[&run_id];
    assert!(!manifest.uses_worker_pull(), "push workspace");
    assert!(
        !run_row.labels.contains_key(RETRY_POLICY_LABEL),
        "accepted plan binds no Rivers retry profile: {:?}",
        run_row.labels
    );
    let plan = load_accepted_run_plan(
        &h.storage,
        &run_id,
        &run_row.plan_id,
        &run_row.labels[ACCEPTED_PLAN_SHA256_LABEL],
    )
    .await
    .expect("accepted plan");
    assert_eq!(plan.version, 1, "legacy accepted-plan descriptor");

    // Nothing retries early: neither the dispatcher nor the sweeper.
    assert!(h.dispatch_pass().await.is_empty());
    let early = h.sweeper_activation().await;
    assert_eq!(
        early["repairs_created"], 0,
        "sweeper before deadline: {early}"
    );
    assert!(h.dispatch_pass().await.is_empty());

    let wait = (deadline - Utc::now()).to_std().unwrap_or_default();
    assert!(
        wait <= std::time::Duration::from_secs(31),
        "deadline {deadline}"
    );
    tokio::time::sleep(wait + std::time::Duration::from_millis(1500)).await;
    let due = h.sweeper_activation().await;
    assert_eq!(due["repairs_created"], 1, "sweeper after deadline: {due}");
    let retried = h.dispatch_pass().await;
    assert_eq!(retried.len(), 1);
    assert_eq!(retried[0].task_key, SRC_B);
    assert_eq!(retried[0].attempt, 2);
    h.deliver().await;
    h.drive().await;

    let attempts: Vec<_> = h
        .delivered()
        .into_iter()
        .map(|envelope| (envelope.task_key, envelope.attempt))
        .collect();
    let mut expected = vec![
        (SRC_A.to_string(), 1),
        (SRC_B.to_string(), 1),
        (SRC_B.to_string(), 2),
        (JOINED.to_string(), 1),
        (TOTALS.to_string(), 1),
    ];
    let mut observed = attempts;
    expected.sort();
    observed.sort();
    assert_eq!(observed, expected, "exactly one retry");
    assert_dispatch_order(&h.trace(), &run_id, &expected_graph());

    let run = h.api_run(&run_id).await;
    assert_eq!(run["state"], "SUCCEEDED", "run: {run}");
    let src_b = api_task(&run, SRC_B);
    assert_eq!(src_b["attempt"], 2);
    assert_eq!(src_b["retryAttribution"]["retries"], 1, "{src_b}");
}

// ============================================================================
// (e) Publication requirement
// ============================================================================

/// A task that reports success without a publication cannot complete the
/// run: its required output never becomes visible and the run never reads
/// SUCCEEDED.
#[tokio::test]
async fn g0_e_missing_publication_cannot_complete_run() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let run_id = h.trigger_region_run("east", "g0-e-missing").await;
    h.script(TOTALS, 1, Behavior::SucceedWithoutPublication);
    h.drive().await;

    let run = h.api_run(&run_id).await;
    assert_ne!(run["state"], "SUCCEEDED", "run: {run}");
    let totals = api_task(&run, TOTALS);
    assert_ne!(totals["outputVisibilityState"], "VISIBLE", "{totals}");
    println!(
        "observed: run {} task {} visibility {}",
        run["state"], totals["state"], totals["outputVisibilityState"]
    );
}

/// A forged publication claim is rejected by owner verification and cannot
/// complete the run.
#[tokio::test]
async fn g0_e_forged_publication_cannot_complete_run() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let run_id = h.trigger_region_run("east", "g0-e-forged").await;
    h.script(TOTALS, 1, Behavior::SucceedWithForgedPublication);
    h.drive().await;

    let run = h.api_run(&run_id).await;
    assert_ne!(run["state"], "SUCCEEDED", "run: {run}");
    let totals = api_task(&run, TOTALS);
    assert_eq!(totals["outputVisibilityState"], "FAILED", "{totals}");
    assert!(
        totals["publishError"]
            .as_str()
            .is_some_and(|error| error.contains("checksum")),
        "{totals}"
    );
    println!(
        "observed: run {} task {} visibility {} error {}",
        run["state"], totals["state"], totals["outputVisibilityState"], totals["publishError"]
    );
}

/// Unverified upstream output cannot advance the workflow: the join must not
/// dispatch while a source's required output is missing or failed
/// verification.
#[tokio::test]
#[ignore = "G0 known gap G0-PUB-GATE: downstream dispatches on unverified upstream output"]
async fn g0_e_unverified_upstream_output_does_not_release_downstream() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let run_id = h.trigger_region_run("east", "g0-e-gate").await;
    h.script(SRC_A, 1, Behavior::SucceedWithForgedPublication);
    h.script(SRC_B, 1, Behavior::SucceedWithoutPublication);
    h.drive().await;

    let run = h.api_run(&run_id).await;
    let dispatched = dispatched_keys(&h.delivered());
    assert_eq!(
        dispatched,
        keys(&[SRC_A, SRC_B]),
        "observed: dispatched {dispatched:?} with src_a visibility {} and src_b visibility {}; run {}",
        api_task(&run, SRC_A)["outputVisibilityState"],
        api_task(&run, SRC_B)["outputVisibilityState"],
        run["state"],
    );
}

// ============================================================================
// (f) Automation entry points
// ============================================================================

/// Manual run over the same asset selection the schedule targets.
async fn manual_graph_for_all_assets(h: &Harness) -> BTreeMap<String, Vec<String>> {
    let (status, body) = h
        .trigger(json!({
            "selection": ALL_ASSETS,
            "includeUpstream": false,
            "includeDownstream": false,
            "partitions": [],
            "runKey": "g0-f-manual-all",
            "labels": {},
        }))
        .await;
    assert_eq!(status, StatusCode::CREATED, "manual run: {body}");
    let run_id = body["runId"].as_str().expect("run id").to_string();
    let graph = run_graph(&h.fold().await, &run_id);
    assert_eq!(graph, expected_graph(), "manual planning baseline");
    graph
}

/// Runs automation activations until the first schedule tick becomes a run,
/// and returns that run.
///
/// A newly deployed schedule drains its catch-up window one tick per
/// activation, oldest first, so activations stop at the first created run.
async fn scheduled_run(h: &Harness) -> String {
    let before: BTreeSet<_> = h.fold().await.runs.keys().cloned().collect();
    for _ in 0..3 {
        h.automation_activation().await;
        let created = runs_since(&h.fold().await, &before);
        if !created.is_empty() {
            assert_eq!(created.len(), 1, "one scheduled run: {created:?}");
            return created.into_iter().next().expect("scheduled run");
        }
    }
    panic!("no schedule tick became a run within three automation activations");
}

/// A schedule tick plans the same dependency graph as the manual path.
#[tokio::test]
#[ignore = "G0 known gap G0-AUTO-DEPS: automation-planned runs have no dependency edges"]
async fn g0_f_schedule_tick_plans_the_manual_dependency_graph() {
    let h = Harness::new();
    h.deploy(Definition::A, true).await;
    let manual = manual_graph_for_all_assets(&h).await;
    let run_id = scheduled_run(&h).await;
    let scheduled = run_graph(&h.fold().await, &run_id);
    let first_wave: BTreeSet<_> = h
        .dispatch_pass()
        .await
        .into_iter()
        .filter(|envelope| envelope.run_id == run_id)
        .map(|envelope| envelope.task_key)
        .collect();
    assert_eq!(
        scheduled, manual,
        "observed scheduled graph {scheduled:?}; first dispatch wave of the scheduled run {first_wave:?}"
    );
}

/// A schedule-created run is bound to an accepted plan over the deployed
/// manifest, so its workers receive the accepted execution declaration.
#[tokio::test]
#[ignore = "G0 known gap G0-AUTO-PLAN: automation-planned runs bind no accepted plan or manifest"]
async fn g0_f_schedule_tick_run_binds_an_accepted_plan() {
    let h = Harness::new();
    let manifest_id = h.deploy(Definition::A, true).await;
    let run_id = scheduled_run(&h).await;
    h.drive().await;

    let fold = h.fold().await;
    let labels = &fold.runs[&run_id].labels;
    let payload_manifests: BTreeSet<_> = h
        .delivered()
        .into_iter()
        .filter(|envelope| envelope.run_id == run_id)
        .map(|envelope| {
            envelope.payload["manifest"]["manifestId"]
                .as_str()
                .map(ToString::to_string)
        })
        .collect();
    assert!(
        labels.contains_key(ACCEPTED_PLAN_SHA256_LABEL)
            && payload_manifests == BTreeSet::from([Some(manifest_id.clone())]),
        "observed: run labels {labels:?}; dispatch payload manifests {payload_manifests:?}; deployed {manifest_id}"
    );
}

/// A backfill of the aggregate over the three partitions plans exactly three
/// aggregate tasks, one per selected key.
#[tokio::test]
#[ignore = "G0 known gap G0-BACKFILL-PARTITIONS: a multi-partition backfill chunk plans one task with no partition key"]
async fn g0_f_backfill_plans_one_aggregate_task_per_partition() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let before: BTreeSet<_> = h.fold().await.runs.keys().cloned().collect();
    let partitions: Vec<_> = REGIONS.iter().map(|region| partition_key(region)).collect();
    let (status, body) = h
        .request(
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/backfills"),
            Some(json!({
                "assetSelection": [TOTALS],
                "partitionSelector": {"type": "explicit", "partitions": partitions},
                "clientRequestId": "g0-f-backfill",
            })),
            &[],
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "create backfill: {body}");
    for _ in 0..4 {
        if h.automation_activation().await == 0 {
            break;
        }
    }

    let fold = h.fold().await;
    let created = runs_since(&fold, &before);
    let aggregate_tasks: Vec<_> = fold
        .tasks
        .values()
        .filter(|task| created.contains(&task.run_id) && task.task_key == TOTALS)
        .map(|task| (task.run_id.clone(), task.partition_key.clone()))
        .collect();
    let planned_keys: Vec<_> = aggregate_tasks
        .iter()
        .filter_map(|(_, key)| key.clone())
        .collect();
    assert!(
        aggregate_tasks.len() == REGIONS.len()
            && planned_keys.iter().cloned().collect::<BTreeSet<_>>() == expected_partition_keys(),
        "observed: {} backfill run(s), aggregate tasks (run, partition) {aggregate_tasks:?}",
        created.len()
    );
}

/// Multi-asset backfills are an unsupported shape; admission must refuse
/// them rather than drop assets or dependencies.
#[tokio::test]
async fn g0_f_unsupported_multi_asset_backfill_is_refused() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let (status, body) = h
        .request(
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/backfills"),
            Some(json!({
                "assetSelection": [JOINED, TOTALS],
                "partitionSelector": {"type": "explicit", "partitions": [partition_key("east")]},
                "clientRequestId": "g0-f-multi-asset",
            })),
            &[],
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(h.fold().await.backfills.is_empty());
}

// ============================================================================
// (g) Accepted-plan immutability
// ============================================================================

/// A run accepted under definition A still executes A after definition B is
/// deployed, through freshly constructed dispatcher activations.
#[tokio::test]
async fn g0_g_accepted_run_executes_definition_a_after_b_is_deployed() {
    let h = Harness::new();
    let manifest_a = h.deploy(Definition::A, false).await;
    let run_a = h.trigger_region_run("east", "g0-g-accepted-under-a").await;
    let manifest_b = h.deploy(Definition::B, false).await;
    assert_ne!(manifest_a, manifest_b);

    // Under A the join still waits for src_b, which B no longer requires.
    assert_eq!(
        dispatched_keys(&h.dispatch_pass().await),
        keys(&[SRC_A, SRC_B])
    );
    h.hold(SRC_B);
    h.deliver().await;
    assert!(
        h.dispatch_pass().await.is_empty(),
        "A's join waits for src_b"
    );
    h.release(SRC_B);
    h.drive().await;

    let fold = h.fold().await;
    assert_eq!(run_graph(&fold, &run_a), expected_graph());
    assert_dispatch_order(&h.trace(), &run_a, &expected_graph());
    for envelope in h.delivered() {
        assert_eq!(
            envelope.payload["manifest"]["manifestId"], manifest_a,
            "{} dispatched with {}",
            envelope.task_key, envelope.payload
        );
    }
    let totals = h
        .delivered()
        .into_iter()
        .find(|envelope| envelope.task_key == TOTALS)
        .expect("aggregate dispatched");
    assert_eq!(
        totals.payload["asset"]["code"]["entrypoint"],
        Definition::A.totals_entrypoint()
    );
    assert_eq!(h.api_run(&run_a).await["state"], "SUCCEEDED");

    // Definition B is live for new runs.
    let run_b = h.trigger_region_run("east", "g0-g-accepted-under-b").await;
    let graph_b = run_graph(&h.fold().await, &run_b);
    assert_eq!(graph_b.get(JOINED), Some(&vec![SRC_A.to_string()]));
}
