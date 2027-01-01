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
//! The harness composes the controllers itself. The packaged reconciler also sweeps
//! cancelled backfills for executing children and rechecks admissions under the append lock.
//! A deterministic in-process worker receives dispatch envelopes from the
//! queue seam, records the definition identity and code entry point named by
//! each envelope's payload into its Parquet output, and answers through the
//! API task callbacks. The cases state what the orchestration engine must
//! decide, not how it decides, so the same cases apply to the current engine
//! and to any replacement behind these surfaces.
//!
//! Ignored cases fall into three labelled groups:
//!
//! - `G0 known gap <id>`: established required behaviour the current engine
//!   does not meet;
//! - `G0 entry-point limitation <id>`: an entry point cannot express the
//!   representative workflow; the case states the required behaviour;
//! - `G0 proposed requirement <id> (owner decision pending)`: behaviour no
//!   current contract establishes, recorded for a contract decision.
//!
//! An adopted proposal becomes an ordinary case: `G0-PUB-GATE` (downstream
//! dispatch waits for owner-verified upstream output) was adopted by owner
//! decision on 2026-11-30 and runs by default.
//!
//! Run them with `--ignored` to reproduce the observations recorded in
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

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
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
    BackfillController, RunRequestProcessor, ScheduleController,
};
use arco_flow::orchestration::dependency_release::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;
use arco_flow::orchestration::dispatcher_service::{
    self, DispatcherServiceConfig, DispatcherServiceState,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, OutputVisibilityState, TaskDef, TriggerInfo,
};
use arco_flow::orchestration::flow_service::{
    append_events_and_compact, orchestration_ledger_freshness,
};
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

/// Deployed definition version. A is the representative workflow. B is a
/// later deployment that drops the `src_b -> joined` edge and gives every
/// asset a different code entry point, which the worker records.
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

    /// Code entry point the definition declares for an asset.
    fn entrypoint(self, asset_key: &str) -> String {
        let version = match self {
            Self::A => "v1",
            Self::B => "v2",
        };
        format!("{}_{version}", short_name(asset_key))
    }
}

fn short_name(asset_key: &str) -> &str {
    asset_key
        .strip_prefix(NAMESPACE)
        .and_then(|rest| rest.strip_prefix('.'))
        .unwrap_or(asset_key)
}

fn asset_entry(definition: Definition, name: &str, upstreams: &[&str], partitioned: bool) -> Value {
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
    let entrypoint = definition.entrypoint(name);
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
            asset_entry(definition, "src_a", &[], false),
            asset_entry(definition, "src_b", &[], false),
            asset_entry(definition, "joined", definition.joined_upstreams(), false),
            asset_entry(definition, "region_totals", &["joined"], true),
        ],
        "schedules": schedules,
        "deployedBy": "flow-g0",
        "metadata": {"purpose": "flow-engine-adoption-g0"},
    })
}

/// Expected dependency graph of the representative workflow: asset key to
/// sorted upstream asset keys.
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

/// One executed aggregate attempt per selected key, sorted.
fn expected_delivered_partitions() -> Vec<Option<String>> {
    expected_partition_keys().into_iter().map(Some).collect()
}

/// One planned aggregate task: its partition key, and the dependency graph
/// (by asset key) of the aggregate and everything upstream of it in its run.
type PlannedAggregate = (Option<String>, BTreeMap<String, Vec<String>>);

/// The representative workflow over its three partitions, independent of how
/// an engine splits the work into runs.
fn expected_shape() -> Vec<PlannedAggregate> {
    let mut shape: Vec<_> = REGIONS
        .iter()
        .map(|region| (Some(partition_key(region)), expected_graph()))
        .collect();
    shape.sort();
    shape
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

/// Definition identity and code entry point the worker executed for one
/// attempt, taken from the attempt's dispatch payload.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Execution {
    run_id: String,
    task_key: String,
    partition_key: Option<String>,
    manifest_id: Option<String>,
    entrypoint: Option<String>,
}

/// One handoff of an attempt to the worker queue, timed by the harness clock
/// at the moment the engine handed it over.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Handoff {
    run_id: String,
    task_key: String,
    attempt: u32,
    at: DateTime<Utc>,
}

#[derive(Default)]
struct QueueState {
    queue_task_ids: BTreeSet<String>,
    pending: VecDeque<WorkerDispatchEnvelope>,
    delivered: Vec<WorkerDispatchEnvelope>,
    trace: Vec<TraceEvent>,
    executions: Vec<Execution>,
    handoffs: Vec<Handoff>,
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
        state.handoffs.push(Handoff {
            run_id: envelope.run_id.clone(),
            task_key: envelope.task_key.clone(),
            attempt: envelope.attempt,
            at: Utc::now(),
        });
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

/// The identity a dispatch payload names: the accepted manifest and the
/// asset's declared code entry point. Absent fields mean the payload carries
/// no accepted declaration.
fn payload_identity(payload: &Value) -> (Option<String>, Option<String>) {
    (
        payload["manifest"]["manifestId"]
            .as_str()
            .map(ToString::to_string),
        payload["asset"]["code"]["entrypoint"]
            .as_str()
            .map(ToString::to_string),
    )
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
        futures::executor::block_on(MicroCompactor::provision_workspace(&storage)).unwrap();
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

    async fn create_backfill(&self, assets: &[&str], request_id: &str) -> (StatusCode, Value) {
        let partitions: Vec<_> = REGIONS.iter().map(|region| partition_key(region)).collect();
        self.request(
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/backfills"),
            Some(json!({
                "assetSelection": assets,
                "partitionSelector": {"type": "explicit", "partitions": partitions},
                "clientRequestId": request_id,
            })),
            &[],
        )
        .await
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

    async fn run_states(&self, run_ids: &BTreeSet<String>) -> BTreeMap<String, String> {
        let mut states = BTreeMap::new();
        for run_id in run_ids {
            let run = self.api_run(run_id).await;
            states.insert(
                run_id.clone(),
                run["state"].as_str().unwrap_or_default().to_string(),
            );
        }
        states
    }

    async fn fold(&self) -> FoldState {
        MicroCompactor::new(self.storage.clone())
            .load_state()
            .await
            .expect("load orchestration state")
            .1
    }

    async fn run_ids(&self) -> BTreeSet<String> {
        self.fold().await.runs.keys().cloned().collect()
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

    /// Drives schedules, backfills and run requests against one snapshot using the
    /// shared manifest resolver. The reconciler binary tests cover the child-cancel
    /// sweep and the admission recheck, both outside this controller harness.
    async fn automation_activation(&self) -> usize {
        let compactor = MicroCompactor::new(self.storage.clone());
        let (manifest, fold) = compactor.load_state().await.expect("load state");
        let now = Utc::now();
        let mut events = Vec::new();
        let definitions: Vec<_> = fold.schedule_definitions.values().cloned().collect();
        let schedule_state: Vec<_> = fold.schedule_state.values().cloned().collect();
        events.extend(ScheduleController::new().reconcile(&definitions, &schedule_state, now));
        let freshness = orchestration_ledger_freshness(&self.storage, &manifest).await;
        for (id, row) in &fold.backfills {
            let backfills = HashMap::from([(id.clone(), row.clone())]);
            let resolver = arco_flow::orchestration::interim_manifest_planning::partition_resolver(
                &self.storage,
                &backfills,
            )
            .await
            .expect("partition resolver");
            events.extend(BackfillController::new(Arc::new(resolver)).reconcile(
                freshness,
                &backfills,
                &fold.backfill_chunks,
                &fold.runs,
            ));
        }
        events.extend(
            BackfillController::recover_missing_requests(&fold).expect("backfill request recovery"),
        );
        events.extend(
            RunRequestProcessor::new()
                .reconcile_accepted(&self.storage, &fold)
                .await
                .expect("plan automation requests"),
        );
        let emitted = events.len();
        if emitted > 0 {
            append_events_and_compact(&LedgerWriter::new(self.storage.clone()), None, events)
                .await
                .expect("append automation events");
        }
        emitted
    }

    /// Alternates automation activations with dispatch and delivery until the
    /// automation controllers emit nothing. Used for backfills only: a
    /// schedule would keep draining its catch-up window.
    async fn run_automation(&self) {
        for _ in 0..32 {
            let emitted = self.automation_activation().await;
            self.drive().await;
            if emitted == 0 {
                return;
            }
        }
        panic!("automation did not quiesce within 32 activations");
    }

    /// Runs automation activations until the first schedule tick becomes one
    /// or more runs, and returns those runs.
    ///
    /// A newly deployed schedule drains its catch-up window one tick per
    /// activation, oldest first, so activations stop at the first created run.
    async fn scheduled_runs(&self) -> BTreeSet<String> {
        let before = self.run_ids().await;
        for _ in 0..3 {
            self.automation_activation().await;
            let created = runs_since(&self.fold().await, &before);
            if !created.is_empty() {
                return created;
            }
        }
        panic!("no schedule tick became a run within three automation activations");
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

    async fn start(&self, envelope: &WorkerDispatchEnvelope) {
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
    }

    async fn execute(
        &self,
        envelope: &WorkerDispatchEnvelope,
        behavior: Behavior,
    ) -> (TaskCompletedRequest, Value) {
        self.start(envelope).await;
        // The worker executes the entry point its payload names, under the
        // definition identity its payload names, and records both.
        let (manifest_id, entrypoint) = payload_identity(&envelope.payload);
        self.queue
            .state
            .lock()
            .expect("queue lock")
            .executions
            .push(Execution {
                run_id: envelope.run_id.clone(),
                task_key: envelope.task_key.clone(),
                partition_key: envelope.partition_key.clone(),
                manifest_id,
                entrypoint,
            });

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
        let answer = self.complete(envelope, &completed).await;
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
        (completed, answer)
    }

    /// Sends one completion report and returns the accepted answer.
    async fn complete(
        &self,
        envelope: &WorkerDispatchEnvelope,
        completed: &TaskCompletedRequest,
    ) -> Value {
        let (status, body) = self.report(envelope, completed).await;
        assert_eq!(status, StatusCode::OK, "completed callback: {body}");
        body
    }

    /// Sends one completion report.
    async fn report(
        &self,
        envelope: &WorkerDispatchEnvelope,
        completed: &TaskCompletedRequest,
    ) -> (StatusCode, Value) {
        self.request(
            Method::POST,
            &format!("/api/v1/tasks/{}/completed", envelope.task_id),
            Some(serde_json::to_value(completed).expect("completed json")),
            &[("Authorization", format!("Bearer {}", envelope.task_token))],
        )
        .await
    }

    /// Starts a run of the representative workflow and returns the envelope
    /// that the worker received for `task_key`.
    async fn dispatched(&self, run_key: &str, task_key: &str) -> WorkerDispatchEnvelope {
        self.deploy(Definition::A, false).await;
        self.trigger_region_run("east", run_key).await;
        self.dispatch_pass()
            .await
            .into_iter()
            .find(|envelope| envelope.task_key == task_key)
            .expect("the task was dispatched")
    }

    /// The task's state and output visibility, read from a fresh fold.
    async fn recorded(
        &self,
        envelope: &WorkerDispatchEnvelope,
    ) -> (TaskState, Option<OutputVisibilityState>) {
        let fold = self.fold().await;
        let row = &fold.tasks[&(envelope.run_id.clone(), envelope.task_key.clone())];
        (row.state, row.output_visibility_state)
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

    fn executions(&self, run_id: &str, task_key: &str) -> Vec<Execution> {
        self.queue
            .state
            .lock()
            .expect("queue lock")
            .executions
            .iter()
            .filter(|execution| execution.run_id == run_id && execution.task_key == task_key)
            .cloned()
            .collect()
    }

    /// Partition keys of the aggregate attempts the worker executed for
    /// `run_ids`, from the worker's execution log, sorted.
    fn executed_aggregate_partitions(
        &self,
        fold: &FoldState,
        run_ids: &BTreeSet<String>,
    ) -> Vec<Option<String>> {
        let mut partitions: Vec<_> = self
            .queue
            .state
            .lock()
            .expect("queue lock")
            .executions
            .iter()
            .filter(|execution| {
                run_ids.contains(&execution.run_id)
                    && asset_of(fold, &execution.run_id, &execution.task_key) == TOTALS
            })
            .map(|execution| execution.partition_key.clone())
            .collect();
        partitions.sort();
        partitions
    }

    /// Every recorded action that created or delivered one attempt, with its
    /// authoritative time where one exists:
    ///
    /// - the queue handoff, timed by the harness clock when the engine handed
    ///   the attempt to the worker queue;
    /// - the engine's ledger facts for the attempt (`DispatchRequested`,
    ///   `DispatchEnqueued`), timed by their server-minted event-id ULID.
    ///   A fact whose id is not a ULID has no authoritative time.
    async fn attempt_actions(&self, run_id: &str, task_key: &str, attempt: u32) -> Vec<Action> {
        let mut actions: Vec<_> = self
            .queue
            .state
            .lock()
            .expect("queue lock")
            .handoffs
            .iter()
            .filter(|handoff| {
                handoff.run_id == run_id
                    && handoff.task_key == task_key
                    && handoff.attempt == attempt
            })
            .enumerate()
            .map(|(index, handoff)| Action {
                what: format!("queue handoff #{index}"),
                at: Some(handoff.at),
            })
            .collect();
        let paths = self
            .storage
            .list("ledger/orchestration")
            .await
            .expect("list orchestration ledger");
        for path in paths {
            let bytes = self
                .storage
                .get_raw(path.as_str())
                .await
                .expect("read ledger event");
            let event: OrchestrationEvent =
                serde_json::from_slice(&bytes).expect("ledger event json");
            let what = match &event.data {
                OrchestrationEventData::DispatchRequested {
                    run_id: r,
                    task_key: t,
                    attempt: a,
                    ..
                } if r == run_id && t == task_key && *a == attempt => "DispatchRequested",
                OrchestrationEventData::DispatchEnqueued {
                    run_id: Some(r),
                    task_key: Some(t),
                    attempt: Some(a),
                    ..
                } if r == run_id && t == task_key && *a == attempt => "DispatchEnqueued",
                _ => continue,
            };
            actions.push(Action {
                what: format!("{what} {}", event.event_id),
                at: ulid_time(&event.event_id),
            });
        }
        actions
    }

    /// Closes one activation window: the actions for the attempt that first
    /// became visible since the previous snapshot are attributed to it. The
    /// attribution uses the harness's before/after observation, never the
    /// actions' own times, so an action with no reliable time still lands in
    /// the window that produced it.
    async fn close_window(
        &self,
        name: &str,
        start: DateTime<Utc>,
        attempt: (&str, &str, u32),
        seen: &mut Vec<Action>,
    ) -> ActivationWindow {
        let end = Utc::now();
        let (run_id, task_key, attempt) = attempt;
        let current = self.attempt_actions(run_id, task_key, attempt).await;
        let actions = current
            .iter()
            .filter(|action| !seen.iter().any(|known| known.what == action.what))
            .cloned()
            .collect();
        *seen = current;
        ActivationWindow {
            name: name.to_string(),
            start,
            end,
            actions,
        }
    }

    /// Reads back the verified output the worker published for a task, and
    /// returns the definition identity and entry point recorded in it.
    async fn published_identity(
        &self,
        run_id: &str,
        task_key: &str,
    ) -> (Option<String>, Option<String>) {
        let run = self.api_run(run_id).await;
        assert_eq!(
            api_task(&run, task_key)["outputVisibilityState"],
            "VISIBLE",
            "{task_key} output must be owner-verified before it is read"
        );
        let fold = self.fold().await;
        let publication = fold.tasks[&(run_id.to_string(), task_key.to_string())]
            .publication
            .clone()
            .expect("verified publication descriptor");
        let bytes = self
            .storage
            .get_raw(&publication.object_path)
            .await
            .expect("read published output");
        assert_eq!(
            hex::encode(Sha256::digest(&bytes)),
            publication.checksum_sha256
        );
        let batch = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("parquet reader")
            .build()
            .expect("record batch reader")
            .next()
            .expect("one record batch")
            .expect("record batch");
        let column = |name: &str| {
            let values = batch
                .column_by_name(name)
                .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                .unwrap_or_else(|| panic!("{name} column"));
            (!values.is_null(0)).then(|| values.value(0).to_string())
        };
        (column("manifest_id"), column("entrypoint"))
    }
}

/// An engine action with its authoritative time, if it has one.
#[derive(Debug, Clone)]
struct Action {
    what: String,
    at: Option<DateTime<Utc>>,
}

/// Server-minted time embedded in a ULID event id.
fn ulid_time(event_id: &str) -> Option<DateTime<Utc>> {
    let ulid = ulid::Ulid::from_string(event_id).ok()?;
    DateTime::<Utc>::from_timestamp_millis(i64::try_from(ulid.timestamp_ms()).ok()?)
}

/// One harness activation and the retry actions attributed to it.
#[derive(Debug, Clone)]
struct ActivationWindow {
    name: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    actions: Vec<Action>,
}

/// Retry-timing verdict for one activation window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    /// An action in the window is reliably timed before the deadline.
    Early,
    /// No action is reliably early, but some action has no reliable time.
    Inconclusive,
    /// Every action in the window is reliably timed at or after the deadline.
    OnTime,
    /// No retry action appeared while the window ran.
    NoRetryAction,
}

/// Verdict for one window. EARLY wins over everything; any action without a
/// reliable time makes the window INCONCLUSIVE, whatever the other actions
/// show.
fn window_verdict(window: &ActivationWindow, deadline: DateTime<Utc>) -> Verdict {
    let actions = &window.actions;
    if actions
        .iter()
        .any(|action| action.at.is_some_and(|at| at < deadline))
    {
        Verdict::Early
    } else if actions.iter().any(|action| action.at.is_none()) {
        Verdict::Inconclusive
    } else if actions.is_empty() {
        Verdict::NoRetryAction
    } else {
        Verdict::OnTime
    }
}

/// Retry-timing outcome across all activation windows of one run.
#[derive(Debug)]
struct RetryTiming {
    verdicts: Vec<(String, Verdict, Vec<String>)>,
}

impl RetryTiming {
    fn classify(windows: &[ActivationWindow], deadline: DateTime<Utc>) -> Self {
        let verdicts = windows
            .iter()
            .map(|window| {
                (
                    format!(
                        "{} [{} .. {}]",
                        window.name,
                        window.start.format("%H:%M:%S%.3f"),
                        window.end.format("%H:%M:%S%.3f")
                    ),
                    window_verdict(window, deadline),
                    window
                        .actions
                        .iter()
                        .map(|action| action.what.clone())
                        .collect(),
                )
            })
            .collect();
        Self { verdicts }
    }

    fn any(&self, verdict: Verdict) -> bool {
        self.verdicts.iter().any(|(_, found, _)| *found == verdict)
    }

    /// INCONCLUSIVE is never proof that nothing was early. The case passes
    /// only when no window is EARLY and at least one window shows the retry
    /// definitively on time. A NO-RETRY-ACTION window is definitive, but it
    /// does not show that the retry happened.
    fn passes(&self) -> bool {
        !self.any(Verdict::Early) && self.any(Verdict::OnTime)
    }

    /// Whether the run proves the requirement for every window.
    fn conclusive(&self) -> bool {
        !self.any(Verdict::Inconclusive)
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

/// The worker's output: one row recording what it executed.
fn output_parquet(envelope: &WorkerDispatchEnvelope) -> Vec<u8> {
    let (manifest_id, entrypoint) = payload_identity(&envelope.payload);
    let schema = Arc::new(Schema::new(vec![
        Field::new("task_key", DataType::Utf8, false),
        Field::new("partition_key", DataType::Utf8, true),
        Field::new("attempt", DataType::Int64, false),
        Field::new("manifest_id", DataType::Utf8, true),
        Field::new("entrypoint", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![envelope.task_key.as_str()])),
            Arc::new(StringArray::from(vec![envelope.partition_key.as_deref()])),
            Arc::new(Int64Array::from(vec![i64::from(envelope.attempt)])),
            Arc::new(StringArray::from(vec![manifest_id.as_deref()])),
            Arc::new(StringArray::from(vec![entrypoint.as_deref()])),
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

/// Asset key a run's task materializes; the task key when none is recorded.
fn asset_of(fold: &FoldState, run_id: &str, task_key: &str) -> String {
    fold.tasks
        .get(&(run_id.to_string(), task_key.to_string()))
        .and_then(|task| task.asset_key.clone())
        .unwrap_or_else(|| task_key.to_string())
}

/// A run's dependency graph by asset key.
fn asset_graph(fold: &FoldState, run_id: &str) -> BTreeMap<String, Vec<String>> {
    run_graph(fold, run_id)
        .into_iter()
        .map(|(task_key, upstreams)| {
            let mut upstream_assets: Vec<_> = upstreams
                .iter()
                .map(|upstream| asset_of(fold, run_id, upstream))
                .collect();
            upstream_assets.sort();
            (asset_of(fold, run_id, &task_key), upstream_assets)
        })
        .collect()
}

/// Every aggregate task planned across `run_ids`, with its partition key and
/// the asset graph of the aggregate and its upstream closure in its run.
fn workflow_shape(fold: &FoldState, run_ids: &BTreeSet<String>) -> Vec<PlannedAggregate> {
    let mut shape = Vec::new();
    for run_id in run_ids {
        let graph = run_graph(fold, run_id);
        for task in fold
            .tasks
            .values()
            .filter(|task| &task.run_id == run_id && task.asset_key.as_deref() == Some(TOTALS))
        {
            let mut closure = BTreeMap::new();
            let mut visited = BTreeSet::new();
            let mut pending = vec![task.task_key.clone()];
            while let Some(current) = pending.pop() {
                if !visited.insert(current.clone()) {
                    continue;
                }
                let upstreams = graph.get(&current).cloned().unwrap_or_default();
                let mut upstream_assets: Vec<_> = upstreams
                    .iter()
                    .map(|upstream| asset_of(fold, run_id, upstream))
                    .collect();
                upstream_assets.sort();
                closure.insert(asset_of(fold, run_id, &current), upstream_assets);
                pending.extend(upstreams);
            }
            shape.push((task.partition_key.clone(), closure));
        }
    }
    shape.sort();
    shape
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

/// Dispatches of `run_id` that reached the queue before every upstream the
/// representative graph requires had a successful completion acknowledged.
fn dispatch_order_violations(trace: &[TraceEvent], fold: &FoldState, run_id: &str) -> Vec<String> {
    let required = expected_graph();
    let mut violations = Vec::new();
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
        let asset = asset_of(fold, run_id, task_key);
        for upstream in required.get(&asset).map_or(&[][..], Vec::as_slice) {
            let upstream_succeeded = trace[..seq].iter().any(|earlier| {
                matches!(
                    earlier,
                    TraceEvent::Completed { run_id: r, task_key: t, succeeded: true }
                        if r == run_id && asset_of(fold, run_id, t) == *upstream
                )
            });
            if !upstream_succeeded {
                violations.push(format!(
                    "{asset} dispatched (trace #{seq}) before {upstream} succeeded"
                ));
            }
        }
    }
    violations
}

async fn assert_dispatch_order(h: &Harness, run_id: &str) {
    let trace = h.trace();
    let violations = dispatch_order_violations(&trace, &h.fold().await, run_id);
    assert!(violations.is_empty(), "{violations:?}; trace: {trace:#?}");
}

fn runs_since(fold: &FoldState, before: &BTreeSet<String>) -> BTreeSet<String> {
    fold.runs
        .keys()
        .filter(|run_id| !before.contains(*run_id))
        .cloned()
        .collect()
}

/// Manual partitioned baseline: one manual run per region, each planning the
/// aggregate with its upstreams. Checks that the manual path plans the
/// representative shape and returns the runs.
async fn manual_partitioned_baseline(h: &Harness, label: &str) -> BTreeSet<String> {
    let mut runs = BTreeSet::new();
    for region in REGIONS {
        runs.insert(
            h.trigger_region_run(region, &format!("{label}-{region}"))
                .await,
        );
    }
    assert_eq!(
        workflow_shape(&h.fold().await, &runs),
        expected_shape(),
        "manual partitioned baseline"
    );
    runs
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
    assert_eq!(asset_graph(&fold, &run_id), expected_graph());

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

    assert_dispatch_order(&h, &run_id).await;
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
    let runs = manual_partitioned_baseline(&h, "g0-b").await;
    h.drive().await;

    assert_eq!(workflow_shape(&h.fold().await, &runs), expected_shape());
    for state in h.run_states(&runs).await.values() {
        assert_eq!(state, "SUCCEEDED");
    }
    let mut aggregate_keys: Vec<_> = h
        .delivered()
        .into_iter()
        .filter(|envelope| envelope.task_key == TOTALS)
        .map(|envelope| {
            envelope
                .partition_key
                .expect("aggregate envelope partition")
        })
        .collect();
    aggregate_keys.sort();
    assert_eq!(
        aggregate_keys,
        expected_partition_keys().into_iter().collect::<Vec<_>>()
    );
}

/// Proposed: one run selecting the three partitions plans three aggregate
/// tasks, one per key, under a single join. The established requirement
/// (three partitions, one task each) is met by per-partition runs; no
/// current contract requires a single run.
///
/// The run API exposes no partition-set selector. The request below is only
/// today's probe: it submits the set through the one multi-valued partition
/// input the request schema accepts. If the requirement is adopted, replace
/// the probe with the set selector that gets defined.
#[tokio::test]
#[ignore = "G0 proposed requirement G0-PROPOSED-PARTITION-SET (owner decision pending): one run cannot select a partition set (request encoding is a probe)"]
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
    let run_id = body["runId"].as_str().expect("run id").to_string();
    assert_eq!(
        workflow_shape(&h.fold().await, &BTreeSet::from([run_id])),
        expected_shape()
    );
}

/// Unpartitioned upstream assets are planned, dispatched and recorded without
/// the downstream partition key. Adopted by owner decision as
/// `G0-PROPOSED-UPSTREAM-PARTITION`: a selected partition key reaches only
/// partitioned assets that accept it.
#[tokio::test]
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
    // Every upstream is planned and delivered, each without a key.
    let expected: BTreeMap<String, Option<String>> = [SRC_A, SRC_B, JOINED]
        .into_iter()
        .map(|task| (task.to_string(), None))
        .collect();
    // The partitioned aggregate keeps the selected key.
    let aggregate = fold
        .tasks
        .values()
        .find(|task| task.run_id == run_id && task.task_key == TOTALS)
        .and_then(|task| task.partition_key.clone());
    assert!(
        stamped == expected
            && envelope_keys == expected
            && partition_rows.is_empty()
            && aggregate == Some(partition_key("east")),
        "observed: planned upstream keys {stamped:?}; envelope keys {envelope_keys:?}; \
         partition-status rows for unpartitioned assets {partition_rows:?}; \
         aggregate key {aggregate:?}"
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
/// succeeds. Records which code decides on the current engine: the accepted
/// plan carries no Rivers retry profile and the workspace is not
/// worker-pull, so the legacy fold policy schedules the retry and the
/// sweeper's anti-entropy pass creates the next attempt once the durable
/// deadline passes. Update the ownership assertions when ownership moves.
///
/// "Not before the deadline" is judged from reliable action times: the
/// harness clock at the queue handoff of attempt 2, and the event-id times of
/// the engine's `DispatchRequested` and `DispatchEnqueued` facts for it.
/// Actions are attributed to activations by before/after snapshots. Any
/// EARLY window fails the case. A window holding an action with no reliable
/// time is INCONCLUSIVE and never counts as proof. The case passes only when
/// no window is EARLY and at least one window is definitively ON-TIME.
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
    assert!(
        deadline - failure_acknowledged_at <= chrono::Duration::seconds(31),
        "deadline {deadline}"
    );
    println!(
        "observed: src_b RETRY_WAIT attempt 1, retry deadline {} ms after the failure \
         callback was acknowledged",
        (deadline - failure_acknowledged_at).num_milliseconds()
    );

    // Retry ownership evidence for the current engine.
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

    // Nothing retries before the durable deadline. Retry actions are
    // attributed to the activation that produced them by before/after
    // snapshots, and judged by their reliable times (queue handoff and
    // server-minted ledger event ids), never by when a call returned.
    let attempt = (run_id.as_str(), SRC_B, 2);
    let mut seen = h.attempt_actions(&run_id, SRC_B, 2).await;
    let mut windows = Vec::new();
    if !seen.is_empty() {
        windows.push(ActivationWindow {
            name: "before the first activation".to_string(),
            start: failure_acknowledged_at,
            end: Utc::now(),
            actions: seen.clone(),
        });
    }
    let start = Utc::now();
    h.dispatch_pass().await;
    windows.push(
        h.close_window("early dispatch pass", start, attempt, &mut seen)
            .await,
    );
    let start = Utc::now();
    let early_sweep = h.sweeper_activation().await;
    windows.push(
        h.close_window("early sweeper activation", start, attempt, &mut seen)
            .await,
    );
    let start = Utc::now();
    h.dispatch_pass().await;
    windows.push(
        h.close_window("early re-dispatch pass", start, attempt, &mut seen)
            .await,
    );

    let wait = (deadline - Utc::now()).to_std().unwrap_or_default();
    tokio::time::sleep(wait + std::time::Duration::from_millis(1500)).await;
    let start = Utc::now();
    let due = h.sweeper_activation().await;
    windows.push(
        h.close_window(
            "sweeper activation after the deadline",
            start,
            attempt,
            &mut seen,
        )
        .await,
    );
    let repairs = early_sweep["repairs_created"].as_u64().expect("repairs")
        + due["repairs_created"].as_u64().expect("repairs");
    assert_eq!(
        repairs, 1,
        "one retry repair: early {early_sweep}, due {due}"
    );
    let start = Utc::now();
    h.drive().await;
    windows.push(
        h.close_window(
            "dispatch and delivery after the deadline",
            start,
            attempt,
            &mut seen,
        )
        .await,
    );

    let timing = RetryTiming::classify(&windows, deadline);
    println!(
        "observed: retry deadline {deadline}; windows {windows:?}; verdicts {:?}; result {}",
        timing.verdicts,
        if timing.conclusive() {
            "CONCLUSIVE"
        } else {
            "INCONCLUSIVE"
        }
    );
    assert!(
        timing.passes(),
        "retry timing not proven: verdicts {:?}; windows {windows:?}",
        timing.verdicts
    );
    assert!(
        seen.iter()
            .any(|action| action.what.starts_with("queue handoff") && action.at.is_some()),
        "attempt 2 reached the queue: {seen:?}"
    );

    let mut observed: Vec<_> = h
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
    expected.sort();
    observed.sort();
    assert_eq!(observed, expected, "exactly one retry");
    assert_dispatch_order(&h, &run_id).await;

    let run = h.api_run(&run_id).await;
    assert_eq!(run["state"], "SUCCEEDED", "run: {run}");
    let src_b = api_task(&run, SRC_B);
    assert_eq!(src_b["attempt"], 2);
    assert_eq!(src_b["retryAttribution"]["retries"], 1, "{src_b}");
}

/// Harness self-check for the retry-timing verdicts, which a correct engine
/// cannot exercise. Cases:
///
/// 1. timed early action in a straddling window: EARLY, fails;
/// 2. timed action exactly at the deadline: ON-TIME, passes;
/// 3. only an untimed action: INCONCLUSIVE, and no proof, so it fails;
/// 4. no actions: NO-RETRY-ACTION;
/// 5. (a) timed on-time action plus untimed action in one window:
///    INCONCLUSIVE;
/// 6. (b) untimed action in a wholly early window: INCONCLUSIVE;
/// 7. (c) timed early action plus untimed action: EARLY;
/// 8. an INCONCLUSIVE early window next to an ON-TIME window passes but is
///    not conclusive.
#[test]
fn harness_self_check_retry_action_classification() {
    let deadline = DateTime::<Utc>::from_timestamp_millis(1_800_000_000_000).expect("time");
    let ms = chrono::Duration::milliseconds;
    let timed = |at| Action {
        what: "DispatchRequested 01TIMED".to_string(),
        at: Some(at),
    };
    let untimed = || Action {
        what: "DispatchRequested not-a-ulid".to_string(),
        at: None,
    };
    let window = |start, end, actions: Vec<Action>| ActivationWindow {
        name: "activation".to_string(),
        start,
        end,
        actions,
    };
    let straddling = |actions| window(deadline - ms(10), deadline + ms(10), actions);
    let wholly_early = |actions| window(deadline - ms(20), deadline - ms(10), actions);
    let after = |actions| window(deadline + ms(10), deadline + ms(20), actions);

    // 1. Timed early action.
    let case = [straddling(vec![timed(deadline - ms(1))])];
    assert_eq!(window_verdict(&case[0], deadline), Verdict::Early);
    assert!(!RetryTiming::classify(&case, deadline).passes());

    // 2. Timed action exactly at the deadline.
    let case = [straddling(vec![timed(deadline)])];
    assert_eq!(window_verdict(&case[0], deadline), Verdict::OnTime);
    let timing = RetryTiming::classify(&case, deadline);
    assert!(timing.passes() && timing.conclusive());

    // 3. Only an untimed action: inconclusive is not proof.
    let case = [straddling(vec![untimed()])];
    assert_eq!(window_verdict(&case[0], deadline), Verdict::Inconclusive);
    let timing = RetryTiming::classify(&case, deadline);
    assert!(!timing.passes() && !timing.conclusive());

    // 4. No actions.
    let case = [straddling(Vec::new())];
    assert_eq!(window_verdict(&case[0], deadline), Verdict::NoRetryAction);
    assert!(!RetryTiming::classify(&case, deadline).passes());

    // 5. (a) Timed on-time plus untimed in the same window.
    let case = [straddling(vec![timed(deadline + ms(1)), untimed()])];
    assert_eq!(window_verdict(&case[0], deadline), Verdict::Inconclusive);
    assert!(!RetryTiming::classify(&case, deadline).passes());

    // 6. (b) Untimed action in a wholly early window.
    let case = [wholly_early(vec![untimed()])];
    assert_eq!(window_verdict(&case[0], deadline), Verdict::Inconclusive);
    assert!(!RetryTiming::classify(&case, deadline).passes());

    // 7. (c) Timed early plus untimed.
    let case = [straddling(vec![timed(deadline - ms(1)), untimed()])];
    assert_eq!(window_verdict(&case[0], deadline), Verdict::Early);
    assert!(!RetryTiming::classify(&case, deadline).passes());

    // 8. Inconclusive early window next to a definitive on-time window.
    let case = [
        wholly_early(vec![untimed()]),
        after(vec![timed(deadline + ms(15))]),
    ];
    let timing = RetryTiming::classify(&case, deadline);
    assert!(timing.passes(), "{timing:?}");
    assert!(!timing.conclusive(), "{timing:?}");
}

// ============================================================================
// (e) Publication requirement
// ============================================================================

/// A task that reports success without a publication cannot complete the
/// run: read after the workflow quiesces, its required output is not
/// visible and the run is not SUCCEEDED.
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

/// Cancellation stops computation but allows an already computed partition to publish.
#[tokio::test]
async fn g0_backfill_cancel_while_one_child_is_awaiting_publication() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let (status, body) = h
        .request(
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/backfills"),
            Some(json!({
                "assetSelection": [TOTALS], "partitionSelector": {"type": "explicit",
                    "partitions": REGIONS.map(partition_key)},
                "chunkSize": 1, "maxConcurrentRuns": 2, "clientRequestId": "cancel-children",
            })),
            &[],
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let id = body["backfillId"].as_str().unwrap();
    h.automation_activation().await;
    h.automation_activation().await;
    let envelopes = h.dispatch_pass().await;
    let [executing, publishing] = envelopes.as_slice() else {
        panic!(
            "expected two admitted partition runs, got {}",
            envelopes.len()
        );
    };
    h.start(executing).await;
    h.start(publishing).await;
    let (status, row) = h
        .request(
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/backfills/{id}/pause"),
            None,
            &[],
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{row}");
    assert_eq!(row["state"], "PAUSED");
    assert!(
        h.fold()
            .await
            .runs
            .values()
            .all(|run| !run.cancel_requested)
    );
    let mut output = h.publish(publishing, false).await;
    let publication = output.publication.take().unwrap();
    let completion_path = format!("/api/v1/tasks/{}/completed", publishing.task_id);
    let auth = [("Authorization", format!("Bearer {}", publishing.task_token))];
    let mut completion = json!({"attempt":publishing.attempt, "attemptId":publishing.attempt_id,
        "outcome":"SUCCEEDED", "workerId":"g0-worker", "output":output});
    let (status, body) = h
        .request(
            Method::POST,
            &completion_path,
            Some(completion.clone()),
            &auth,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let pending = h.api_run(&publishing.run_id).await;
    assert_eq!(pending["state"], "RUNNING");
    assert_eq!(api_task(&pending, TOTALS)["state"], "SUCCEEDED");

    let (status, row) = h
        .request(
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/backfills/{id}/cancel"),
            None,
            &[],
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{row}");
    assert_eq!(row["state"], "CANCELLED");
    let fold = h.fold().await;
    assert!(fold.runs[&executing.run_id].cancel_requested);
    assert!(!fold.runs[&publishing.run_id].cancel_requested);

    completion["output"]["publication"] = json!(publication);
    let (status, body) = h
        .request(Method::POST, &completion_path, Some(completion), &auth)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(h.api_run(&publishing.run_id).await["state"], "SUCCEEDED");
    assert_eq!(h.automation_activation().await, 0);
    let fold = h.fold().await;
    assert_eq!(
        fold.backfills[id].state,
        arco_flow::orchestration::events::BackfillState::Cancelled
    );
    assert_eq!(fold.backfills[id].completed_chunks, 1);
    assert_eq!(fold.backfill_chunks.len(), 2);
    assert_eq!(fold.runs.len(), 2);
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

/// Runs the representative workflow with one publication condition on
/// `g0.src_a` (`g0.src_b` publishes normally) and returns what reached the
/// worker and the run as read after the workflow quiesced.
async fn upstream_publication_probe(
    behavior: Behavior,
    run_key: &str,
) -> (BTreeSet<String>, Value) {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let run_id = h.trigger_region_run("east", run_key).await;
    h.script(SRC_A, 1, behavior);
    h.drive().await;
    (dispatched_keys(&h.delivered()), h.api_run(&run_id).await)
}

/// `G0-PUB-GATE` (adopted by owner decision): a forged upstream publication
/// fails owner verification. That failure propagates like an upstream
/// failure: downstream tasks are never dispatched and are skipped, and the
/// run fails.
#[tokio::test]
async fn g0_e_forged_upstream_publication_holds_downstream() {
    let (dispatched, run) =
        upstream_publication_probe(Behavior::SucceedWithForgedPublication, "g0-e-gate-forged")
            .await;
    assert_eq!(
        dispatched,
        keys(&[SRC_A, SRC_B]),
        "observed: dispatched {dispatched:?} with src_a visibility {} and src_b visibility {}; run {}",
        api_task(&run, SRC_A)["outputVisibilityState"],
        api_task(&run, SRC_B)["outputVisibilityState"],
        run["state"],
    );
    assert_eq!(
        api_task(&run, SRC_A)["outputVisibilityState"],
        "FAILED",
        "{run}"
    );
    assert_eq!(api_task(&run, SRC_A)["state"], "FAILED", "{run}");
    for downstream in [JOINED, TOTALS] {
        let task = api_task(&run, downstream);
        assert_eq!(task["state"], "SKIPPED", "{run}");
        assert!(
            task["errorMessage"]
                .as_str()
                .is_some_and(|reason| reason.starts_with("upstream_output_unverified")),
            "{task}"
        );
    }
    assert_eq!(run["state"], "FAILED", "{run}");
    println!(
        "observed: dispatched {dispatched:?}; joined {} ({}); run {}",
        api_task(&run, JOINED)["state"],
        api_task(&run, JOINED)["errorMessage"],
        run["state"]
    );
}

/// `G0-PUB-GATE` (adopted by owner decision): a missing upstream publication
/// stays pending, so downstream tasks wait and the run stays running. No
/// publication deadline exists yet.
#[tokio::test]
async fn g0_e_missing_upstream_publication_holds_downstream() {
    let (dispatched, run) =
        upstream_publication_probe(Behavior::SucceedWithoutPublication, "g0-e-gate-missing").await;
    assert_eq!(
        dispatched,
        keys(&[SRC_A, SRC_B]),
        "observed: dispatched {dispatched:?} with src_a visibility {} and src_b visibility {}; run {}",
        api_task(&run, SRC_A)["outputVisibilityState"],
        api_task(&run, SRC_B)["outputVisibilityState"],
        run["state"],
    );
    assert_eq!(
        api_task(&run, SRC_A)["outputVisibilityState"],
        "PENDING",
        "{run}"
    );
    assert_eq!(api_task(&run, JOINED)["state"], "PENDING", "{run}");
    assert_eq!(api_task(&run, TOTALS)["state"], "PENDING", "{run}");
    assert_eq!(run["state"], "RUNNING", "{run}");
    println!(
        "observed: dispatched {dispatched:?}; joined {}; run {}",
        api_task(&run, JOINED)["state"],
        run["state"]
    );
}

// ============================================================================
// Completion answer
// ============================================================================

/// `finalState` acknowledges the report. `taskState` must not repeat the success
/// that the worker reported when a rejected required output failed the task.
/// A repeat of the report is refused, and names the same state.
#[tokio::test]
async fn rejected_required_output_is_answered_with_the_failed_task_state() {
    let h = Harness::new();
    let envelope = h.dispatched("answer-required-rejected", SRC_A).await;
    let (report, answer) = h
        .execute(&envelope, Behavior::SucceedWithForgedPublication)
        .await;

    let run = h.api_run(&envelope.run_id).await;
    let task = api_task(&run, SRC_A);
    assert_eq!(task["state"], "FAILED", "{task}");
    assert_eq!(answer["taskState"], task["state"], "{answer}");
    assert_eq!(answer["outputVisibilityState"], "FAILED", "{answer}");
    assert_eq!(answer["finalState"], "SUCCEEDED", "{answer}");
    assert_eq!(answer["acknowledged"], true, "{answer}");

    let (status, repeat) = h.report(&envelope, &report).await;
    assert_eq!(status, StatusCode::CONFLICT, "{repeat}");
    assert_eq!(repeat["error"], "task_already_terminal", "{repeat}");
    assert_eq!(repeat["state"], answer["taskState"], "{repeat}");
}

/// Dispatches the only task of a plan that is appended as events. Runs without
/// the verified-output binding exist in older histories.
async fn dispatched_plan(
    h: &Harness,
    requires_visible_output: bool,
    verified_output_release: bool,
) -> WorkerDispatchEnvelope {
    let events = [
        OrchestrationEventData::RunTriggered {
            run_id: "planned".into(),
            plan_id: "planned-plan".into(),
            trigger: TriggerInfo::Manual {
                user_id: "flow-g0-operator".into(),
            },
            root_assets: vec![],
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
        },
        OrchestrationEventData::PlanCreated {
            run_id: "planned".into(),
            plan_id: "planned-plan".into(),
            tasks: vec![TaskDef {
                key: "report".into(),
                depends_on: vec![],
                asset_key: None,
                partition_key: None,
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output,
            }],
        },
    ]
    .map(|data| {
        let mut event = OrchestrationEvent::new(TENANT, WORKSPACE, data);
        if verified_output_release {
            event
                .fold_capabilities
                .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
        }
        event
    });
    append_events_and_compact(&LedgerWriter::new(h.storage.clone()), None, events.to_vec())
        .await
        .expect("append the plan");
    h.dispatch_pass().await.remove(0)
}

/// A rejected output fails the task only if it is required and the run is bound
/// to verified-output release. Each case lacks one of the two.
#[tokio::test]
async fn rejected_output_that_does_not_gate_is_answered_as_succeeded() {
    for (required, bound) in [(false, true), (true, false)] {
        let case = format!("required {required}, bound {bound}");
        let h = Harness::new();
        let envelope = dispatched_plan(&h, required, bound).await;
        let (report, answer) = h
            .execute(&envelope, Behavior::SucceedWithForgedPublication)
            .await;
        for answer in [answer, h.complete(&envelope, &report).await] {
            assert_eq!(
                h.recorded(&envelope).await,
                (TaskState::Succeeded, Some(OutputVisibilityState::Failed)),
                "{case}"
            );
            assert_eq!(answer["taskState"], "SUCCEEDED", "{case}: {answer}");
            assert_eq!(
                answer["outputVisibilityState"], "FAILED",
                "{case}: {answer}"
            );
        }
    }
}

/// No visibility is a complete answer when there is no output to verify.
#[tokio::test]
async fn attempts_without_an_output_to_verify_are_answered_without_visibility() {
    for (behavior, state, label) in [
        (
            Behavior::SucceedWithoutPublication,
            TaskState::Succeeded,
            "SUCCEEDED",
        ),
        (Behavior::FailTerminal, TaskState::Failed, "FAILED"),
    ] {
        let h = Harness::new();
        let envelope = dispatched_plan(&h, false, true).await;
        let (_, answer) = h.execute(&envelope, behavior).await;
        assert_eq!(h.recorded(&envelope).await, (state, None));
        assert_eq!(answer["taskState"], label, "{answer}");
        assert!(answer.get("outputVisibilityState").is_none(), "{answer}");
    }
}

#[tokio::test]
async fn accepted_output_and_its_duplicate_report_are_answered_as_visible() {
    let h = Harness::new();
    let envelope = h.dispatched("answer-accepted", SRC_A).await;
    let (report, answer) = h.execute(&envelope, Behavior::Succeed).await;
    for answer in [answer, h.complete(&envelope, &report).await] {
        assert_eq!(
            h.recorded(&envelope).await,
            (TaskState::Succeeded, Some(OutputVisibilityState::Visible))
        );
        assert_eq!(answer["taskState"], "SUCCEEDED", "{answer}");
        assert_eq!(answer["outputVisibilityState"], "VISIBLE", "{answer}");
    }
}

/// A publication that arrives after the computation takes another path
/// through the handler.
#[tokio::test]
async fn late_rejected_publication_is_answered_with_the_failed_task_state() {
    let h = Harness::new();
    let envelope = h.dispatched("answer-late-rejected", SRC_A).await;
    let (mut report, answer) = h
        .execute(&envelope, Behavior::SucceedWithoutPublication)
        .await;
    assert_eq!(answer["taskState"], "SUCCEEDED", "{answer}");
    assert_eq!(answer["outputVisibilityState"], "PENDING", "{answer}");

    let claim = report.output.as_mut().expect("reported output");
    let path = claim.output_path.clone().expect("output path");
    let meta = h
        .storage
        .head_raw(&path)
        .await
        .expect("stat task output")
        .expect("task output exists");
    claim.publication = Some(PublicationDescriptor::parquet_v1(
        &path,
        &meta.version,
        "ab".repeat(32),
        meta.size,
    ));
    let answer = h.complete(&envelope, &report).await;
    assert_eq!(
        h.recorded(&envelope).await,
        (TaskState::Failed, Some(OutputVisibilityState::Failed))
    );
    assert_eq!(answer["taskState"], "FAILED", "{answer}");
    assert_eq!(answer["outputVisibilityState"], "FAILED", "{answer}");
}

/// The attempt failed, and the task waits for the next one.
#[tokio::test]
async fn failure_with_retries_left_is_answered_as_waiting_for_a_retry() {
    let h = Harness::new();
    let envelope = h.dispatched("answer-retry", SRC_A).await;
    let (report, answer) = h.execute(&envelope, Behavior::FailRetryable).await;
    for answer in [answer, h.complete(&envelope, &report).await] {
        assert_eq!(h.recorded(&envelope).await, (TaskState::RetryWait, None));
        assert_eq!(answer["finalState"], "FAILED", "{answer}");
        assert_eq!(answer["taskState"], "RETRY_WAIT", "{answer}");
        assert!(answer.get("outputVisibilityState").is_none(), "{answer}");
    }
}

#[tokio::test]
async fn cancelled_task_is_answered_as_cancelled() {
    let h = Harness::new();
    let envelope = h.dispatched("answer-cancelled", SRC_A).await;
    h.start(&envelope).await;
    let (status, body) = h
        .request(
            Method::POST,
            &format!(
                "/api/v1/workspaces/{WORKSPACE}/runs/{}/cancel",
                envelope.run_id
            ),
            Some(json!({"reason": "test"})),
            &[],
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let report: TaskCompletedRequest = serde_json::from_value(json!({
        "attempt": envelope.attempt, "attemptId": envelope.attempt_id,
        "workerId": "g0-worker", "outcome": "CANCELLED",
    }))
    .expect("cancelled report");
    for _ in 0..2 {
        let answer = h.complete(&envelope, &report).await;
        assert_eq!(h.recorded(&envelope).await, (TaskState::Cancelled, None));
        assert_eq!(answer["taskState"], "CANCELLED", "{answer}");
        assert!(answer.get("outputVisibilityState").is_none(), "{answer}");
    }
}

// ============================================================================
// (f) Automation entry points
// ============================================================================

/// Summary of automation-created runs after they were driven: the planned
/// workflow shape, dispatch-order violations against the representative
/// graph, and the API run states.
async fn automation_outcome(
    h: &Harness,
    runs: &BTreeSet<String>,
) -> (Vec<PlannedAggregate>, Vec<String>, BTreeMap<String, String>) {
    let fold = h.fold().await;
    let trace = h.trace();
    let violations = runs
        .iter()
        .flat_map(|run_id| dispatch_order_violations(&trace, &fold, run_id))
        .collect();
    (
        workflow_shape(&fold, runs),
        violations,
        h.run_states(runs).await,
    )
}

/// The schedule entry point runs the representative workflow: the same
/// dependency graph and the same three aggregate partitions as the manual
/// partitioned baseline, executed in dependency order to success.
///
/// Schedule ticks carry no partition selection, so a schedule cannot express
/// the partitioned workflow; this case states the required behaviour.
#[tokio::test]
#[ignore = "G0 entry-point limitation G0-LIMIT-SCHEDULE-PARTITIONS: schedule ticks cannot select partitions"]
async fn g0_f_schedule_tick_runs_the_representative_workflow() {
    let h = Harness::new();
    h.deploy(Definition::A, true).await;
    let baseline = manual_partitioned_baseline(&h, "g0-f-schedule-baseline").await;
    let scheduled = h.scheduled_runs().await;
    h.drive().await;

    let fold = h.fold().await;
    let baseline_shape = workflow_shape(&fold, &baseline);
    let delivered = h.executed_aggregate_partitions(&fold, &scheduled);
    let (shape, violations, states) = automation_outcome(&h, &scheduled).await;
    assert!(
        shape == baseline_shape
            && delivered == expected_delivered_partitions()
            && violations.is_empty()
            && states.values().all(|state| state == "SUCCEEDED"),
        "observed: scheduled shape {shape:?}; aggregate partitions executed by the worker \
         {delivered:?}; dispatch-order violations {violations:?}; run states {states:?}; \
         baseline shape {baseline_shape:?}"
    );
}

/// Within what a schedule can express (an asset selection), a scheduled run
/// plans the dependency graph of the manual partitioned baseline and
/// executes in that order to success.
#[tokio::test]
async fn g0_f_schedule_tick_plans_and_runs_the_representative_graph() {
    let h = Harness::new();
    h.deploy(Definition::A, true).await;
    let baseline = manual_partitioned_baseline(&h, "g0-f-deps-baseline").await;
    let scheduled = h.scheduled_runs().await;
    h.drive().await;

    let fold = h.fold().await;
    let baseline_graphs: BTreeSet<_> = baseline
        .iter()
        .map(|run_id| asset_graph(&fold, run_id))
        .collect();
    assert_eq!(baseline_graphs, BTreeSet::from([expected_graph()]));
    let scheduled_graphs: BTreeMap<_, _> = scheduled
        .iter()
        .map(|run_id| (run_id.clone(), asset_graph(&fold, run_id)))
        .collect();
    let (_, violations, states) = automation_outcome(&h, &scheduled).await;
    assert!(
        scheduled_graphs
            .values()
            .all(|graph| baseline_graphs.contains(graph))
            && violations.is_empty()
            && states.values().all(|state| state == "SUCCEEDED"),
        "observed: scheduled graphs {scheduled_graphs:?}; dispatch-order violations \
         {violations:?}; run states {states:?}"
    );
}

/// A schedule-created run is bound to an accepted plan over the deployed
/// manifest, so its workers receive the accepted execution declaration.
#[tokio::test]
async fn g0_f_schedule_tick_run_binds_an_accepted_plan() {
    let h = Harness::new();
    let manifest_id = h.deploy(Definition::A, true).await;
    let scheduled = h.scheduled_runs().await;
    h.drive().await;

    let fold = h.fold().await;
    let labels: BTreeMap<_, _> = scheduled
        .iter()
        .map(|run_id| (run_id.clone(), fold.runs[run_id].labels.clone()))
        .collect();
    let payload_manifests: BTreeSet<_> = h
        .delivered()
        .into_iter()
        .filter(|envelope| scheduled.contains(&envelope.run_id))
        .map(|envelope| payload_identity(&envelope.payload).0)
        .collect();
    assert!(
        labels
            .values()
            .all(|labels| labels.contains_key(ACCEPTED_PLAN_SHA256_LABEL))
            && payload_manifests == BTreeSet::from([Some(manifest_id.clone())]),
        "observed: run labels {labels:?}; dispatch payload manifests {payload_manifests:?}; \
         deployed {manifest_id}"
    );
}

/// The backfill entry point runs the representative workflow over its three
/// partitions: the same shape as the manual partitioned baseline, executed
/// in dependency order to success.
///
/// A backfill selects exactly one asset, so it cannot plan the aggregate
/// together with its upstreams; this case states the required behaviour.
#[tokio::test]
#[ignore = "G0 entry-point limitation G0-LIMIT-BACKFILL-ASSETS: a backfill selects one asset, so it cannot plan the aggregate with its upstreams"]
async fn g0_f_backfill_runs_the_representative_workflow() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let baseline = manual_partitioned_baseline(&h, "g0-f-backfill-baseline").await;
    h.drive().await;
    let baseline_shape = workflow_shape(&h.fold().await, &baseline);
    let before = h.run_ids().await;

    let (status, body) = h.create_backfill(&ALL_ASSETS, "g0-f-backfill-all").await;
    if status == StatusCode::ACCEPTED {
        h.run_automation().await;
    }
    let fold = h.fold().await;
    let created = runs_since(&fold, &before);
    let delivered = h.executed_aggregate_partitions(&fold, &created);
    let (shape, violations, run_states) = automation_outcome(&h, &created).await;
    assert!(
        status == StatusCode::ACCEPTED
            && shape == baseline_shape
            && delivered == expected_delivered_partitions()
            && violations.is_empty()
            && run_states.values().all(|state| state == "SUCCEEDED"),
        "observed: create backfill {status} {body}; backfill shape {shape:?}; aggregate \
         partitions executed by the worker {delivered:?}; dispatch-order violations \
         {violations:?}; run states {run_states:?}"
    );
}

/// Within what a backfill can express (one asset), a backfill of the
/// aggregate over the three partitions plans and executes exactly one
/// aggregate task per selected key. Dependency parity is the entry-point
/// limitation case above.
#[tokio::test]
async fn g0_f_backfill_plans_and_runs_one_aggregate_task_per_partition() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let before = h.run_ids().await;
    let (status, body) = h.create_backfill(&[TOTALS], "g0-f-backfill-totals").await;
    assert_eq!(status, StatusCode::ACCEPTED, "create backfill: {body}");
    h.run_automation().await;

    let fold = h.fold().await;
    let created = runs_since(&fold, &before);
    let mut planned: Vec<_> = fold
        .tasks
        .values()
        .filter(|task| created.contains(&task.run_id) && task.asset_key.as_deref() == Some(TOTALS))
        .map(|task| task.partition_key.clone())
        .collect();
    planned.sort();
    let executed = h.executed_aggregate_partitions(&fold, &created);
    let run_states = h.run_states(&created).await;
    let expected = expected_delivered_partitions();
    assert!(
        planned == expected
            && executed == expected
            && run_states.values().all(|state| state == "SUCCEEDED"),
        "observed: {} backfill run(s); planned aggregate partitions {planned:?}; \
         partitions delivered to the worker {executed:?}; run states {run_states:?}",
        created.len()
    );
}

/// A multi-asset backfill is never silently narrowed: admission either
/// rejects it without recording anything, or plans every selected asset
/// somewhere among the runs it creates. This does not check per-partition
/// coverage; the backfill limitation case states the full requirement.
#[tokio::test]
async fn g0_f_multi_asset_backfill_is_refused_or_fully_planned() {
    let h = Harness::new();
    h.deploy(Definition::A, false).await;
    let before = h.run_ids().await;
    let (status, body) = h
        .create_backfill(&[JOINED, TOTALS], "g0-f-multi-asset")
        .await;
    if status == StatusCode::BAD_REQUEST {
        let fold = h.fold().await;
        assert!(fold.backfills.is_empty(), "refused backfill was recorded");
        assert!(
            runs_since(&fold, &before).is_empty(),
            "refused backfill ran"
        );
        println!("observed: refused {status} {body}");
        return;
    }
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    h.run_automation().await;
    let fold = h.fold().await;
    let created = runs_since(&fold, &before);
    let planned: BTreeSet<_> = fold
        .tasks
        .values()
        .filter(|task| created.contains(&task.run_id))
        .filter_map(|task| task.asset_key.clone())
        .collect();
    assert!(
        planned.is_superset(&keys(&[JOINED, TOTALS])),
        "accepted backfill dropped assets: {planned:?}"
    );
}

// ============================================================================
// (g) Accepted-plan immutability
// ============================================================================

/// A run accepted under definition A, driven through fresh dispatcher
/// activations after definition B is deployed, follows A's graph, and every
/// task's worker executed A's declared entry point under A's manifest
/// identity, as recorded in its verified output. A run accepted after B
/// records B's.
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

    assert_eq!(asset_graph(&h.fold().await, &run_a), expected_graph());
    assert_dispatch_order(&h, &run_a).await;
    assert_eq!(h.api_run(&run_a).await["state"], "SUCCEEDED");
    for asset in ALL_ASSETS {
        let expected = (
            Some(manifest_a.clone()),
            Some(Definition::A.entrypoint(asset)),
        );
        assert_eq!(
            h.published_identity(&run_a, asset).await,
            expected,
            "{asset} output of the run accepted under A"
        );
        let executions = h.executions(&run_a, asset);
        assert_eq!(executions.len(), 1, "{asset} executed once");
        for execution in executions {
            assert_eq!(
                (execution.manifest_id, execution.entrypoint),
                expected,
                "{asset} execution of the run accepted under A"
            );
        }
    }

    // B is live for new runs, and the recorded observable tells A from B.
    let run_b = h.trigger_region_run("east", "g0-g-accepted-under-b").await;
    h.drive().await;
    assert_eq!(
        asset_graph(&h.fold().await, &run_b).get(JOINED),
        Some(&vec![SRC_A.to_string()])
    );
    for asset in [SRC_A, JOINED, TOTALS] {
        assert_eq!(
            h.published_identity(&run_b, asset).await,
            (
                Some(manifest_b.clone()),
                Some(Definition::B.entrypoint(asset))
            ),
            "{asset} output of the run accepted under B"
        );
    }
}
