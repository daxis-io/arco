//! `GET /api/v1/tasks/{taskId}/inputs/{inputName}` route tests.
//!
//! The server runs with production-style authentication (no debug mode): a
//! user JWT deploys and triggers, and every worker request carries a task
//! token minted exactly as the dispatcher mints it. Upstream outputs are
//! published through the real upload route and completion callback, so the
//! descriptors the input route serves were minted by the owner verifier.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking. clippy.toml scopes the restriction lints out of #[test] fns;
// this header extends the same policy to this file's shared helpers.
#![allow(clippy::expect_used, clippy::unwrap_used)]
// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::too_many_lines
)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use bytes::Bytes;
use chrono::Utc;
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

use arco_api::config::{Config, JwtConfig, Posture, TaskTokenConfig};
use arco_api::server::ServerBuilder;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ClassifiedBytes, ScopedStorage, mint_task_token_for_attempt};
use arco_flow::orchestration::LedgerWriter;
use arco_flow::orchestration::accepted_plan::populate_accepted_payload;
use arco_flow::orchestration::compactor::MicroCompactor;
use arco_flow::orchestration::controllers::{ReadyDispatchAction, ReadyDispatchController};
use arco_flow::orchestration::events::{OrchestrationEvent, OrchestrationEventData};
use arco_flow::orchestration::worker_contract::{
    DispatchEnvelopeSpec, dispatch_envelope_for_attempt,
};
use arco_worker_contract::{PublicationDescriptor, TaskInputBinding, callback_task_id};

const TENANT: &str = "tenant-a";
const WORKSPACE: &str = "workspace-a";
const JWT_SECRET: &str = "user-jwt-secret-for-input-read-tests";
const JWT_ISSUER: &str = "https://issuer.user";
const JWT_AUDIENCE: &str = "arco-api";
const TASK_SECRET: &str = "task-token-secret-for-input-read-tests";
const TASK_ISSUER: &str = "https://issuer.task";
const TASK_AUDIENCE: &str = "arco-worker";
const DEFAULT_CAP: u64 = 4 * 1024 * 1024;
const PARQUET: &str = "application/vnd.apache.parquet";
const JOINED: &str = "mart.joined";
const ORDERS: &str = "raw.orders";
const CUSTOMERS: &str = "raw.customers";
const AUDIT: &str = "raw.audit";

fn task_token_config() -> TaskTokenConfig {
    TaskTokenConfig {
        hs256_secret: TASK_SECRET.into(),
        issuer: Some(TASK_ISSUER.to_string()),
        audience: Some(TASK_AUDIENCE.to_string()),
        ttl_seconds: 900,
    }
}

fn config(task_input_max_bytes: u64, max_concurrent: usize) -> Config {
    Config {
        debug: false,
        posture: Posture::Private,
        jwt: JwtConfig {
            hs256_secret: Some(JWT_SECRET.into()),
            issuer: Some(JWT_ISSUER.to_string()),
            audience: Some(JWT_AUDIENCE.to_string()),
            ..JwtConfig::default()
        },
        task_token: task_token_config(),
        task_input_max_bytes,
        task_output_max_concurrent_uploads: max_concurrent,
        ..Config::default()
    }
}

fn user_jwt() -> String {
    let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp() as usize;
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &json!({
            "sub": "operator",
            "tenant": TENANT,
            "workspace": WORKSPACE,
            "iss": JWT_ISSUER,
            "aud": JWT_AUDIENCE,
            "exp": exp,
        }),
        &jsonwebtoken::EncodingKey::from_secret(JWT_SECRET.as_bytes()),
    )
    .expect("user jwt")
}

fn parquet_bytes(values: &[i64]) -> Bytes {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(values.to_vec()))],
    )
    .expect("batch");
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).expect("writer");
    writer.write(&batch).expect("write");
    writer.close().expect("close");
    Bytes::from(bytes)
}

fn asset(namespace: &str, name: &str, id: u8, dependencies: &[(&str, &str)]) -> Value {
    json!({
        "key": {"namespace": namespace, "name": name},
        "id": format!("019a0000-0000-7000-8000-0000000000{id:02}"),
        "dependencies": dependencies
            .iter()
            .map(|(namespace, name)| json!({
                "upstreamKey": {"namespace": namespace, "name": name},
                "parameterName": name,
            }))
            .collect::<Vec<_>>(),
    })
}

/// `raw.orders` and `raw.customers` publish tables; `raw.audit` publishes
/// none; `mart.joined` declares all three as inputs.
fn manifest() -> Value {
    let mut audit = asset("raw", "audit", 3, &[]);
    audit
        .as_object_mut()
        .expect("asset object")
        .insert("publishesOutput".to_string(), json!(false));
    json!({
        "manifestVersion": "1.0",
        "codeVersionId": "code-1",
        "assets": [
            asset("raw", "orders", 1, &[]),
            asset("raw", "customers", 2, &[]),
            audit,
            asset(
                "mart",
                "joined",
                4,
                &[("raw", "orders"), ("raw", "customers"), ("raw", "audit")],
            ),
        ],
    })
}

/// One dispatched attempt of a task.
#[derive(Clone, Debug)]
struct DispatchedTask {
    task_key: String,
    task_id: String,
    attempt: u32,
    attempt_id: String,
}

impl DispatchedTask {
    fn query(&self) -> String {
        format!("?attempt={}&attemptId={}", self.attempt, self.attempt_id)
    }
}

struct Flow {
    router: axum::Router,
    backend: Arc<dyn StorageBackend>,
    storage: ScopedStorage,
    run_id: String,
}

/// How the upstream tasks of a joined run finish.
#[derive(Clone, Copy)]
struct Upstreams {
    /// Whether `raw.customers` uploads and completes with its output; when
    /// false it succeeds without one and stays unverified.
    customers_published: bool,
}

/// A run of `mart.joined` with its upstreams, finished per `upstreams`, and
/// `mart.joined` dispatched and running.
struct JoinedRun {
    flow: Flow,
    joined: DispatchedTask,
    outputs: BTreeMap<String, Bytes>,
}

impl Flow {
    async fn new(backend: Arc<dyn StorageBackend>, config: Config) -> Result<Self> {
        let storage = ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE)?;
        MicroCompactor::provision_workspace(&storage).await?;
        let router = ServerBuilder::new()
            .config(config)
            .storage_backend(Arc::clone(&backend))
            .build()
            .test_router();
        let (status, body) = send(
            &router,
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/manifests"),
            Some(&user_jwt()),
            Body::from(manifest().to_string()),
        )
        .await?;
        anyhow::ensure!(status == StatusCode::CREATED, "deploy: {status} {body}");

        Ok(Self {
            router,
            backend,
            storage,
            run_id: String::new(),
        })
    }

    async fn trigger(&mut self, selection: &[&str], include_upstream: bool) -> Result<()> {
        let (status, body) = send(
            &self.router,
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/runs"),
            Some(&user_jwt()),
            Body::from(
                json!({"selection": selection, "includeUpstream": include_upstream}).to_string(),
            ),
        )
        .await?;
        anyhow::ensure!(status == StatusCode::CREATED, "trigger: {status} {body}");
        self.run_id = body
            .get("runId")
            .and_then(Value::as_str)
            .context("runId")?
            .to_string();
        Ok(())
    }

    /// Dispatches every ready task of the run, as the dispatcher would.
    async fn dispatch_ready(&self) -> Result<BTreeMap<String, DispatchedTask>> {
        let compactor = MicroCompactor::new(self.storage.clone());
        let (manifest, state) = compactor.load_state().await?;
        let events: Vec<_> = ReadyDispatchController::with_defaults()
            .reconcile(&manifest, &state)
            .into_iter()
            .filter_map(ReadyDispatchAction::into_event_data)
            .map(|data| OrchestrationEvent::new(TENANT, WORKSPACE, data))
            .collect();
        let attempts = events
            .iter()
            .filter_map(|event| match &event.data {
                OrchestrationEventData::DispatchRequested {
                    run_id,
                    task_key,
                    attempt,
                    attempt_id,
                    ..
                } if run_id == &self.run_id => Some((
                    task_key.clone(),
                    DispatchedTask {
                        task_key: task_key.clone(),
                        task_id: callback_task_id(run_id, task_key),
                        attempt: *attempt,
                        attempt_id: attempt_id.clone(),
                    },
                )),
                _ => None,
            })
            .collect();
        let paths: Vec<_> = events.iter().map(LedgerWriter::event_path).collect();
        LedgerWriter::new(self.storage.clone())
            .append_all(events)
            .await?;
        compactor.compact_events(paths).await?;
        Ok(attempts)
    }

    fn token(&self, attempt: &DispatchedTask) -> String {
        self.scoped_token(TENANT, WORKSPACE, attempt, &attempt.attempt_id)
    }

    fn scoped_token(
        &self,
        tenant: &str,
        workspace: &str,
        attempt: &DispatchedTask,
        attempt_id: &str,
    ) -> String {
        mint_task_token_for_attempt(
            &task_token_config(),
            &attempt.task_id,
            tenant,
            workspace,
            &self.run_id,
            attempt.attempt,
            attempt_id,
            Utc::now(),
        )
        .expect("mint task token")
        .token
        .expose_str()
        .to_string()
    }

    async fn callback(
        &self,
        attempt: &DispatchedTask,
        phase: &str,
        body: Value,
    ) -> Result<StatusCode> {
        let (status, response) = send(
            &self.router,
            Method::POST,
            &format!("/api/v1/tasks/{}/{phase}", attempt.task_id),
            Some(&self.token(attempt)),
            Body::from(body.to_string()),
        )
        .await?;
        anyhow::ensure!(
            status == StatusCode::OK,
            "{phase} {}: {status} {response}",
            attempt.task_key
        );
        Ok(status)
    }

    async fn start(&self, attempt: &DispatchedTask) -> Result<()> {
        self.callback(
            attempt,
            "started",
            json!({"attempt": attempt.attempt, "attemptId": attempt.attempt_id, "workerId": "w"}),
        )
        .await?;
        Ok(())
    }

    /// Uploads `body` and completes the attempt with the returned descriptor.
    async fn publish(&self, attempt: &DispatchedTask, body: &Bytes) -> Result<()> {
        let request = Request::builder()
            .method(Method::PUT)
            .uri(format!(
                "/api/v1/tasks/{}/output{}",
                attempt.task_id,
                attempt.query()
            ))
            .header("authorization", format!("Bearer {}", self.token(attempt)))
            .header("content-type", PARQUET)
            .body(Body::from(body.clone()))?;
        let response = self.router.clone().oneshot(request).await?;
        let (status, uploaded) = response_json(response).await?;
        anyhow::ensure!(status == StatusCode::CREATED, "upload: {status} {uploaded}");
        let publication = uploaded.get("publication").context("upload publication")?;
        self.complete(attempt, Some(publication.clone())).await
    }

    async fn complete(&self, attempt: &DispatchedTask, publication: Option<Value>) -> Result<()> {
        let output = publication.map_or_else(
            || json!({"rowCount": 1}),
            |publication| json!({"rowCount": 1, "publication": publication}),
        );
        self.callback(
            attempt,
            "completed",
            json!({
                "attempt": attempt.attempt,
                "attemptId": attempt.attempt_id,
                "workerId": "w",
                "outcome": "SUCCEEDED",
                "output": output,
            }),
        )
        .await?;
        Ok(())
    }

    fn read_request(
        attempt: &DispatchedTask,
        token: Option<&str>,
        input: &str,
        query: &str,
        body: Body,
    ) -> Result<Request<Body>> {
        let mut request = Request::builder().method(Method::GET).uri(format!(
            "/api/v1/tasks/{}/inputs/{input}{query}",
            attempt.task_id
        ));
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        Ok(request.body(body)?)
    }

    async fn read_with(
        &self,
        attempt: &DispatchedTask,
        token: Option<&str>,
        input: &str,
        query: &str,
        body: Body,
    ) -> Result<Read> {
        let request = Self::read_request(attempt, token, input, query, body)?;
        let response = self.router.clone().oneshot(request).await?;
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024 * 1024).await?;
        Ok(Read {
            status,
            headers,
            bytes,
        })
    }

    async fn read(&self, attempt: &DispatchedTask, input: &str) -> Result<Read> {
        let token = self.token(attempt);
        self.read_with(
            attempt,
            Some(&token),
            input,
            &attempt.query(),
            Body::empty(),
        )
        .await
    }

    async fn heartbeat_status(
        &self,
        attempt: &DispatchedTask,
        token: &str,
        query: &DispatchedTask,
    ) -> Result<StatusCode> {
        let (status, _) = send(
            &self.router,
            Method::POST,
            &format!("/api/v1/tasks/{}/heartbeat", attempt.task_id),
            Some(token),
            Body::from(
                json!({"attempt": query.attempt, "attemptId": query.attempt_id, "workerId": "w"})
                    .to_string(),
            ),
        )
        .await?;
        Ok(status)
    }
}

impl JoinedRun {
    async fn new(
        backend: Arc<dyn StorageBackend>,
        config: Config,
        upstreams: Upstreams,
    ) -> Result<Self> {
        Self::start(Flow::new(backend, config).await?, upstreams).await
    }

    async fn start(mut flow: Flow, upstreams: Upstreams) -> Result<Self> {
        flow.trigger(&[JOINED], true).await?;
        let ready = flow.dispatch_ready().await?;
        anyhow::ensure!(
            ready.keys().map(String::as_str).collect::<Vec<_>>() == [AUDIT, CUSTOMERS, ORDERS],
            "ready upstreams: {ready:?}"
        );
        let mut outputs = BTreeMap::new();
        for (task_key, attempt) in &ready {
            flow.start(attempt).await?;
            match task_key.as_str() {
                AUDIT => flow.complete(attempt, None).await?,
                CUSTOMERS if !upstreams.customers_published => {
                    flow.complete(attempt, None).await?;
                }
                _ => {
                    let body = if task_key == ORDERS {
                        parquet_bytes(&[1, 2, 3])
                    } else {
                        parquet_bytes(&[10, 20])
                    };
                    flow.publish(attempt, &body).await?;
                    outputs.insert(task_key.clone(), body);
                }
            }
        }
        let mut ready = flow.dispatch_ready().await?;
        let joined = ready.remove(JOINED).context("joined is ready")?;
        anyhow::ensure!(ready.is_empty(), "unexpected ready tasks: {ready:?}");
        flow.start(&joined).await?;
        Ok(Self {
            flow,
            joined,
            outputs,
        })
    }

    fn published(
        backend: Arc<dyn StorageBackend>,
        config: Config,
    ) -> impl Future<Output = Result<Self>> {
        Box::pin(Self::new(
            backend,
            config,
            Upstreams {
                customers_published: true,
            },
        ))
    }

    fn output_path(&self, task_key: &str) -> String {
        format!(
            "tenant={TENANT}/workspace={WORKSPACE}/outputs/{}/{task_key}/",
            self.flow.run_id
        )
    }
}

struct Read {
    status: StatusCode,
    headers: HeaderMap,
    bytes: Bytes,
}

impl Read {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.bytes).unwrap_or(Value::Null)
    }

    fn error(&self) -> String {
        self.json()
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    }
}

async fn send(
    router: &axum::Router,
    method: Method,
    uri: &str,
    bearer: Option<&str>,
    body: Body,
) -> Result<(StatusCode, Value)> {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(bearer) = bearer {
        request = request.header("authorization", format!("Bearer {bearer}"));
    }
    let response = router.clone().oneshot(request.body(body)?).await?;
    response_json(response).await
}

async fn response_json(response: axum::response::Response) -> Result<(StatusCode, Value)> {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
    };
    Ok((status, value))
}

#[tokio::test]
async fn a_join_reads_the_exact_verified_bytes_of_both_inputs() -> Result<()> {
    let run = JoinedRun::published(Arc::new(MemoryBackend::new()), config(DEFAULT_CAP, 8)).await?;

    for input in [ORDERS, CUSTOMERS] {
        let read = run.flow.read(&run.joined, input).await?;
        assert_eq!(read.status, StatusCode::OK, "{input}: {:?}", read.json());
        let expected = &run.outputs[input];
        assert_eq!(&read.bytes, expected, "{input}: exact bytes");
        assert_eq!(read.headers["content-type"], PARQUET);
        assert_eq!(read.headers["cache-control"], "no-store");
        assert_eq!(
            read.headers["x-arco-input-checksum-sha256"],
            hex::encode(Sha256::digest(expected)).as_str()
        );
        // Reads are repeatable while the attempt executes.
        let again = run.flow.read(&run.joined, input).await?;
        assert_eq!(again.bytes, read.bytes);
    }
    Ok(())
}

#[tokio::test]
async fn the_dispatch_envelope_carries_the_bindings_the_route_serves() -> Result<()> {
    let run = JoinedRun::published(Arc::new(MemoryBackend::new()), config(DEFAULT_CAP, 8)).await?;
    let (_, state) = MicroCompactor::new(run.flow.storage.clone())
        .load_state()
        .await?;
    let envelope_for = |task_key: &str| {
        dispatch_envelope_for_attempt(
            DispatchEnvelopeSpec {
                tenant_id: TENANT.to_string(),
                workspace_id: WORKSPACE.to_string(),
                run_id: run.flow.run_id.clone(),
                task_key: task_key.to_string(),
                attempt: 1,
                attempt_id: "att".to_string(),
                dispatch_id: "dispatch".to_string(),
                worker_queue: "default-queue".to_string(),
                callback_base_url: "https://api.example".to_string(),
                task_token: "token".to_string(),
                token_expires_at: Utc::now(),
            },
            state
                .tasks
                .get(&(run.flow.run_id.clone(), task_key.to_string())),
        )
    };
    let run_row = state.runs.get(&run.flow.run_id).context("run row")?;

    let mut joined = envelope_for(JOINED);
    assert_eq!(joined.inputs, None, "bindings come from the accepted plan");
    populate_accepted_payload(&run.flow.storage, run_row, &mut joined).await?;
    let inputs = joined.inputs.context("accepted plan binds inputs")?;
    assert_eq!(inputs.version, 1);
    let binding = |name: &str| TaskInputBinding {
        name: name.to_string(),
        asset_key: name.to_string(),
        task_key: name.to_string(),
    };
    assert_eq!(
        inputs.bindings,
        vec![binding(AUDIT), binding(CUSTOMERS), binding(ORDERS)]
    );
    for binding in &inputs.bindings {
        let read = run.flow.read(&run.joined, &binding.name).await?;
        assert_ne!(read.status, StatusCode::NOT_FOUND, "{}", binding.name);
    }

    // A task with no inputs still says so, unlike an older control plane.
    let mut source = envelope_for(ORDERS);
    populate_accepted_payload(&run.flow.storage, run_row, &mut source).await?;
    assert_eq!(source.inputs.map(|inputs| inputs.bindings.len()), Some(0));
    Ok(())
}

/// Under the verified-output dependency-release rule, a bound run never
/// dispatches `mart.joined` while `raw.customers` is unverified
/// (`flow_publication_gate.rs`). The route's 409 is reached by a run that keeps
/// the legacy rule: one accepted before the rule or, as here, one whose writer
/// could not establish the fold-capability barrier.
#[tokio::test]
async fn an_upstream_output_that_is_not_verified_yet_is_409_and_retryable() -> Result<()> {
    let backend = Arc::new(FaultyBackend::default());
    // The deploy publishes a manifest too, so fail only what comes after it.
    let flow = Flow::new(backend.clone(), config(DEFAULT_CAP, 8)).await?;
    // The barrier's manifest publication fails, so the run keeps the legacy rule.
    backend.failing_manifest_writes.store(1, Ordering::SeqCst);
    let run = Box::pin(JoinedRun::start(
        flow,
        Upstreams {
            customers_published: false,
        },
    ))
    .await?;
    assert_eq!(backend.failing_manifest_writes.load(Ordering::SeqCst), 0);
    let read = run.flow.read(&run.joined, CUSTOMERS).await?;
    assert_eq!(read.status, StatusCode::CONFLICT, "{:?}", read.json());
    assert_eq!(read.error(), "input_not_visible");
    assert_eq!(read.json()["upstreamState"], "SUCCEEDED");
    assert!(read.json().get("state").is_none());
    assert_eq!(read.headers["retry-after"], "1");
    assert!(!read.bytes.starts_with(b"PAR1"));

    // The other, verified input is still served.
    let orders = run.flow.read(&run.joined, ORDERS).await?;
    assert_eq!(orders.status, StatusCode::OK);
    Ok(())
}

/// In a run bound to the verified-output rule, `mart.joined` is held while
/// `raw.customers` is unverified, so no attempt of it can read the unverified
/// input. Once the late publication verifies, the reader is dispatched and
/// reads exactly the verified bytes.
#[tokio::test]
async fn a_bound_run_holds_the_reader_until_its_input_is_verified() -> Result<()> {
    let mut flow = Flow::new(Arc::new(MemoryBackend::new()), config(DEFAULT_CAP, 8)).await?;
    flow.trigger(&[JOINED], true).await?;
    let ready = flow.dispatch_ready().await?;
    let customers = ready.get(CUSTOMERS).context("customers is ready")?.clone();
    for (task_key, attempt) in &ready {
        flow.start(attempt).await?;
        match task_key.as_str() {
            AUDIT | CUSTOMERS => flow.complete(attempt, None).await?,
            _ => flow.publish(attempt, &parquet_bytes(&[1, 2, 3])).await?,
        }
    }

    // The gate holds the reader: nothing is dispatched, so the held task has
    // no current attempt. A direct read with a token for one is refused before
    // any input lookup (401), and no bytes are served.
    assert!(flow.dispatch_ready().await?.is_empty());
    let held = DispatchedTask {
        task_key: JOINED.to_string(),
        task_id: callback_task_id(&flow.run_id, JOINED),
        attempt: 1,
        attempt_id: "att_held".to_string(),
    };
    let refused = flow.read(&held, CUSTOMERS).await?;
    assert_eq!(
        refused.status,
        StatusCode::UNAUTHORIZED,
        "{:?}",
        refused.json()
    );
    assert!(!refused.bytes.starts_with(b"PAR1"));

    // The late publication verifies the output and releases the reader.
    let verified = parquet_bytes(&[10, 20]);
    flow.publish(&customers, &verified).await?;
    let mut ready = flow.dispatch_ready().await?;
    let joined = ready.remove(JOINED).context("joined is ready")?;
    flow.start(&joined).await?;
    let read = flow.read(&joined, CUSTOMERS).await?;
    assert_eq!(read.status, StatusCode::OK, "{:?}", read.json());
    assert_eq!(read.bytes, verified);
    Ok(())
}

#[tokio::test]
async fn unservable_and_unknown_inputs_are_refused() -> Result<()> {
    let run = JoinedRun::published(Arc::new(MemoryBackend::new()), config(DEFAULT_CAP, 8)).await?;

    // A computation-only upstream publishes nothing to read.
    let audit = run.flow.read(&run.joined, AUDIT).await?;
    assert_eq!(
        audit.status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{:?}",
        audit.json()
    );
    assert_eq!(audit.error(), "input_not_published");
    assert!(
        audit.json()["message"]
            .as_str()
            .unwrap_or_default()
            .contains("publishes_output=False")
    );

    // Names are matched exactly against the bindings.
    for unknown in ["raw.unknown", "raw%2Forders", "orders", "mart.joined"] {
        let read = run.flow.read(&run.joined, unknown).await?;
        assert_eq!(
            read.status,
            StatusCode::NOT_FOUND,
            "{unknown}: {:?}",
            read.json()
        );
        assert_eq!(read.error(), "input_not_found", "{unknown}");
    }
    Ok(())
}

#[tokio::test]
async fn an_upstream_outside_the_run_is_422_in_phase_one() -> Result<()> {
    let JoinedRun {
        mut flow,
        joined: prior,
        ..
    } = JoinedRun::published(Arc::new(MemoryBackend::new()), config(DEFAULT_CAP, 8)).await?;
    assert_eq!(flow.read(&prior, ORDERS).await?.status, StatusCode::OK);
    // The same workspace has a verified materialization, but not in the new run.
    let prior_run = flow.run_id.clone();
    flow.trigger(&[JOINED], false).await?;
    assert_ne!(flow.run_id, prior_run);
    let mut ready = flow.dispatch_ready().await?;
    let joined = ready.remove(JOINED).context("joined is ready")?;
    flow.start(&joined).await?;

    let read = flow.read(&joined, ORDERS).await?;
    assert_eq!(
        read.status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{:?}",
        read.json()
    );
    assert_eq!(read.error(), "input_not_in_run");
    let unknown = flow.read(&joined, "raw.unknown").await?;
    assert_eq!(
        unknown.status,
        StatusCode::NOT_FOUND,
        "{:?}",
        unknown.json()
    );
    Ok(())
}

#[tokio::test]
async fn inputs_over_the_configured_cap_get_413_before_any_read() -> Result<()> {
    let backend = Arc::new(FaultyBackend::default());
    let run = JoinedRun::published(backend.clone(), config(64, 8)).await?;
    // Any read of the object would fail: the refusal must not need one.
    backend.fail_output_reads.store(true, Ordering::SeqCst);

    let read = run.flow.read(&run.joined, ORDERS).await?;
    assert_eq!(
        read.status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "{:?}",
        read.json()
    );
    assert_eq!(read.error(), "payload_too_large");
    assert_eq!(read.json()["limitBytes"], 64);
    assert!(
        read.json()["message"]
            .as_str()
            .unwrap_or_default()
            .contains("ARCO_FLOW_TASK_INPUT_MAX_BYTES")
    );
    Ok(())
}

#[tokio::test]
async fn verified_external_publications_are_not_servable_as_inputs() -> Result<()> {
    let mut flow = Flow::new(Arc::new(MemoryBackend::new()), config(DEFAULT_CAP, 8)).await?;
    flow.trigger(&[JOINED], true).await?;
    let ready = flow.dispatch_ready().await?;
    for (key, upstream) in &ready {
        flow.start(upstream).await?;
        if key == ORDERS {
            let path = "warehouse/externally-published.parquet";
            let bytes = parquet_bytes(&[1, 2, 3]);
            flow.storage
                .put_raw(path, bytes.clone(), WritePrecondition::DoesNotExist)
                .await?;
            let meta = flow
                .storage
                .head_raw(path)
                .await?
                .context("external object")?;
            let publication = PublicationDescriptor::parquet_v1(
                path,
                meta.version,
                hex::encode(Sha256::digest(&bytes)),
                bytes.len() as u64,
            );
            flow.complete(upstream, Some(serde_json::to_value(publication)?))
                .await?;
        } else if key == CUSTOMERS {
            flow.publish(upstream, &parquet_bytes(&[7])).await?;
        } else {
            flow.complete(upstream, None).await?;
        }
    }
    let (_, state) = MicroCompactor::new(flow.storage.clone())
        .load_state()
        .await?;
    let upstream = state
        .tasks
        .get(&(flow.run_id.clone(), ORDERS.into()))
        .context("orders")?;
    assert_eq!(
        upstream.output_visibility_state,
        Some(arco_flow::orchestration::events::OutputVisibilityState::Visible)
    );
    let joined = flow
        .dispatch_ready()
        .await?
        .remove(JOINED)
        .context("join")?;
    flow.start(&joined).await?;
    let read = flow.read(&joined, ORDERS).await?;
    assert_eq!(read.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(read.error(), "input_not_servable");
    assert!(!read.bytes.starts_with(b"PAR1"));
    assert_eq!(flow.read(&joined, CUSTOMERS).await?.status, StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn an_object_that_no_longer_matches_its_verified_descriptor_fails_closed() -> Result<()> {
    let run = JoinedRun::published(Arc::new(MemoryBackend::new()), config(DEFAULT_CAP, 8)).await?;
    let path = run
        .flow
        .backend
        .list(&run.output_path(ORDERS))
        .await?
        .into_iter()
        .next()
        .context("orders output")?
        .path;
    // Replace the verified object with other valid Parquet bytes.
    run.flow
        .backend
        .put(&path, parquet_bytes(&[9, 9, 9]), WritePrecondition::None)
        .await?;

    let read = run.flow.read(&run.joined, ORDERS).await?;
    assert_eq!(read.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(read.error(), "input_integrity_mismatch");
    assert!(
        !read.bytes.starts_with(b"PAR1"),
        "no input bytes are served"
    );

    // Bytes that change without a version change fail the checksum.
    let backend = Arc::new(FaultyBackend::default());
    let run = JoinedRun::published(backend.clone(), config(DEFAULT_CAP, 8)).await?;
    backend.corrupt_output_reads.store(true, Ordering::SeqCst);
    let read = run.flow.read(&run.joined, ORDERS).await?;
    assert_eq!(read.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(read.error(), "input_integrity_mismatch");
    assert!(
        !read.bytes.starts_with(b"PAR1"),
        "no input bytes are served"
    );
    backend.corrupt_output_reads.store(false, Ordering::SeqCst);
    assert_eq!(
        run.flow.read(&run.joined, ORDERS).await?.status,
        StatusCode::OK
    );
    Ok(())
}

#[tokio::test]
async fn storage_read_errors_are_retryable_and_do_not_expose_backend_diagnostics() -> Result<()> {
    let backend = Arc::new(FaultyBackend::default());
    let run = JoinedRun::published(backend.clone(), config(DEFAULT_CAP, 8)).await?;
    backend.fail_output_reads.store(true, Ordering::SeqCst);
    let read = run.flow.read(&run.joined, ORDERS).await?;
    assert_eq!(read.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(read.error(), "input_storage_unavailable");
    assert_eq!(read.headers["retry-after"], "1");
    assert!(
        !read
            .json()
            .to_string()
            .contains("injected output read failure")
    );
    assert!(
        !read.bytes.starts_with(b"PAR1"),
        "no input bytes are served"
    );

    // Only the data read failed; the next read succeeds.
    backend.fail_output_reads.store(false, Ordering::SeqCst);
    let read = run.flow.read(&run.joined, ORDERS).await?;
    assert_eq!(read.status, StatusCode::OK);
    assert_eq!(read.bytes, run.outputs[ORDERS]);
    Ok(())
}

#[tokio::test]
async fn input_reads_check_task_identity_and_return_conflict_for_unprovisioned_token_scopes()
-> Result<()> {
    let run = JoinedRun::published(Arc::new(MemoryBackend::new()), config(DEFAULT_CAP, 8)).await?;
    let flow = &run.flow;
    let joined = &run.joined;
    let query = joined.query();

    let superseded = flow.scoped_token(TENANT, WORKSPACE, joined, "att-superseded");
    let unprovisioned_tenant = flow.scoped_token("tenant-b", WORKSPACE, joined, &joined.attempt_id);
    let unprovisioned_workspace =
        flow.scoped_token(TENANT, "workspace-b", joined, &joined.attempt_id);
    let upstream_token = flow.scoped_token(
        TENANT,
        WORKSPACE,
        &DispatchedTask {
            task_id: callback_task_id(&flow.run_id, ORDERS),
            task_key: ORDERS.to_string(),
            ..joined.clone()
        },
        &joined.attempt_id,
    );
    for (name, token, expected) in [
        ("missing token", None, StatusCode::UNAUTHORIZED),
        (
            "invalid token",
            Some("not-a-token".to_string()),
            StatusCode::UNAUTHORIZED,
        ),
        ("user jwt", Some(user_jwt()), StatusCode::UNAUTHORIZED),
        (
            "token for another task",
            Some(upstream_token),
            StatusCode::UNAUTHORIZED,
        ),
        (
            "superseded attempt",
            Some(superseded.clone()),
            StatusCode::UNAUTHORIZED,
        ),
        (
            "unprovisioned tenant",
            Some(unprovisioned_tenant.clone()),
            StatusCode::CONFLICT,
        ),
        (
            "unprovisioned workspace",
            Some(unprovisioned_workspace.clone()),
            StatusCode::CONFLICT,
        ),
    ] {
        let (body, polled) = watched_body();
        let read = flow
            .read_with(joined, token.as_deref(), ORDERS, &query, body)
            .await?;
        assert_eq!(read.status, expected, "{name}: {:?}", read.json());
        if expected == StatusCode::CONFLICT {
            // These signed tokens select their own empty scope, even though the task ID exists elsewhere.
            assert_eq!(read.json()["code"], "CONFLICT");
            assert_eq!(
                read.json()["message"],
                "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [])"
            );
        }
        assert!(!read.bytes.starts_with(b"PAR1"), "{name}: bytes served");
        assert!(!polled.load(Ordering::SeqCst), "{name}: the body was read");
    }

    // Read and heartbeat each enforce the current attempt and reject an
    // unprovisioned token scope before accessing task data.
    let current = flow.token(joined);
    let stale_number = DispatchedTask {
        attempt: joined.attempt + 1,
        ..joined.clone()
    };
    let stale_id = DispatchedTask {
        attempt_id: "att-superseded".to_string(),
        ..joined.clone()
    };
    for (name, token, identity, read_status, heartbeat_status) in [
        (
            "superseded token",
            &superseded,
            joined,
            StatusCode::UNAUTHORIZED,
            StatusCode::UNAUTHORIZED,
        ),
        (
            "stale attempt number",
            &current,
            &stale_number,
            StatusCode::CONFLICT,
            StatusCode::CONFLICT,
        ),
        (
            "stale attempt id",
            &current,
            &stale_id,
            StatusCode::CONFLICT,
            StatusCode::CONFLICT,
        ),
        (
            "unprovisioned tenant",
            &unprovisioned_tenant,
            joined,
            StatusCode::CONFLICT,
            StatusCode::CONFLICT,
        ),
        (
            "unprovisioned workspace",
            &unprovisioned_workspace,
            joined,
            StatusCode::CONFLICT,
            StatusCode::CONFLICT,
        ),
    ] {
        let read = flow
            .read_with(
                joined,
                Some(token),
                ORDERS,
                &identity.query(),
                Body::empty(),
            )
            .await?;
        let heartbeat = flow.heartbeat_status(joined, token, identity).await?;
        assert_eq!(read.status, read_status, "{name}: {:?}", read.json());
        assert_eq!(heartbeat, heartbeat_status, "{name}: heartbeat");
    }

    let missing_query = flow
        .read_with(joined, Some(&current), ORDERS, "", Body::empty())
        .await?;
    assert_eq!(missing_query.status, StatusCode::BAD_REQUEST);

    // An attempt that finished has nothing left to read.
    flow.complete(joined, None).await?;
    let read = flow.read(joined, ORDERS).await?;
    assert_eq!(read.status, StatusCode::CONFLICT, "{:?}", read.json());
    assert_eq!(read.error(), "task_already_terminal");
    Ok(())
}

#[tokio::test]
async fn input_read_keeps_the_permit_until_the_response_is_released() -> Result<()> {
    let run = JoinedRun::published(Arc::new(MemoryBackend::new()), config(DEFAULT_CAP, 1)).await?;
    let flow = &run.flow;
    let joined = &run.joined;
    let token = flow.token(joined);
    let request = Flow::read_request(joined, Some(&token), ORDERS, &joined.query(), Body::empty())?;

    let held = flow.router.clone().oneshot(request).await?;
    assert_eq!(held.status(), StatusCode::OK);
    let next = flow.read(joined, CUSTOMERS).await?;
    assert_eq!(next.status, StatusCode::SERVICE_UNAVAILABLE);
    drop(held);
    assert_eq!(flow.read(joined, CUSTOMERS).await?.status, StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn input_reads_share_the_upload_concurrency_limit() -> Result<()> {
    let run = JoinedRun::published(Arc::new(MemoryBackend::new()), config(DEFAULT_CAP, 1)).await?;
    let flow = &run.flow;
    let joined = &run.joined;

    // The only permit is held by the join's own upload, paused mid-body.
    let body = parquet_bytes(&[1]);
    let (sender, receiver) = futures::channel::mpsc::unbounded::<std::io::Result<Bytes>>();
    sender.unbounded_send(Ok(body.slice(..4)))?;
    let (polled, polled_signal) = tokio::sync::oneshot::channel();
    let mut polled = Some(polled);
    let stream = futures::StreamExt::inspect(receiver, move |_| {
        if let Some(polled) = polled.take() {
            let _ = polled.send(());
        }
    });
    let request = Request::builder()
        .method(Method::PUT)
        .uri(format!(
            "/api/v1/tasks/{}/output{}",
            joined.task_id,
            joined.query()
        ))
        .header("authorization", format!("Bearer {}", flow.token(joined)))
        .header("content-type", PARQUET)
        .body(Body::from_stream(stream))?;
    let upload = tokio::spawn(flow.router.clone().oneshot(request));
    tokio::time::timeout(Duration::from_secs(10), polled_signal).await??;

    let read = flow.read(joined, ORDERS).await?;
    assert_eq!(
        read.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{:?}",
        read.json()
    );
    assert_eq!(read.error(), "input_capacity_exhausted");
    assert_eq!(read.headers["retry-after"], "1");

    sender.unbounded_send(Ok(body.slice(4..)))?;
    drop(sender);
    let (status, uploaded) = response_json(upload.await??).await?;
    assert_eq!(status, StatusCode::CREATED, "{uploaded}");

    // The permit came back, and a read releases its own permit too.
    for _ in 0..2 {
        assert_eq!(flow.read(joined, ORDERS).await?.status, StatusCode::OK);
    }
    Ok(())
}

/// A body stream that records whether the server ever polled it.
fn watched_body() -> (Body, Arc<AtomicBool>) {
    let polled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&polled);
    let stream = futures::stream::poll_fn(move |_| {
        flag.store(true, Ordering::SeqCst);
        std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Bytes::from_static(b"x"))))
    });
    (Body::from_stream(stream), polled)
}

/// Memory storage that can fail or corrupt reads of task output objects, and
/// fail a number of orchestration manifest writes.
#[derive(Default)]
struct FaultyBackend {
    inner: MemoryBackend,
    fail_output_reads: AtomicBool,
    corrupt_output_reads: AtomicBool,
    failing_manifest_writes: AtomicUsize,
}

impl FaultyBackend {
    fn fails(&self, path: &str) -> bool {
        self.fail_output_reads.load(Ordering::SeqCst) && path.contains("/outputs/")
    }

    fn corrupts(&self, path: &str) -> bool {
        self.corrupt_output_reads.load(Ordering::SeqCst) && path.contains("/outputs/")
    }

    fn injected() -> arco_core::Error {
        arco_core::Error::storage("injected output read failure")
    }

    fn corrupted(path: &str, bytes: Bytes) -> Bytes {
        if bytes.is_empty() || !path.contains("/outputs/") {
            return bytes;
        }
        let mut flipped = bytes.to_vec();
        let middle = flipped.len() / 2;
        *flipped.get_mut(middle).expect("nonempty bytes") ^= 0xff;
        Bytes::from(flipped)
    }
}

#[async_trait]
impl StorageBackend for FaultyBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        if self.fails(path) {
            return Err(Self::injected());
        }
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        if self.fails(path) {
            return Err(Self::injected());
        }
        let bytes = self.inner.get_range(path, range).await?;
        Ok(if self.corrupts(path) {
            Self::corrupted(path, bytes)
        } else {
            bytes
        })
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> arco_core::Result<ClassifiedBytes> {
        if self.fails(path) {
            return Err(Self::injected());
        }
        let mut classified = self.inner.get_range_with_ownership(path, range).await?;
        if self.corrupts(path) {
            classified.bytes = Self::corrupted(path, classified.bytes);
        }
        Ok(classified)
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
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
    ) -> arco_core::Result<arco_core::ListPage> {
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        if self.fails(path) {
            return Err(Self::injected());
        }
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}
