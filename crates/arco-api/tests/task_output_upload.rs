//! Task output and log upload route tests.
//!
//! The server runs with production-style authentication (no debug mode): a
//! user JWT deploys and triggers, and every worker request carries a task
//! token minted exactly as the dispatcher mints it.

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
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use bytes::Bytes;
use chrono::Utc;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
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
use arco_flow::orchestration::compactor::MicroCompactor;
use arco_flow::orchestration::controllers::{ReadyDispatchAction, ReadyDispatchController};
use arco_flow::orchestration::events::{OrchestrationEvent, OrchestrationEventData};
use arco_worker_contract::{PublicationDescriptor, callback_task_id};

const TENANT: &str = "tenant-a";
const WORKSPACE: &str = "workspace-a";
const JWT_SECRET: &str = "user-jwt-secret-for-output-upload-tests";
const JWT_ISSUER: &str = "https://issuer.user";
const JWT_AUDIENCE: &str = "arco-api";
const TASK_SECRET: &str = "task-token-secret-for-output-upload-tests";
const TASK_ISSUER: &str = "https://issuer.task";
const TASK_AUDIENCE: &str = "arco-worker";

fn task_token_config() -> TaskTokenConfig {
    TaskTokenConfig {
        hs256_secret: TASK_SECRET.into(),
        issuer: Some(TASK_ISSUER.to_string()),
        audience: Some(TASK_AUDIENCE.to_string()),
        ttl_seconds: 900,
    }
}

const DEFAULT_CAP: u64 = 4 * 1024 * 1024;

fn config(task_output_max_bytes: u64, task_output_max_concurrent_uploads: usize) -> Config {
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
        task_output_max_bytes,
        task_output_max_concurrent_uploads,
        task_log_max_concurrent_uploads: 1,
        ..Config::default()
    }
}

fn user_jwt() -> String {
    let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp() as usize;
    jsonwebtoken::encode(
        &Header::new(Algorithm::HS256),
        &json!({
            "sub": "operator",
            "tenant": TENANT,
            "workspace": WORKSPACE,
            "iss": JWT_ISSUER,
            "aud": JWT_AUDIENCE,
            "exp": exp,
        }),
        &EncodingKey::from_secret(JWT_SECRET.as_bytes()),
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

struct Harness {
    router: axum::Router,
    backend: Arc<dyn StorageBackend>,
    storage: ScopedStorage,
    run_id: String,
    task_key: String,
    task_id: String,
    attempt: u32,
    attempt_id: String,
}

impl Harness {
    async fn new(backend: Arc<dyn StorageBackend>, task_output_max_bytes: u64) -> Result<Self> {
        Self::with_limits(backend, task_output_max_bytes, 8).await
    }

    async fn with_limits(
        backend: Arc<dyn StorageBackend>,
        task_output_max_bytes: u64,
        task_output_max_concurrent_uploads: usize,
    ) -> Result<Self> {
        let storage = ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE)?;
        MicroCompactor::provision_workspace(&storage).await?;
        let router = ServerBuilder::new()
            .config(config(
                task_output_max_bytes,
                task_output_max_concurrent_uploads,
            ))
            .storage_backend(Arc::clone(&backend))
            .build()
            .test_router();
        let user = user_jwt();

        let manifest = json!({
            "manifestVersion": "1.0",
            "codeVersionId": "code-1",
            "assets": [{
                "key": {"namespace": "analytics", "name": "daily"},
                "id": "019a0000-0000-7000-8000-000000000001",
            }],
        });
        let (status, body) = send(
            &router,
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/manifests"),
            Some(&user),
            Body::from(manifest.to_string()),
            Some("application/json"),
        )
        .await?;
        anyhow::ensure!(status == StatusCode::CREATED, "deploy: {status} {body}");

        let (status, body) = send(
            &router,
            Method::POST,
            &format!("/api/v1/workspaces/{WORKSPACE}/runs"),
            Some(&user),
            Body::from(json!({"selection": ["analytics.daily"]}).to_string()),
            Some("application/json"),
        )
        .await?;
        anyhow::ensure!(status == StatusCode::CREATED, "trigger: {status} {body}");
        let run_id = body
            .get("runId")
            .and_then(Value::as_str)
            .context("runId")?
            .to_string();

        let compactor = MicroCompactor::new(storage.clone());
        let (manifest, state) = compactor.load_state().await?;
        let events: Vec<_> = ReadyDispatchController::with_defaults()
            .reconcile(&manifest, &state)
            .into_iter()
            .filter_map(ReadyDispatchAction::into_event_data)
            .map(|data| OrchestrationEvent::new(TENANT, WORKSPACE, data))
            .collect();
        let (task_key, attempt, attempt_id) = events
            .iter()
            .find_map(|event| match &event.data {
                OrchestrationEventData::DispatchRequested {
                    run_id: event_run_id,
                    task_key,
                    attempt,
                    attempt_id,
                    ..
                } if event_run_id == &run_id => {
                    Some((task_key.clone(), *attempt, attempt_id.clone()))
                }
                _ => None,
            })
            .context("dispatch requested")?;
        let paths: Vec<_> = events.iter().map(LedgerWriter::event_path).collect();
        LedgerWriter::new(storage.clone())
            .append_all(events)
            .await?;
        compactor.compact_events(paths).await?;

        let harness = Self {
            router,
            backend,
            storage,
            task_id: callback_task_id(&run_id, &task_key),
            run_id,
            task_key,
            attempt,
            attempt_id,
        };
        let token = harness.token();
        let (status, body) = harness
            .callback("started", &token, harness.attempt, &harness.attempt_id)
            .await?;
        anyhow::ensure!(status == StatusCode::OK, "started: {status} {body}");
        Ok(harness)
    }

    fn token_for(&self, task_id: &str, attempt: u32, attempt_id: &str) -> String {
        self.scoped_token_for(TENANT, WORKSPACE, task_id, attempt, attempt_id)
    }

    fn scoped_token_for(
        &self,
        tenant: &str,
        workspace: &str,
        task_id: &str,
        attempt: u32,
        attempt_id: &str,
    ) -> String {
        mint_task_token_for_attempt(
            &task_token_config(),
            task_id,
            tenant,
            workspace,
            &self.run_id,
            attempt,
            attempt_id,
            Utc::now(),
        )
        .expect("mint task token")
        .token
        .expose_str()
        .to_string()
    }

    fn storage_backend(&self) -> Arc<dyn StorageBackend> {
        Arc::clone(&self.backend)
    }

    fn token(&self) -> String {
        self.token_for(&self.task_id, self.attempt, &self.attempt_id)
    }

    fn output_key(&self) -> String {
        format!(
            "outputs/{}/{}/attempt-{}-{}/part-00000.parquet",
            self.run_id, self.task_key, self.attempt, self.attempt_id
        )
    }

    async fn upload_with(
        &self,
        token: Option<&str>,
        query: &str,
        body: Body,
    ) -> Result<(StatusCode, Value)> {
        send(
            &self.router,
            Method::PUT,
            &format!("/api/v1/tasks/{}/output{query}", self.task_id),
            token,
            body,
            Some("application/vnd.apache.parquet"),
        )
        .await
    }

    async fn upload(
        &self,
        token: &str,
        attempt: u32,
        attempt_id: &str,
        body: Bytes,
    ) -> Result<(StatusCode, Value)> {
        self.upload_with(
            Some(token),
            &format!("?attempt={attempt}&attemptId={attempt_id}"),
            Body::from(body),
        )
        .await
    }

    async fn callback(
        &self,
        phase: &str,
        token: &str,
        attempt: u32,
        attempt_id: &str,
    ) -> Result<(StatusCode, Value)> {
        self.callback_with(
            phase,
            token,
            json!({
                "attempt": attempt,
                "attemptId": attempt_id,
                "workerId": "worker-1",
            }),
        )
        .await
    }

    async fn callback_with(
        &self,
        phase: &str,
        token: &str,
        body: Value,
    ) -> Result<(StatusCode, Value)> {
        send(
            &self.router,
            Method::POST,
            &format!("/api/v1/tasks/{}/{phase}", self.task_id),
            Some(token),
            Body::from(body.to_string()),
            Some("application/json"),
        )
        .await
    }

    async fn run_state(&self) -> Result<String> {
        let (status, body) = send(
            &self.router,
            Method::GET,
            &format!("/api/v1/workspaces/{WORKSPACE}/runs/{}", self.run_id),
            Some(&user_jwt()),
            Body::empty(),
            None,
        )
        .await?;
        anyhow::ensure!(status == StatusCode::OK, "get run: {status} {body}");
        Ok(body
            .get("state")
            .and_then(Value::as_str)
            .context("state")?
            .to_string())
    }

    async fn stored_output(&self) -> Result<Option<ObjectMeta>> {
        Ok(self.storage.head_raw(&self.output_key()).await?)
    }
}

async fn send(
    router: &axum::Router,
    method: Method,
    uri: &str,
    bearer: Option<&str>,
    body: Body,
    content_type: Option<&str>,
) -> Result<(StatusCode, Value)> {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some(bearer) = bearer {
        request = request.header("authorization", format!("Bearer {bearer}"));
    }
    if let Some(content_type) = content_type {
        request = request.header("content-type", content_type);
    }
    let response = router.clone().oneshot(request.body(body)?).await?;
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
async fn completion_receipt_replays_after_advance_and_lease_loss_is_structured() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let token = harness.token();
    let completed = json!({
        "attempt": harness.attempt,
        "attemptId": harness.attempt_id,
        "workerId": "worker-1",
        "outcome": "FAILED",
        "completedAt": Utc::now().to_rfc3339(),
        "error": {"category": "USER_CODE", "message": "retry", "retryable": true},
        "metrics": {"cpuTimeMs": 1},
    });

    let (status, response) = harness
        .callback_with("completed", &token, completed.clone())
        .await?;
    assert_eq!(status, StatusCode::OK, "{response}");
    let mut changed = completed.clone();
    changed["metrics"]["cpuTimeMs"] = json!(2);
    let before = harness.storage.list("ledger/orchestration/").await?.len();
    let (status, response) = harness
        .callback_with("completed", &token, changed.clone())
        .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{response}");
    assert_eq!(response["error"], "attempt_already_completed");
    assert!(response.get("reason").is_none(), "{response}");
    assert_eq!(
        harness.storage.list("ledger/orchestration/").await?.len(),
        before
    );

    harness.dispatch_next_attempt("att-superseding").await?;

    // A response lost after acceptance must replay the exact durable receipt,
    // even once a later attempt is active.
    let before = harness.storage.list("ledger/orchestration/").await?.len();
    let (status, response) = harness
        .callback_with("completed", &token, completed.clone())
        .await?;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["acknowledged"], true);
    assert_eq!(
        harness.storage.list("ledger/orchestration/").await?.len(),
        before
    );

    // cpuTimeMs is kept in the completion event, so changing it turns the
    // replay into a distinct report even though every identity field matches.
    let (status, response) = harness.callback_with("completed", &token, changed).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{response}");
    assert_eq!(response["reason"], "attempt_superseded");

    // The signed token for the prior attempt is authentic and gets stateful
    // lease loss. An invalid bearer remains a 401 with no state detail.
    let (status, response) = harness
        .callback("heartbeat", &token, harness.attempt, &harness.attempt_id)
        .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{response}");
    assert_eq!(response["reason"], "attempt_superseded");

    // An authentic token for the old attempt cannot report as the current worker.
    let (status, response) = harness
        .callback("heartbeat", &token, harness.attempt + 1, "att-superseding")
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{response}");
    assert!(response.get("reason").is_none());

    let future = harness.attempt + 2;
    let future_token = harness.token_for(&harness.task_id, future, "unrecorded");
    let (status, response) = harness
        .callback("started", &future_token, future, "unrecorded")
        .await?;
    assert_eq!(status, StatusCode::GONE, "{response}");
    assert_eq!(response["reason"], "not_running");
    let (status, response) = harness
        .callback(
            "heartbeat",
            "not-a-task-token",
            harness.attempt,
            &harness.attempt_id,
        )
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{response}");
    assert!(response.get("reason").is_none());

    assert!(response.get("state").is_none(), "{response}");
    assert_eq!(
        harness.storage.list("ledger/orchestration/").await?.len(),
        before
    );

    Ok(())
}

#[tokio::test]
async fn expired_attempt_rejects_completion_and_heartbeat_without_false_success() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let token = harness.token();
    harness.expire_current_attempt().await?;

    let (status, response) = harness
        .callback_with(
            "completed",
            &token,
            json!({
                "attempt": harness.attempt,
                "attemptId": harness.attempt_id,
                "workerId": "worker-1",
                "outcome": "SUCCEEDED",
            }),
        )
        .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{response}");
    assert_eq!(response["reason"], "lease_expired");

    let (status, response) = harness
        .callback("heartbeat", &token, harness.attempt, &harness.attempt_id)
        .await?;
    assert_eq!(status, StatusCode::GONE, "{response}");
    assert_eq!(response["reason"], "lease_expired");

    Ok(())
}

#[tokio::test]
async fn expiry_winning_the_completion_compaction_race_has_no_finished_receipt() -> Result<()> {
    let backend = Arc::new(GatedBackend::default());
    let harness = Harness::new(backend.clone(), DEFAULT_CAP).await?;
    let token = harness.token();
    let (paused, release) = backend.arm(Pause::CompactionLock);
    let report = json!({
        "attempt": harness.attempt,
        "attemptId": harness.attempt_id,
        "workerId": "worker-1",
        "outcome": "SUCCEEDED",
    });
    let task_id = harness.task_id.clone();
    let router = harness.router.clone();
    let first_report = report.clone();
    let first_token = token.clone();
    let callback = tokio::spawn(async move {
        send(
            &router,
            Method::POST,
            &format!("/api/v1/tasks/{task_id}/completed"),
            Some(&first_token),
            Body::from(first_report.to_string()),
            Some("application/json"),
        )
        .await
    });

    tokio::time::timeout(Duration::from_secs(10), paused)
        .await
        .context("completion did not reach the compaction lock")?
        .context("completion compaction gate dropped")?;
    harness.expire_current_attempt().await?;
    release
        .send(())
        .map_err(|()| anyhow::anyhow!("completion stopped before lock release"))?;

    let (status, response) = callback.await??;
    assert_eq!(status, StatusCode::CONFLICT, "{response}");
    assert_eq!(response["reason"], "lease_expired");

    let before = harness.storage.list("ledger/orchestration/").await?.len();
    let (status, retry) = harness.callback_with("completed", &token, report).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{retry}");
    assert_eq!(retry["reason"], "lease_expired");
    assert_eq!(
        harness.storage.list("ledger/orchestration/").await?.len(),
        before
    );

    let (_, state) = MicroCompactor::new(harness.storage.clone())
        .load_state()
        .await?;
    let finished = format!(
        "finished:{}:{}:{}",
        harness.run_id, harness.task_key, harness.attempt
    );
    assert!(
        !state.idempotency_keys.contains_key(&finished),
        "dropped completion unexpectedly gained a finished receipt"
    );
    Ok(())
}

#[tokio::test]
async fn pointer_loss_before_completion_compaction_refuses_without_publishing() -> Result<()> {
    let backend = Arc::new(GatedBackend::default());
    let harness = Harness::new(backend.clone(), DEFAULT_CAP).await?;
    let pointer_path = arco_flow::orchestration_manifest_pointer_path();
    let pointer = harness.storage.get_raw(pointer_path).await?;
    let history = || async {
        Ok::<_, arco_core::Error>(
            harness
                .storage
                .list_meta("state/orchestration/")
                .await?
                .into_iter()
                .filter(|meta| meta.path.as_str() != pointer_path)
                .map(|meta| (meta.path.to_string(), meta.version))
                .collect::<BTreeMap<_, _>>(),
        )
    };
    let before = history().await?;
    let (paused, release) = backend.arm(Pause::CompactionLock);
    let token = harness.token();
    let callback = harness.callback_with(
        "completed",
        &token,
        json!({
            "attempt": harness.attempt, "attemptId": harness.attempt_id,
            "workerId": "worker-1", "outcome": "SUCCEEDED",
        }),
    );
    let lose_pointer = async {
        tokio::time::timeout(Duration::from_secs(10), paused)
            .await
            .context("completion did not reach the compaction lock")?
            .context("completion compaction gate dropped")?;
        harness.storage.delete(pointer_path).await?;
        release
            .send(())
            .map_err(|()| anyhow::anyhow!("completion stopped before release"))
    };
    let (reply, fault) = tokio::join!(callback, lose_pointer);
    fault?;
    let (status, response) = reply?;
    assert_eq!(status, StatusCode::CONFLICT, "{response}");
    assert_eq!(response["code"], "CONFLICT");
    let compactor = MicroCompactor::new(harness.storage.clone());
    let refusal = compactor.load_state().await.unwrap_err();
    assert!(matches!(
        refusal,
        arco_flow::error::Error::MissingManifestPointer { .. }
    ));
    assert_eq!(response["message"], refusal.to_string());
    assert_eq!(history().await?, before);

    // Re-expose the unchanged selection in memory to inspect its receipts.
    assert!(matches!(
        harness
            .storage
            .put_raw(pointer_path, pointer, WritePrecondition::DoesNotExist)
            .await?,
        WriteResult::Success { .. },
    ));
    let (_, state) = compactor.load_state().await?;
    let finished = format!(
        "finished:{}:{}:{}",
        harness.run_id, harness.task_key, harness.attempt
    );
    assert!(!state.idempotency_keys.contains_key(&finished));
    Ok(())
}

#[tokio::test]
async fn uploaded_output_completes_the_run_through_the_unchanged_verifier() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let token = harness.token();
    let body = parquet_bytes(&[1, 2, 3]);

    let (status, uploaded) = harness
        .upload(&token, harness.attempt, &harness.attempt_id, body.clone())
        .await?;
    assert_eq!(status, StatusCode::CREATED, "{uploaded}");
    assert_eq!(uploaded["created"], true);
    let publication = uploaded["publication"].clone();
    assert_eq!(publication["objectPath"], harness.output_key());
    assert_eq!(publication["byteSize"], body.len());
    assert_eq!(
        publication["checksumSha256"],
        hex::encode(Sha256::digest(&body))
    );
    assert!(publication.get("ownerEvidence").is_none());
    let stored = harness.stored_output().await?.context("stored object")?;
    assert_eq!(publication["objectVersion"], stored.version);

    // Without a publication the public run would stay RUNNING; with the
    // server-built descriptor the existing completion path verifies it.
    let mut report = json!({
        "attempt": harness.attempt, "attemptId": harness.attempt_id,
        "workerId": "worker-1", "outcome": "SUCCEEDED",
        "output": {"rowCount": 3, "byteSize": body.len(), "publication": publication}
    });
    let (status, completed) = harness
        .callback_with("completed", &token, report.clone())
        .await?;
    assert_eq!(status, StatusCode::OK, "{completed}");
    assert_eq!(harness.run_state().await?, "SUCCEEDED");

    let (status, inspected) = send(
        &harness.router,
        Method::GET,
        &format!("/api/v1/tasks/{}/publication", harness.task_id),
        Some(&token),
        Body::empty(),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{inspected}");
    assert!(inspected["publication"]["ownerEvidence"].is_object());
    assert_eq!(
        inspected["publication"]["objectVersion"],
        uploaded["publication"]["objectVersion"]
    );

    // Once bound, the attempt may only re-upload the identical output, which
    // returns the bound descriptor; a completion replay of it is accepted.
    let (status, replayed) = harness
        .upload(&token, harness.attempt, &harness.attempt_id, body)
        .await?;
    assert_eq!(status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed["created"], false);
    assert_eq!(replayed["publication"], uploaded["publication"]);
    let before = harness.storage.list("ledger/orchestration/").await?.len();
    report["output"]["publication"] = replayed["publication"].clone();
    let (status, replay) = harness
        .callback_with("completed", &token, report.clone())
        .await?;
    assert_eq!(status, StatusCode::OK, "{replay}");
    let mut conflicting_claim = report.clone();
    conflicting_claim["output"]["publication"]["objectPath"] = json!("other/output.parquet");
    let (status, conflict) = harness
        .callback_with("completed", &token, conflicting_claim)
        .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["error"], "invalid_argument", "{conflict}");
    assert!(conflict.get("reason").is_none(), "{conflict}");

    report["output"]["rowCount"] = json!(1);
    let (status, changed) = harness.callback_with("completed", &token, report).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{changed}");
    assert_eq!(changed["error"], "task_already_terminal", "{changed}");
    assert!(changed.get("reason").is_none(), "{changed}");
    assert_eq!(
        harness.storage.list("ledger/orchestration/").await?.len(),
        before
    );
    let (status, different) = harness
        .upload(
            &token,
            harness.attempt,
            &harness.attempt_id,
            parquet_bytes(&[9]),
        )
        .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{different}");
    assert!(different.get("publication").is_none(), "{different}");
    Ok(())
}

#[tokio::test]
async fn upload_is_authenticated_only_by_the_task_token() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let query = format!(
        "?attempt={}&attemptId={}",
        harness.attempt, harness.attempt_id
    );
    let wrong_secret = {
        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp() as usize;
        jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &json!({
                "taskId": harness.task_id, "tenantId": TENANT, "workspaceId": WORKSPACE,
                "runId": harness.run_id, "attempt": harness.attempt,
                "attemptId": harness.attempt_id, "iss": TASK_ISSUER, "aud": TASK_AUDIENCE,
                "exp": exp,
            }),
            &EncodingKey::from_secret(b"some-other-secret-that-is-32-bytes!!"),
        )?
    };
    let other_task = harness.token_for(
        &callback_task_id(&harness.run_id, "analytics.other"),
        harness.attempt,
        &harness.attempt_id,
    );

    for (name, token) in [
        ("no token", None),
        ("user jwt", Some(user_jwt())),
        ("wrong signing secret", Some(wrong_secret)),
        ("token for another task", Some(other_task)),
    ] {
        let (status, body) = harness
            .upload_with(token.as_deref(), &query, Body::from(parquet_bytes(&[1])))
            .await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{name}: {body}");
    }
    assert!(harness.stored_output().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn upload_and_lifecycle_callbacks_enforce_their_attempt_scope() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let current = harness.token();
    let superseded = harness.token_for(&harness.task_id, harness.attempt, "att-superseded");

    // Uploads validate against the current row. Heartbeat can authenticate
    // a stale attempt reporting its own identity, but none of these bodies
    // matches the identity signed in its bearer.
    let before = harness.storage.list("ledger/orchestration/").await?.len();
    let cases = [
        (
            "token scoped to a superseded attempt",
            superseded.as_str(),
            harness.attempt,
            harness.attempt_id.as_str(),
            StatusCode::UNAUTHORIZED,
            Some("invalid_token"),
        ),
        (
            "conflicting attempt number",
            current.as_str(),
            harness.attempt + 1,
            harness.attempt_id.as_str(),
            StatusCode::CONFLICT,
            Some("attempt_mismatch"),
        ),
        (
            "conflicting attempt id",
            current.as_str(),
            harness.attempt,
            "att-superseded",
            StatusCode::CONFLICT,
            Some("attempt_id_mismatch"),
        ),
        (
            "conflicting attempt number and id",
            current.as_str(),
            harness.attempt + 1,
            "future",
            StatusCode::CONFLICT,
            Some("attempt_mismatch"),
        ),
        (
            "invalid bearer",
            "not-a-task-token",
            harness.attempt,
            harness.attempt_id.as_str(),
            StatusCode::UNAUTHORIZED,
            None,
        ),
    ];
    for (name, token, attempt, attempt_id, expected, heartbeat_error) in cases {
        let (upload, body) = harness
            .upload(token, attempt, attempt_id, parquet_bytes(&[1]))
            .await?;
        let (heartbeat, response) = harness
            .callback("heartbeat", token, attempt, attempt_id)
            .await?;
        assert_eq!(upload, expected, "{name}: {body}");
        assert_eq!(heartbeat, expected, "{name}: {response}");
        if let Some(error) = heartbeat_error {
            assert_eq!(response["error"], error, "{name}: {response}");
        }
        assert!(response.get("reason").is_none(), "{name}: {response}");
        assert!(response.get("state").is_none(), "{name}: {response}");
    }
    assert!(harness.stored_output().await?.is_none());
    assert_eq!(
        harness.storage.list("ledger/orchestration/").await?.len(),
        before
    );

    let (status, response) = harness
        .callback("heartbeat", &current, harness.attempt, &harness.attempt_id)
        .await?;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["acknowledged"], true);

    Ok(())
}

#[tokio::test]
async fn upload_rejects_missing_attempt_and_terminal_task() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let current = harness.token();
    let (status, missing) = harness
        .upload_with(Some(&current), "", Body::from(parquet_bytes(&[1])))
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{missing}");

    let (status, failed) = harness
        .callback_with(
            "completed",
            &current,
            json!({
                "attempt": harness.attempt,
                "attemptId": harness.attempt_id,
                "workerId": "worker-1",
                "outcome": "FAILED",
                "error": {"category": "USER_CODE", "message": "boom", "retryable": false},
            }),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{failed}");
    let (upload, body) = harness
        .upload(
            &current,
            harness.attempt,
            &harness.attempt_id,
            parquet_bytes(&[1]),
        )
        .await?;
    let (completion, _) = harness.replay_success(&current, None).await?;
    assert_eq!(upload, StatusCode::CONFLICT, "terminal task: {body}");
    assert_eq!(body["error"], "task_already_terminal", "{body}");
    assert_eq!(upload, completion, "completion parity");
    assert!(harness.stored_output().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn uploads_over_the_configured_cap_get_413() -> Result<()> {
    let small = parquet_bytes(&[1]);
    let cap = small.len() as u64 + 16;
    let harness = Harness::new(Arc::new(MemoryBackend::new()), cap).await?;
    let token = harness.token();
    let query = format!(
        "?attempt={}&attemptId={}",
        harness.attempt, harness.attempt_id
    );
    let large = parquet_bytes(&(0..512).collect::<Vec<_>>());
    assert!(large.len() as u64 > cap);

    // Declared length over the cap: refused before the attempt lookup.
    let request = Request::builder()
        .method(Method::PUT)
        .uri(format!("/api/v1/tasks/{}/output{query}", harness.task_id))
        .header("authorization", format!("Bearer {token}"))
        .header("content-length", large.len().to_string())
        .body(Body::from(large.clone()))?;
    let response = harness.router.clone().oneshot(request).await?;
    let status = response.status();
    let body: Value =
        serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 64 * 1024).await?)?;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
    assert_eq!(body["error"], "payload_too_large");
    assert_eq!(body["limitBytes"], cap);
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|message| message.contains(&cap.to_string())),
        "{body}"
    );

    // Streamed without a length: refused once the buffered bytes pass the cap.
    let chunks: Vec<Result<Bytes, std::io::Error>> = large
        .chunks(64)
        .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
        .collect();
    let (status, body) = harness
        .upload_with(
            Some(&token),
            &query,
            Body::from_stream(futures::stream::iter(chunks)),
        )
        .await?;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
    assert_eq!(body["limitBytes"], cap);
    assert!(harness.stored_output().await?.is_none());

    let (status, body) = harness
        .upload(&token, harness.attempt, &harness.attempt_id, small)
        .await?;
    assert_eq!(status, StatusCode::CREATED, "under the cap: {body}");
    Ok(())
}

#[tokio::test]
async fn identical_reupload_is_idempotent_and_different_bytes_conflict() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let token = harness.token();
    let body = parquet_bytes(&[4, 5]);

    let (first_status, first) = harness
        .upload(&token, harness.attempt, &harness.attempt_id, body.clone())
        .await?;
    let (second_status, second) = harness
        .upload(&token, harness.attempt, &harness.attempt_id, body.clone())
        .await?;
    assert_eq!(first_status, StatusCode::CREATED, "{first}");
    assert_eq!(second_status, StatusCode::OK, "{second}");
    assert_eq!(second["created"], false);
    assert_eq!(second["publication"], first["publication"]);

    let (status, conflict) = harness
        .upload(
            &token,
            harness.attempt,
            &harness.attempt_id,
            parquet_bytes(&[6]),
        )
        .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["error"], "output_conflict");
    let stored = harness.storage.get_raw(&harness.output_key()).await?;
    assert_eq!(stored, body);

    let (status, invalid) = harness
        .upload(
            &token,
            harness.attempt,
            &harness.attempt_id,
            Bytes::from_static(b"definitely not parquet"),
        )
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    Ok(())
}

/// Memory storage that can fail reads of task output objects only.
#[derive(Default)]
struct OutputReadFailures {
    inner: MemoryBackend,
    fail_output_reads: AtomicBool,
    fail_log_writes: AtomicBool,
}

impl OutputReadFailures {
    fn fails(&self, path: &str) -> bool {
        self.fail_output_reads.load(Ordering::SeqCst) && path.contains("/outputs/")
    }
}

#[async_trait]
impl StorageBackend for OutputReadFailures {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        if self.fails(path) {
            return Err(arco_core::Error::storage("injected output read failure"));
        }
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        if self.fails(path) {
            return Err(arco_core::Error::storage("injected output read failure"));
        }
        self.inner.get_range(path, range).await
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> arco_core::Result<ClassifiedBytes> {
        if self.fails(path) {
            return Err(arco_core::Error::storage("injected output read failure"));
        }
        self.inner.get_range_with_ownership(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        if self.fail_log_writes.load(Ordering::SeqCst) && path.contains("/logs/") {
            return Err(arco_core::Error::storage("injected task log write failure"));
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
            return Err(arco_core::Error::storage("injected output read failure"));
        }
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[tokio::test]
async fn output_storage_read_errors_fail_closed() -> Result<()> {
    let backend = Arc::new(OutputReadFailures::default());
    let harness = Harness::new(backend.clone(), DEFAULT_CAP).await?;
    let token = harness.token();
    backend.fail_output_reads.store(true, Ordering::SeqCst);

    // The write lands, but its metadata cannot be read back: no descriptor.
    let (status, body) = harness
        .upload(
            &token,
            harness.attempt,
            &harness.attempt_id,
            parquet_bytes(&[1]),
        )
        .await?;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert!(body.get("publication").is_none(), "{body}");

    // A retry hits the create conflict; an unreadable existing object is
    // neither a match nor a conflict.
    let (status, body) = harness
        .upload(
            &token,
            harness.attempt,
            &harness.attempt_id,
            parquet_bytes(&[1]),
        )
        .await?;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");

    backend.fail_output_reads.store(false, Ordering::SeqCst);
    let (status, body) = harness
        .upload(
            &token,
            harness.attempt,
            &harness.attempt_id,
            parquet_bytes(&[1]),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "recovered retry: {body}");
    assert_eq!(body["created"], false);
    Ok(())
}

/// A request body that yields its first half at once and the rest only when
/// released, and reports when the server first polled it.
struct PausedBody {
    release: futures::channel::mpsc::UnboundedSender<std::io::Result<Bytes>>,
    rest: Bytes,
}

impl PausedBody {
    fn new(bytes: &Bytes) -> (Body, tokio::sync::oneshot::Receiver<()>, Self) {
        use futures::StreamExt as _;

        let split = bytes.len() / 2;
        let (sender, receiver) = futures::channel::mpsc::unbounded();
        sender
            .unbounded_send(Ok(bytes.slice(..split)))
            .expect("queue first half");
        let (polled, polled_signal) = tokio::sync::oneshot::channel();
        let mut polled = Some(polled);
        let stream = receiver.inspect(move |_| {
            if let Some(polled) = polled.take() {
                let _ = polled.send(());
            }
        });
        (
            Body::from_stream(stream),
            polled_signal,
            Self {
                release: sender,
                rest: bytes.slice(split..),
            },
        )
    }

    /// Sends the rest of the body and ends it.
    fn release(self) {
        self.release
            .unbounded_send(Ok(self.rest))
            .expect("queue second half");
    }
}

impl Harness {
    fn upload_request(&self, token: &str, body: Body) -> Result<Request<Body>> {
        Ok(Request::builder()
            .method(Method::PUT)
            .uri(format!(
                "/api/v1/tasks/{}/output?attempt={}&attemptId={}",
                self.task_id, self.attempt, self.attempt_id
            ))
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/vnd.apache.parquet")
            .body(body)?)
    }

    /// Replays a successful completion of the current attempt, optionally
    /// carrying a descriptor.
    async fn replay_success(
        &self,
        token: &str,
        publication: Option<Value>,
    ) -> Result<(StatusCode, Value)> {
        let output = publication.map_or_else(
            || json!({"rowCount": 1}),
            |publication| json!({"rowCount": 1, "publication": publication}),
        );
        self.callback_with(
            "completed",
            token,
            json!({
                "attempt": self.attempt,
                "attemptId": self.attempt_id,
                "workerId": "worker-1",
                "outcome": "SUCCEEDED",
                "output": output,
            }),
        )
        .await
    }

    /// Starts an upload whose body pauses after its first half has been read,
    /// which is after the first attempt check.
    async fn start_paused_upload(
        &self,
        token: &str,
        body: &Bytes,
    ) -> Result<(
        tokio::task::JoinHandle<Result<axum::response::Response, std::convert::Infallible>>,
        PausedBody,
    )> {
        let (stream, polled, paused) = PausedBody::new(body);
        let request = self.upload_request(token, stream)?;
        let upload = tokio::spawn(self.router.clone().oneshot(request));
        tokio::time::timeout(Duration::from_secs(10), polled)
            .await
            .context("the server did not start reading the body")?
            .context("polled signal dropped")?;
        Ok((upload, paused))
    }

    async fn complete(&self, token: &str, outcome: &str, retryable: bool) -> Result<()> {
        let body = if outcome == "SUCCEEDED" {
            json!({
                "attempt": self.attempt,
                "attemptId": self.attempt_id,
                "workerId": "worker-1",
                "outcome": outcome,
                "output": {"rowCount": 1},
            })
        } else {
            json!({
                "attempt": self.attempt,
                "attemptId": self.attempt_id,
                "workerId": "worker-1",
                "outcome": outcome,
                "error": {"category": "USER_CODE", "message": "boom", "retryable": retryable},
            })
        };
        let (status, response) = self.callback_with("completed", token, body).await?;
        anyhow::ensure!(status == StatusCode::OK, "completed: {status} {response}");
        Ok(())
    }

    /// Folds an expiry for the currently running attempt.
    async fn expire_current_attempt(&self) -> Result<()> {
        let compactor = MicroCompactor::new(self.storage.clone());
        let (_, state) = compactor.load_state().await?;
        let row = state
            .tasks
            .get(&(self.run_id.clone(), self.task_key.clone()))
            .context("running task row")?;
        let event = OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::TaskLeaseExpired {
                run_id: self.run_id.clone(),
                task_key: self.task_key.clone(),
                attempt: self.attempt,
                attempt_id: self.attempt_id.clone(),
                observed_row_version: row.row_version.clone(),
                observed_last_heartbeat_at: row.last_heartbeat_at,
                heartbeat_timeout_sec: 30,
            },
        );
        let path = LedgerWriter::event_path(&event);
        LedgerWriter::new(self.storage.clone())
            .append_all(vec![event])
            .await?;
        compactor.compact_events(vec![path]).await?;
        Ok(())
    }

    /// Dispatches the next attempt of a task in `RETRY_WAIT`.
    async fn dispatch_next_attempt(&self, attempt_id: &str) -> Result<()> {
        let event = OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::DispatchRequested {
                run_id: self.run_id.clone(),
                task_key: self.task_key.clone(),
                attempt: self.attempt + 1,
                attempt_id: attempt_id.to_string(),
                worker_queue: "default-queue".to_string(),
                dispatch_id: format!(
                    "dispatch:{}:{}:{}",
                    self.run_id,
                    self.task_key,
                    self.attempt + 1
                ),
            },
        );
        let path = LedgerWriter::event_path(&event);
        LedgerWriter::new(self.storage.clone())
            .append_all(vec![event])
            .await?;
        MicroCompactor::new(self.storage.clone())
            .compact_events(vec![path])
            .await?;
        Ok(())
    }
}

async fn response_json(response: axum::response::Response) -> Result<(StatusCode, Value)> {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
    Ok((
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    ))
}

/// How an attempt changes while its upload is in flight.
#[derive(Clone, Copy, Debug)]
enum Transition {
    /// The worker reports success without a descriptor: the attempt is
    /// terminal but may still publish late.
    SuccessWithoutDescriptor,
    /// The run is cancelled and the worker reports cancellation: terminal.
    Cancellation,
    /// The attempt fails retryably: the task awaits its next attempt.
    RetryWait,
    /// The next attempt is dispatched: the uploading attempt is superseded.
    Supersession,
}

impl Transition {
    async fn apply(self, harness: &Harness, token: &str) -> Result<()> {
        match self {
            Self::SuccessWithoutDescriptor => harness.complete(token, "SUCCEEDED", false).await,
            Self::Cancellation => {
                let (status, cancelled) = send(
                    &harness.router,
                    Method::POST,
                    &format!(
                        "/api/v1/workspaces/{WORKSPACE}/runs/{}/cancel",
                        harness.run_id
                    ),
                    Some(&user_jwt()),
                    Body::from(json!({"reason": "race test"}).to_string()),
                    Some("application/json"),
                )
                .await?;
                anyhow::ensure!(status.is_success(), "cancel: {status} {cancelled}");
                harness.complete(token, "CANCELLED", false).await
            }
            Self::RetryWait => harness.complete(token, "FAILED", true).await,
            Self::Supersession => {
                harness.complete(token, "FAILED", true).await?;
                harness.dispatch_next_attempt("att-superseding").await
            }
        }
    }

    /// The refusal the shared publication-authority rule gives afterwards, or
    /// `None` when the attempt may still publish.
    const fn refusal(self) -> Option<(StatusCode, &'static str)> {
        match self {
            Self::SuccessWithoutDescriptor => None,
            Self::Cancellation => Some((StatusCode::CONFLICT, "task_already_terminal")),
            Self::RetryWait => Some((StatusCode::CONFLICT, "attempt_already_completed")),
            Self::Supersession => Some((StatusCode::UNAUTHORIZED, "invalid_token")),
        }
    }

    /// The callback status the refusal must equal.
    async fn callback_parity(self, harness: &Harness, token: &str) -> Result<StatusCode> {
        Ok(match self {
            Self::SuccessWithoutDescriptor | Self::Cancellation => {
                harness.replay_success(token, None).await?.0
            }
            Self::RetryWait => {
                harness
                    .callback("started", token, harness.attempt, &harness.attempt_id)
                    .await?
                    .0
            }
            Self::Supersession => {
                harness
                    .callback("heartbeat", token, harness.attempt, &harness.attempt_id)
                    .await?
                    .0
            }
        })
    }
}

/// Checks an upload response against the publication-authority rule after
/// `transition`: a bindable descriptor is bound end to end by the same
/// attempt, and a refusal matches the callbacks and carries no descriptor.
async fn assert_follows_publication_authority(
    harness: &Harness,
    token: &str,
    transition: Transition,
    status: StatusCode,
    response: &Value,
) -> Result<()> {
    if let Some((refused, code)) = transition.refusal() {
        assert_eq!(status, refused, "{transition:?}: {response}");
        assert_eq!(
            response.get("error").and_then(Value::as_str),
            Some(code),
            "{transition:?}: {response}"
        );
        assert!(
            response.get("publication").is_none(),
            "{transition:?}: {response}"
        );
        let callback_status = transition.callback_parity(harness, token).await?;
        let expected_callback = if matches!(transition, Transition::Supersession) {
            // Uploads still validate the current attempt and therefore hide
            // supersession as 401. Callback tokens prove their prior attempt
            // first, so callbacks report structured lease loss.
            StatusCode::CONFLICT
        } else {
            refused
        };
        assert_eq!(
            callback_status, expected_callback,
            "{transition:?}: callback status"
        );
        return Ok(());
    }
    // Late publication: the same attempt binds the descriptor by replaying
    // its successful completion, and the run becomes SUCCEEDED.
    assert_eq!(status, StatusCode::CREATED, "{transition:?}: {response}");
    let (status, replay) = harness
        .replay_success(
            token,
            Some(
                response
                    .get("publication")
                    .cloned()
                    .context("descriptor in the response")?,
            ),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{transition:?}: {replay}");
    assert_eq!(harness.run_state().await?, "SUCCEEDED", "{transition:?}");
    let (status, inspected) = send(
        &harness.router,
        Method::GET,
        &format!("/api/v1/tasks/{}/publication", harness.task_id),
        Some(token),
        Body::empty(),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{transition:?}: {inspected}");
    assert!(
        inspected
            .pointer("/publication/ownerEvidence")
            .is_some_and(Value::is_object),
        "{transition:?}: {inspected}"
    );
    Ok(())
}

#[tokio::test]
async fn transitions_while_the_body_streams_follow_publication_authority() -> Result<()> {
    for transition in [
        Transition::SuccessWithoutDescriptor,
        Transition::Cancellation,
        Transition::RetryWait,
        Transition::Supersession,
    ] {
        let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
        let token = harness.token();
        let body = parquet_bytes(&(0..64).collect::<Vec<_>>());
        // The body pauses after the first check has passed.
        let (upload, paused) = harness.start_paused_upload(&token, &body).await?;
        transition.apply(&harness, &token).await?;
        paused.release();

        let (status, response) = response_json(upload.await??).await?;
        if transition.refusal().is_some() {
            assert!(
                harness.stored_output().await?.is_none(),
                "{transition:?}: the second check refuses before the write"
            );
        }
        assert_follows_publication_authority(&harness, &token, transition, status, &response)
            .await?;
    }
    Ok(())
}

/// Where the storage gate pauses an upload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pause {
    /// Inside the create-only write, before the object exists.
    Write,
    /// Inside the metadata read after the write.
    MetadataRead,
    /// Before a callback acquires the orchestration compaction lock.
    CompactionLock,
}

struct ArmedGate {
    at: Pause,
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

/// Memory storage that can pause one task output write or metadata read.
#[derive(Default)]
struct GatedBackend {
    inner: MemoryBackend,
    gate: std::sync::Mutex<Option<ArmedGate>>,
}

impl GatedBackend {
    /// Arms the gate; returns the "paused" signal and the release handle.
    fn arm(
        &self,
        at: Pause,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, paused) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        *self.gate.lock().expect("gate") = Some(ArmedGate {
            at,
            entered,
            release: released,
        });
        (paused, release)
    }

    async fn pass(&self, at: Pause, path: &str) {
        let matches_pause = match at {
            Pause::CompactionLock => path.ends_with("locks/orchestration.compaction.lock.json"),
            Pause::Write | Pause::MetadataRead => path.contains("/outputs/"),
        };
        if !matches_pause {
            return;
        }
        let armed = {
            let mut gate = self.gate.lock().expect("gate");
            if gate.as_ref().is_some_and(|armed| armed.at == at) {
                gate.take()
            } else {
                None
            }
        };
        if let Some(armed) = armed {
            let _ = armed.entered.send(());
            let _ = armed.release.await;
        }
    }
}

#[async_trait]
impl StorageBackend for GatedBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> arco_core::Result<ClassifiedBytes> {
        self.inner.get_range_with_ownership(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.pass(Pause::CompactionLock, path).await;
        self.pass(Pause::Write, path).await;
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
        self.pass(Pause::MetadataRead, path).await;
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// A descriptor for the stored object, as anyone holding its bytes could
/// rebuild it.
fn rebuilt_descriptor(key: &str, stored: &ObjectMeta, body: &Bytes) -> Value {
    serde_json::to_value(PublicationDescriptor::parquet_v1(
        key,
        stored.version.clone(),
        hex::encode(Sha256::digest(body)),
        body.len() as u64,
    ))
    .expect("descriptor json")
}

#[tokio::test]
async fn transitions_during_the_write_or_metadata_read_follow_publication_authority() -> Result<()>
{
    for pause in [Pause::Write, Pause::MetadataRead] {
        for transition in [
            Transition::SuccessWithoutDescriptor,
            Transition::Cancellation,
            Transition::Supersession,
        ] {
            let backend = Arc::new(GatedBackend::default());
            let harness = Harness::new(backend.clone(), DEFAULT_CAP).await?;
            let token = harness.token();
            let body = parquet_bytes(&[1, 2, 3]);
            let (paused, release) = backend.arm(pause);
            let upload = tokio::spawn(
                harness
                    .router
                    .clone()
                    .oneshot(harness.upload_request(&token, Body::from(body.clone()))?),
            );
            tokio::time::timeout(Duration::from_secs(10), paused)
                .await
                .context("the upload never reached the gate")?
                .context("gate dropped")?;
            transition.apply(&harness, &token).await?;
            let _ = release.send(());

            let (status, response) = response_json(upload.await??).await?;
            let label = format!("{pause:?}/{transition:?}");
            let stored = harness
                .stored_output()
                .await?
                .with_context(|| format!("{label}: the object was written"))?;
            assert_follows_publication_authority(&harness, &token, transition, status, &response)
                .await
                .with_context(|| label.clone())?;
            if transition.refusal().is_none() {
                continue;
            }

            // The descriptor was withheld, and the stored object is an orphan
            // that no attempt can bind, even with a descriptor rebuilt from
            // its bytes.
            let orphan = rebuilt_descriptor(&harness.output_key(), &stored, &body);
            let (status, _) = harness.replay_success(&token, Some(orphan.clone())).await?;
            assert!(
                matches!(status, StatusCode::CONFLICT | StatusCode::UNAUTHORIZED),
                "{label}: the uploading attempt bound its orphan ({status})"
            );
            if matches!(transition, Transition::Supersession) {
                let next =
                    harness.token_for(&harness.task_id, harness.attempt + 1, "att-superseding");
                let (status, refused) = harness
                    .callback_with(
                        "completed",
                        &next,
                        json!({
                            "attempt": harness.attempt + 1,
                            "attemptId": "att-superseding",
                            "workerId": "worker-2",
                            "outcome": "SUCCEEDED",
                            "output": {"rowCount": 3, "publication": orphan},
                        }),
                    )
                    .await?;
                assert_eq!(status, StatusCode::CONFLICT, "{label}: {refused}");
                assert!(
                    refused["message"]
                        .as_str()
                        .is_some_and(|message| message.contains("another attempt")),
                    "{label}: {refused}"
                );
            }
            assert_ne!(harness.run_state().await?, "SUCCEEDED", "{label}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_uploads_beyond_the_limit_get_503_with_retry_after() -> Result<()> {
    let harness = Harness::with_limits(Arc::new(MemoryBackend::new()), DEFAULT_CAP, 1).await?;
    let token = harness.token();
    let body = parquet_bytes(&[1, 2, 3]);
    let (first, paused) = harness.start_paused_upload(&token, &body).await?;

    let request = Request::builder()
        .method(Method::PUT)
        .uri(format!(
            "/api/v1/tasks/{}/output?attempt={}&attemptId={}",
            harness.task_id, harness.attempt, harness.attempt_id
        ))
        .header("authorization", format!("Bearer {token}"))
        .body(Body::from(body.clone()))?;
    let response = harness.router.clone().oneshot(request).await?;
    assert_eq!(
        response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok()),
        Some("1")
    );
    let (status, busy) = response_json(response).await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{busy}");
    assert_eq!(busy["error"], "upload_capacity_exhausted");

    paused.release();
    let (status, created) = response_json(first.await??).await?;
    assert_eq!(status, StatusCode::CREATED, "{created}");

    // The permit is released with the first request.
    let (status, retried) = harness
        .upload(&token, harness.attempt, &harness.attempt_id, body)
        .await?;
    assert_eq!(status, StatusCode::OK, "{retried}");
    assert_eq!(retried["publication"], created["publication"]);
    Ok(())
}

#[tokio::test]
async fn run_and_task_reads_report_missing_selected_pointer() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let compactor = MicroCompactor::new(harness.storage.clone());
    let selected = compactor.load_state().await?.0;
    harness
        .storage
        .delete(arco_flow::orchestration_manifest_pointer_path())
        .await?;
    let refusal = compactor.load_state().await.unwrap_err();
    assert!(
        matches!(&refusal, arco_flow::error::Error::MissingManifestPointer { reason: arco_flow::error::MissingPointerReason::CanonicalSnapshots(snapshots) }
        if snapshots.contains(&format!("state/orchestration/manifests/{}.json", selected.manifest_id)))
    );
    for (url, token) in [
        (
            format!("/api/v1/workspaces/{WORKSPACE}/runs/{}", harness.run_id),
            user_jwt(),
        ),
        (
            format!("/api/v1/tasks/{}/publication", harness.task_id),
            harness.token(),
        ),
    ] {
        let (status, body) = send(
            &harness.router,
            Method::GET,
            &url,
            Some(&token),
            Body::empty(),
            None,
        )
        .await?;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "CONFLICT");
        assert_eq!(body["message"], refusal.to_string());
    }
    Ok(())
}

#[tokio::test]
async fn workspace_url_and_task_id_mismatches_are_rejected_before_state_access() -> Result<()> {
    use arco_test_utils::storage::TracingMemoryBackend;

    let backend = Arc::new(TracingMemoryBackend::new());
    let h = Harness::new(backend.clone(), DEFAULT_CAP).await?;
    let other_workspace = ScopedStorage::new(backend.clone(), TENANT, "other-workspace")?;
    let user = user_jwt();
    let task = h.scoped_token_for(
        TENANT,
        "other-workspace",
        "another-task",
        h.attempt,
        &h.attempt_id,
    );
    for provisioned in [false, true] {
        if provisioned {
            MicroCompactor::provision_workspace(&other_workspace).await?;
            MicroCompactor::new(other_workspace.clone())
                .compact_events(vec![])
                .await?;
        }
        backend.clear_operations();
        let runs = "/api/v1/workspaces/other-workspace/runs";
        for (method, url, token, expected, message) in [
            (
                Method::GET,
                runs.to_string(),
                &user,
                StatusCode::NOT_FOUND,
                "workspace not found",
            ),
            (
                Method::GET,
                format!("{runs}/{}", h.run_id),
                &user,
                StatusCode::NOT_FOUND,
                "workspace not found",
            ),
            (
                Method::POST,
                format!("{runs}/{}/cancel", h.run_id),
                &user,
                StatusCode::NOT_FOUND,
                "workspace not found",
            ),
            (
                Method::GET,
                format!("/api/v1/tasks/{}/publication", h.task_id),
                &task,
                StatusCode::UNAUTHORIZED,
                "task_id_mismatch",
            ),
        ] {
            let (status, body) = send(
                &h.router,
                method,
                &url,
                Some(token),
                Body::from("{}"),
                Some("application/json"),
            )
            .await?;
            assert_eq!(status, expected, "{url}: {body}");
            assert_eq!(body["message"], message, "{url}: {body}");
        }
        assert!(
            backend.operations().is_empty(),
            "{:?}",
            backend.operations()
        );
    }
    Ok(())
}

#[tokio::test]
async fn valid_task_tokens_for_unprovisioned_scopes_receive_409_on_upload_and_heartbeat()
-> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let query = format!(
        "?attempt={}&attemptId={}",
        harness.attempt, harness.attempt_id
    );
    for selected in [true, false] {
        if !selected {
            harness
                .storage
                .delete(arco_flow::orchestration_manifest_pointer_path())
                .await?;
        }
        for (tenant, workspace) in [("tenant-b", WORKSPACE), (TENANT, "workspace-b")] {
            let token = harness.scoped_token_for(
                tenant,
                workspace,
                &harness.task_id,
                harness.attempt,
                &harness.attempt_id,
            );
            let upload = harness
                .upload_with(Some(&token), &query, Body::from(parquet_bytes(&[1])))
                .await?;
            let stale_token = harness.scoped_token_for(
                tenant,
                workspace,
                &harness.task_id,
                harness.attempt + 1,
                "stale-attempt",
            );
            let heartbeat = harness
                .callback(
                    "heartbeat",
                    &stale_token,
                    harness.attempt + 1,
                    "stale-attempt",
                )
                .await?;
            for (status, body) in [upload, heartbeat] {
                assert_eq!(status, StatusCode::CONFLICT);
                assert_eq!(body["code"], "CONFLICT");
                assert_eq!(
                    body["message"],
                    "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [])"
                );
            }
            let caller = ScopedStorage::new(harness.storage_backend(), tenant, workspace)?;
            assert!(caller.head_raw(&harness.output_key()).await?.is_none());
        }
    }
    assert!(harness.stored_output().await?.is_none());
    Ok(())
}

/// A body stream that records whether the server ever polled it.
fn watched_body() -> (Body, Arc<AtomicBool>) {
    let polled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&polled);
    let stream = futures::stream::poll_fn(move |_| {
        flag.store(true, Ordering::SeqCst);
        std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Bytes::from_static(b"PAR1"))))
    });
    (Body::from_stream(stream), polled)
}

#[tokio::test]
async fn rejected_uploads_never_read_the_body() -> Result<()> {
    let harness = Harness::with_limits(Arc::new(MemoryBackend::new()), DEFAULT_CAP, 1).await?;
    let query = format!(
        "?attempt={}&attemptId={}",
        harness.attempt, harness.attempt_id
    );
    let superseded = harness.token_for(&harness.task_id, harness.attempt, "att-superseded");
    let unprovisioned_tenant = harness.scoped_token_for(
        "tenant-b",
        WORKSPACE,
        &harness.task_id,
        harness.attempt,
        &harness.attempt_id,
    );
    let unprovisioned_workspace = harness.scoped_token_for(
        TENANT,
        "workspace-b",
        &harness.task_id,
        harness.attempt,
        &harness.attempt_id,
    );
    for (name, token, expected) in [
        (
            "invalid token",
            Some("not-a-token".to_string()),
            StatusCode::UNAUTHORIZED,
        ),
        (
            "superseded attempt",
            Some(superseded),
            StatusCode::UNAUTHORIZED,
        ),
        ("missing token", None, StatusCode::UNAUTHORIZED),
        (
            "unprovisioned tenant",
            Some(unprovisioned_tenant),
            StatusCode::CONFLICT,
        ),
        (
            "unprovisioned workspace",
            Some(unprovisioned_workspace),
            StatusCode::CONFLICT,
        ),
    ] {
        let (body, polled) = watched_body();
        let (status, response) = harness.upload_with(token.as_deref(), &query, body).await?;
        assert_eq!(status, expected, "{name}: {response}");
        assert!(!polled.load(Ordering::SeqCst), "{name}: the body was read");
    }

    // At capacity: the only permit is held by a paused upload.
    let token = harness.token();
    let (held, paused) = harness
        .start_paused_upload(&token, &parquet_bytes(&[1]))
        .await?;
    let (body, polled) = watched_body();
    let (status, response) = harness.upload_with(Some(&token), &query, body).await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{response}");
    assert!(
        !polled.load(Ordering::SeqCst),
        "at capacity: the body was read"
    );
    paused.release();
    held.await??;
    Ok(())
}

#[tokio::test]
async fn upload_permits_are_released_on_every_exit() -> Result<()> {
    let small = parquet_bytes(&[1]);
    let cap = small.len() as u64 + 16;
    // One permit: any leak makes the next upload a 503.
    let harness = Harness::with_limits(Arc::new(MemoryBackend::new()), cap, 1).await?;
    let token = harness.token();
    let query = format!(
        "?attempt={}&attemptId={}",
        harness.attempt, harness.attempt_id
    );

    // A streamed body that outgrows the cap.
    let large = parquet_bytes(&(0..512).collect::<Vec<_>>());
    let chunks: Vec<std::io::Result<Bytes>> = large
        .chunks(64)
        .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
        .collect();
    let (status, response) = harness
        .upload_with(
            Some(&token),
            &query,
            Body::from_stream(futures::stream::iter(chunks)),
        )
        .await?;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{response}");

    // A body whose stream fails mid-way, as on a client disconnect.
    let broken = futures::stream::iter(vec![
        Ok(small.slice(..4)),
        Err(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "client went away",
        )),
    ]);
    let (status, response) = harness
        .upload_with(Some(&token), &query, Body::from_stream(broken))
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{response}");

    // A request dropped while its body is being read.
    let (in_flight, _paused) = harness.start_paused_upload(&token, &small).await?;
    in_flight.abort();
    assert!(
        in_flight
            .await
            .expect_err("the request was cancelled")
            .is_cancelled()
    );

    let (status, response) = harness
        .upload(&token, harness.attempt, &harness.attempt_id, small)
        .await?;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "every permit came back: {response}"
    );
    Ok(())
}

/// The real object-store adapter over the object store's in-memory store,
/// which normalises object paths the way the cloud adapters do.
fn object_store_backend() -> Arc<dyn StorageBackend> {
    let store: Arc<object_store::DynObjectStore> = Arc::new(object_store::memory::InMemory::new());
    Arc::new(
        arco_storage_object_store::ObjectStoreBackend::new_with_ordered_listing_and_conditional_write_store(
            Arc::clone(&store),
            store,
            None,
        ),
    )
}

#[tokio::test]
async fn alias_paths_cannot_bind_another_attempts_output_through_the_object_store_adapter()
-> Result<()> {
    let backend = object_store_backend();
    let harness = Harness::new(Arc::clone(&backend), DEFAULT_CAP).await?;
    let token = harness.token();
    let body = parquet_bytes(&[1, 2, 3]);

    // Attempt 1 uploads its output, then fails retryably and is superseded.
    let (status, uploaded) = harness
        .upload(&token, harness.attempt, &harness.attempt_id, body.clone())
        .await?;
    assert_eq!(status, StatusCode::CREATED, "{uploaded}");
    let attempt_one = uploaded.get("publication").cloned().context("descriptor")?;
    harness.complete(&token, "FAILED", true).await?;
    harness.dispatch_next_attempt("att-superseding").await?;
    let next = harness.token_for(&harness.task_id, harness.attempt + 1, "att-superseding");

    // Through this adapter an alias spelling reads attempt 1's object.
    let key = harness.output_key();
    let storage = ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE)?;
    let alias = key.replacen("outputs/", "outputs//", 1);
    let canonical_meta = storage.head_raw(&key).await?.context("attempt 1 object")?;
    let alias_meta = storage.head_raw(&alias).await?.context("alias resolves")?;
    assert_eq!(alias_meta.version, canonical_meta.version);
    // Dot segments are not aliases: scoped storage refuses traversal
    // segments outright (and the adapter would keep them as literal `%2E`
    // segments), so they cannot reach attempt 1's object.
    for dotted in [
        key.replacen("outputs/", "outputs/./", 1),
        key.replacen("outputs/", "outputs/x/../", 1),
    ] {
        assert!(storage.head_raw(&dotted).await.is_err(), "{dotted}");
    }

    let complete_next = |object_path: String| {
        let mut publication = attempt_one.clone();
        if let Some(fields) = publication.as_object_mut() {
            fields.insert("objectPath".to_string(), Value::String(object_path));
        }
        json!({
            "attempt": harness.attempt + 1,
            "attemptId": "att-superseding",
            "workerId": "worker-2",
            "outcome": "SUCCEEDED",
            "output": {"rowCount": 3, "publication": publication},
        })
    };
    let segments: Vec<&str> = key.split('/').collect();
    let mut cases = vec![
        ("attempt 1's own key", key.clone(), StatusCode::CONFLICT),
        ("leading slash", format!("/{key}"), StatusCode::BAD_REQUEST),
        ("trailing slash", format!("{key}/"), StatusCode::BAD_REQUEST),
        (
            "non-ASCII run identity",
            key.replacen(segments[1], &format!("{}\u{fc}", segments[1]), 1),
            StatusCode::BAD_REQUEST,
        ),
        (
            "upper-case prefix",
            key.replacen("outputs/", "OUTPUTS/", 1),
            StatusCode::CONFLICT,
        ),
        (
            "upper-case attempt segment",
            key.replacen("/attempt-", "/ATTEMPT-", 1),
            StatusCode::CONFLICT,
        ),
        (
            "tilde-encoded run identity",
            key.replacen(segments[1], &format!("~{}", segments[1]), 1),
            StatusCode::BAD_REQUEST,
        ),
        (
            "percent-encoded run identity",
            key.replacen(segments[1], &format!("%{}", segments[1]), 1),
            StatusCode::BAD_REQUEST,
        ),
    ];
    // An extra slash in every position of the key.
    for position in 1..segments.len() {
        let mut parts = segments.clone();
        parts.insert(position, "");
        cases.push(("doubled slash", parts.join("/"), StatusCode::BAD_REQUEST));
    }
    for (name, path, expected) in cases {
        let (status, refused) = harness
            .callback_with("completed", &next, complete_next(path.clone()))
            .await?;
        assert_eq!(status, expected, "{name} {path}: {refused}");
    }
    assert_ne!(harness.run_state().await?, "SUCCEEDED");

    // A legitimate path outside the reserved shape, written by a worker that
    // holds storage credentials, is still accepted and verified.
    let legacy = "outputs/legacy-worker/result.parquet";
    let WriteResult::Success { .. } = storage
        .put_raw(legacy, body.clone(), WritePrecondition::DoesNotExist)
        .await?
    else {
        anyhow::bail!("legacy object already exists");
    };
    let legacy_meta = storage.head_raw(legacy).await?.context("legacy object")?;
    let descriptor = PublicationDescriptor::parquet_v1(
        legacy,
        legacy_meta.version,
        hex::encode(Sha256::digest(&body)),
        body.len() as u64,
    );
    let (status, accepted) = harness
        .callback_with(
            "completed",
            &next,
            json!({
                "attempt": harness.attempt + 1,
                "attemptId": "att-superseding",
                "workerId": "worker-2",
                "outcome": "SUCCEEDED",
                "output": {"rowCount": 3, "publication": descriptor},
            }),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{accepted}");
    assert_eq!(harness.run_state().await?, "SUCCEEDED");
    Ok(())
}

/// Publications outside the reserved task output keys behave exactly as
/// before the upload route: an external worker's object with a non-ASCII,
/// `~`, space or doubled-slash path is accepted and verified, and a terminal
/// replay of the bound claim is accepted again. The last two go through the
/// real object-store adapter, which normalises the doubled slash.
#[tokio::test]
async fn external_paths_outside_the_reserved_keys_are_accepted_as_before() -> Result<()> {
    let memory = || -> Arc<dyn StorageBackend> { Arc::new(MemoryBackend::new()) };
    for (external, backend) in [
        ("outputs/caf\u{e9}/result.parquet", memory()),
        ("outputs/~customer/result.parquet", memory()),
        ("outputs/with space/result.parquet", object_store_backend()),
        ("outputs//external/result.parquet", object_store_backend()),
    ] {
        let harness = Harness::new(backend, DEFAULT_CAP).await?;
        let token = harness.token();
        let body = parquet_bytes(&[1, 2]);
        let WriteResult::Success { .. } = harness
            .storage
            .put_raw(external, body.clone(), WritePrecondition::DoesNotExist)
            .await?
        else {
            anyhow::bail!("{external} already exists");
        };
        let meta = harness
            .storage
            .head_raw(external)
            .await?
            .context("external object")?;
        let descriptor = serde_json::to_value(PublicationDescriptor::parquet_v1(
            external,
            meta.version,
            hex::encode(Sha256::digest(&body)),
            body.len() as u64,
        ))?;

        let (status, completed) = harness
            .replay_success(&token, Some(descriptor.clone()))
            .await?;
        assert_eq!(status, StatusCode::OK, "{external}: {completed}");
        assert_eq!(harness.run_state().await?, "SUCCEEDED", "{external}");

        let (status, replayed) = harness.replay_success(&token, Some(descriptor)).await?;
        assert_eq!(
            status,
            StatusCode::OK,
            "terminal replay of {external}: {replayed}"
        );
        let (status, inspected) = send(
            &harness.router,
            Method::GET,
            &format!("/api/v1/tasks/{}/publication", harness.task_id),
            Some(&token),
            Body::empty(),
            None,
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "{external}: {inspected}");
        assert_eq!(inspected["publication"]["objectPath"], external);
    }
    Ok(())
}

impl Harness {
    fn log_uri(&self, attempt: u32, attempt_id: &str) -> String {
        format!(
            "/api/v1/tasks/{}/logs?attempt={attempt}&attemptId={attempt_id}",
            self.task_id
        )
    }

    async fn log_upload(
        &self,
        token: Option<&str>,
        attempt: u32,
        body: Body,
    ) -> Result<(StatusCode, Value)> {
        send(
            &self.router,
            Method::POST,
            &self.log_uri(attempt, &self.attempt_id),
            token,
            body,
            Some("application/octet-stream"),
        )
        .await
    }
}

const LOG_BODY: &[u8] = b"\0\0\0\x05hello world";
const LOG_CONTENT_LIMIT: usize = 2 * 1024 * 1024;

#[tokio::test]
async fn retired_user_log_upload_checks_scope_without_polling_the_body() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let user = user_jwt();
    for (workspace, bearer, expected) in [
        (WORKSPACE, None, StatusCode::UNAUTHORIZED),
        ("foreign", Some(user.as_str()), StatusCode::NOT_FOUND),
        (WORKSPACE, Some(user.as_str()), StatusCode::GONE),
    ] {
        let (body, polled) = watched_body();
        let (status, rejected) = send(
            &harness.router,
            Method::POST,
            &format!(
                "/api/v1/workspaces/{workspace}/runs/{}/logs",
                harness.run_id
            ),
            bearer,
            body,
            Some("application/json"),
        )
        .await?;
        assert_eq!(status, expected, "{rejected}");
        assert!(!polled.load(Ordering::SeqCst), "body polled for {expected}");
    }
    Ok(())
}

#[tokio::test]
async fn task_logs_refuse_unprovisioned_scopes_and_inactive_attempts_before_polling() -> Result<()>
{
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let token = harness.token();
    let unprovisioned_workspace = harness.scoped_token_for(
        TENANT,
        "foreign",
        &harness.task_id,
        harness.attempt,
        &harness.attempt_id,
    );
    let unprovisioned_tenant = harness.scoped_token_for(
        "foreign",
        WORKSPACE,
        &harness.task_id,
        harness.attempt,
        &harness.attempt_id,
    );
    for (bearer, attempt, expected) in [
        (None, harness.attempt, StatusCode::UNAUTHORIZED),
        (
            Some(unprovisioned_workspace.as_str()),
            harness.attempt,
            StatusCode::CONFLICT,
        ),
        (
            Some(unprovisioned_tenant.as_str()),
            harness.attempt,
            StatusCode::CONFLICT,
        ),
        (
            Some(token.as_str()),
            harness.attempt + 1,
            StatusCode::CONFLICT,
        ),
    ] {
        let (body, polled) = watched_body();
        let (status, rejected) = harness.log_upload(bearer, attempt, body).await?;
        assert_eq!(status, expected, "{rejected}");
        assert!(!polled.load(Ordering::SeqCst));
    }
    Transition::Supersession.apply(&harness, &token).await?;
    let (body, polled) = watched_body();
    let (status, rejected) = harness
        .log_upload(Some(&token), harness.attempt, body)
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{rejected}");
    assert_eq!(rejected["error"], "invalid_token");
    assert!(!polled.load(Ordering::SeqCst));
    Ok(())
}

#[tokio::test]
async fn task_logs_are_create_only_and_readable_until_and_after_completion() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let token = harness.token();
    let user = user_jwt();
    let log_url = format!(
        "/api/v1/workspaces/{WORKSPACE}/runs/{}/logs",
        harness.run_id
    );
    let (status, rejected) = send(
        &harness.router,
        Method::POST,
        &log_url,
        Some(&user),
        Body::from(
            json!({"taskKey": harness.task_key, "attempt": harness.attempt, "stdout": "user"})
                .to_string(),
        ),
        Some("application/json"),
    )
    .await?;
    assert_eq!(status, StatusCode::GONE, "{rejected}");
    assert!(
        rejected["message"]
            .as_str()
            .is_some_and(|message| message.contains("/api/v1/tasks/{task_id}/logs"))
    );

    let (status, uploaded) = harness
        .log_upload(Some(&token), harness.attempt, Body::from(LOG_BODY))
        .await?;
    assert_eq!(status, StatusCode::OK, "{uploaded}");
    assert_eq!(
        uploaded["path"],
        format!(
            "logs/{}/{}/attempt-{}.log",
            harness.run_id, harness.task_key, harness.attempt
        )
    );
    let (status, duplicate) = harness
        .log_upload(Some(&token), harness.attempt, Body::from(LOG_BODY))
        .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{duplicate}");
    assert_eq!(duplicate["error"], "logs_already_exist");
    harness.complete(&token, "SUCCEEDED", false).await?;
    let (body, polled) = watched_body();
    let (status, rejected) = harness
        .log_upload(Some(&token), harness.attempt, body)
        .await?;
    assert_eq!(status, StatusCode::GONE, "{rejected}");
    assert_eq!(rejected["error"], "task_expired");
    assert_eq!(rejected["state"], "SUCCEEDED");
    assert!(!polled.load(Ordering::SeqCst));

    let (status, content) = send(
        &harness.router,
        Method::GET,
        &log_url,
        Some(&user),
        Body::empty(),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert!(
        content
            .as_str()
            .unwrap_or_default()
            .contains("=== stdout ===\nhello\n=== stderr ===\n world\n")
    );
    Ok(())
}

#[tokio::test]
async fn retired_user_log_upload_does_not_fill_a_terminal_attempt_without_logs() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    harness
        .complete(&harness.token(), "SUCCEEDED", false)
        .await?;
    let user = user_jwt();
    let log_url = format!(
        "/api/v1/workspaces/{WORKSPACE}/runs/{}/logs",
        harness.run_id
    );
    let (status, rejected) = send(
        &harness.router,
        Method::POST,
        &log_url,
        Some(&user),
        Body::from(
            json!({"taskKey": harness.task_key, "attempt": harness.attempt, "stdout": "user"})
                .to_string(),
        ),
        Some("application/json"),
    )
    .await?;
    assert_eq!(status, StatusCode::GONE, "{rejected}");
    let (status, _) = send(
        &harness.router,
        Method::GET,
        &log_url,
        Some(&user),
        Body::empty(),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn task_logs_enforce_streamed_cap_and_validate_framing() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let token = harness.token();
    // No Content-Length. The first two chunks reach the cap and the third exceeds it.
    let chunks = [
        Ok::<_, std::io::Error>(Bytes::from_static(&[0; 4])),
        Ok(Bytes::from(vec![b'x'; LOG_CONTENT_LIMIT])),
        Ok(Bytes::from_static(b"!")),
    ];
    let (status, too_large) = harness
        .log_upload(
            Some(&token),
            harness.attempt,
            Body::from_stream(futures::stream::iter(chunks)),
        )
        .await?;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{too_large}");
    assert_eq!(too_large["limitBytes"], LOG_CONTENT_LIMIT + 4);
    assert!(
        too_large["message"]
            .as_str()
            .unwrap_or_default()
            .contains("task logs")
    );

    for malformed in [b"short".as_slice(), b"\0\0\0\x01\xff"] {
        let (status, invalid) = harness
            .log_upload(Some(&token), harness.attempt, Body::from(malformed))
            .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
        assert_eq!(invalid["error"], "invalid_argument");
    }
    let mut at_limit = vec![b'x'; LOG_CONTENT_LIMIT + 4];
    at_limit.get_mut(..4).context("four-byte header")?.fill(0);
    assert_eq!(
        harness
            .log_upload(Some(&token), harness.attempt, Body::from(at_limit))
            .await?
            .0,
        StatusCode::OK
    );
    Ok(())
}

#[tokio::test]
async fn task_logs_have_separate_permits_and_recheck_after_streaming() -> Result<()> {
    let harness = Harness::with_limits(Arc::new(MemoryBackend::new()), DEFAULT_CAP, 1).await?;
    let token = harness.token();
    let bytes = Bytes::from_static(LOG_BODY);
    let (body, polled, paused) = PausedBody::new(&bytes);
    let request = Request::post(harness.log_uri(harness.attempt, &harness.attempt_id))
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/octet-stream")
        .body(body)?;
    let pending = tokio::spawn(harness.router.clone().oneshot(request));
    tokio::time::timeout(Duration::from_secs(10), polled).await??;

    let (body, polled) = watched_body();
    let (status, busy) = harness
        .log_upload(Some(&token), harness.attempt, body)
        .await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{busy}");
    assert_eq!(busy["error"], "log_upload_capacity_exhausted");
    assert!(
        busy["message"]
            .as_str()
            .unwrap_or_default()
            .contains("task log uploads")
    );
    assert!(!polled.load(Ordering::SeqCst));
    let (status, _) = harness
        .upload(
            &token,
            harness.attempt,
            &harness.attempt_id,
            parquet_bytes(&[1]),
        )
        .await?;
    assert_eq!(status, StatusCode::CREATED);

    harness.complete(&token, "FAILED", false).await?;
    paused.release();
    let (status, rejected) = response_json(pending.await??).await?;
    assert_eq!(status, StatusCode::GONE, "{rejected}");
    assert_eq!(rejected["state"], "FAILED");
    assert!(
        harness
            .storage
            .head_raw(&format!(
                "logs/{}/{}/attempt-{}.log",
                harness.run_id, harness.task_key, harness.attempt
            ))
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn task_logs_fail_closed_when_storage_fails() -> Result<()> {
    let backend = Arc::new(OutputReadFailures::default());
    let harness = Harness::new(backend.clone(), DEFAULT_CAP).await?;
    let token = harness.token();
    backend.fail_log_writes.store(true, Ordering::SeqCst);
    let (status, error) = harness
        .log_upload(Some(&token), harness.attempt, Body::from(LOG_BODY))
        .await?;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{error}");
    assert!(error.get("path").is_none());
    backend.fail_log_writes.store(false, Ordering::SeqCst);
    let (status, stored) = harness
        .log_upload(Some(&token), harness.attempt, Body::from(LOG_BODY))
        .await?;
    assert_eq!(status, StatusCode::OK, "{stored}");
    Ok(())
}

#[tokio::test]
async fn task_log_auth_refusals_have_a_log_callback_metric() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), DEFAULT_CAP).await?;
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (status, _) = harness
        .log_upload(None, harness.attempt, Body::empty())
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let metrics = recorder.handle().render();
    assert!(
        metrics.lines().any(|line| {
            line.starts_with("arco_orch_callback_errors_total{")
                && line.contains(r#"handler="upload_task_logs""#)
                && line.contains(r#"result="401""#)
        }),
        "{metrics}"
    );
    Ok(())
}
