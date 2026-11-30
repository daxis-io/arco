//! `PUT /api/v1/tasks/{taskId}/output` route tests.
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
use arco_worker_contract::callback_task_id;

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

fn config(task_output_max_bytes: u64) -> Config {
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
    storage: ScopedStorage,
    run_id: String,
    task_key: String,
    task_id: String,
    attempt: u32,
    attempt_id: String,
}

impl Harness {
    async fn new(backend: Arc<dyn StorageBackend>, task_output_max_bytes: u64) -> Result<Self> {
        let router = ServerBuilder::new()
            .config(config(task_output_max_bytes))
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

        let storage = ScopedStorage::new(backend, TENANT, WORKSPACE)?;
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
        mint_task_token_for_attempt(
            &task_token_config(),
            task_id,
            TENANT,
            WORKSPACE,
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
async fn uploaded_output_completes_the_run_through_the_unchanged_verifier() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), 32 * 1024 * 1024).await?;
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
    let (status, completed) = harness
        .callback_with(
            "completed",
            &token,
            json!({
                "attempt": harness.attempt,
                "attemptId": harness.attempt_id,
                "workerId": "worker-1",
                "outcome": "SUCCEEDED",
                "output": {"rowCount": 3, "byteSize": body.len(), "publication": publication},
            }),
        )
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
    Ok(())
}

#[tokio::test]
async fn upload_is_authenticated_only_by_the_task_token() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), 32 * 1024 * 1024).await?;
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
async fn stale_and_terminal_attempts_are_rejected_like_the_callbacks() -> Result<()> {
    let harness = Harness::new(Arc::new(MemoryBackend::new()), 32 * 1024 * 1024).await?;
    let current = harness.token();
    let superseded = harness.token_for(&harness.task_id, harness.attempt, "att-superseded");

    // (token, attempt, attemptId) → status, checked against the heartbeat
    // callback with the same attempt identity.
    let cases = [
        (
            "token scoped to a superseded attempt",
            &superseded,
            harness.attempt,
            harness.attempt_id.clone(),
            StatusCode::UNAUTHORIZED,
        ),
        (
            "stale attempt number",
            &current,
            harness.attempt + 1,
            harness.attempt_id.clone(),
            StatusCode::CONFLICT,
        ),
        (
            "stale attempt id",
            &current,
            harness.attempt,
            "att-superseded".to_string(),
            StatusCode::CONFLICT,
        ),
    ];
    for (name, token, attempt, attempt_id, expected) in cases {
        let (upload, body) = harness
            .upload(token, attempt, &attempt_id, parquet_bytes(&[1]))
            .await?;
        let (heartbeat, _) = harness
            .callback("heartbeat", token, attempt, &attempt_id)
            .await?;
        assert_eq!(upload, expected, "{name}: {body}");
        assert_eq!(upload, heartbeat, "{name}: upload and heartbeat must agree");
    }
    assert!(harness.stored_output().await?.is_none());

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
    let (heartbeat, _) = harness
        .callback("heartbeat", &current, harness.attempt, &harness.attempt_id)
        .await?;
    assert_eq!(upload, StatusCode::GONE, "terminal task: {body}");
    assert_eq!(upload, heartbeat);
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
    let harness = Harness::new(Arc::new(MemoryBackend::new()), 32 * 1024 * 1024).await?;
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
    let harness = Harness::new(backend.clone(), 32 * 1024 * 1024).await?;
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
