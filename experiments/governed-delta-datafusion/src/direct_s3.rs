//! Opt-in UC READ session proof for the exact fixture admitted by catalog_sts_preflight.

use std::ffi::{OsStr, OsString};
use std::io::{self, IsTerminal, Read, Write};
use std::process::{Command, ExitCode, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

use chrono::{DateTime, Utc};
use datafusion::arrow::json::ArrayWriter;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use deltalake::DeltaTableBuilder;
use object_store::aws::AmazonS3Builder;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
};
use object_store::path::Path;
use object_store::prefix::PrefixStore;
use object_store::{ClientOptions, ObjectStore, RetryConfig};
use reqwest::header::{CACHE_CONTROL, HeaderMap, HeaderName};
use reqwest::{Client, Method, StatusCode, Url};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

#[path = "direct_r2.rs"]
mod r2;

const SQL: &str = "SELECT COUNT(*) AS row_count, SUM(amount) AS total_amount FROM fixture";
const READ_PATH: &str = "/api/2.1/unity-catalog/temporary-table-credentials";
const TTL_SECONDS: i64 = 900;
const INPUT_LIMIT: usize = 16 * 1024;
const USAGE: &str =
    "usage: catalog-direct-s3 run PREFLIGHT_BIN APPROVAL APPROVED_SHA256 OBSERVED_TARGET BINDING";
type ProofResult<T> = Result<T, &'static str>;

#[derive(Deserialize)]
struct Preflight {
    schema_version: u32,
    preflight: String,
    approval_sha256: String,
    observed_target_sha256: String,
    binding_sha256: String,
    admitted_read: Binding,
    expected_read: Expected,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    origin: String,
    authorization_expires_at: DateTime<Utc>,
    tenant: String,
    workspace: String,
    table_id: Uuid,
    url: String,
    region: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Expected {
    delta_version: u64,
    row_count: u64,
    total_amount: i64,
}

fn admit(args: &[OsString]) -> ProofResult<Preflight> {
    let [mode, preflight_bin, approval, digest, target, binding] = args else {
        return Err(USAGE);
    };
    if mode != "run" {
        return Err(USAGE);
    }
    let preflight_bin =
        std::fs::canonicalize(preflight_bin).map_err(|_| "preflight_unavailable")?;
    let output = Command::new(preflight_bin)
        .arg("preflight")
        .args([approval, digest, target, binding])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .map_err(|_| "preflight_unavailable")?;
    if !output.status.success() {
        return Err("preflight_rejected");
    }
    parse_admission(&output.stdout, digest)
}

fn read_endpoint(origin: &str) -> ProofResult<Url> {
    let mut url = Url::parse(origin).map_err(|_| "invalid_admitted_origin")?;
    if url.scheme() != "https"
        || origin.strip_suffix('/').unwrap_or(origin) != url.origin().ascii_serialization()
    {
        return Err("invalid_admitted_origin");
    }
    url.set_path(READ_PATH);
    Ok(url)
}

fn parse_admission(bytes: &[u8], digest: &OsStr) -> ProofResult<Preflight> {
    let admission: Preflight =
        serde_json::from_slice(bytes).map_err(|_| "invalid_preflight_receipt")?;
    if admission.schema_version != 1
        || admission.preflight != "passed"
        || digest != admission.approval_sha256.as_str()
        || admission.expected_read.row_count == 0
    {
        return Err("invalid_preflight_receipt");
    }
    read_endpoint(&admission.admitted_read.origin)?;
    Ok(admission)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Session {
    aws_temp_credentials: Credentials,
    expiration_time: i64,
    url: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Credentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
}

fn parse_session(body: &[u8], url: &str, now: i64) -> ProofResult<Session> {
    let session: Session = serde_json::from_slice(body).map_err(|_| "invalid_read_session")?;
    if session.url != url {
        return Err("session_url_mismatch");
    }
    if session.expiration_time <= now || session.expiration_time > now + TTL_SECONDS * 1000 {
        return Err("session_expiry_invalid");
    }
    let creds = &session.aws_temp_credentials;
    if [
        &creds.access_key_id,
        &creds.secret_access_key,
        &creds.session_token,
    ]
    .into_iter()
    .any(|value| value.is_empty() || !value.bytes().all(|b| b.is_ascii_graphic()))
    {
        return Err("invalid_read_session");
    }
    Ok(session)
}

fn client_builder() -> reqwest::ClientBuilder {
    Client::builder()
        .https_only(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .tls_built_in_native_certs(false)
        .timeout(Duration::from_secs(30))
}

fn client() -> ProofResult<Client> {
    client_builder().build().map_err(|_| "http_client_failed")
}

fn single_header(headers: &HeaderMap, name: HeaderName, expected: &str) -> bool {
    let all = headers.get_all(name);
    let mut values = all.iter();
    values.next().is_some_and(|value| value == expected) && values.next().is_none()
}

async fn vend(
    client: &Client,
    binding: &Binding,
    token: &str,
    request_id: &str,
) -> ProofResult<Session> {
    let endpoint = read_endpoint(&binding.origin)?;
    let remaining = (binding.authorization_expires_at - Utc::now())
        .to_std()
        .ok()
        .filter(|remaining| !remaining.is_zero())
        .ok_or("operator_authorization_expired")?;
    let result = tokio::time::timeout(remaining, async {
        let mut response = client
            .post(endpoint)
            .bearer_auth(token)
            .header("x-request-id", request_id)
            .header("x-tenant-id", &binding.tenant)
            .header("x-workspace-id", &binding.workspace)
            .json(&json!({
                "table_id": binding.table_id,
                "operation": "READ",
                "requested_ttl_seconds": TTL_SECONDS,
            }))
            .send()
            .await
            .map_err(|_| "read_request_failed")?;
        if response.status() != StatusCode::OK {
            return Err("read_request_rejected");
        }
        let headers = response.headers();
        if !single_header(headers, HeaderName::from_static("x-request-id"), request_id)
            || !single_header(headers, CACHE_CONTROL, "no-store")
        {
            return Err("read_response_headers_invalid");
        }
        if response
            .content_length()
            .is_some_and(|length| length > INPUT_LIMIT as u64)
        {
            return Err("read_response_too_large");
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| "read_response_failed")? {
            if chunk.len() > INPUT_LIMIT - body.len() {
                return Err("read_response_too_large");
            }
            body.extend_from_slice(&chunk);
        }
        parse_session(&body, &binding.url, Utc::now().timestamp_millis())
    })
    .await
    .map_err(|_| "operator_authorization_expired")?;
    if Utc::now() >= binding.authorization_expires_at {
        return Err("operator_authorization_expired");
    }
    result
}

#[derive(Debug, Default)]
struct Reads {
    executing: AtomicBool,
    log_list: AtomicBool,
    log_get: AtomicBool,
    data_get_during_execution: AtomicBool,
}

impl Reads {
    fn complete(&self) -> bool {
        self.log_list.load(Relaxed)
            && self.log_get.load(Relaxed)
            && self.data_get_during_execution.load(Relaxed)
    }
}

#[derive(Debug, Clone)]
struct S3Transport {
    http: HttpClient,
    host: String,
    prefix: String,
    expires_at: DateTime<Utc>,
    reads: Arc<Reads>,
}

impl HttpConnector for S3Transport {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

enum ReadKind {
    LogList,
    LogGet,
    DataGet,
    Other,
}

fn object_kind(method: &Method, key: &str, log_prefix: &str) -> ReadKind {
    match key.strip_prefix(log_prefix) {
        Some(log)
            if method == Method::GET && (log.ends_with(".json") || log.ends_with(".parquet")) =>
        {
            ReadKind::LogGet
        }
        None if method == Method::GET && key.ends_with(".parquet") => ReadKind::DataGet,
        _ => ReadKind::Other,
    }
}

fn refused(reason: &'static str) -> HttpError {
    HttpError::new(HttpErrorKind::Decode, io::Error::other(reason))
}

fn remaining(expires_at: DateTime<Utc>) -> Result<Duration, HttpError> {
    (expires_at - Utc::now())
        .to_std()
        .ok()
        .filter(|d| !d.is_zero())
        .ok_or_else(|| refused("read_expired"))
}

async fn execute(
    http: &HttpClient,
    reads: &Reads,
    deadline: Duration,
    kind: ReadKind,
    request: HttpRequest,
) -> Result<HttpResponse, HttpError> {
    let executing = reads.executing.load(Relaxed);
    let response = tokio::time::timeout(deadline, http.execute(request))
        .await
        .map_err(|_| refused("read_expired"))??;
    if response.status().is_success() {
        match kind {
            ReadKind::LogList => reads.log_list.store(true, Relaxed),
            ReadKind::LogGet => reads.log_get.store(true, Relaxed),
            ReadKind::DataGet if executing => reads.data_get_during_execution.store(true, Relaxed),
            _ => {}
        }
    }
    Ok(response)
}

impl S3Transport {
    fn classify(&self, request: &HttpRequest) -> Option<ReadKind> {
        let url = Url::parse(&request.uri().to_string()).ok()?;
        if url.scheme() != "https"
            || url.host_str() != Some(&self.host)
            || url.port().is_some()
            || !matches!(*request.method(), Method::GET | Method::HEAD)
        {
            return None;
        }
        let key = url.path().strip_prefix('/')?;
        let log_prefix = format!("{}_delta_log/", self.prefix);
        if key.is_empty() && request.method() == Method::GET {
            let mut params = url.query_pairs();
            return params
                .find(|(name, _)| name == "prefix")
                .filter(|(_, value)| value.starts_with(&log_prefix))
                .map(|_| ReadKind::LogList);
        }
        if !key.starts_with(&self.prefix) || url.query().is_some() {
            return None;
        }
        Some(object_kind(request.method(), key, &log_prefix))
    }
}

#[async_trait::async_trait]
impl HttpService for S3Transport {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let deadline = remaining(self.expires_at)?;
        let kind = self
            .classify(&request)
            .ok_or_else(|| refused("s3_scope_rejected"))?;
        execute(&self.http, &self.reads, deadline, kind, request).await
    }
}

async fn query(store: Arc<dyn ObjectStore>, expected: &Expected, reads: &Reads) -> ProofResult<()> {
    // Use the same registry-only URI as the governed preview proof.
    let uri = Url::parse("memory:///").map_err(|_| "registry_uri_invalid")?;
    let table = DeltaTableBuilder::from_url(uri.clone())
        .map_err(|_| "delta_builder_failed")?
        .with_storage_backend(store, uri)
        .with_version(expected.delta_version)
        .load()
        .await
        .map_err(|_| "delta_load_failed")?;
    if table.version() != Some(expected.delta_version) {
        return Err("delta_version_mismatch");
    }
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let local = Url::parse("file:///").map_err(|_| "registry_uri_invalid")?;
    ctx.runtime_env()
        .deregister_object_store(&local)
        .map_err(|_| "registry_scope_failed")?;
    let provider = table
        .table_provider()
        .await
        .map_err(|_| "delta_provider_failed")?;
    ctx.register_table("fixture", provider)
        .map_err(|_| "delta_registration_failed")?;
    let plan = ctx
        .sql(SQL)
        .await
        .map_err(|_| "sql_planning_failed")?
        .create_physical_plan()
        .await
        .map_err(|_| "sql_planning_failed")?;
    if !displayable(plan.as_ref())
        .indent(false)
        .to_string()
        .contains("DeltaScanExec")
    {
        return Err("delta_scan_missing");
    }
    reads.executing.store(true, Relaxed);
    let batches = collect(plan, ctx.task_ctx()).await;
    reads.executing.store(false, Relaxed);
    let batches = batches.map_err(|_| "sql_execution_failed")?;
    let mut writer = ArrayWriter::new(Vec::new());
    writer
        .write_batches(&batches.iter().collect::<Vec<_>>())
        .map_err(|_| "aggregate_encoding_failed")?;
    writer.finish().map_err(|_| "aggregate_encoding_failed")?;
    let rows: Value =
        serde_json::from_slice(&writer.into_inner()).map_err(|_| "aggregate_encoding_failed")?;
    if rows != json!([{"row_count": expected.row_count, "total_amount": expected.total_amount}]) {
        return Err("fixture_aggregate_mismatch");
    }
    Ok(())
}

fn direct_store(
    binding: &Binding,
    creds: Credentials,
    http: HttpClient,
    deadline: DateTime<Utc>,
    reads: Arc<Reads>,
) -> ProofResult<Arc<dyn ObjectStore>> {
    if r2::is_r2_token(&creds.session_token) {
        return Err("session_provider_mismatch");
    }
    let (bucket, prefix) = binding
        .url
        .strip_prefix("s3://")
        .and_then(|url| url.split_once('/'))
        .ok_or("invalid_admitted_url")?;
    let store = AmazonS3Builder::new()
        .with_region(&binding.region)
        .with_bucket_name(bucket)
        .with_virtual_hosted_style_request(true)
        .with_access_key_id(creds.access_key_id)
        .with_secret_access_key(creds.secret_access_key)
        .with_token(creds.session_token)
        .with_retry(RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .with_http_connector(S3Transport {
            http,
            host: format!("{bucket}.s3.{}.amazonaws.com", binding.region),
            prefix: prefix.to_owned(),
            expires_at: deadline,
            reads,
        })
        .build()
        .map_err(|_| "s3_backend_failed")?;
    let prefix = Path::parse(prefix).map_err(|_| "invalid_admitted_url")?;
    Ok(Arc::new(PrefixStore::new(store, prefix)))
}

fn read_token() -> ProofResult<String> {
    let stdin = io::stdin();
    if stdin.is_terminal() {
        return Err("private_stdin_required");
    }
    let mut token = String::new();
    stdin
        .lock()
        .take(INPUT_LIMIT as u64 + 1)
        .read_to_string(&mut token)
        .map_err(|_| "invalid_read_token")?;
    let trimmed = token.trim_end_matches(['\n', '\r']);
    if trimmed.is_empty()
        || token.len() > INPUT_LIMIT
        || !trimmed.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err("invalid_read_token");
    }
    Ok(trimmed.to_owned())
}

async fn run(admission: Preflight) -> ProofResult<Value> {
    let binding = &admission.admitted_read;
    let expected = &admission.expected_read;
    let token = read_token()?;
    let request_id = Uuid::new_v4().to_string();
    let session = vend(&client()?, binding, &token, &request_id).await?;
    drop(token);
    let expires_at =
        DateTime::from_timestamp_millis(session.expiration_time).ok_or("session_expiry_invalid")?;
    let deadline = expires_at.min(binding.authorization_expires_at);
    let reads = Arc::new(Reads::default());
    let store = direct_store(
        binding,
        session.aws_temp_credentials,
        HttpClient::new(client()?),
        deadline,
        reads.clone(),
    )?;
    let remaining = (deadline - Utc::now())
        .to_std()
        .map_err(|_| "read_expired")?;
    tokio::time::timeout(remaining, query(store, expected, &reads))
        .await
        .map_err(|_| "read_expired")??;
    let completed_at = Utc::now();
    if completed_at >= deadline {
        return Err("read_expired");
    }
    if !reads.complete() {
        return Err("s3_read_evidence_missing");
    }
    Ok(json!({
        "schema_version": 1,
        "outcome": "operator_selected_direct_s3_read_passed",
        "arco_authoritative_pin_gate": "unqualified",
        "version_source": "operator_approval_fixture_expectation",
        "delta_version": expected.delta_version,
        "row_count": expected.row_count,
        "total_amount": expected.total_amount,
        "execution": {
            "transport": "direct_aws_s3",
            "credential_source": "uc_temporary_table_credentials_read",
            "delta_scan_exec": true,
            "s3_log_list": true,
            "s3_log_get": true,
            "s3_data_get_during_execution": true,
        },
        "approval_sha256": admission.approval_sha256,
        "observed_target_sha256": admission.observed_target_sha256,
        "binding_sha256": admission.binding_sha256,
        "table_id": binding.table_id,
        "region": binding.region,
        "request_id": request_id,
        "completed_at": completed_at,
        "session_expires_at": expires_at,
    }))
}

fn block_on(read: impl Future<Output = ProofResult<Value>>) -> ProofResult<Value> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|_| "runtime_failed")?
        .block_on(read)
}

fn main() -> ExitCode {
    // Upstream panics can include request or provider internals.
    std::panic::set_hook(Box::new(|_| {
        let _ = writeln!(io::stderr().lock(), "runner_panic");
    }));
    let args = std::env::args_os().skip(1).collect::<Vec<_>>();
    let result = if args.first().is_some_and(|mode| mode == "run-r2") {
        r2::admit(&args).and_then(|target| block_on(r2::run(target)))
    } else {
        admit(&args).and_then(|admission| block_on(run(admission)))
    };
    match result {
        Ok(receipt) if writeln!(io::stdout().lock(), "{receipt}").is_ok() => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(reason) => {
            let _ = writeln!(io::stderr().lock(), "{reason}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
#[path = "direct_s3_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "direct_s3_boundary_tests.rs"]
mod boundary_tests;
