use super::*;
use crate::boundary_tests::{STAGING_HOST, tls_fixture};
use crate::tests::{BUCKET, FixtureS3, LATER_LOG, LOG, PREFIX};
use futures::TryStreamExt;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use object_store::ObjectStoreExt;
use object_store::client::HttpRequestBody;
use sha2::{Digest, Sha256};
use std::convert::Infallible;
use std::sync::atomic::AtomicUsize;
use tokio::net::TcpListener;

const ACCOUNT: &str = "0123456789abcdef0123456789abcdef";
const HOST: &str = "0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com";
const BEARER: &str = "fixture-bearer";
const LONG_MS: i64 = 600_000;
// The issuer reuses its parent access key ID for every session.
const KEY_ID: &str = "fixture-r2-key";
const CONTINUATION: &str = "fixture page/2+=";

fn table_url() -> String {
    format!("s3://{BUCKET}/{PREFIX}")
}

fn target_json(url: &str) -> Value {
    json!({
        "schema_version": 1,
        "provider": "r2",
        "account_id": ACCOUNT,
        "origin": format!("https://{STAGING_HOST}"),
        "authorization_expires_at": Utc::now() + Duration::from_secs(900),
        "tenant": "fixture-tenant",
        "workspace": "fixture-workspace",
        "table_id": "019b2345-789a-7000-8000-0123456789ab",
        "url": url,
        "expected_read": {"delta_version": 0, "row_count": 2, "total_amount": 42},
    })
}

fn parse(value: &Value) -> ProofResult<Target> {
    parse_target(value.to_string().as_bytes())
}

fn r2_envelope(claims: &str) -> String {
    let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"HS256","typ":"JWT"}"#);
    let payload = URL_SAFE_NO_PAD.encode(claims);
    let signature = URL_SAFE_NO_PAD.encode("fixture-signature");
    STANDARD.encode(format!("jwt/{header}.{payload}.{signature}"))
}

/// Mirrors the claims Arco's R2 issuer signs. The times are fixed so a test can
/// rebuild a token. The reader takes expiry from the UC response.
fn r2_token(scope: &Scope, number: usize) -> String {
    let claims = json!({
        "bucket": scope.bucket,
        "actions": ["GetObject", "HeadObject", "ListObjectsV2"],
        "paths": {"prefixPaths": [scope.prefix], "objectPaths": []},
        "sub": ACCOUNT,
        "iss": KEY_ID,
        "aud": scope.host,
        "iat": 1_800_000_000,
        "exp": 1_800_000_900,
        "jti": format!("fixture-jti-{number}"),
    });
    r2_envelope(&claims.to_string())
}

/// The issuer derives each secret from the token's JWT.
fn r2_secret(token: &str) -> String {
    let decoded = STANDARD.decode(token).unwrap_or_default();
    let jwt = decoded.strip_prefix(b"jwt/").unwrap_or(&decoded);
    format!("{:x}", Sha256::digest(jwt))
}

/// One scripted UC response. Requests past the script are denied.
#[derive(Clone)]
enum Reply {
    R2 { lifetime_ms: i64 },
    Token(String),
    Denied,
}

struct Harness {
    target: Target,
    sessions: Arc<Sessions>,
    http: HttpClient,
    seen: Arc<std::sync::Mutex<Vec<Seen>>>,
    uc_calls: Arc<AtomicUsize>,
    _certs: tempfile::TempDir,
}

impl Harness {
    async fn new(target: Value, replies: &[Reply]) -> Self {
        Self::with_timing(target, replies, Duration::ZERO, Duration::ZERO).await
    }

    /// Serves the UC READ route over verified loopback TLS and R2 in process.
    async fn with_timing(
        target: Value,
        replies: &[Reply],
        renew_before: Duration,
        delay_first: Duration,
    ) -> Self {
        let certs = tempfile::tempdir().unwrap();
        let (tls, ca) = tls_fixture(certs.path());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut target = parse(&target).unwrap_or_else(|reason| panic!("{reason}"));
        target.origin = format!("https://{STAGING_HOST}:{}", addr.port());
        let scope = target.scope().unwrap();
        let url = target.url.clone();
        let uc_calls = Arc::new(AtomicUsize::new(0));
        let calls = uc_calls.clone();
        let replies = replies.to_vec();
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let tls = tls.clone();
                let (calls, replies) = (calls.clone(), replies.clone());
                let (scope, url) = (scope.clone(), url.clone());
                tokio::spawn(async move {
                    let socket = tls.accept(socket).await.unwrap();
                    let service = service_fn(move |request| {
                        let number = calls.fetch_add(1, Relaxed) + 1;
                        let reply = replies.get(number - 1).cloned().unwrap_or(Reply::Denied);
                        uc_reply(request, reply, number, scope.clone(), url.clone())
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        let uc = client_builder()
            .add_root_certificate(ca)
            .resolve(STAGING_HOST, addr)
            .build()
            .unwrap();
        let seen = Arc::default();
        Self {
            sessions: Sessions::new(&target, uc, BEARER.into(), renew_before).unwrap(),
            http: HttpClient::new(FixtureR2 {
                s3: FixtureS3::new(),
                delay_first,
                paged: false,
                seen: Arc::clone(&seen),
            }),
            target,
            seen,
            uc_calls,
            _certs: certs,
        }
    }

    async fn read(&self) -> ProofResult<Value> {
        read(&self.target, self.sessions.clone(), self.http.clone()).await
    }

    fn transport(&self) -> R2Transport {
        R2Transport {
            http: self.http.clone(),
            sessions: self.sessions.clone(),
            reads: Arc::default(),
        }
    }

    fn token(&self, number: usize) -> String {
        r2_token(&self.sessions.scope, number)
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

async fn uc_reply(
    request: http::Request<Incoming>,
    reply: Reply,
    number: usize,
    scope: Scope,
    url: String,
) -> Result<http::Response<Full<Bytes>>, Infallible> {
    assert_eq!(request.method(), Method::POST);
    assert_eq!(request.uri().path(), READ_PATH);
    assert_eq!(
        request.headers()["authorization"],
        format!("Bearer {BEARER}")
    );
    let request_id = request.headers()["x-request-id"].clone();
    let body = request.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["operation"], "READ");
    let (lifetime_ms, token) = match reply {
        Reply::R2 { lifetime_ms } => (lifetime_ms, r2_token(&scope, number)),
        Reply::Token(token) => (LONG_MS, token),
        Reply::Denied => {
            return Ok(http::Response::builder()
                .status(403)
                .body(Full::default())
                .unwrap());
        }
    };
    let body = json!({
        "aws_temp_credentials": {
            "access_key_id": KEY_ID,
            "secret_access_key": r2_secret(&token),
            "session_token": token,
        },
        "expiration_time": Utc::now().timestamp_millis() + lifetime_ms,
        "url": url,
    });
    Ok(http::Response::builder()
        .header("x-request-id", request_id)
        .header("cache-control", "no-store")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap())
}

#[derive(Debug, Clone)]
struct Seen {
    method: Method,
    uri: String,
    host: String,
    token: String,
    authorization: String,
}

/// The signed S3 fixture behind path-style addressing, recording each request.
#[derive(Debug)]
struct FixtureR2 {
    s3: FixtureS3,
    delay_first: Duration,
    paged: bool,
    seen: Arc<std::sync::Mutex<Vec<Seen>>>,
}

#[async_trait::async_trait]
impl HttpService for FixtureR2 {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let first = {
            let header = |name: &str| {
                request
                    .headers()
                    .get(name)
                    .map(|value| value.to_str().unwrap().to_owned())
                    .unwrap_or_default()
            };
            let mut seen = self.seen.lock().unwrap();
            seen.push(Seen {
                method: request.method().clone(),
                uri: request.uri().to_string(),
                host: header("host"),
                token: header(TOKEN_HEADER),
                authorization: header("authorization"),
            });
            seen.len() == 1
        };
        if first {
            tokio::time::sleep(self.delay_first).await;
        }
        let path = request.uri().path().to_owned();
        let (_, key) = path[1..].split_once('/').unwrap_or_default();
        if self.paged && key.is_empty() {
            let second = list_param(&request.uri().to_string(), "continuation-token").is_some();
            let page = if second {
                self.s3.list_page(1..2, None)
            } else {
                self.s3.list_page(0..1, Some(CONTINUATION))
            };
            return Ok(http::Response::new(page.into()));
        }
        self.s3.serve(&request, key)
    }
}

fn list_param(uri: &str, name: &str) -> Option<String> {
    let url = Url::parse(uri).unwrap();
    url.query_pairs()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

fn request(method: Method, url: &str, token: &str) -> HttpRequest {
    http::Request::builder()
        .method(method)
        .uri(url)
        .header(TOKEN_HEADER, token)
        .body(HttpRequestBody::from(Vec::new()))
        .unwrap()
}

#[tokio::test]
async fn pinned_version_returns_expected_rows_through_the_delta_provider() {
    let mut harness = Harness::new(
        target_json(&table_url()),
        &[Reply::R2 {
            lifetime_ms: LONG_MS,
        }],
    )
    .await;
    // `query` fails with delta_scan_missing unless the plan holds DeltaScanExec.
    let receipt = harness.read().await.unwrap();
    assert_eq!(receipt["delta_version"], 0);
    assert_eq!(receipt["row_count"], 2);
    assert_eq!(receipt["total_amount"], 42);
    assert_eq!(receipt["execution"]["delta_scan_exec"], true);

    let seen = harness.seen();
    let base = format!("https://{HOST}/{BUCKET}");
    let got = |uri: String| {
        seen.iter()
            .any(|request| request.method == Method::GET && request.uri == uri)
    };
    assert!(
        seen.iter()
            .any(|request| request.uri.starts_with(&format!("{base}?"))
                && request.uri.contains("list-type=2"))
    );
    assert!(got(format!("{base}/{PREFIX}{LOG}")));
    assert!(got(format!("{base}/{PREFIX}part.parquet")));

    // Version 1 loads and scans, and its aggregate differs because its commit
    // removes the rows. So the pin selected version 0 above.
    harness.target.expected_read.delta_version = 1;
    assert_eq!(
        harness.read().await.err(),
        Some("fixture_aggregate_mismatch")
    );
    let later_log = format!("{base}/{PREFIX}{LATER_LOG}");
    assert!(
        harness.seen()[seen.len()..]
            .iter()
            .any(|request| request.uri == later_log)
    );
}

#[tokio::test]
async fn paged_log_list_keeps_the_exact_prefix_on_the_continuation() {
    let mut harness = Harness::new(
        target_json(&table_url()),
        &[Reply::R2 {
            lifetime_ms: LONG_MS,
        }],
    )
    .await;
    harness.http = HttpClient::new(FixtureR2 {
        s3: FixtureS3::new(),
        delay_first: Duration::ZERO,
        paged: true,
        seen: harness.seen.clone(),
    });
    let store = store(
        harness.sessions.clone(),
        harness.http.clone(),
        Arc::default(),
    )
    .unwrap();
    let logs: Vec<_> = store
        .list(Some(&Path::from("_delta_log")))
        .try_collect()
        .await
        .unwrap();
    let names: Vec<_> = logs.iter().map(|log| log.location.as_ref()).collect();
    assert_eq!(names, [LOG, LATER_LOG]);
    let log_prefix = format!("{PREFIX}_delta_log/");
    let seen = harness.seen();
    assert_eq!(seen.len(), 2);
    for (request, continuation) in seen.iter().zip([None, Some(CONTINUATION)]) {
        assert_eq!(
            list_param(&request.uri, "prefix").as_deref(),
            Some(log_prefix.as_str())
        );
        assert_eq!(
            list_param(&request.uri, "continuation-token").as_deref(),
            continuation
        );
    }

    // Version 1 exists only on the second page, so delta-rs must follow it.
    harness.target.expected_read.delta_version = 1;
    assert_eq!(
        harness.read().await.err(),
        Some("fixture_aggregate_mismatch")
    );
}

#[tokio::test]
async fn requests_carry_the_session_token_and_sign_region_auto_on_the_r2_host() {
    for (jurisdiction, suffix) in [
        (Value::Null, ""),
        (json!("eu"), ".eu"),
        (json!("fedramp"), ".fedramp"),
        (json!("us"), ".us"),
    ] {
        let mut target = target_json(&table_url());
        target["jurisdiction"] = jurisdiction;
        let harness = Harness::new(
            target,
            &[Reply::R2 {
                lifetime_ms: LONG_MS,
            }],
        )
        .await;
        harness.read().await.unwrap();
        let host = format!("{ACCOUNT}{suffix}.r2.cloudflarestorage.com");
        let seen = harness.seen();
        assert!(!seen.is_empty());
        for request in seen {
            assert!(request.uri.starts_with(&format!("https://{host}/{BUCKET}")));
            assert_eq!(request.host, host);
            assert_eq!(request.token, harness.token(1));
            let auth = &request.authorization;
            assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=fixture-r2-key/"));
            assert!(auth.contains("/auto/s3/aws4_request, SignedHeaders="));
            let signed = auth.split("SignedHeaders=").nth(1).unwrap();
            let signed = signed.split(',').next().unwrap();
            assert!(signed.split(';').any(|name| name == "host"));
            assert!(signed.split(';').any(|name| name == TOKEN_HEADER));
        }
    }
}

#[tokio::test]
async fn client_boundary_refuses_out_of_scope_requests_before_network_io() {
    let harness = Harness::new(
        target_json("s3://fixture-bucket/tables/a/"),
        &[Reply::R2 {
            lifetime_ms: LONG_MS,
        }],
    )
    .await;
    harness.sessions.current().await.unwrap();
    let token = harness.token(1);
    let transport = harness.transport();
    let base = format!("https://{HOST}/fixture-bucket");
    let object = format!("{base}/tables/a/part.parquet");

    // Controls: in-scope requests pass, so the refusals below are specific.
    assert!(
        transport
            .call(request(Method::GET, &object, &token))
            .await
            .is_ok()
    );
    assert_eq!(harness.seen().len(), 1);
    let encoded = format!("{base}/tables/a/day%3D1%252F2/part.parquet");
    assert!(
        transport
            .classify(&request(Method::GET, &encoded, &token))
            .is_some()
    );
    let list = format!("{base}?list-type=2&prefix=tables%2Fa%2F_delta_log%2F");
    assert!(matches!(
        transport.classify(&request(Method::GET, &list, &token)),
        Some(ReadKind::LogList)
    ));

    // The transport would resolve this accepted URI to the sibling table.
    let sibling = format!(r"{base}/tables/a/..\ab/part.parquet");
    let uri = request(Method::GET, &sibling, &token).uri().to_string();
    assert_eq!(
        Url::parse(&uri).unwrap().path(),
        "/fixture-bucket/tables/ab/part.parquet"
    );

    for method in [Method::PUT, Method::POST, Method::DELETE, Method::PATCH] {
        assert!(
            transport
                .call(request(method.clone(), &object, &token))
                .await
                .is_err(),
            "{method}"
        );
    }
    let other_account = "f".repeat(32);
    for url in [
        // Host and account.
        format!("https://{other_account}.r2.cloudflarestorage.com/fixture-bucket/tables/a/x"),
        format!("https://{ACCOUNT}.eu.r2.cloudflarestorage.com/fixture-bucket/tables/a/x"),
        format!("https://fixture-bucket.{HOST}/tables/a/x"),
        format!("https://{HOST}:8443/fixture-bucket/tables/a/x"),
        format!("https://user@{HOST}/fixture-bucket/tables/a/x"),
        format!("http://{HOST}/fixture-bucket/tables/a/x"),
        "https://fixture-bucket.s3.us-east-2.amazonaws.com/tables/a/x".into(),
        // Bucket.
        format!("https://{HOST}/other-bucket/tables/a/x"),
        format!("https://{HOST}/fixture-bucket-2/tables/a/x"),
        format!("https://{HOST}/"),
        // Sibling and ancestor keys.
        format!("{base}/tables/ab/part.parquet"),
        format!("{base}/tables/b/part.parquet"),
        format!("{base}/tables/a"),
        format!("{base}/tables/a/"),
        format!("{base}/tables/part.parquet"),
        format!("{object}?versionId=1"),
        // Unscoped, ancestor, sibling and ambiguous LIST.
        base.clone(),
        format!("{base}?list-type=2"),
        format!("{base}?list-type=2&prefix="),
        format!("{base}?list-type=2&prefix=tables%2F"),
        format!("{base}?list-type=2&prefix=tables%2Fa"),
        format!("{base}?list-type=2&prefix=tables%2Fa%2F"),
        format!("{base}?list-type=2&prefix=tables%2Fab%2F_delta_log%2F"),
        format!("{base}?list-type=2&prefix=tables%2Fa%2F_delta_log%2F..%2F..%2Fab%2F"),
        format!("{list}&prefix=tables%2Fab%2F"),
        format!("{list}&uploads="),
        // Dot segments and percent-encoded spellings.
        format!("{base}/tables/a/../ab/part.parquet"),
        format!("{base}/tables/a/./part.parquet"),
        format!("{base}/tables/a//part.parquet"),
        format!("{base}//tables/a/part.parquet"),
        format!("{base}/tables/a/%2e%2e/ab/part.parquet"),
        format!("{base}/tables/a/%2E%2E/ab/part.parquet"),
        format!("{base}/tables/a/..%2Fab/part.parquet"),
        format!("{base}/tables/a%2Fpart.parquet"),
        format!("{base}/tables/a/..%5Cab/part.parquet"),
        format!("{base}/tables/a/%252E%252E/ab/part.parquet"),
        format!("{base}/tables/a/%252e%252e%252fab/part.parquet"),
        format!("{base}/tables/%61/part.parquet"),
        format!("{base}/tables/a%62/part.parquet"),
        format!("{base}/tables/a/bad%zz"),
        // Literal backslashes, which URL parsing turns into separators.
        sibling,
        format!(r"{base}/tables/a\..\ab/part.parquet"),
        format!(r"{base}/tables/a/\..\..\ab/part.parquet"),
        format!(r"{base}/tables/a/x\part.parquet"),
        format!(r"{base}/tables\a/part.parquet"),
        format!(r"{base}\..\other-bucket/tables/a/part.parquet"),
    ] {
        assert!(
            transport
                .call(request(Method::GET, &url, &token))
                .await
                .is_err(),
            "{url}"
        );
    }
    let mut wrong_host_header = request(Method::GET, &object, &token);
    wrong_host_header
        .headers_mut()
        .insert("host", "other.example.invalid".parse().unwrap());
    assert!(transport.call(wrong_host_header).await.is_err());

    // The same boundary sits under the store handed to delta-rs.
    let store = store(
        harness.sessions.clone(),
        harness.http.clone(),
        Arc::default(),
    )
    .unwrap();
    let path = Path::from("part.parquet");
    assert!(store.put(&path, "changed".into()).await.is_err());
    assert!(store.delete(&path).await.is_err());
    assert_eq!(harness.seen().len(), 1);
}

#[tokio::test]
async fn expired_session_is_refused_before_any_r2_request() {
    let harness = Harness::new(
        target_json(&table_url()),
        &[Reply::R2 { lifetime_ms: -1000 }],
    )
    .await;
    assert_eq!(harness.read().await.err(), Some("session_expiry_invalid"));
    assert_eq!(harness.uc_calls.load(Relaxed), 1);
    assert!(harness.seen().is_empty());
}

// The first R2 response outlasts the first session's renewal point.
const RENEW_TEST_LIFETIME_MS: i64 = 8000;
const RENEW_TEST_BEFORE: Duration = Duration::from_secs(4);
const RENEW_TEST_DELAY: Duration = Duration::from_millis(4200);

#[tokio::test]
async fn renewal_uses_a_newly_issued_session() {
    let harness = Harness::with_timing(
        target_json(&table_url()),
        &[
            Reply::R2 {
                lifetime_ms: RENEW_TEST_LIFETIME_MS,
            },
            Reply::R2 {
                lifetime_ms: LONG_MS,
            },
        ],
        RENEW_TEST_BEFORE,
        RENEW_TEST_DELAY,
    )
    .await;
    let receipt = harness.read().await.unwrap();
    assert_eq!(receipt["credential_sessions"], 2);
    assert_eq!(harness.uc_calls.load(Relaxed), 2);
    let seen = harness.seen();
    let renewed_at = seen
        .iter()
        .position(|request| request.token == harness.token(2))
        .expect("no request used the renewed session");
    assert!(renewed_at > 0);
    for (index, request) in seen.iter().enumerate() {
        let number = if index < renewed_at { 1 } else { 2 };
        assert_eq!(request.token, harness.token(number));
        let key = format!("Credential={KEY_ID}/");
        assert!(request.authorization.contains(&key));
    }
    let state = harness.sessions.state.lock().await;
    let [old, new] = state.issued.as_slice() else {
        panic!("expected two sessions");
    };
    assert_eq!(old.credential.key_id, new.credential.key_id);
    assert!(old.credential.secret_key != new.credential.secret_key);
}

#[tokio::test]
async fn failed_renewal_after_revoke_ends_the_read_without_the_old_session() {
    let harness = Harness::with_timing(
        target_json(&table_url()),
        &[
            Reply::R2 {
                lifetime_ms: RENEW_TEST_LIFETIME_MS,
            },
            Reply::Denied,
        ],
        RENEW_TEST_BEFORE,
        RENEW_TEST_DELAY,
    )
    .await;
    assert_eq!(harness.read().await.err(), Some("read_request_rejected"));
    assert_eq!(harness.uc_calls.load(Relaxed), 2);
    let sent = harness.seen().len();
    assert!(sent > 0);

    let token = harness.token(1);
    let expires_at = harness.sessions.expiry(&token).await.unwrap();
    if let Ok(left) = (expires_at - Utc::now()).to_std() {
        tokio::time::sleep(left + Duration::from_millis(50)).await;
    }
    // Neither the store nor a request already signed by the old session passes.
    let store = store(
        harness.sessions.clone(),
        harness.http.clone(),
        Arc::default(),
    )
    .unwrap();
    assert!(store.get(&Path::from("part.parquet")).await.is_err());
    let object = format!("https://{HOST}/{BUCKET}/{PREFIX}part.parquet");
    assert!(
        harness
            .transport()
            .call(request(Method::GET, &object, &token))
            .await
            .is_err()
    );
    assert_eq!(harness.seen().len(), sent);
    assert_eq!(harness.uc_calls.load(Relaxed), 2);
}

#[test]
fn ambient_provider_and_proxy_settings_are_ignored() {
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    // These tests assert the exact host, region, token and refusals. They run
    // in a child because process environment changes are global.
    let tests = [
        "pinned_version_returns_expected_rows_through_the_delta_provider",
        "requests_carry_the_session_token_and_sign_region_auto_on_the_r2_host",
        "expired_session_is_refused_before_any_r2_request",
        "aws_session_in_r2_mode_and_r2_session_in_aws_mode_fail_closed",
    ];
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .arg("--exact")
        .args(tests.map(|test| format!("r2::tests::{test}")))
        .env_remove("NO_PROXY")
        .env_remove("no_proxy");
    for name in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "AWS_PROXY_URL",
        "AWS_ENDPOINT",
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "R2_ENDPOINT",
        "R2_ENDPOINT_URL",
        "CLOUDFLARE_R2_ENDPOINT",
    ] {
        child.env(name, &proxy_url);
    }
    for name in [
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_BUCKET",
        "AWS_PROFILE",
        "R2_ACCOUNT_ID",
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
        "R2_SESSION_TOKEN",
        "CLOUDFLARE_ACCOUNT_ID",
        "CLOUDFLARE_API_TOKEN",
    ] {
        child.env(name, "ambient-value");
    }
    child
        .env("AWS_ALLOW_HTTP", "true")
        .env("AWS_SKIP_SIGNATURE", "true")
        .env("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "true");
    let output = child.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    assert!(stdout.contains("4 passed"), "{stdout}");
    assert_eq!(
        proxy.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn aws_session_in_r2_mode_and_r2_session_in_aws_mode_fail_closed() {
    let harness = Harness::new(
        target_json(&table_url()),
        &[Reply::Token("fixture-aws-session-token".into())],
    )
    .await;
    assert_eq!(
        harness.read().await.err(),
        Some("session_provider_mismatch")
    );
    assert!(harness.seen().is_empty());

    let aws_store = |token: String| {
        direct_store(
            &crate::tests::binding(),
            Credentials {
                access_key_id: "fixture-key".into(),
                secret_access_key: "fixture-secret".into(),
                session_token: token,
            },
            harness.http.clone(),
            Utc::now() + Duration::from_secs(60),
            Arc::default(),
        )
        .err()
    };
    for token in [
        "fixture-aws-session-token".to_owned(),
        // Opaque values that only resemble the R2 envelope stay usable.
        STANDARD.encode("jwt/opaque"),
        STANDARD.encode("jwt/not.a.token"),
    ] {
        assert_eq!(aws_store(token), None);
    }
    assert_eq!(
        aws_store(harness.token(1)),
        Some("session_provider_mismatch")
    );

    // An R2 session scoped to any other target is refused too.
    let scope = &harness.sessions.scope;
    let check = |issued_for: &Scope| {
        check_session(
            scope,
            &Session {
                aws_temp_credentials: Credentials {
                    access_key_id: "fixture-key".into(),
                    secret_access_key: "fixture-secret".into(),
                    session_token: r2_token(issued_for, 1),
                },
                expiration_time: 0,
                url: table_url(),
            },
        )
    };
    assert_eq!(check(scope), Ok(()));
    for (host, bucket, prefix) in [
        ("other.example.invalid", BUCKET, PREFIX),
        (HOST, "other-bucket", PREFIX),
        (HOST, BUCKET, "other/"),
    ] {
        let other = Scope {
            host: host.into(),
            bucket: bucket.into(),
            prefix: prefix.into(),
        };
        assert_eq!(check(&other), Err("session_scope_mismatch"));
    }
}

#[test]
fn target_requires_an_explicit_r2_provider_and_refuses_other_endpoints() {
    let valid = target_json(&table_url());
    assert_eq!(parse(&valid).err(), None);
    for (field, value, expected) in [
        ("provider", json!("aws"), "invalid_r2_target"),
        ("jurisdiction", json!("apac"), "invalid_r2_target"),
        (
            "endpoint",
            json!("https://r2.example.invalid"),
            "invalid_r2_target",
        ),
        ("region", json!("us-east-2"), "invalid_r2_target"),
        ("account_id", json!("0123"), "invalid_r2_account"),
        ("account_id", json!("g".repeat(32)), "invalid_r2_account"),
        ("url", json!("r2://fixture-bucket/a/"), "invalid_r2_url"),
        ("url", json!("s3://fixture-bucket/"), "invalid_r2_url"),
        ("url", json!("s3://fixture-bucket/a"), "invalid_r2_url"),
        ("url", json!("s3://fixture-bucket/a/../"), "invalid_r2_url"),
        ("url", json!("s3://fixture-bucket/%61/"), "invalid_r2_url"),
        ("url", json!("s3://Fixture.Bucket/a/"), "invalid_r2_url"),
        (
            "origin",
            json!("http://staging.example.invalid"),
            "invalid_admitted_origin",
        ),
    ] {
        let mut changed = valid.clone();
        changed[field] = value;
        assert_eq!(parse(&changed).err(), Some(expected), "{changed}");
    }
    let mut missing = valid;
    missing.as_object_mut().unwrap().remove("provider");
    assert_eq!(parse(&missing).err(), Some("invalid_r2_target"));

    let args = ["run-r2", "/nonexistent/target.json"].map(OsString::from);
    assert_eq!(admit(&args).err(), Some("r2_target_unavailable"));
    assert_eq!(admit(&args[..1]).err(), Some(USAGE));
}

#[tokio::test]
async fn receipt_names_the_read_and_its_limits_without_secrets() {
    let harness = Harness::new(
        target_json(&table_url()),
        &[Reply::R2 {
            lifetime_ms: LONG_MS,
        }],
    )
    .await;
    let receipt = harness.read().await.unwrap();
    assert_eq!(receipt["provider"], "r2");
    assert_eq!(receipt["delta_version"], 0);
    assert_eq!(receipt["row_count"], 2);
    for class in ["s3_log_list", "s3_log_get", "s3_data_get_during_execution"] {
        assert_eq!(receipt["execution"][class], true, "{class}");
    }
    assert_eq!(receipt["provider_enforcement"], "unproven");
    assert!(
        receipt["limitations"]
            .as_str()
            .unwrap()
            .contains("does not prove provider-side enforcement")
    );
    let text = receipt.to_string();
    let token = harness.token(1);
    for secret in [
        KEY_ID,
        r2_secret(&token).as_str(),
        token.as_str(),
        BEARER,
        "https://",
        "X-Amz-",
        "Signature",
    ] {
        assert!(!text.contains(secret), "{secret}");
    }
    assert!(!format!("{:?}", harness.sessions).contains(BEARER));
}

#[tokio::test]
async fn malformed_token_diagnostics_hold_only_the_static_reason() {
    const SENTINEL: &str = "SENTINELtokenvalue";
    const REASON: &str = "session_provider_mismatch";
    for token in [
        SENTINEL.to_owned(),
        STANDARD.encode(SENTINEL),
        STANDARD.encode(format!("jwt/{SENTINEL}")),
        STANDARD.encode(format!("jwt/{SENTINEL}.{SENTINEL}.{SENTINEL}")),
        r2_envelope(SENTINEL),
        r2_envelope(&json!(SENTINEL).to_string()),
    ] {
        let harness = Harness::new(target_json(&table_url()), &[Reply::Token(token.clone())]).await;
        assert_eq!(harness.read().await.err(), Some(REASON));
        assert!(harness.seen().is_empty());
        let error = harness.sessions.get_credential().await.unwrap_err();
        assert!(error.to_string().contains(REASON));
        let diagnostics = format!("{error} {error:?} {:?}", harness.sessions);
        for secret in [SENTINEL, token.as_str(), &r2_secret(&token), KEY_ID, BEARER] {
            assert!(!diagnostics.contains(secret));
        }
    }
}
