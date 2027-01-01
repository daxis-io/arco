//! Graceful shutdown, `healthcheck` and the internal operations listener.
//!
//! In-process tests drive [`Server::bind`] with an explicit [`Lifecycle`];
//! the process tests run the real `arco-api` binary on ephemeral ports and
//! send it signals. `graceful_shutdown_signal.rs` covers an in-flight request
//! drained by a real signal in-process.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking.
#![allow(clippy::expect_used, clippy::panic)]

#[path = "support/lifecycle.rs"]
mod lifecycle_support;

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener as StdTcpListener, TcpStream as StdTcpStream};
use std::process::{Child, Command, ExitStatus};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arco_api::config::{Config, Posture};
use arco_api::server::Server;
use arco_core::lifecycle::{DEADLINE_EXIT_CODE, Lifecycle, LifecycleConfig};
use arco_core::storage::{MemoryBackend, StorageBackend};
use arco_proto::arco::controlplane::v1::GetCatalogTransactionRequest;
use arco_proto::arco::controlplane::v1::control_plane_transaction_service_client::ControlPlaneTransactionServiceClient;
use tonic::Code;
use tonic::metadata::MetadataValue;
use tonic::transport::Endpoint;

use lifecycle_support::{
    GatedBackend, client, dev_server, lifecycle, local, spawn_run, wait_until_refused,
};

fn public_config() -> Config {
    let mut config = Config {
        debug: false,
        posture: Posture::Public,
        http_port: 0,
        grpc_port: 0,
        ..Config::default()
    };
    config.storage.bucket = Some("s3://arco-lifecycle-test".to_string());
    config.jwt.hs256_secret = Some("lifecycle-test-jwt-secret-0123456789".into());
    config.jwt.issuer = Some("https://issuer.example".to_string());
    config.jwt.audience = Some("arco-lifecycle-test".to_string());
    config.task_token.hs256_secret = "lifecycle-test-task-token-secret-012345".into();
    config.task_token.issuer = Some("https://issuer.example".to_string());
    config.task_token.audience = Some("arco-lifecycle-test".to_string());
    config
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_flight_request_completes_after_shutdown_while_new_connections_are_refused() {
    let storage = GatedBackend::gating_ready_check();
    let shared: Arc<dyn StorageBackend> = storage.clone();
    let lifecycle = lifecycle(Duration::from_secs(10), true);
    let bound = dev_server(shared)
        .bind(lifecycle.clone())
        .await
        .expect("bind");
    let http = local(bound.http_addr());
    let grpc = local(bound.grpc_addr().expect("grpc listener"));
    let ops = local(bound.ops_addr().expect("ops listener"));
    let run = spawn_run(bound);

    let client = client();
    let in_flight = tokio::spawn({
        let client = client.clone();
        async move { client.get(format!("http://{http}/ready")).send().await }
    });
    tokio::time::timeout(Duration::from_secs(5), storage.entered.notified())
        .await
        .expect("GET /ready reached storage");

    lifecycle.shutdown().trigger();

    // New connections are refused on both API listeners...
    wait_until_refused(http).await;
    wait_until_refused(grpc).await;
    // ...while the operations listener stays up and reports the drain.
    let ready = client
        .get(format!("http://{ops}/ready"))
        .send()
        .await
        .expect("ops /ready during drain");
    assert_eq!(ready.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        ready
            .text()
            .await
            .expect("ops /ready body")
            .contains("shutting down")
    );
    assert!(
        !run.is_finished(),
        "server must wait for the in-flight request"
    );

    storage.release();
    let response = in_flight
        .await
        .expect("in-flight task")
        .expect("in-flight request completes after the shutdown signal");
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("server exits after the drain")
        .expect("run task")
        .expect("drained server returns Ok");
    // The operations listener stops with `run`.
    wait_until_refused(ops).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deadline_watchdog_exits_with_a_stuck_request_in_flight() {
    let storage = GatedBackend::gating_ready_check();
    let shared: Arc<dyn StorageBackend> = storage.clone();
    let lifecycle = lifecycle(Duration::from_millis(300), false);
    let bound = dev_server(shared)
        .bind(lifecycle.clone())
        .await
        .expect("bind");
    let http = local(bound.http_addr());
    let run = spawn_run(bound);
    // The process-level watchdog, minus the process exit.
    let watchdog = {
        let lifecycle = lifecycle.clone();
        std::thread::spawn(move || {
            let verdict = lifecycle
                .resolve_deadline()
                .expect("the deadline passed with work in flight");
            (verdict, Instant::now())
        })
    };

    let stuck = tokio::spawn({
        let client = client();
        async move { client.get(format!("http://{http}/ready")).send().await }
    });
    tokio::time::timeout(Duration::from_secs(5), storage.entered.notified())
        .await
        .expect("GET /ready reached storage");

    lifecycle.shutdown().trigger();
    let triggered = lifecycle.shutdown().triggered_at().expect("triggered");
    let (verdict, exited) = tokio::task::spawn_blocking(move || watchdog.join().expect("join"))
        .await
        .expect("watchdog");
    let elapsed = exited.duration_since(triggered);
    assert!(
        elapsed >= Duration::from_millis(300),
        "exited before the deadline: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "deadline not enforced: {elapsed:?}"
    );
    assert_eq!(verdict.exit_code, DEADLINE_EXIT_CODE);
    assert!(
        verdict.in_flight.contains(&("http", 1)),
        "the stuck request is reported: {verdict:?}"
    );
    assert_eq!(verdict.critical_at_deadline, 0);
    assert!(!run.is_finished(), "the drain itself is still stuck");

    // Clean up the in-process server.
    storage.release();
    let _ = stuck.await;
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("server exits once released")
        .expect("run task")
        .expect("clean exit");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http1_is_refused_on_the_grpc_port() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let lifecycle = lifecycle(Duration::from_secs(5), false);
    let bound = dev_server(Arc::new(MemoryBackend::new()))
        .bind(lifecycle.clone())
        .await
        .expect("bind");
    let http = local(bound.http_addr());
    let grpc = local(bound.grpc_addr().expect("grpc listener"));
    let run = spawn_run(bound);

    let exchange = |addr: SocketAddr| async move {
        let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
        stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .await
            .expect("write");
        let mut response = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
            .await
            .expect("the server answers or closes");
        response
    };
    // The HTTP listener speaks HTTP/1.1...
    assert!(exchange(http).await.starts_with(b"HTTP/1.1 200"));
    // ...the gRPC listener is HTTP/2 only, as tonic serves it.
    let refused = exchange(grpc).await;
    assert!(
        !refused.starts_with(b"HTTP/1."),
        "gRPC port answered HTTP/1.x: {:?}",
        String::from_utf8_lossy(&refused)
    );

    lifecycle.shutdown().trigger();
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("server exits")
        .expect("run task")
        .expect("clean exit");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_run_stops_the_ops_listener() {
    let lifecycle = lifecycle(Duration::from_secs(5), true);
    let bound = dev_server(Arc::new(MemoryBackend::new()))
        .bind(lifecycle.clone())
        .await
        .expect("bind");
    let ops = local(bound.ops_addr().expect("ops listener"));
    let run = spawn_run(bound);
    let ready = client()
        .get(format!("http://{ops}/ready"))
        .send()
        .await
        .expect("ops /ready");
    assert_eq!(ready.status(), reqwest::StatusCode::OK);
    run.abort();
    let _ = run.await;
    wait_until_refused(ops).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_flight_grpc_call_completes_after_shutdown_while_new_connections_are_refused() {
    let storage = GatedBackend::open();
    let shared: Arc<dyn StorageBackend> = storage.clone();
    let lifecycle = lifecycle(Duration::from_secs(10), false);
    let bound = dev_server(shared)
        .bind(lifecycle.clone())
        .await
        .expect("bind");
    let grpc = local(bound.grpc_addr().expect("grpc listener"));
    let run = spawn_run(bound);

    let channel = Endpoint::from_shared(format!("http://{grpc}"))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect gRPC");
    let mut grpc_client = ControlPlaneTransactionServiceClient::new(channel);
    storage.gate_all_reads();
    let call = tokio::spawn(async move {
        let mut request = tonic::Request::new(GetCatalogTransactionRequest {
            tx_id: ulid::Ulid::new().to_string(),
        });
        for (key, value) in [
            ("x-tenant-id", "tenant-lifecycle"),
            ("x-workspace-id", "workspace-lifecycle"),
            ("x-request-id", "req-lifecycle-grpc-drain"),
            ("x-user-id", "lifecycle-reader"),
        ] {
            request
                .metadata_mut()
                .insert(key, MetadataValue::from_static(value));
        }
        grpc_client.get_catalog_transaction(request).await
    });
    tokio::time::timeout(Duration::from_secs(5), storage.entered.notified())
        .await
        .expect("the gRPC call reached storage");

    lifecycle.shutdown().trigger();
    wait_until_refused(grpc).await;
    assert!(
        !run.is_finished(),
        "server must wait for the in-flight call"
    );

    storage.release();
    let outcome = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the in-flight call finishes")
        .expect("call task");
    // The handler's own answer proves the call ran to its end on the
    // draining connection: the transaction does not exist, so NOT_FOUND.
    // A dropped connection would surface as UNAVAILABLE, UNKNOWN or CANCELLED.
    let status = outcome.expect_err("the transaction does not exist");
    assert_eq!(status.code(), Code::NotFound, "{status:?}");

    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("server exits after the drain")
        .expect("run task")
        .expect("drained server returns Ok");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metrics_listener_serves_metrics_in_public_posture_while_public_listener_404s() {
    let mut config = public_config();
    config.metrics_secret = Some("ops-scrape-secret".into());
    let server = Server::with_storage_backend(config, Arc::new(MemoryBackend::new()));
    let lifecycle = lifecycle(Duration::from_secs(5), true);
    let bound = server
        .bind(lifecycle.clone())
        .await
        .expect("bind public server");
    let http = local(bound.http_addr());
    let ops = local(bound.ops_addr().expect("ops listener"));
    let run = spawn_run(bound);
    let client = client();

    // The public API listener keeps hiding /metrics, even with the secret.
    let public = client
        .get(format!("http://{http}/metrics"))
        .bearer_auth("ops-scrape-secret")
        .send()
        .await
        .expect("public /metrics");
    assert_eq!(public.status(), reqwest::StatusCode::NOT_FOUND);

    // The internal listener serves it behind the existing secret gate.
    let denied = client
        .get(format!("http://{ops}/metrics"))
        .send()
        .await
        .expect("ops /metrics without secret");
    assert_eq!(denied.status(), reqwest::StatusCode::UNAUTHORIZED);
    let scraped = client
        .get(format!("http://{ops}/metrics"))
        .bearer_auth("ops-scrape-secret")
        .send()
        .await
        .expect("ops /metrics");
    assert_eq!(scraped.status(), reqwest::StatusCode::OK);
    let content_type = scraped
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(content_type.starts_with("text/plain"), "{content_type}");

    for path in ["/health", "/ready"] {
        let response = client
            .get(format!("http://{ops}{path}"))
            .send()
            .await
            .expect("ops probe");
        assert_eq!(response.status(), reqwest::StatusCode::OK, "{path}");
    }

    lifecycle.shutdown().trigger();
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("server exits")
        .expect("run task")
        .expect("clean exit");
}

#[tokio::test]
async fn metrics_listener_bind_failure_fails_startup() {
    let occupied = StdTcpListener::bind("127.0.0.1:0").expect("occupy a port");
    let lifecycle = Lifecycle::new(LifecycleConfig {
        shutdown_timeout: Duration::from_secs(1),
        critical_grace: Duration::from_secs(1),
        metrics_addr: Some(occupied.local_addr().expect("addr")),
    });
    let err = dev_server(Arc::new(MemoryBackend::new()))
        .bind(lifecycle)
        .await
        .expect_err("an unusable ARCO_METRICS_ADDR must fail startup");
    assert!(err.to_string().contains("ARCO_METRICS_ADDR"), "{err}");
}

// ----------------------------------------------------------------------------
// Process tests: the real binary, real signals, ephemeral ports.
// ----------------------------------------------------------------------------

fn arco_api() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_arco-api"));
    command.env_clear();
    command
}

fn healthcheck(args: &[&str]) -> i32 {
    arco_api()
        .arg("healthcheck")
        .args(args)
        .output()
        .expect("run arco-api healthcheck")
        .status
        .code()
        .expect("healthcheck exit code")
}

/// Removes ANSI escape sequences from pretty-printed logs.
fn strip_ansi(text: &str) -> String {
    let mut plain = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            for next in chars.by_ref() {
                if next.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            plain.push(c);
        }
    }
    plain
}

/// Whether `logs` hold a `started processing request` event for `path`.
fn request_started(logs: &str, path: &str) -> bool {
    logs.match_indices(REQUEST_START_EVENT).any(|(start, _)| {
        logs.get(start..)
            .is_some_and(|rest| rest.lines().take(6).any(|line| line.contains(path)))
    })
}

/// The event `tower_http`'s `TraceLayer` logs when it admits a request.
const REQUEST_START_EVENT: &str = "started processing request";

/// The port of the first socket address logged after `key`.
fn logged_port(logs: &str, key: &str) -> Option<u16> {
    let after = logs.get(logs.find(key)? + key.len()..)?;
    let start = after.find(|c: char| c.is_ascii_digit())?;
    let addr: String = after
        .get(start..)?
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '.' || *c == ':')
        .collect();
    addr.parse::<SocketAddr>().ok().map(|addr| addr.port())
}

/// A spawned `arco-api` bound to ephemeral ports. It is killed and reaped
/// on every exit path, including a failed assertion.
struct ApiProcess {
    child: Child,
    logs: tempfile::NamedTempFile,
}

impl ApiProcess {
    fn spawn() -> Self {
        Self::spawn_with(5, "info")
    }

    fn spawn_with(shutdown_timeout_secs: u64, rust_log: &str) -> Self {
        Self::spawn_with_env(shutdown_timeout_secs, rust_log, &[])
    }

    fn spawn_with_env(shutdown_timeout_secs: u64, rust_log: &str, env: &[(&str, &str)]) -> Self {
        let logs = tempfile::NamedTempFile::new().expect("log file");
        let log_handle = || {
            std::fs::OpenOptions::new()
                .append(true)
                .open(logs.path())
                .expect("log handle")
        };
        let child = arco_api()
            .env("ARCO_ENVIRONMENT", "dev")
            .env("ARCO_API_PUBLIC", "false")
            .env("ARCO_DEBUG", "true")
            .env("ARCO_HTTP_PORT", "0")
            .env("ARCO_GRPC_PORT", "0")
            .env("ARCO_METRICS_ADDR", "127.0.0.1:0")
            .env(
                "ARCO_SHUTDOWN_TIMEOUT_SECONDS",
                shutdown_timeout_secs.to_string(),
            )
            .env("RUST_LOG", rust_log)
            .env("NO_COLOR", "1")
            .envs(env.iter().copied())
            .stdout(log_handle())
            .stderr(log_handle())
            .spawn()
            .expect("spawn arco-api");
        Self { child, logs }
    }

    fn logs(&self) -> String {
        strip_ansi(&std::fs::read_to_string(self.logs.path()).unwrap_or_default())
    }

    /// Waits until the bound ports are logged: (http, grpc, ops).
    fn ports(&mut self) -> (u16, u16, u16) {
        let deadline = Instant::now() + Duration::from_mins(1);
        loop {
            let logs = self.logs();
            if let (Some(http), Some(grpc), Some(ops)) = (
                logged_port(&logs, "http_addr"),
                logged_port(&logs, "grpc_addr"),
                logged_port(&logs, "ops_addr"),
            ) {
                return (http, grpc, ops);
            }
            if let Some(status) = self.child.try_wait().expect("poll child") {
                panic!("arco-api exited early with {status}: {logs}");
            }
            assert!(
                Instant::now() < deadline,
                "arco-api never logged its ports: {logs}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Waits until the logs contain a `tower_http` request-start event whose
    /// span (printed within the next few lines) names `path`.
    fn wait_for_request_start(&mut self, path: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if request_started(&self.logs(), path) {
                return;
            }
            if let Some(status) = self.child.try_wait().expect("poll child") {
                panic!("arco-api exited early with {status}: {}", self.logs());
            }
            assert!(
                Instant::now() < deadline,
                "arco-api never logged the start of {path:?}: {}",
                self.logs()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn signal(&self, signal: &str) {
        let sent = Command::new("kill")
            .arg(format!("-{signal}"))
            .arg(self.child.id().to_string())
            .status()
            .expect("send signal");
        assert!(sent.success());
    }

    fn wait_exit(&mut self, within: Duration) -> ExitStatus {
        let deadline = Instant::now() + within;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll child") {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "arco-api did not exit: {}",
                self.logs()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for ApiProcess {
    fn drop(&mut self) {
        // A no-op once the child was reaped; otherwise no test leaves a
        // server running.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn http_get(port: u16, path: &str) -> String {
    http_get_with(port, path, &[])
}

fn http_get_with(port: u16, path: &str, headers: &[(&str, &str)]) -> String {
    let mut stream = StdTcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    let mut extra = String::new();
    for (name, value) in headers {
        extra.push_str(name);
        extra.push_str(": ");
        extra.push_str(value);
        extra.push_str("\r\n");
    }
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{extra}Connection: close\r\n\r\n"
    )
    .expect("write request");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read response");
    response
}

/// The ops listener gates `/metrics` with the `Redacted` secret and never
/// prints it: not at startup, not on a rejected or accepted scrape, not
/// while draining.
#[cfg(unix)]
#[test]
fn ops_listener_never_prints_the_metrics_secret() {
    const SENTINEL: &str = "ops-metrics-secret-sentinel-5f2c";
    let mut api = ApiProcess::spawn_with_env(5, "debug", &[("ARCO_METRICS_SECRET", SENTINEL)]);
    let (http, _grpc, ops) = api.ports();
    let http_port = http.to_string();
    let deadline = Instant::now() + Duration::from_mins(1);
    while healthcheck(&["--port", &http_port, "--timeout-secs", "1"]) != 0 {
        assert!(
            Instant::now() < deadline,
            "arco-api never became healthy: {}",
            api.logs()
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    let denied = http_get(ops, "/metrics");
    assert!(denied.starts_with("HTTP/1.1 401"), "{denied}");
    let scraped = http_get_with(
        ops,
        "/metrics",
        &[("Authorization", &format!("Bearer {SENTINEL}"))],
    );
    assert!(scraped.starts_with("HTTP/1.1 200"), "{scraped}");
    let custom = http_get_with(ops, "/metrics", &[("X-Metrics-Secret", SENTINEL)]);
    assert!(custom.starts_with("HTTP/1.1 200"), "{custom}");
    assert!(!denied.contains(SENTINEL));

    api.signal("TERM");
    let status = api.wait_exit(Duration::from_secs(15));
    assert_eq!(status.code(), Some(0), "{}", api.logs());
    let logs = api.logs();
    assert!(
        !logs.contains(SENTINEL),
        "the metrics secret leaked into the process output"
    );
}

#[cfg(unix)]
fn assert_signal_drains_and_exits_zero(signal: &str) {
    let mut api = ApiProcess::spawn();
    let (http, grpc, ops) = api.ports();
    let http_port = http.to_string();
    let ops_addr = format!("127.0.0.1:{ops}");

    let deadline = Instant::now() + Duration::from_mins(1);
    while healthcheck(&["--port", &http_port, "--timeout-secs", "1"]) != 0 {
        assert!(
            Instant::now() < deadline,
            "arco-api never became healthy: {}",
            api.logs()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(healthcheck(&["--ready", "--port", &http_port]), 0);
    assert_eq!(healthcheck(&["--ready", "--addr", &ops_addr]), 0);
    let metrics = http_get(ops, "/metrics");
    assert!(metrics.starts_with("HTTP/1.1 200"), "{metrics}");
    assert!(StdTcpStream::connect(("127.0.0.1", grpc)).is_ok());

    api.signal(signal);
    let status = api.wait_exit(Duration::from_secs(15));
    assert_eq!(
        status.code(),
        Some(0),
        "SIG{signal} must drain and exit 0: {}",
        api.logs()
    );
    assert_eq!(
        healthcheck(&["--port", &http_port, "--timeout-secs", "1"]),
        1
    );
}

#[cfg(unix)]
#[test]
fn stuck_request_makes_the_process_exit_at_the_deadline() {
    const STUCK_PATH: &str = "/api/v1/catalogs";
    // `tower_http=debug` logs each request's span when the router admits it.
    let mut api = ApiProcess::spawn_with(1, "info,tower_http=debug");
    let (http, _grpc, _ops) = api.ports();
    let http_port = http.to_string();
    let deadline = Instant::now() + Duration::from_mins(1);
    while healthcheck(&["--port", &http_port, "--timeout-secs", "1"]) != 0 {
        assert!(
            Instant::now() < deadline,
            "arco-api never became healthy: {}",
            api.logs()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(!request_started(&api.logs(), STUCK_PATH));

    // A request whose body never finishes: the handler waits for it forever.
    let mut stuck = StdTcpStream::connect(("127.0.0.1", http)).expect("connect");
    write!(
        stuck,
        "POST {STUCK_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Tenant-Id: tenant-stuck\r\nX-Workspace-Id: workspace-stuck\r\nContent-Type: application/json\r\nContent-Length: 64\r\n\r\n{{\"name\":"
    )
    .expect("write partial request");
    // Synchronize on admission: the request's trace span is logged once the
    // router has it, which is after the in-flight counter counted it.
    api.wait_for_request_start(STUCK_PATH);

    let signalled = Instant::now();
    api.signal("TERM");
    let status = api.wait_exit(Duration::from_secs(15));
    let elapsed = signalled.elapsed();
    assert_eq!(
        status.code(),
        Some(DEADLINE_EXIT_CODE),
        "a stuck drain must exit non-zero at the deadline: {}",
        api.logs()
    );
    assert!(
        elapsed >= Duration::from_secs(1),
        "exited before the deadline: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(8),
        "deadline not enforced: {elapsed:?}"
    );
    drop(stuck);
}

#[cfg(unix)]
#[test]
fn sigterm_drains_and_exits_zero() {
    assert_signal_drains_and_exits_zero("TERM");
}

#[cfg(unix)]
#[test]
fn sigint_drains_and_exits_zero() {
    assert_signal_drains_and_exits_zero("INT");
}

#[test]
fn healthcheck_exit_codes_cover_healthy_unhealthy_unreachable_and_usage() {
    fn status_server(status_line: &'static str) -> String {
        let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr").to_string();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { break };
                let mut request = [0_u8; 1024];
                let _ = stream.read(&mut request);
                let _ = write!(stream, "{status_line}\r\ncontent-length: 0\r\n\r\n");
            }
        });
        addr
    }

    let healthy = status_server("HTTP/1.1 200 OK");
    let unhealthy = status_server("HTTP/1.1 503 Service Unavailable");
    let unreachable = {
        let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind");
        listener.local_addr().expect("addr").to_string()
    };

    assert_eq!(healthcheck(&["--addr", &healthy]), 0);
    assert_eq!(healthcheck(&["--ready", "--addr", &healthy]), 0);
    assert_eq!(healthcheck(&["--ready", "--addr", &unhealthy]), 1);
    assert_eq!(
        healthcheck(&["--addr", &unreachable, "--timeout-secs", "2"]),
        1
    );
    // Invalid arguments exit 2, like clap.
    assert_eq!(healthcheck(&["--bogus"]), 2);
    assert_eq!(healthcheck(&["--addr", &healthy, "--port", "1"]), 2);
}

#[test]
fn request_start_needs_the_event_and_the_path() {
    let pretty = "  DEBUG tower_http::trace::on_request: started processing request\n    at src/on_request.rs:80\n    in tower_http::trace::make_span::request with method: POST, uri: /api/v1/catalogs, version: HTTP/1.1\n";
    assert!(request_started(pretty, "/api/v1/catalogs"));
    assert!(!request_started(pretty, "/api/v1/other"));
    assert!(!request_started(
        "in request with uri: /api/v1/catalogs",
        "/api/v1/catalogs"
    ));
}

#[test]
fn logged_port_reads_pretty_and_json_fields() {
    assert_eq!(
        logged_port(
            "INFO Starting, http_addr: 0.0.0.0:51234, grpc_addr: 0.0.0.0:51235",
            "grpc_addr"
        ),
        Some(51235)
    );
    assert_eq!(
        logged_port(r#"{"fields":{"ops_addr":"127.0.0.1:40001"}}"#, "ops_addr"),
        Some(40001)
    );
    assert_eq!(strip_ansi("\u{1b}[1mhttp_addr\u{1b}[0m: 1"), "http_addr: 1");
}
