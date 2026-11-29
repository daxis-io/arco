//! Graceful shutdown, `healthcheck` and the internal operations listener.
//!
//! In-process tests drive [`Server::bind`] with an explicit [`Lifecycle`];
//! the process tests run the real `arco-api` binary and send it signals.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking.
#![allow(clippy::expect_used, clippy::panic)]

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener as StdTcpListener, TcpStream as StdTcpStream};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use arco_api::config::{Config, Posture};
use arco_api::server::{BoundServer, Server, ServerBuilder};
use arco_core::lifecycle::{Lifecycle, LifecycleConfig};
use arco_core::storage::{
    ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Notify;

const READY_CHECK_KEY: &str = "__arco/ready-check";

/// Memory storage whose readiness `HEAD` blocks until released, so a
/// `GET /ready` stays in flight for as long as a test needs.
#[derive(Debug, Default)]
struct GatedReadyBackend {
    inner: MemoryBackend,
    gate_enabled: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl GatedReadyBackend {
    fn gated() -> Arc<Self> {
        let backend = Self::default();
        backend.gate_enabled.store(true, Ordering::SeqCst);
        Arc::new(backend)
    }
}

#[async_trait]
impl StorageBackend for GatedReadyBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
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
    ) -> arco_core::Result<ListPage> {
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        if path == READY_CHECK_KEY && self.gate_enabled.load(Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

fn lifecycle(shutdown_timeout: Duration, ops: bool) -> Lifecycle {
    Lifecycle::new(LifecycleConfig {
        shutdown_timeout,
        metrics_addr: ops.then(|| SocketAddr::from(([127, 0, 0, 1], 0))),
    })
}

fn dev_server(storage: Arc<dyn StorageBackend>) -> Server {
    ServerBuilder::new()
        .debug(true)
        .http_port(0)
        .grpc_port(0)
        .storage_backend(storage)
        .build()
}

fn public_config() -> Config {
    let mut config = Config {
        debug: false,
        posture: Posture::Public,
        http_port: 0,
        grpc_port: 0,
        ..Config::default()
    };
    config.storage.bucket = Some("s3://arco-lifecycle-test".to_string());
    config.jwt.hs256_secret = Some("lifecycle-test-jwt-secret-0123456789".to_string());
    config.jwt.issuer = Some("https://issuer.example".to_string());
    config.jwt.audience = Some("arco-lifecycle-test".to_string());
    config.task_token.hs256_secret = "lifecycle-test-task-token-secret-012345".to_string();
    config.task_token.issuer = Some("https://issuer.example".to_string());
    config.task_token.audience = Some("arco-lifecycle-test".to_string());
    config
}

fn local(addr: SocketAddr) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], addr.port()))
}

async fn wait_until_refused(addr: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if tokio::net::TcpStream::connect(addr).await.is_err() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{addr} still accepts connections after shutdown"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(10))
        .build()
        .expect("http client")
}

fn spawn_run(bound: BoundServer) -> tokio::task::JoinHandle<arco_core::Result<()>> {
    tokio::spawn(bound.run())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_flight_request_completes_after_shutdown_while_new_connections_are_refused() {
    let storage = GatedReadyBackend::gated();
    let shared: Arc<dyn StorageBackend> = storage.clone();
    let server = dev_server(shared);
    let lifecycle = lifecycle(Duration::from_secs(10), true);
    let bound = server.bind(lifecycle.clone()).await.expect("bind");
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

    storage.release.notify_one();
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
    assert!(lifecycle.ops_shutdown().is_triggered());
    wait_until_refused(ops).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drain_timeout_bounds_a_stuck_request() {
    let storage = GatedReadyBackend::gated();
    let shared: Arc<dyn StorageBackend> = storage.clone();
    let server = dev_server(shared);
    let lifecycle = lifecycle(Duration::from_millis(300), false);
    let bound = server.bind(lifecycle.clone()).await.expect("bind");
    let http = local(bound.http_addr());
    let run = spawn_run(bound);

    let _stuck = tokio::spawn({
        let client = client();
        async move { client.get(format!("http://{http}/ready")).send().await }
    });
    tokio::time::timeout(Duration::from_secs(5), storage.entered.notified())
        .await
        .expect("GET /ready reached storage");

    let started = Instant::now();
    lifecycle.shutdown().trigger();
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("drain timeout must bound shutdown")
        .expect("run task")
        .expect("timed-out drain still exits cleanly");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(300),
        "returned before the drain window: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "drain window not enforced: {elapsed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metrics_listener_serves_metrics_in_public_posture_while_public_listener_404s() {
    let mut config = public_config();
    config.metrics_secret = Some("ops-scrape-secret".to_string());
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
        metrics_addr: Some(occupied.local_addr().expect("addr")),
    });
    let err = dev_server(Arc::new(MemoryBackend::new()))
        .bind(lifecycle)
        .await
        .expect_err("an unusable ARCO_METRICS_ADDR must fail startup");
    assert!(err.to_string().contains("ARCO_METRICS_ADDR"), "{err}");
}

// ----------------------------------------------------------------------------
// Process tests: the real binary, real signals.
// ----------------------------------------------------------------------------

fn free_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .expect("reserve port")
        .local_addr()
        .expect("port")
        .port()
}

fn arco_api() -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_arco-api"));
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

fn http_get(addr: SocketAddr, path: &str) -> String {
    let mut stream = StdTcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    )
    .expect("write request");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read response");
    response
}

#[cfg(unix)]
fn assert_signal_drains_and_exits_zero(signal: &str) {
    let http_port = free_port();
    let grpc_port = free_port();
    let ops_port = free_port();
    let logs = tempfile::NamedTempFile::new().expect("log file");
    let log_handle = || {
        std::fs::OpenOptions::new()
            .append(true)
            .open(logs.path())
            .expect("log handle")
    };
    let mut child = arco_api()
        .env("ARCO_ENVIRONMENT", "dev")
        .env("ARCO_API_PUBLIC", "false")
        .env("ARCO_DEBUG", "true")
        .env("ARCO_HTTP_PORT", http_port.to_string())
        .env("ARCO_GRPC_PORT", grpc_port.to_string())
        .env("ARCO_METRICS_ADDR", format!("127.0.0.1:{ops_port}"))
        .env("ARCO_SHUTDOWN_TIMEOUT_SECONDS", "5")
        .env("RUST_LOG", "info")
        .stdout(log_handle())
        .stderr(log_handle())
        .spawn()
        .expect("spawn arco-api");
    let logs_text = || std::fs::read_to_string(logs.path()).unwrap_or_default();

    let port = http_port.to_string();
    let deadline = Instant::now() + Duration::from_secs(60);
    while healthcheck(&["--port", &port, "--timeout-secs", "1"]) != 0 {
        if let Some(status) = child.try_wait().expect("poll child") {
            panic!("arco-api exited early with {status}: {}", logs_text());
        }
        assert!(
            Instant::now() < deadline,
            "arco-api never became healthy: {}",
            logs_text()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(healthcheck(&["--ready", "--port", &port]), 0);
    let ops = format!("127.0.0.1:{ops_port}");
    assert_eq!(healthcheck(&["--ready", "--addr", &ops]), 0);
    let metrics = http_get(SocketAddr::from(([127, 0, 0, 1], ops_port)), "/metrics");
    assert!(metrics.starts_with("HTTP/1.1 200"), "{metrics}");

    let killed = std::process::Command::new("kill")
        .arg(format!("-{signal}"))
        .arg(child.id().to_string())
        .status()
        .expect("send signal");
    assert!(killed.success());

    let deadline = Instant::now() + Duration::from_secs(15);
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll child") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!("arco-api did not exit after SIG{signal}: {}", logs_text());
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(
        status.code(),
        Some(0),
        "SIG{signal} must drain and exit 0: {}",
        logs_text()
    );
    assert!(
        logs_text().contains("shutdown signal received"),
        "{}",
        logs_text()
    );
    assert_eq!(healthcheck(&["--port", &port, "--timeout-secs", "1"]), 1);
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
fn healthcheck_exit_codes_cover_healthy_unhealthy_and_unreachable() {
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
    let unreachable = format!("127.0.0.1:{}", free_port());

    assert_eq!(healthcheck(&["--addr", &healthy]), 0);
    assert_eq!(healthcheck(&["--ready", "--addr", &healthy]), 0);
    assert_eq!(healthcheck(&["--ready", "--addr", &unhealthy]), 1);
    assert_eq!(
        healthcheck(&["--addr", &unreachable, "--timeout-secs", "2"]),
        1
    );
    assert_eq!(healthcheck(&["--bogus"]), 1);
}
