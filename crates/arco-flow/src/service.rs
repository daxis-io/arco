//! Shared HTTP lifecycle wiring for the Flow service binaries.
//!
//! Every Flow service binary (dispatcher, sweeper, timer ingest, automation
//! reconciler, orchestration compactor, and the smoke worker) serves one
//! request router. [`serve_after_startup`] adds the shared operational
//! surface to it:
//!
//! - `GET /ready` on the main router: `200` while serving, `503` once a
//!   shutdown signal arrived. It does not probe storage; storage faults
//!   surface on the requests that need storage. During a drain the main
//!   listener is closed, so probes of it fail to connect; the optional
//!   operations listener keeps answering `503` until the process exits.
//! - graceful shutdown on `SIGTERM`/`SIGINT` (`axum` graceful shutdown) with
//!   one `ARCO_SHUTDOWN_TIMEOUT_SECONDS` deadline that starts at the signal,
//!   including a signal received during startup. The binary arms the
//!   process exit ([`arm_process_exit`]), which enforces the deadline (see
//!   [`arco_core::lifecycle`]);
//! - the optional internal operations listener on `ARCO_METRICS_ADDR`
//!   serving `/metrics` (behind `ARCO_METRICS_SECRET` when set), `/health`
//!   and `/ready`.

use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::OnceLock;

use axum::Json;
use axum::Router;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodRouter, get};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use serde::Serialize;
use tokio::net::TcpListener;

use arco_core::lifecycle::{AbortOnDrop, Lifecycle, MetricsGate, ProcessExit, Shutdown};

use crate::error::{Error, Result};

static PROMETHEUS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

/// Renders a Flow HTTP conflict, preserving the service error field.
#[must_use]
pub fn flow_conflict_response(message: &str) -> Response {
    flow_conflict_response_with_code("CONFLICT", message)
}

/// Renders a Flow HTTP conflict that callers can tell apart by its code.
#[must_use]
pub fn flow_conflict_response_with_code(code: &str, message: &str) -> Response {
    (
        StatusCode::CONFLICT,
        Json(serde_json::json!({
            "code": code,
            "message": message,
            "error": message,
        })),
    )
        .into_response()
}

/// Readiness body shared by the Flow services.
#[derive(Debug, Serialize)]
struct ReadyBody {
    ready: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<&'static str>,
}

/// Returns the process-wide Prometheus recorder handle, installing it once.
///
/// Flow binaries without their own exporter call this only when the internal
/// operations listener is enabled, so the default deployment installs no
/// recorder.
///
/// # Errors
///
/// Returns a configuration error when another global recorder is already
/// installed.
pub fn prometheus_handle() -> Result<PrometheusHandle> {
    if let Some(handle) = PROMETHEUS_HANDLE.get() {
        return Ok(handle.clone());
    }
    let handle = PrometheusBuilder::new()
        .install_recorder()
        .map_err(|e| Error::configuration(format!("install prometheus recorder: {e}")))?;
    crate::metrics::register_metrics();
    Ok(PROMETHEUS_HANDLE.get_or_init(|| handle).clone())
}

/// Readiness response: `200` while serving, `503` once `shutdown` fired.
#[must_use]
pub fn ready_response(shutdown: &Shutdown) -> Response {
    if shutdown.is_triggered() {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ReadyBody {
                ready: false,
                message: Some("shutting down"),
            }),
        )
            .into_response()
    } else {
        (
            StatusCode::OK,
            Json(ReadyBody {
                ready: true,
                message: None,
            }),
        )
            .into_response()
    }
}

/// A `GET /ready` route bound to `shutdown`.
pub fn ready_route<S>(shutdown: Shutdown) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    get(move || {
        let shutdown = shutdown.clone();
        async move { ready_response(&shutdown) }
    })
}

fn metrics_response(handle: &PrometheusHandle) -> Response {
    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
        handle.render(),
    )
        .into_response()
}

/// The internal operations router: `/metrics`, `/health` and `/ready`.
///
/// `/metrics` answers `401` unless `gate` allows the request, with the
/// `arco-api` semantics: `X-Metrics-Secret: <secret>` or
/// `Authorization: Bearer <secret>`.
pub fn ops_router(shutdown: Shutdown, metrics: PrometheusHandle, gate: MetricsGate) -> Router {
    Router::new()
        .route("/health", get(|| async { StatusCode::OK }))
        .route("/ready", ready_route(shutdown))
        .route(
            "/metrics",
            get(move |headers: HeaderMap| {
                let metrics = metrics.clone();
                let gate = gate.clone();
                async move {
                    if gate.allows(&headers) {
                        metrics_response(&metrics)
                    } else {
                        StatusCode::UNAUTHORIZED.into_response()
                    }
                }
            }),
        )
}

/// Reads the lifecycle settings and installs the `SIGTERM`/`SIGINT`
/// handlers. It never arms the process exit; binaries do that with
/// [`arm_process_exit`].
///
/// Call it first in `main`, so invalid settings fail before any other
/// startup work and the drain deadline starts at the signal wherever it
/// arrives.
///
/// # Errors
///
/// Returns a configuration error for invalid lifecycle settings, or when the
/// handlers cannot be installed.
pub fn lifecycle_from_env() -> Result<Lifecycle> {
    let lifecycle = Lifecycle::from_env().map_err(|e| Error::configuration(e.to_string()))?;
    lifecycle
        .install_signal_handlers()
        .map_err(|e| Error::configuration(format!("install shutdown signal handlers: {e}")))?;
    Ok(lifecycle)
}

/// Arms the process exit and its deadline watchdog
/// ([`Lifecycle::arm_process_exit`]). Only a binary's `main` calls this, and
/// it then ends with [`ProcessExit::finish`].
///
/// # Errors
///
/// Returns a configuration error when the watchdog cannot be started.
pub fn arm_process_exit(lifecycle: &Lifecycle) -> Result<ProcessExit> {
    lifecycle
        .arm_process_exit()
        .map_err(|e| Error::configuration(format!("arm the shutdown watchdog: {e}")))
}

/// One Flow service process to run under the shared lifecycle.
///
/// Spawn background loops with [`Lifecycle::spawn_background`] so the drain
/// joins them; they should observe [`Lifecycle::shutdown`].
pub struct FlowService {
    /// Service name used in lifecycle logs.
    pub name: &'static str,
    /// Main listener port (0 binds an ephemeral port).
    pub port: u16,
    /// Request router. [`bind`] adds `GET /ready`; it must not define one.
    pub app: Router,
    /// Exporter handle when the binary already installed a recorder;
    /// otherwise one is installed only if the operations listener is enabled.
    pub metrics: Option<PrometheusHandle>,
}

/// A Flow service whose listeners are bound but not yet serving.
pub struct BoundFlowService {
    lifecycle: Lifecycle,
    name: &'static str,
    addr: SocketAddr,
    ops_addr: Option<SocketAddr>,
    listener: TcpListener,
    app: Router,
    ops: Option<(TcpListener, Router)>,
}

impl BoundFlowService {
    /// Address of the main listener.
    #[must_use]
    pub const fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Address of the operations listener, when enabled.
    #[must_use]
    pub const fn ops_addr(&self) -> Option<SocketAddr> {
        self.ops_addr
    }

    /// Serves until shutdown and the drain finish.
    ///
    /// The main listener stops accepting on the shutdown signal and drains
    /// in-flight requests. The operations listener keeps answering until
    /// this returns or is dropped. In a service binary that armed the
    /// process exit, the deadline watchdog bounds the drain.
    ///
    /// # Errors
    ///
    /// Returns a configuration error when the main listener fails.
    pub async fn run(self) -> Result<()> {
        let Self {
            lifecycle,
            name,
            listener,
            app,
            ops,
            ..
        } = self;
        let _ops = ops.map(|(ops_listener, router)| {
            AbortOnDrop::new(tokio::spawn(async move {
                if let Err(error) = axum::serve(ops_listener, router).await {
                    tracing::warn!(error = %error, "operations listener failed");
                }
            }))
        });
        let app = app.layer(lifecycle.in_flight("http"));
        let serve = axum::serve(listener, app).with_graceful_shutdown(lifecycle.shutdown().wait());
        lifecycle
            .run(name, async move {
                serve
                    .await
                    .map_err(|e| Error::configuration(format!("server error: {e}")))
            })
            .await
    }
}

fn bind_ip(configured: std::result::Result<String, std::env::VarError>) -> Result<IpAddr> {
    match configured {
        Ok(ip) => ip
            .parse()
            .map_err(|_| Error::configuration("invalid ARCO_FLOW_BIND_IP")),
        Err(std::env::VarError::NotPresent) => Ok(Ipv4Addr::UNSPECIFIED.into()),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(Error::configuration("invalid ARCO_FLOW_BIND_IP"))
        }
    }
}

/// Binds the main and optional operations listeners for `service`.
///
/// The main listener uses `ARCO_FLOW_BIND_IP` when set and otherwise binds
/// all IPv4 interfaces.
///
/// # Errors
///
/// Returns a configuration error when a listener fails to bind or the
/// Prometheus recorder cannot be installed.
pub async fn bind(lifecycle: &Lifecycle, service: FlowService) -> Result<BoundFlowService> {
    let FlowService {
        name,
        port,
        app,
        metrics,
    } = service;
    let shutdown = lifecycle.shutdown().clone();
    let app = app.route("/ready", ready_route(shutdown.clone()));
    let ip = bind_ip(std::env::var("ARCO_FLOW_BIND_IP"))?;
    let listener = TcpListener::bind(SocketAddr::new(ip, port))
        .await
        .map_err(|e| Error::configuration(format!("failed to bind: {e}")))?;
    let addr = listener
        .local_addr()
        .map_err(|e| Error::configuration(format!("failed to read bound address: {e}")))?;

    let ops_listener = lifecycle
        .bind_ops_listener()
        .await
        .map_err(|e| Error::configuration(e.to_string()))?;
    let ops_addr = ops_listener
        .as_ref()
        .map(TcpListener::local_addr)
        .transpose()
        .map_err(|e| Error::configuration(format!("failed to read bound address: {e}")))?;
    // Install a recorder only when the operations listener needs one.
    let ops_metrics = ops_listener
        .is_some()
        .then(|| metrics.map_or_else(prometheus_handle, Ok))
        .transpose()?;
    let ops = ops_listener.zip(ops_metrics).map(|(ops_listener, handle)| {
        let router = ops_router(shutdown.clone(), handle, MetricsGate::from_env());
        (ops_listener, router)
    });

    tracing::info!(service = name, address = %addr, "serving");
    Ok(BoundFlowService {
        lifecycle: lifecycle.clone(),
        name,
        addr,
        ops_addr,
        listener,
        app,
        ops,
    })
}

/// Binds and serves `service` until a shutdown signal, then drains.
///
/// # Errors
///
/// Returns a configuration error when a listener fails to bind.
pub async fn serve(lifecycle: &Lifecycle, service: FlowService) -> Result<()> {
    bind(lifecycle, service).await?.run().await
}

/// Runs `startup`, then serves the service it builds.
///
/// A shutdown signal during startup (for example while cloud credentials
/// are discovered) abandons the startup and returns `Ok(())`; the single
/// drain deadline still starts at that signal.
///
/// # Errors
///
/// Returns the startup error, or a configuration error when a listener
/// fails to bind.
pub async fn serve_after_startup<F>(lifecycle: &Lifecycle, startup: F) -> Result<()>
where
    F: Future<Output = Result<FlowService>>,
{
    match lifecycle.unless_shutdown(startup).await {
        Some(service) => serve(lifecycle, service?).await,
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use arco_core::lifecycle::LifecycleConfig;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt as _;

    use super::*;

    #[test]
    fn main_listener_bind_ip_defaults_to_ipv4_wildcard_and_rejects_invalid_values() {
        assert_eq!(
            bind_ip(Err(std::env::VarError::NotPresent)).unwrap(),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        );
        assert_eq!(
            bind_ip(Ok("127.0.0.1".to_owned())).unwrap(),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );
        assert!(bind_ip(Ok("localhost".to_owned())).is_err());
    }

    async fn get_status(router: Router, request: Request<Body>) -> (StatusCode, String) {
        let response = router.oneshot(request).await.unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    fn get(path: &str) -> Request<Body> {
        Request::builder().uri(path).body(Body::empty()).unwrap()
    }

    fn test_handle() -> PrometheusHandle {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            metrics::counter!("arco_flow_ops_router_test_total").increment(3);
        });
        handle
    }

    #[tokio::test]
    async fn ready_route_reports_draining_after_shutdown() {
        let shutdown = Shutdown::new();
        let router: Router = Router::new().route("/ready", ready_route(shutdown.clone()));

        let (status, body) = get_status(router.clone(), get("/ready")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, r#"{"ready":true}"#);

        shutdown.trigger();
        let (status, body) = get_status(router, get("/ready")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, r#"{"ready":false,"message":"shutting down"}"#);
    }

    #[tokio::test]
    async fn ops_router_serves_health_ready_and_metrics() {
        let shutdown = Shutdown::new();
        let router = ops_router(shutdown.clone(), test_handle(), MetricsGate::new(None));

        assert_eq!(
            get_status(router.clone(), get("/health")).await.0,
            StatusCode::OK
        );
        assert_eq!(
            get_status(router.clone(), get("/ready")).await.0,
            StatusCode::OK
        );
        let (status, body) = get_status(router.clone(), get("/metrics")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("arco_flow_ops_router_test_total 3"), "{body}");

        shutdown.trigger();
        assert_eq!(
            get_status(router.clone(), get("/ready")).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(get_status(router, get("/health")).await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn ops_metrics_require_the_configured_secret() {
        let router = ops_router(
            Shutdown::new(),
            test_handle(),
            MetricsGate::new(Some("flow-scrape-secret")),
        );
        let (status, _) = get_status(router.clone(), get("/metrics")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let bearer = Request::builder()
            .uri("/metrics")
            .header("Authorization", "Bearer flow-scrape-secret")
            .body(Body::empty())
            .unwrap();
        let (status, body) = get_status(router.clone(), bearer).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("arco_flow_ops_router_test_total 3"), "{body}");

        let custom = Request::builder()
            .uri("/metrics")
            .header("X-Metrics-Secret", "flow-scrape-secret")
            .body(Body::empty())
            .unwrap();
        assert_eq!(get_status(router.clone(), custom).await.0, StatusCode::OK);

        // Probes stay open: only /metrics is gated.
        assert_eq!(get_status(router, get("/ready")).await.0, StatusCode::OK);
    }

    fn test_lifecycle(ops: bool) -> Lifecycle {
        Lifecycle::new(LifecycleConfig {
            shutdown_timeout: Duration::from_secs(5),
            critical_grace: Duration::from_secs(5),
            metrics_addr: ops.then(|| SocketAddr::from(([127, 0, 0, 1], 0))),
        })
    }

    async fn bind_test_service(lifecycle: &Lifecycle) -> BoundFlowService {
        bind(
            lifecycle,
            FlowService {
                name: "test",
                port: 0,
                app: Router::new(),
                metrics: Some(test_handle()),
            },
        )
        .await
        .unwrap()
    }

    fn local(addr: SocketAddr) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], addr.port()))
    }

    /// `GET path` over a fresh connection; returns the status line.
    async fn status_line(addr: SocketAddr, path: &str) -> String {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let request = format!("GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response.lines().next().unwrap_or_default().to_string()
    }

    #[tokio::test]
    async fn run_joins_background_loops_during_drain() {
        let lifecycle = test_lifecycle(false);
        let finished = Arc::new(AtomicBool::new(false));
        let loop_shutdown = lifecycle.shutdown().clone();
        let loop_finished = Arc::clone(&finished);
        drop(lifecycle.spawn_background(async move {
            loop_shutdown.wait().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            loop_finished.store(true, Ordering::SeqCst);
        }));
        let bound = bind_test_service(&lifecycle).await;
        assert_ne!(bound.addr().port(), 0);
        let trigger = lifecycle.shutdown().clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            trigger.trigger();
        });
        bound.run().await.unwrap();
        assert!(finished.load(Ordering::SeqCst));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ops_listener_answers_503_through_the_drain_and_stops_with_run() {
        let lifecycle = test_lifecycle(true);
        let bound = bind_test_service(&lifecycle).await;
        let main = local(bound.addr());
        let ops = local(bound.ops_addr().expect("ops listener"));
        // Keep the drain open so the ops listener can be probed during it.
        let hold = lifecycle.spawn_background({
            let shutdown = lifecycle.shutdown().clone();
            async move {
                shutdown.wait().await;
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        });
        let run = tokio::spawn(bound.run());
        assert_eq!(status_line(ops, "/ready").await, "HTTP/1.1 200 OK");

        lifecycle.shutdown().trigger();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            tokio::net::TcpStream::connect(main).await.is_err(),
            "the main listener closes during the drain"
        );
        assert_eq!(
            status_line(ops, "/ready").await,
            "HTTP/1.1 503 Service Unavailable"
        );

        hold.await.unwrap();
        run.await.unwrap().unwrap();
        assert!(
            tokio::net::TcpStream::connect(ops).await.is_err(),
            "the ops listener stops when run returns"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_run_stops_the_ops_listener() {
        let lifecycle = test_lifecycle(true);
        let bound = bind_test_service(&lifecycle).await;
        let ops = local(bound.ops_addr().expect("ops listener"));
        let run = tokio::spawn(bound.run());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(tokio::net::TcpStream::connect(ops).await.is_ok());
        run.abort();
        let _ = run.await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(tokio::net::TcpStream::connect(ops).await.is_err());
    }

    #[tokio::test]
    async fn startup_abandoned_by_a_signal_exits_cleanly() {
        let lifecycle = test_lifecycle(false);
        lifecycle.shutdown().trigger();
        serve_after_startup(&lifecycle, std::future::pending::<Result<FlowService>>())
            .await
            .unwrap();
    }
}
