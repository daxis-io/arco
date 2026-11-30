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
//!   operations listener keeps answering `503` until the drain ends.
//! - graceful shutdown on `SIGTERM`/`SIGINT` with one
//!   `ARCO_SHUTDOWN_TIMEOUT_SECONDS` deadline that starts at the signal,
//!   including a signal received during startup (see
//!   [`arco_core::lifecycle`]);
//! - the optional internal operations listener on `ARCO_METRICS_ADDR`
//!   serving `/metrics` (behind `ARCO_METRICS_SECRET` when set), `/health`
//!   and `/ready`.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::OnceLock;

use axum::Json;
use axum::Router;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodRouter, get};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use serde::Serialize;
use tokio::net::TcpListener;

use arco_core::lifecycle::{Lifecycle, MetricsGate, Protocol, Shutdown, serve_connections};

use crate::error::{Error, Result};

static PROMETHEUS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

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

/// Reads the lifecycle settings and installs the `SIGTERM`/`SIGINT` handlers.
///
/// Call it first in `main`, so invalid settings fail before any other
/// startup work and the drain deadline starts at the signal wherever it
/// arrives.
///
/// # Errors
///
/// Returns a configuration error for invalid `ARCO_SHUTDOWN_TIMEOUT_SECONDS`
/// or `ARCO_METRICS_ADDR` values, or when the handlers cannot be installed.
pub fn lifecycle_from_env() -> Result<Lifecycle> {
    let lifecycle = Lifecycle::from_env().map_err(|e| Error::configuration(e.to_string()))?;
    lifecycle
        .install_signal_handlers()
        .map_err(|e| Error::configuration(format!("install shutdown signal handlers: {e}")))?;
    Ok(lifecycle)
}

/// One Flow service process to run under the shared lifecycle.
///
/// Background loops belong to the lifecycle: spawn them with
/// [`Lifecycle::spawn_owned`] so the drain joins them and the deadline
/// cancels them.
pub struct FlowService {
    /// Service name used in lifecycle logs.
    pub name: &'static str,
    /// Main listener port, bound on all interfaces (0 binds an ephemeral port).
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
    /// # Errors
    ///
    /// Never fails today; the signature leaves room for listener errors.
    pub async fn run(self) -> Result<()> {
        let Self {
            lifecycle,
            name,
            listener,
            app,
            ops,
            ..
        } = self;
        if let Some((ops_listener, router)) = ops {
            drop(lifecycle.spawn_owned(serve_connections(
                &lifecycle,
                ops_listener,
                router,
                lifecycle.ops_shutdown().clone(),
                Protocol::Http,
            )));
        }
        let serve = serve_connections(
            &lifecycle,
            listener,
            app,
            lifecycle.shutdown().clone(),
            Protocol::Http,
        );
        lifecycle
            .run(name, async move {
                serve.await;
                Ok(())
            })
            .await
    }
}

/// Binds the main and optional operations listeners for `service`.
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
    let listener = TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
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

    #[tokio::test]
    async fn run_joins_owned_background_loops_during_drain() {
        let lifecycle = Lifecycle::new(LifecycleConfig {
            shutdown_timeout: Duration::from_secs(5),
            metrics_addr: None,
        });
        let finished = Arc::new(AtomicBool::new(false));
        let loop_shutdown = lifecycle.shutdown().clone();
        let loop_finished = Arc::clone(&finished);
        drop(lifecycle.spawn_owned(async move {
            loop_shutdown.wait().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            loop_finished.store(true, Ordering::SeqCst);
        }));
        let bound = bind(
            &lifecycle,
            FlowService {
                name: "test",
                port: 0,
                app: Router::new(),
                metrics: None,
            },
        )
        .await
        .unwrap();
        assert_ne!(bound.addr().port(), 0);
        let trigger = lifecycle.shutdown().clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            trigger.trigger();
        });
        bound.run().await.unwrap();
        assert!(finished.load(Ordering::SeqCst));
        assert!(lifecycle.ops_shutdown().is_triggered());
    }

    #[tokio::test]
    async fn startup_abandoned_by_a_signal_exits_cleanly() {
        let lifecycle = Lifecycle::new(LifecycleConfig::default());
        lifecycle.shutdown().trigger();
        serve_after_startup(&lifecycle, std::future::pending::<Result<FlowService>>())
            .await
            .unwrap();
    }
}
