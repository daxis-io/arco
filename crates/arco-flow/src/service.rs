//! Shared HTTP lifecycle wiring for the Flow service binaries.
//!
//! Every Flow service binary (dispatcher, sweeper, timer ingest, automation
//! reconciler, orchestration compactor, and the smoke worker) serves one
//! request router. [`serve`] adds the shared operational surface to it:
//!
//! - `GET /ready` on the main router: `200` while serving, `503` once a
//!   shutdown signal arrived. It does not probe storage; storage faults
//!   surface on the requests that need storage.
//! - graceful shutdown on `SIGTERM`/`SIGINT` with the
//!   `ARCO_SHUTDOWN_TIMEOUT_SECONDS` drain window (see
//!   [`arco_core::lifecycle`]);
//! - the optional internal operations listener on `ARCO_METRICS_ADDR`
//!   serving `/metrics`, `/health` and `/ready`.

use std::future::IntoFuture;
use std::net::SocketAddr;
use std::sync::OnceLock;

use axum::Json;
use axum::Router;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodRouter, get};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use serde::Serialize;
use tokio::task::JoinHandle;

use arco_core::lifecycle::{Lifecycle, Shutdown};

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
pub fn ops_router(shutdown: Shutdown, metrics: PrometheusHandle) -> Router {
    Router::new()
        .route("/health", get(|| async { StatusCode::OK }))
        .route("/ready", ready_route(shutdown))
        .route(
            "/metrics",
            get(move || {
                let metrics = metrics.clone();
                async move { metrics_response(&metrics) }
            }),
        )
}

/// Reads the lifecycle settings and installs the `SIGTERM`/`SIGINT` handlers.
///
/// Call it first in `main`, so invalid settings fail before any other
/// startup work and a signal received during startup still drains cleanly.
///
/// # Errors
///
/// Returns a configuration error for invalid `ARCO_SHUTDOWN_TIMEOUT_SECONDS`
/// or `ARCO_METRICS_ADDR` values, or when the handlers cannot be installed.
pub fn lifecycle_from_env() -> Result<Lifecycle> {
    let lifecycle = Lifecycle::from_env().map_err(|e| Error::configuration(e.to_string()))?;
    install_signal_handlers(&lifecycle)?;
    Ok(lifecycle)
}

/// Installs the `SIGTERM`/`SIGINT` handlers that trigger `lifecycle`.
///
/// # Errors
///
/// Returns a configuration error when the platform refuses a handler.
pub fn install_signal_handlers(lifecycle: &Lifecycle) -> Result<()> {
    lifecycle
        .install_signal_handlers()
        .map_err(|e| Error::configuration(format!("install shutdown signal handlers: {e}")))
}

/// One Flow service process to run under the shared lifecycle.
pub struct FlowService {
    /// Service name used in lifecycle logs.
    pub name: &'static str,
    /// Main listener port, bound on all interfaces.
    pub port: u16,
    /// Request router. [`serve`] adds `GET /ready`; it must not define one.
    pub app: Router,
    /// Exporter handle when the binary already installed a recorder;
    /// otherwise one is installed only if the operations listener is enabled.
    pub metrics: Option<PrometheusHandle>,
    /// Background loops that observe [`Lifecycle::shutdown`] and finish their
    /// current cycle before returning. They are joined during the drain.
    pub background: Vec<JoinHandle<()>>,
}

/// Serves `service` until a shutdown signal, then drains.
///
/// Binds the main and optional operations listeners and returns `Ok(())`
/// after the drain. Callers install the signal handlers at startup with
/// [`install_signal_handlers`].
///
/// # Errors
///
/// Returns a configuration error when a listener fails to bind or the main
/// server fails.
pub async fn serve(lifecycle: &Lifecycle, service: FlowService) -> Result<()> {
    let FlowService {
        name,
        port,
        app,
        metrics,
        background,
    } = service;
    let shutdown = lifecycle.shutdown().clone();
    let app = app.route("/ready", ready_route(shutdown.clone()));
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| Error::configuration(format!("failed to bind: {e}")))?;

    let ops_listener = lifecycle
        .bind_ops_listener()
        .await
        .map_err(|e| Error::configuration(e.to_string()))?;
    // Install a recorder only when the operations listener needs one.
    let ops_metrics = ops_listener
        .is_some()
        .then(|| metrics.map_or_else(prometheus_handle, Ok))
        .transpose()?;
    let ops = ops_listener.zip(ops_metrics).map(|(ops_listener, handle)| {
        let router = ops_router(shutdown.clone(), handle);
        tokio::spawn(
            axum::serve(ops_listener, router)
                .with_graceful_shutdown(lifecycle.ops_shutdown().wait())
                .into_future(),
        )
    });

    tracing::info!(service = name, address = %addr, "serving");
    let work = async move {
        let served = axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.wait())
            .await;
        // A listener failure must also stop the background loops.
        shutdown.trigger();
        for task in background {
            if let Err(error) = task.await {
                tracing::warn!(service = name, error = %error, "background task failed");
            }
        }
        served.map_err(|e| Error::configuration(format!("server error: {e}")))
    };
    lifecycle.run(name, work, ops).await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arco_core::lifecycle::LifecycleConfig;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt as _;

    use super::*;

    async fn get_status(router: Router, path: &str) -> (StatusCode, String) {
        let response = router
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn ready_route_reports_draining_after_shutdown() {
        let shutdown = Shutdown::new();
        let router: Router = Router::new().route("/ready", ready_route(shutdown.clone()));

        let (status, body) = get_status(router.clone(), "/ready").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, r#"{"ready":true}"#);

        shutdown.trigger();
        let (status, body) = get_status(router, "/ready").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, r#"{"ready":false,"message":"shutting down"}"#);
    }

    #[tokio::test]
    async fn ops_router_serves_health_ready_and_metrics() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            metrics::counter!("arco_flow_ops_router_test_total").increment(3);
        });
        let shutdown = Shutdown::new();
        let router = ops_router(shutdown.clone(), handle);

        assert_eq!(
            get_status(router.clone(), "/health").await.0,
            StatusCode::OK
        );
        assert_eq!(get_status(router.clone(), "/ready").await.0, StatusCode::OK);
        let (status, body) = get_status(router.clone(), "/metrics").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("arco_flow_ops_router_test_total 3"), "{body}");

        shutdown.trigger();
        assert_eq!(
            get_status(router.clone(), "/ready").await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(get_status(router, "/health").await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn serve_joins_background_loops_during_drain() {
        let lifecycle = Lifecycle::new(LifecycleConfig {
            shutdown_timeout: Duration::from_secs(5),
            metrics_addr: None,
        });
        let finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let loop_shutdown = lifecycle.shutdown().clone();
        let loop_finished = std::sync::Arc::clone(&finished);
        let background = tokio::spawn(async move {
            loop_shutdown.wait().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            loop_finished.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let trigger = lifecycle.shutdown().clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            trigger.trigger();
        });
        serve(
            &lifecycle,
            FlowService {
                name: "test",
                port: 0,
                app: Router::new(),
                metrics: None,
                background: vec![background],
            },
        )
        .await
        .unwrap();
        assert!(finished.load(std::sync::atomic::Ordering::SeqCst));
        assert!(lifecycle.ops_shutdown().is_triggered());
    }
}
