//! Connection-owning HTTP/1, HTTP/2 and gRPC server.
//!
//! `axum::serve` and `tonic`'s server spawn every connection with
//! `tokio::spawn`, so dropping their serve future at the drain deadline leaves
//! connection and request tasks running. [`serve_connections`] spawns each
//! connection, and each HTTP/2 stream, as a task owned by the [`Lifecycle`]:
//! the deadline cancels them and closes their sockets, and
//! [`Lifecycle::run`] waits until they are gone.

use std::convert::Infallible;
use std::error::Error as StdError;
use std::fmt;
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use http::{HeaderMap, Request, Response, header};
use http_body::Body;
use hyper::body::Incoming;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::conn::auto;
use hyper_util::service::TowerToHyperService;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::task::TaskTracker;
use tower_service::Service;

use super::{ConnectionShield, Lifecycle, Shutdown};

/// Environment variable holding the shared `/metrics` secret.
const METRICS_SECRET_ENV: &str = "ARCO_METRICS_SECRET";

/// Wire protocol a listener serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    /// HTTP/1.1 and HTTP/2 (prior knowledge), as `axum::serve` accepts.
    Http,
    /// HTTP/2 only, as `tonic`'s server accepts.
    Grpc,
}

/// Serves `service` on `listener` until `stop` fires, with every connection
/// owned by `lifecycle`.
///
/// After `stop` fires the listener closes, so new connections are refused,
/// and open connections shut down gracefully: idle keep-alive connections
/// close at once and busy ones after their in-flight requests. The future
/// resolves when every connection is gone; the drain deadline cancels the
/// connections still open then, unless their [`ConnectionShield`] is held.
/// Each request carries its connection's shield as an extension.
pub fn serve_connections<S, B>(
    lifecycle: &Lifecycle,
    listener: TcpListener,
    service: S,
    stop: Shutdown,
    protocol: Protocol,
) -> impl Future<Output = ()> + Send + 'static
where
    S: Service<Request<Incoming>, Response = Response<B>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
{
    let lifecycle = lifecycle.clone();
    async move {
        let connections = TaskTracker::new();
        loop {
            let stream = tokio::select! {
                biased;
                () = stop.wait() => break,
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => stream,
                    Err(error) => {
                        accept_backoff(&error, &stop).await;
                        continue;
                    }
                },
            };
            // `tonic`'s server sets TCP_NODELAY by default; keep gRPC latency
            // unchanged. HTTP keeps the `axum::serve` default.
            if protocol == Protocol::Grpc
                && let Err(error) = stream.set_nodelay(true)
            {
                tracing::trace!(error = %error, "failed to set TCP_NODELAY");
            }
            let shield = ConnectionShield::default();
            let executor = OwnedExecutor {
                lifecycle: lifecycle.clone(),
                connections: connections.clone(),
                shield: shield.clone(),
            };
            let service = TowerToHyperService::new(ShieldService {
                inner: service.clone(),
                shield: shield.clone(),
            });
            let connection = serve_connection(executor, stream, service, protocol, stop.wait());
            lifecycle.spawn_owned_in(&connections, Some(shield), connection);
        }
        drop(listener);
        connections.close();
        connections.wait().await;
    }
}

async fn serve_connection<S, B, G>(
    executor: OwnedExecutor,
    stream: TcpStream,
    service: TowerToHyperService<ShieldService<S>>,
    protocol: Protocol,
    graceful: G,
) where
    S: Service<Request<Incoming>, Response = Response<B>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
    G: Future<Output = ()>,
{
    let mut builder = auto::Builder::new(executor);
    if protocol == Protocol::Grpc {
        builder = builder.http2_only();
        builder.http2().timer(TokioTimer::new());
    }
    let connection = builder.serve_connection_with_upgrades(TokioIo::new(stream), service);
    tokio::pin!(connection, graceful);
    let mut draining = false;
    loop {
        tokio::select! {
            result = connection.as_mut() => {
                if let Err(error) = result {
                    tracing::trace!(error = %error, "connection closed with an error");
                }
                break;
            }
            () = &mut graceful, if !draining => {
                draining = true;
                connection.as_mut().graceful_shutdown();
            }
        }
    }
}

async fn accept_backoff(error: &io::Error, stop: &Shutdown) {
    if matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    ) {
        return;
    }
    tracing::error!(error = %error, "accept failed; retrying in 1s");
    tokio::select! {
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
        () = stop.wait() => {}
    }
}

/// Spawns hyper's HTTP/2 stream tasks as lifecycle-owned tasks of the
/// connection that created them.
#[derive(Clone)]
struct OwnedExecutor {
    lifecycle: Lifecycle,
    connections: TaskTracker,
    shield: ConnectionShield,
}

impl<F> hyper::rt::Executor<F> for OwnedExecutor
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn execute(&self, future: F) {
        self.lifecycle
            .spawn_owned_in(&self.connections, Some(self.shield.clone()), future);
    }
}

/// Inserts the connection's [`ConnectionShield`] into every request.
#[derive(Clone)]
struct ShieldService<S> {
    inner: S,
    shield: ConnectionShield,
}

impl<S, B> Service<Request<B>> for ShieldService<S>
where
    S: Service<Request<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<B>) -> Self::Future {
        request.extensions_mut().insert(self.shield.clone());
        self.inner.call(request)
    }
}

// ============================================================================
// Metrics secret gate
// ============================================================================

/// Trims a configured `/metrics` secret; blank means no gate.
#[must_use]
pub fn normalize_metrics_secret(secret: Option<&str>) -> Option<Arc<str>> {
    secret
        .map(str::trim)
        .filter(|secret| !secret.is_empty())
        .map(Arc::from)
}

/// Whether `headers` carry `secret` as `X-Metrics-Secret: <secret>` or
/// `Authorization: Bearer <secret>`, compared in constant time.
///
/// These are the semantics of the `arco-api` `/metrics` gate.
#[must_use]
pub fn metrics_request_authorized(headers: &HeaderMap, secret: &str) -> bool {
    let matches_custom = headers
        .get("X-Metrics-Secret")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| constant_time_eq(value.as_bytes(), secret.as_bytes()));
    let matches_bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, token)| token.trim())
        .filter(|token| !token.is_empty())
        .is_some_and(|token| constant_time_eq(token.as_bytes(), secret.as_bytes()));
    matches_custom || matches_bearer
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let max_len = left.len().max(right.len());
    let mut diff = left.len() ^ right.len();
    for index in 0..max_len {
        let left_byte = *left.get(index).unwrap_or(&0);
        let right_byte = *right.get(index).unwrap_or(&0);
        diff |= usize::from(left_byte ^ right_byte);
    }
    diff == 0
}

/// The `ARCO_METRICS_SECRET` gate for `/metrics`: open when no secret is set.
#[derive(Clone, Default)]
pub struct MetricsGate {
    secret: Option<Arc<str>>,
}

impl fmt::Debug for MetricsGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricsGate")
            .field("enabled", &self.secret.is_some())
            .finish()
    }
}

impl MetricsGate {
    /// A gate for `secret`; blank or `None` leaves `/metrics` open.
    #[must_use]
    pub fn new(secret: Option<&str>) -> Self {
        Self {
            secret: normalize_metrics_secret(secret),
        }
    }

    /// A gate for `ARCO_METRICS_SECRET`.
    #[must_use]
    pub fn from_env() -> Self {
        Self::new(std::env::var(METRICS_SECRET_ENV).ok().as_deref())
    }

    /// Whether a secret is configured.
    #[must_use]
    pub const fn is_enabled(&self) -> bool {
        self.secret.is_some()
    }

    /// Whether a request with `headers` may read `/metrics`.
    #[must_use]
    pub fn allows(&self, headers: &HeaderMap) -> bool {
        self.secret
            .as_deref()
            .is_none_or(|secret| metrics_request_authorized(headers, secret))
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::time::Instant;

    use http::HeaderValue;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::sync::Notify;

    use super::*;
    use crate::lifecycle::LifecycleConfig;

    /// Answers `GET /slow` only after `release` is notified; `GET /fast`
    /// at once. `/slow?shield` holds the connection shield while waiting.
    #[derive(Clone)]
    struct GatedService {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl Service<Request<Incoming>> for GatedService {
        type Response = Response<String>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Response<String>, Infallible>> + Send>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request<Incoming>) -> Self::Future {
            let entered = Arc::clone(&self.entered);
            let release = Arc::clone(&self.release);
            Box::pin(async move {
                if request.uri().path() == "/slow" {
                    let _guard = (request.uri().query() == Some("shield")).then(|| {
                        request
                            .extensions()
                            .get::<ConnectionShield>()
                            .expect("every request carries its connection shield")
                            .hold()
                    });
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(Response::new("done".to_string()))
            })
        }
    }

    struct Fixture {
        lifecycle: Lifecycle,
        addr: std::net::SocketAddr,
        entered: Arc<Notify>,
        release: Arc<Notify>,
        server: tokio::task::JoinHandle<Option<()>>,
    }

    async fn fixture(timeout: Duration) -> Fixture {
        let lifecycle = Lifecycle::new(LifecycleConfig {
            shutdown_timeout: timeout,
            metrics_addr: None,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let service = GatedService {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        };
        let server = lifecycle.spawn_owned(serve_connections(
            &lifecycle,
            listener,
            service,
            lifecycle.shutdown().clone(),
            Protocol::Http,
        ));
        Fixture {
            lifecycle,
            addr,
            entered,
            release,
            server,
        }
    }

    /// Sends `GET path` and returns the whole response, or `None` when the
    /// server closed the connection first.
    async fn get(addr: std::net::SocketAddr, path: &str) -> Option<String> {
        let mut stream = TcpStream::connect(addr).await.ok()?;
        let request = format!("GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.ok()?;
        let mut response = String::new();
        stream.read_to_string(&mut response).await.ok()?;
        (!response.is_empty()).then_some(response)
    }

    async fn wait_until_refused(addr: std::net::SocketAddr) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while TcpStream::connect(addr).await.is_ok() {
            assert!(
                Instant::now() < deadline,
                "{addr} still accepts connections"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn in_flight_request_finishes_after_stop_while_new_connections_are_refused() {
        let fixture = fixture(Duration::from_secs(10)).await;
        assert!(
            get(fixture.addr, "/fast")
                .await
                .unwrap()
                .starts_with("HTTP/1.1 200")
        );

        let in_flight = tokio::spawn(get(fixture.addr, "/slow"));
        fixture.entered.notified().await;
        fixture.lifecycle.shutdown().trigger();
        wait_until_refused(fixture.addr).await;
        assert!(!in_flight.is_finished());

        fixture.release.notify_one();
        let response = in_flight.await.unwrap().expect("in-flight response");
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.ends_with("done"), "{response}");
        fixture
            .lifecycle
            .run("test", async { Ok::<(), String>(()) })
            .await
            .unwrap();
        assert_eq!(fixture.server.await.unwrap(), Some(()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deadline_disconnects_a_stuck_request() {
        let fixture = fixture(Duration::from_millis(200)).await;
        let in_flight = tokio::spawn(get(fixture.addr, "/slow"));
        fixture.entered.notified().await;

        let started = Instant::now();
        fixture.lifecycle.shutdown().trigger();
        fixture
            .lifecycle
            .run("test", async { Ok::<(), String>(()) })
            .await
            .unwrap();
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_millis(200), "{elapsed:?}");
        assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");
        // The connection task was cancelled, so the client saw the socket
        // close without a response.
        let response = tokio::time::timeout(Duration::from_secs(2), in_flight)
            .await
            .expect("client must be disconnected at the deadline")
            .unwrap();
        assert_eq!(response, None);
        assert_eq!(fixture.server.await.unwrap(), None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn held_shield_delivers_the_response_after_the_deadline() {
        let fixture = fixture(Duration::from_millis(100)).await;
        let in_flight = tokio::spawn(get(fixture.addr, "/slow?shield"));
        fixture.entered.notified().await;
        fixture.lifecycle.shutdown().trigger();
        let release = Arc::clone(&fixture.release);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(400)).await;
            release.notify_one();
        });
        fixture
            .lifecycle
            .run("test", async { Ok::<(), String>(()) })
            .await
            .unwrap();
        let response = in_flight.await.unwrap().expect("shielded response");
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    }

    #[test]
    fn metrics_gate_is_open_without_a_secret() {
        assert!(!MetricsGate::new(None).is_enabled());
        assert!(!MetricsGate::new(Some("   ")).is_enabled());
        assert!(MetricsGate::new(None).allows(&HeaderMap::new()));
    }

    #[test]
    fn metrics_gate_accepts_either_documented_header() {
        let gate = MetricsGate::new(Some(" s3cret "));
        assert!(gate.is_enabled());
        assert!(!gate.allows(&HeaderMap::new()));

        let mut custom = HeaderMap::new();
        custom.insert("X-Metrics-Secret", HeaderValue::from_static("s3cret"));
        assert!(gate.allows(&custom));

        let mut bearer = HeaderMap::new();
        bearer.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("bearer s3cret"),
        );
        assert!(gate.allows(&bearer));

        let mut wrong = HeaderMap::new();
        wrong.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer nope"),
        );
        assert!(!gate.allows(&wrong));
        assert!(!format!("{gate:?}").contains("s3cret"));
    }
}
