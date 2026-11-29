//! Process lifecycle helpers shared by Arco service binaries.
//!
//! Every long-running Arco binary follows the same shutdown contract:
//!
//! 1. `SIGTERM` or `SIGINT` triggers a [`Shutdown`] token.
//! 2. Listeners stop accepting connections and background loops stop
//!    starting new cycles.
//! 3. In-flight requests and the current job get up to
//!    `ARCO_SHUTDOWN_TIMEOUT_SECONDS` (default 30) to finish.
//! 4. The process exits 0. Work still running when the window closes is
//!    abandoned; every Arco write path is already safe to abandon because
//!    publication goes through compare-and-swap and idempotent replay.
//!
//! The optional internal operations listener (`ARCO_METRICS_ADDR`) is stopped
//! only after the main drain finishes, so readiness probes observe
//! `503 shutting down` and metrics stay scrapeable while the service drains.
//!
//! The module also provides a dependency-free HTTP probe used by the
//! `healthcheck` subcommands, so container images need no `curl`.

use std::future::{Future, IntoFuture};
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::Stream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::error::{Error, Result};

/// Environment variable holding the drain window in whole seconds.
pub const SHUTDOWN_TIMEOUT_ENV: &str = "ARCO_SHUTDOWN_TIMEOUT_SECONDS";

/// Environment variable holding the optional internal operations listener address.
pub const METRICS_ADDR_ENV: &str = "ARCO_METRICS_ADDR";

/// Default drain window when `ARCO_SHUTDOWN_TIMEOUT_SECONDS` is unset.
pub const DEFAULT_SHUTDOWN_TIMEOUT_SECONDS: u64 = 30;

/// Largest accepted drain window.
pub const MAX_SHUTDOWN_TIMEOUT_SECONDS: u64 = 3600;

/// Time the operations listener gets to finish its own requests after the
/// main drain completes.
pub const OPS_LISTENER_DRAIN: Duration = Duration::from_secs(2);

/// Default timeout for one healthcheck probe.
pub const DEFAULT_HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(3);

/// Largest status line the healthcheck probe reads before giving up.
const MAX_STATUS_LINE_BYTES: usize = 1024;

// ============================================================================
// Shutdown token
// ============================================================================

/// A cloneable, level-triggered shutdown token.
///
/// Once triggered it stays triggered. Futures returned by [`Shutdown::wait`]
/// resolve immediately when the token was already triggered.
#[derive(Clone, Debug)]
pub struct Shutdown {
    sender: Arc<watch::Sender<bool>>,
}

impl Default for Shutdown {
    fn default() -> Self {
        Self::new()
    }
}

impl Shutdown {
    /// Creates an untriggered token.
    #[must_use]
    pub fn new() -> Self {
        let (sender, _receiver) = watch::channel(false);
        Self {
            sender: Arc::new(sender),
        }
    }

    /// Triggers the token. Idempotent.
    pub fn trigger(&self) {
        self.sender.send_replace(true);
    }

    /// Returns whether the token has been triggered.
    #[must_use]
    pub fn is_triggered(&self) -> bool {
        *self.sender.borrow()
    }

    /// Returns a `'static` future that resolves once the token is triggered.
    ///
    /// If every clone of the token is dropped without triggering, the future
    /// never resolves: dropping a handle is not a shutdown request.
    pub fn wait(&self) -> impl Future<Output = ()> + Send + use<> {
        let mut receiver = self.sender.subscribe();
        async move {
            if receiver.wait_for(|triggered| *triggered).await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// Installs `SIGTERM` and `SIGINT` handlers that trigger this token.
    ///
    /// A second signal after the first exits the process immediately with
    /// status 1, so an operator can skip a long drain.
    ///
    /// Must be called from within a Tokio runtime.
    ///
    /// # Errors
    ///
    /// Returns an error when the platform refuses to register a handler.
    pub fn install_signal_handlers(&self) -> io::Result<()> {
        let mut signals = Signals::install()?;
        let shutdown = self.clone();
        tokio::spawn(async move {
            let first = signals.recv().await;
            tracing::info!(
                signal = first,
                "shutdown signal received; refusing new work and draining in-flight work"
            );
            shutdown.trigger();
            let second = signals.recv().await;
            tracing::warn!(
                signal = second,
                "second shutdown signal received; exiting without waiting for the drain"
            );
            std::process::exit(1);
        });
        Ok(())
    }
}

#[cfg(unix)]
struct Signals {
    terminate: tokio::signal::unix::Signal,
    interrupt: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl Signals {
    fn install() -> io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self {
            terminate: signal(SignalKind::terminate())?,
            interrupt: signal(SignalKind::interrupt())?,
        })
    }

    async fn recv(&mut self) -> &'static str {
        tokio::select! {
            _ = self.terminate.recv() => "SIGTERM",
            _ = self.interrupt.recv() => "SIGINT",
        }
    }
}

#[cfg(not(unix))]
struct Signals;

#[cfg(not(unix))]
impl Signals {
    #[allow(clippy::unnecessary_wraps)]
    fn install() -> io::Result<Self> {
        Ok(Self)
    }

    async fn recv(&mut self) -> &'static str {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
        "CTRL_C"
    }
}

// ============================================================================
// Configuration
// ============================================================================

/// Lifecycle settings shared by every service binary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LifecycleConfig {
    /// How long in-flight work may run after a shutdown signal.
    pub shutdown_timeout: Duration,
    /// Address of the optional internal operations listener (`/metrics`,
    /// `/health`, `/ready`). `None` disables it.
    pub metrics_addr: Option<SocketAddr>,
}

impl Default for LifecycleConfig {
    fn default() -> Self {
        Self {
            shutdown_timeout: Duration::from_secs(DEFAULT_SHUTDOWN_TIMEOUT_SECONDS),
            metrics_addr: None,
        }
    }
}

impl LifecycleConfig {
    /// Reads and validates `ARCO_SHUTDOWN_TIMEOUT_SECONDS` and `ARCO_METRICS_ADDR`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] when either variable is set to an
    /// invalid value.
    pub fn from_env() -> Result<Self> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Reads and validates the lifecycle settings through `lookup`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] when either value is invalid.
    pub fn from_lookup<F>(mut lookup: F) -> Result<Self>
    where
        F: FnMut(&str) -> Option<String>,
    {
        Ok(Self {
            shutdown_timeout: parse_shutdown_timeout(lookup(SHUTDOWN_TIMEOUT_ENV).as_deref())?,
            metrics_addr: parse_metrics_addr(lookup(METRICS_ADDR_ENV).as_deref())?,
        })
    }
}

/// Parses `ARCO_SHUTDOWN_TIMEOUT_SECONDS`.
///
/// Unset or blank selects the 30 second default. Otherwise the value must be
/// a whole number of seconds from 1 to 3600.
///
/// # Errors
///
/// Returns [`Error::InvalidInput`] for non-numeric, zero or out-of-range values.
pub fn parse_shutdown_timeout(raw: Option<&str>) -> Result<Duration> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(Duration::from_secs(DEFAULT_SHUTDOWN_TIMEOUT_SECONDS));
    };
    let seconds = raw.parse::<u64>().map_err(|_| {
        Error::InvalidInput(format!(
            "{SHUTDOWN_TIMEOUT_ENV} must be a whole number of seconds, got {raw:?}"
        ))
    })?;
    if seconds == 0 || seconds > MAX_SHUTDOWN_TIMEOUT_SECONDS {
        return Err(Error::InvalidInput(format!(
            "{SHUTDOWN_TIMEOUT_ENV} must be between 1 and {MAX_SHUTDOWN_TIMEOUT_SECONDS} seconds, got {seconds}"
        )));
    }
    Ok(Duration::from_secs(seconds))
}

/// Parses `ARCO_METRICS_ADDR`.
///
/// Unset or blank disables the internal operations listener. Otherwise the
/// value must be a socket address literal with a non-zero port, such as
/// `127.0.0.1:9464` or `[::1]:9464`.
///
/// # Errors
///
/// Returns [`Error::InvalidInput`] for unparseable addresses or port 0.
pub fn parse_metrics_addr(raw: Option<&str>) -> Result<Option<SocketAddr>> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    let addr = raw.parse::<SocketAddr>().map_err(|_| {
        Error::InvalidInput(format!(
            "{METRICS_ADDR_ENV} must be an IP socket address such as 127.0.0.1:9464, got {raw:?}"
        ))
    })?;
    if addr.port() == 0 {
        return Err(Error::InvalidInput(format!(
            "{METRICS_ADDR_ENV} must name a fixed port, got {raw:?}"
        )));
    }
    Ok(Some(addr))
}

// ============================================================================
// Draining
// ============================================================================

/// Outcome of [`run_until_drained`].
#[derive(Debug, PartialEq, Eq)]
pub enum Drain<T> {
    /// The work finished, either on its own or within the drain window.
    Completed(T),
    /// The drain window elapsed first; the work was dropped.
    TimedOut,
}

/// Runs `work` until it finishes, or until `timeout` after `shutdown` fires.
///
/// `work` is expected to observe the same token and wind down by itself
/// (for example a server using it as its graceful shutdown signal). Before
/// the token fires the work runs unbounded.
pub async fn run_until_drained<F>(
    shutdown: &Shutdown,
    timeout: Duration,
    work: F,
) -> Drain<F::Output>
where
    F: IntoFuture,
{
    let work = work.into_future();
    tokio::pin!(work);
    tokio::select! {
        output = &mut work => return Drain::Completed(output),
        () = shutdown.wait() => {}
    }
    tokio::time::timeout(timeout, work)
        .await
        .map_or(Drain::TimedOut, Drain::Completed)
}

/// Lifecycle handle for one service process.
///
/// Holds the validated [`LifecycleConfig`], the main shutdown token observed
/// by listeners and background loops, and a second token that stops the
/// internal operations listener after the main drain.
#[derive(Clone, Debug)]
pub struct Lifecycle {
    config: LifecycleConfig,
    shutdown: Shutdown,
    ops_shutdown: Shutdown,
}

impl Lifecycle {
    /// Creates a lifecycle with untriggered tokens.
    #[must_use]
    pub fn new(config: LifecycleConfig) -> Self {
        Self {
            config,
            shutdown: Shutdown::new(),
            ops_shutdown: Shutdown::new(),
        }
    }

    /// Creates a lifecycle from validated environment settings.
    ///
    /// Call this at startup so invalid settings fail before any listener binds.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] when a lifecycle variable is invalid.
    pub fn from_env() -> Result<Self> {
        LifecycleConfig::from_env().map(Self::new)
    }

    /// Returns the validated settings.
    #[must_use]
    pub const fn config(&self) -> &LifecycleConfig {
        &self.config
    }

    /// Returns the token observed by main listeners and background loops.
    #[must_use]
    pub const fn shutdown(&self) -> &Shutdown {
        &self.shutdown
    }

    /// Returns the token observed by the internal operations listener.
    ///
    /// It fires after the main drain finishes or times out.
    #[must_use]
    pub const fn ops_shutdown(&self) -> &Shutdown {
        &self.ops_shutdown
    }

    /// Installs `SIGTERM`/`SIGINT` handlers that trigger [`Self::shutdown`].
    ///
    /// # Errors
    ///
    /// Returns an error when the platform refuses to register a handler.
    pub fn install_signal_handlers(&self) -> io::Result<()> {
        self.shutdown.install_signal_handlers()
    }

    /// Binds the internal operations listener when `ARCO_METRICS_ADDR` is set.
    ///
    /// # Errors
    ///
    /// Returns an error naming the address when the bind fails.
    pub async fn bind_ops_listener(&self) -> io::Result<Option<TcpListener>> {
        let Some(addr) = self.config.metrics_addr else {
            return Ok(None);
        };
        let listener = TcpListener::bind(addr).await.map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("failed to bind {METRICS_ADDR_ENV} listener to {addr}: {error}"),
            )
        })?;
        tracing::info!(
            address = %addr,
            "internal operations listener enabled (/metrics, /health, /ready); keep it on an internal interface"
        );
        Ok(Some(listener))
    }

    /// Runs `work` under the drain contract, then stops the operations listener.
    ///
    /// - When `work` finishes before any signal, its result is returned
    ///   (for example a listener error).
    /// - After a signal, `work` gets the drain window. A drain that times out
    ///   is logged and reported as success: the abandoned work is covered by
    ///   the storage layer's compare-and-swap and idempotency guarantees.
    /// - The operations listener task, when present, is stopped afterwards and
    ///   given [`OPS_LISTENER_DRAIN`] to close.
    ///
    /// # Errors
    ///
    /// Returns the error produced by `work` when it fails.
    pub async fn run<W, E>(
        &self,
        service: &'static str,
        work: W,
        ops: Option<JoinHandle<io::Result<()>>>,
    ) -> std::result::Result<(), E>
    where
        W: IntoFuture<Output = std::result::Result<(), E>>,
    {
        let timeout = self.config.shutdown_timeout;
        let result = match run_until_drained(&self.shutdown, timeout, work).await {
            Drain::Completed(result) => {
                if self.shutdown.is_triggered() {
                    tracing::info!(service, "drain complete; exiting");
                }
                result
            }
            Drain::TimedOut => {
                log_drain_timeout(service, timeout);
                Ok(())
            }
        };
        self.ops_shutdown.trigger();
        if let Some(ops) = ops {
            stop_ops_listener(service, ops).await;
        }
        result
    }
}

fn log_drain_timeout(service: &'static str, timeout: Duration) {
    tracing::warn!(
        service,
        timeout_secs = timeout.as_secs(),
        "drain window elapsed with work still in flight; abandoning it and exiting"
    );
}

async fn stop_ops_listener(service: &'static str, ops: JoinHandle<io::Result<()>>) {
    let failure = match tokio::time::timeout(OPS_LISTENER_DRAIN, ops).await {
        Ok(Ok(Ok(()))) => return,
        Ok(Ok(Err(error))) => format!("operations listener failed: {error}"),
        Ok(Err(error)) => format!("operations listener task failed: {error}"),
        Err(_) => "operations listener did not close in time".to_string(),
    };
    tracing::warn!(service, "{failure}");
}

/// Adapts a listener into an accept stream that ends, and closes the listener,
/// once `shutdown` fires.
///
/// Use it for servers such as `tonic` that keep their incoming stream alive
/// while draining: closing the socket makes new connections fail fast instead
/// of queueing in the kernel backlog until the process exits.
pub fn incoming_until_shutdown(
    listener: TcpListener,
    shutdown: Shutdown,
) -> impl Stream<Item = io::Result<TcpStream>> + Send + 'static {
    futures::stream::unfold(Some(listener), move |listener| {
        let stopped = shutdown.wait();
        async move {
            let listener = listener?;
            tokio::select! {
                biased;
                () = stopped => None,
                accepted = listener.accept() => {
                    Some((accepted.map(|(stream, _)| stream), Some(listener)))
                }
            }
        }
    })
}

// ============================================================================
// Healthcheck probe
// ============================================================================

/// Which endpoint a healthcheck probes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProbeTarget {
    /// `GET /health` (liveness).
    Health,
    /// `GET /ready` (readiness).
    Ready,
}

impl ProbeTarget {
    /// Returns the request path.
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::Health => "/health",
            Self::Ready => "/ready",
        }
    }
}

/// Parsed `healthcheck` subcommand arguments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthcheckArgs {
    /// `host:port` to connect to.
    pub addr: String,
    /// Endpoint to probe.
    pub target: ProbeTarget,
    /// Timeout covering connect, request and status line.
    pub timeout: Duration,
}

/// Usage text for the shared healthcheck flags.
pub const HEALTHCHECK_USAGE: &str =
    "healthcheck [--ready] [--addr HOST:PORT | --port PORT] [--timeout-secs SECONDS]";

impl HealthcheckArgs {
    /// Default arguments probing `127.0.0.1:{port}/health`.
    #[must_use]
    pub fn local(port: u16) -> Self {
        Self {
            addr: format!("127.0.0.1:{port}"),
            target: ProbeTarget::Health,
            timeout: DEFAULT_HEALTHCHECK_TIMEOUT,
        }
    }

    /// Parses the flags that follow the `healthcheck` subcommand.
    ///
    /// Accepted flags: `--ready`, `--addr HOST:PORT`, `--port PORT` and
    /// `--timeout-secs SECONDS` (1 to 60). Without `--addr`, the probe targets
    /// `127.0.0.1` on `--port` or `default_port`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] for unknown flags or bad values.
    pub fn parse<I>(args: I, default_port: u16) -> Result<Self>
    where
        I: IntoIterator<Item = String>,
    {
        let mut parsed = Self::local(default_port);
        let mut addr = None;
        let mut port = None;
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            match flag.as_str() {
                "--ready" => parsed.target = ProbeTarget::Ready,
                "--addr" => addr = Some(flag_value(&flag, args.next())?),
                "--port" => {
                    let raw = flag_value(&flag, args.next())?;
                    port = Some(raw.parse::<u16>().map_err(|_| {
                        Error::InvalidInput(format!("--port must be a port number, got {raw:?}"))
                    })?);
                }
                "--timeout-secs" => {
                    let raw = flag_value(&flag, args.next())?;
                    let seconds = raw
                        .parse::<u64>()
                        .ok()
                        .filter(|seconds| (1..=60).contains(seconds))
                        .ok_or_else(|| {
                            Error::InvalidInput(format!(
                                "--timeout-secs must be between 1 and 60, got {raw:?}"
                            ))
                        })?;
                    parsed.timeout = Duration::from_secs(seconds);
                }
                other => {
                    return Err(Error::InvalidInput(format!(
                        "unknown healthcheck argument {other:?}; usage: {HEALTHCHECK_USAGE}"
                    )));
                }
            }
        }
        match (addr, port) {
            (Some(_), Some(_)) => {
                return Err(Error::InvalidInput(
                    "--addr and --port are mutually exclusive".to_string(),
                ));
            }
            (Some(addr), None) => parsed.addr = addr,
            (None, Some(port)) => parsed.addr = format!("127.0.0.1:{port}"),
            (None, None) => {}
        }
        Ok(parsed)
    }
}

fn flag_value(flag: &str, value: Option<String>) -> Result<String> {
    value
        .filter(|value| !value.starts_with("--"))
        .ok_or_else(|| Error::InvalidInput(format!("{flag} requires a value")))
}

/// Result of one healthcheck probe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProbeOutcome {
    /// The endpoint answered with a 2xx status.
    Healthy {
        /// HTTP status code.
        status: u16,
    },
    /// The endpoint answered with a non-2xx status.
    Unhealthy {
        /// HTTP status code.
        status: u16,
    },
    /// No HTTP status was received (refused, timed out, malformed).
    Unreachable {
        /// Human-readable cause.
        reason: String,
    },
}

impl ProbeOutcome {
    /// Process exit code for this outcome: 0 when healthy, 1 otherwise.
    #[must_use]
    pub const fn exit_code(&self) -> u8 {
        match self {
            Self::Healthy { .. } => 0,
            Self::Unhealthy { .. } | Self::Unreachable { .. } => 1,
        }
    }
}

/// Sends `GET {path}` to `addr` over plain HTTP/1.1 and classifies the status.
///
/// The probe reads only the status line. `timeout` bounds the whole exchange.
pub async fn probe(addr: &str, path: &str, timeout: Duration) -> ProbeOutcome {
    match tokio::time::timeout(timeout, probe_status(addr, path)).await {
        Ok(Ok(status)) if (200..300).contains(&status) => ProbeOutcome::Healthy { status },
        Ok(Ok(status)) => ProbeOutcome::Unhealthy { status },
        Ok(Err(error)) => ProbeOutcome::Unreachable {
            reason: error.to_string(),
        },
        Err(_) => ProbeOutcome::Unreachable {
            reason: format!("no response within {}s", timeout.as_secs_f32()),
        },
    }
}

/// Runs the probe described by `args`, writes one status line to stdout
/// (healthy) or stderr (otherwise), and returns the exit code.
pub async fn run_healthcheck(args: &HealthcheckArgs) -> u8 {
    let path = args.target.path();
    let outcome = probe(&args.addr, path, args.timeout).await;
    let line = match &outcome {
        ProbeOutcome::Healthy { status } => format!("healthy: GET {path} -> {status}"),
        ProbeOutcome::Unhealthy { status } => format!("unhealthy: GET {path} -> {status}"),
        ProbeOutcome::Unreachable { reason } => {
            format!("unreachable: GET {path} at {}: {reason}", args.addr)
        }
    };
    let written = if outcome.exit_code() == 0 {
        writeln!(io::stdout().lock(), "{line}")
    } else {
        writeln!(io::stderr().lock(), "{line}")
    };
    // The exit code carries the result; a closed stdio stream must not change it.
    drop(written);
    outcome.exit_code()
}

async fn probe_status(addr: &str, path: &str) -> io::Result<u16> {
    let mut stream = TcpStream::connect(addr).await?;
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nUser-Agent: arco-healthcheck\r\nAccept: */*\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await?;
    let mut response = Vec::with_capacity(128);
    let mut chunk = [0_u8; 256];
    loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        response.extend(chunk.iter().take(read));
        if response.windows(2).any(|window| window == b"\r\n")
            || response.len() >= MAX_STATUS_LINE_BYTES
        {
            break;
        }
    }
    parse_status_line(&response)
}

fn parse_status_line(response: &[u8]) -> io::Result<u16> {
    let malformed = || io::Error::new(io::ErrorKind::InvalidData, "malformed HTTP status line");
    let end = response
        .windows(2)
        .position(|window| window == b"\r\n")
        .ok_or_else(malformed)?;
    let line = response
        .get(..end)
        .and_then(|line| std::str::from_utf8(line).ok())
        .ok_or_else(malformed)?;
    let mut parts = line.split(' ');
    if !parts
        .next()
        .is_some_and(|version| version.starts_with("HTTP/1."))
    {
        return Err(malformed());
    }
    parts
        .next()
        .and_then(|status| status.parse::<u16>().ok())
        .filter(|status| (100..600).contains(status))
        .ok_or_else(malformed)
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    #[test]
    fn shutdown_timeout_defaults_to_thirty_seconds() {
        assert_eq!(
            parse_shutdown_timeout(None).unwrap(),
            Duration::from_secs(30)
        );
        assert_eq!(
            parse_shutdown_timeout(Some("  ")).unwrap(),
            Duration::from_secs(30)
        );
    }

    #[test]
    fn shutdown_timeout_accepts_bounded_whole_seconds() {
        assert_eq!(
            parse_shutdown_timeout(Some("1")).unwrap(),
            Duration::from_secs(1)
        );
        assert_eq!(
            parse_shutdown_timeout(Some(" 3600 ")).unwrap(),
            Duration::from_secs(3600)
        );
    }

    #[test]
    fn shutdown_timeout_rejects_zero_out_of_range_and_garbage() {
        for raw in ["0", "3601", "-5", "1.5", "30s", "abc"] {
            let err = parse_shutdown_timeout(Some(raw)).unwrap_err();
            assert!(
                matches!(&err, Error::InvalidInput(message) if message.contains(SHUTDOWN_TIMEOUT_ENV)),
                "{raw}: {err}"
            );
        }
    }

    #[test]
    fn metrics_addr_is_off_by_default() {
        assert_eq!(parse_metrics_addr(None).unwrap(), None);
        assert_eq!(parse_metrics_addr(Some("")).unwrap(), None);
    }

    #[test]
    fn metrics_addr_parses_ipv4_and_ipv6_literals() {
        assert_eq!(
            parse_metrics_addr(Some("127.0.0.1:9464")).unwrap(),
            Some("127.0.0.1:9464".parse().unwrap())
        );
        assert_eq!(
            parse_metrics_addr(Some("[::1]:9464")).unwrap(),
            Some("[::1]:9464".parse().unwrap())
        );
    }

    #[test]
    fn metrics_addr_rejects_hostnames_bare_ports_and_port_zero() {
        for raw in ["localhost:9464", "9464", "127.0.0.1", "127.0.0.1:0"] {
            let err = parse_metrics_addr(Some(raw)).unwrap_err();
            assert!(
                matches!(&err, Error::InvalidInput(message) if message.contains(METRICS_ADDR_ENV)),
                "{raw}: {err}"
            );
        }
    }

    #[test]
    fn lifecycle_config_reads_both_variables() {
        let config = LifecycleConfig::from_lookup(|name| match name {
            SHUTDOWN_TIMEOUT_ENV => Some("7".to_string()),
            METRICS_ADDR_ENV => Some("127.0.0.1:9464".to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!(config.shutdown_timeout, Duration::from_secs(7));
        assert_eq!(config.metrics_addr, Some("127.0.0.1:9464".parse().unwrap()));
        assert_eq!(
            LifecycleConfig::from_lookup(|_| None).unwrap(),
            LifecycleConfig::default()
        );
    }

    #[tokio::test]
    async fn shutdown_wait_resolves_after_trigger_and_once_triggered() {
        let shutdown = Shutdown::new();
        let waiter = tokio::spawn(shutdown.wait());
        assert!(!shutdown.is_triggered());
        shutdown.trigger();
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .unwrap()
            .unwrap();
        assert!(shutdown.is_triggered());
        tokio::time::timeout(Duration::from_secs(1), shutdown.wait())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn dropping_every_handle_is_not_a_shutdown_request() {
        let shutdown = Shutdown::new();
        let waiter = shutdown.wait();
        drop(shutdown);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), waiter)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn drain_returns_work_that_finishes_before_any_signal() {
        let shutdown = Shutdown::new();
        let outcome = run_until_drained(&shutdown, Duration::from_millis(10), async { 7_u8 }).await;
        assert_eq!(outcome, Drain::Completed(7));
    }

    #[tokio::test]
    async fn drain_waits_for_work_that_finishes_inside_the_window() {
        let shutdown = Shutdown::new();
        let work_shutdown = shutdown.clone();
        let work = async move {
            work_shutdown.wait().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            "drained"
        };
        shutdown.trigger();
        let outcome = run_until_drained(&shutdown, Duration::from_secs(5), work).await;
        assert_eq!(outcome, Drain::Completed("drained"));
    }

    #[tokio::test]
    async fn drain_times_out_work_that_outlives_the_window() {
        let shutdown = Shutdown::new();
        shutdown.trigger();
        let started = Instant::now();
        let outcome = run_until_drained(
            &shutdown,
            Duration::from_millis(100),
            std::future::pending::<()>(),
        )
        .await;
        assert_eq!(outcome, Drain::TimedOut);
        assert!(started.elapsed() >= Duration::from_millis(100));
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn lifecycle_run_stops_ops_listener_only_after_main_drain() {
        let lifecycle = Lifecycle::new(LifecycleConfig {
            shutdown_timeout: Duration::from_secs(5),
            metrics_addr: None,
        });
        let ops_shutdown = lifecycle.ops_shutdown().clone();
        let ops = tokio::spawn({
            let ops_shutdown = ops_shutdown.clone();
            async move {
                ops_shutdown.wait().await;
                Ok(())
            }
        });
        let main_shutdown = lifecycle.shutdown().clone();
        let observed_ops = ops_shutdown.clone();
        let work = async move {
            main_shutdown.wait().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            // The operations listener must still be up while the main work drains.
            assert!(!observed_ops.is_triggered());
            Ok::<(), String>(())
        };
        lifecycle.shutdown().trigger();
        lifecycle.run("test", work, Some(ops)).await.unwrap();
        assert!(ops_shutdown.is_triggered());
    }

    #[tokio::test]
    async fn lifecycle_run_reports_timed_out_drain_as_success() {
        let lifecycle = Lifecycle::new(LifecycleConfig {
            shutdown_timeout: Duration::from_millis(50),
            metrics_addr: None,
        });
        lifecycle.shutdown().trigger();
        let result = lifecycle
            .run(
                "test",
                std::future::pending::<std::result::Result<(), String>>(),
                None,
            )
            .await;
        assert_eq!(result, Ok(()));
        assert!(lifecycle.ops_shutdown().is_triggered());
    }

    #[tokio::test]
    async fn lifecycle_run_returns_work_errors_before_any_signal() {
        let lifecycle = Lifecycle::new(LifecycleConfig::default());
        let result = lifecycle
            .run("test", async { Err::<(), _>("listener failed") }, None)
            .await;
        assert_eq!(result, Err("listener failed"));
    }

    #[tokio::test]
    async fn incoming_stream_ends_and_closes_listener_on_shutdown() {
        use futures::StreamExt as _;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Shutdown::new();
        let mut incoming = Box::pin(incoming_until_shutdown(listener, shutdown.clone()));

        let _client = TcpStream::connect(addr).await.unwrap();
        assert!(incoming.next().await.unwrap().is_ok());

        shutdown.trigger();
        assert!(incoming.next().await.is_none());
        assert!(TcpStream::connect(addr).await.is_err());
    }

    async fn spawn_status_server(status_line: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0_u8; 512];
                let _ = stream.read(&mut buf).await;
                let response = format!("{status_line}\r\ncontent-length: 0\r\n\r\n");
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        addr.to_string()
    }

    async fn closed_port_addr() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        addr.to_string()
    }

    #[tokio::test]
    async fn probe_classifies_healthy_unhealthy_and_unreachable() {
        let timeout = Duration::from_secs(2);
        let healthy = spawn_status_server("HTTP/1.1 200 OK").await;
        let unhealthy = spawn_status_server("HTTP/1.1 503 Service Unavailable").await;
        let malformed = spawn_status_server("SSH-2.0-OpenSSH").await;
        let closed = closed_port_addr().await;

        let outcome = probe(&healthy, "/health", timeout).await;
        assert_eq!(outcome, ProbeOutcome::Healthy { status: 200 });
        assert_eq!(outcome.exit_code(), 0);

        let outcome = probe(&unhealthy, "/ready", timeout).await;
        assert_eq!(outcome, ProbeOutcome::Unhealthy { status: 503 });
        assert_eq!(outcome.exit_code(), 1);

        let outcome = probe(&closed, "/health", timeout).await;
        assert!(matches!(outcome, ProbeOutcome::Unreachable { .. }));
        assert_eq!(outcome.exit_code(), 1);

        let outcome = probe(&malformed, "/health", timeout).await;
        assert!(matches!(outcome, ProbeOutcome::Unreachable { .. }));
        assert_eq!(outcome.exit_code(), 1);
    }

    #[tokio::test]
    async fn probe_times_out_against_a_silent_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let started = Instant::now();
        let outcome = probe(&addr, "/health", Duration::from_millis(200)).await;
        assert!(
            matches!(&outcome, ProbeOutcome::Unreachable { reason } if reason.contains("no response")),
            "{outcome:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(5));
        drop(listener);
    }

    #[tokio::test]
    async fn run_healthcheck_returns_probe_exit_codes() {
        let mut args = HealthcheckArgs::local(1);
        args.timeout = Duration::from_secs(2);

        args.addr = spawn_status_server("HTTP/1.1 204 No Content").await;
        assert_eq!(run_healthcheck(&args).await, 0);

        args.addr = spawn_status_server("HTTP/1.1 500 Internal Server Error").await;
        assert_eq!(run_healthcheck(&args).await, 1);

        args.addr = closed_port_addr().await;
        assert_eq!(run_healthcheck(&args).await, 1);
    }

    #[test]
    fn healthcheck_args_default_to_local_health() {
        let args = HealthcheckArgs::parse(Vec::new(), 8081).unwrap();
        assert_eq!(args, HealthcheckArgs::local(8081));
        assert_eq!(args.addr, "127.0.0.1:8081");
        assert_eq!(args.target, ProbeTarget::Health);
    }

    #[test]
    fn healthcheck_args_parse_every_flag() {
        let args = HealthcheckArgs::parse(
            ["--ready", "--port", "9000", "--timeout-secs", "5"].map(String::from),
            8080,
        )
        .unwrap();
        assert_eq!(args.addr, "127.0.0.1:9000");
        assert_eq!(args.target, ProbeTarget::Ready);
        assert_eq!(args.timeout, Duration::from_secs(5));

        let args =
            HealthcheckArgs::parse(["--addr", "10.0.0.5:9464"].map(String::from), 8080).unwrap();
        assert_eq!(args.addr, "10.0.0.5:9464");
    }

    #[test]
    fn healthcheck_args_reject_bad_input() {
        for args in [
            vec!["--bogus"],
            vec!["--port"],
            vec!["--port", "70000"],
            vec!["--timeout-secs", "0"],
            vec!["--timeout-secs", "61"],
            vec!["--addr", "--ready"],
            vec!["--addr", "127.0.0.1:1", "--port", "2"],
        ] {
            let parsed = HealthcheckArgs::parse(args.iter().map(ToString::to_string), 8080);
            assert!(parsed.is_err(), "{args:?} should be rejected");
        }
    }

    #[test]
    fn status_line_parser_requires_http1_and_a_status_code() {
        assert_eq!(parse_status_line(b"HTTP/1.1 200 OK\r\n").unwrap(), 200);
        assert_eq!(parse_status_line(b"HTTP/1.0 503\r\n").unwrap(), 503);
        assert!(parse_status_line(b"HTTP/1.1 200 OK").is_err());
        assert!(parse_status_line(b"HTTP/2 200\r\n").is_err());
        assert!(parse_status_line(b"HTTP/1.1 abc\r\n").is_err());
        assert!(parse_status_line(b"HTTP/1.1 999\r\n").is_err());
    }
}
