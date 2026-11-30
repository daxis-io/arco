//! Process lifecycle helpers shared by Arco service binaries.
//!
//! Every long-running Arco binary follows the same shutdown contract:
//!
//! 1. `SIGTERM` or `SIGINT` triggers a [`Shutdown`] token and starts **one**
//!    drain deadline, `ARCO_SHUTDOWN_TIMEOUT_SECONDS` (default 30) after the
//!    signal. A signal that arrives during startup aborts the startup.
//! 2. Listeners stop accepting connections and background loops stop
//!    starting new cycles.
//! 3. In-flight requests and the current job run until they finish or the
//!    deadline passes. At the deadline every task the lifecycle owns
//!    ([`Lifecycle::spawn_owned`], including the connection tasks of
//!    `serve_connections`) is cancelled, which closes its connections.
//! 4. Work registered with [`Lifecycle::spawn_critical`] is never cancelled
//!    by the deadline: it is a durable-write critical section that must run
//!    to its end, bounded by its own timeouts. A connection that carries such
//!    work (see [`ConnectionShield`]) stays open until it finishes.
//! 5. The process exits 0. A second signal exits immediately with status 1;
//!    so does a platform kill, which can still interrupt a critical section.
//!
//! The optional internal operations listener (`ARCO_METRICS_ADDR`) stops
//! accepting only after the main drain, so readiness probes observe
//! `503 shutting down` and metrics stay scrapeable while the service drains.
//! It shares the same deadline.

use std::future::{Future, IntoFuture};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::task::TaskTracker;

use crate::error::{Error, Result};

mod healthcheck;
#[cfg(feature = "http-server")]
mod server;

pub use healthcheck::{
    DEFAULT_HEALTHCHECK_TIMEOUT, HEALTHCHECK_USAGE, HealthcheckArgs, ProbeOutcome, ProbeTarget,
    USAGE_ERROR_EXIT_CODE, probe, run_healthcheck,
};
#[cfg(feature = "http-server")]
pub use server::{
    MetricsGate, Protocol, metrics_request_authorized, normalize_metrics_secret, serve_connections,
};

/// Environment variable holding the drain window in whole seconds.
pub const SHUTDOWN_TIMEOUT_ENV: &str = "ARCO_SHUTDOWN_TIMEOUT_SECONDS";

/// Environment variable holding the optional internal operations listener address.
pub const METRICS_ADDR_ENV: &str = "ARCO_METRICS_ADDR";

/// Default drain window when `ARCO_SHUTDOWN_TIMEOUT_SECONDS` is unset.
pub const DEFAULT_SHUTDOWN_TIMEOUT_SECONDS: u64 = 30;

/// Largest accepted drain window.
pub const MAX_SHUTDOWN_TIMEOUT_SECONDS: u64 = 3600;

// ============================================================================
// Shutdown token
// ============================================================================

/// A cloneable, level-triggered shutdown token.
///
/// Once triggered it stays triggered and remembers when it first fired.
/// Futures returned by [`Shutdown::wait`] resolve immediately when the token
/// was already triggered.
#[derive(Clone, Debug)]
pub struct Shutdown {
    sender: Arc<watch::Sender<Option<Instant>>>,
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
        let (sender, _receiver) = watch::channel(None);
        Self {
            sender: Arc::new(sender),
        }
    }

    /// Triggers the token. Idempotent: the first trigger time is kept.
    pub fn trigger(&self) {
        self.sender.send_if_modified(|triggered| {
            if triggered.is_some() {
                return false;
            }
            *triggered = Some(Instant::now());
            true
        });
    }

    /// Returns whether the token has been triggered.
    #[must_use]
    pub fn is_triggered(&self) -> bool {
        self.sender.borrow().is_some()
    }

    /// Returns when the token was first triggered.
    #[must_use]
    pub fn triggered_at(&self) -> Option<Instant> {
        *self.sender.borrow()
    }

    /// Returns a `'static` future that resolves once the token is triggered.
    ///
    /// If every clone of the token is dropped without triggering, the future
    /// never resolves: dropping a handle is not a shutdown request.
    pub fn wait(&self) -> impl Future<Output = ()> + Send + use<> {
        let mut receiver = self.sender.subscribe();
        async move {
            if receiver.wait_for(Option::is_some).await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// Installs `SIGTERM` and `SIGINT` handlers (`Ctrl+C` elsewhere) that
    /// trigger this token.
    ///
    /// The handlers are registered before this returns, so a signal that
    /// arrives right after is not lost. A second signal exits the process
    /// immediately with status 1, so an operator can skip a long drain.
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

#[cfg(windows)]
struct Signals {
    ctrl_c: tokio::signal::windows::CtrlC,
}

#[cfg(windows)]
impl Signals {
    fn install() -> io::Result<Self> {
        Ok(Self {
            ctrl_c: tokio::signal::windows::ctrl_c()?,
        })
    }

    async fn recv(&mut self) -> &'static str {
        if self.ctrl_c.recv().await.is_none() {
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
/// value must be a socket address literal such as `127.0.0.1:9464` or
/// `[::1]:9464`. Port 0 binds an ephemeral port, reported in the startup log.
///
/// # Errors
///
/// Returns [`Error::InvalidInput`] for unparseable addresses.
pub fn parse_metrics_addr(raw: Option<&str>) -> Result<Option<SocketAddr>> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    raw.parse::<SocketAddr>().map(Some).map_err(|_| {
        Error::InvalidInput(format!(
            "{METRICS_ADDR_ENV} must be an IP socket address such as 127.0.0.1:9464, got {raw:?}"
        ))
    })
}

// ============================================================================
// Connection shield
// ============================================================================

/// Marks a connection that carries critical work.
///
/// `serve_connections` attaches one to every request it serves (as a
/// request extension). A handler that starts critical work holds a
/// [`ShieldGuard`] from it until it returns; while a guard is held when the
/// drain deadline passes, the connection is not cancelled, so the response to
/// the critical work still reaches the caller.
#[derive(Clone, Debug, Default)]
pub struct ConnectionShield {
    held: Arc<AtomicUsize>,
}

impl ConnectionShield {
    /// Holds the shield until the returned guard drops.
    #[must_use]
    pub fn hold(&self) -> ShieldGuard {
        self.held.fetch_add(1, Ordering::AcqRel);
        ShieldGuard {
            held: Arc::clone(&self.held),
        }
    }

    /// Returns whether any guard is held.
    #[must_use]
    pub fn is_held(&self) -> bool {
        self.held.load(Ordering::Acquire) > 0
    }
}

/// Keeps a [`ConnectionShield`] held while alive.
#[derive(Debug)]
pub struct ShieldGuard {
    held: Arc<AtomicUsize>,
}

impl Drop for ShieldGuard {
    fn drop(&mut self) {
        self.held.fetch_sub(1, Ordering::AcqRel);
    }
}

// ============================================================================
// Lifecycle
// ============================================================================

/// Lifecycle handle for one service process.
///
/// Holds the validated [`LifecycleConfig`], the main shutdown token observed
/// by listeners and background loops, a second token that stops the internal
/// operations listener after the main drain, and the trackers for the tasks
/// it owns. Clones share all of it.
#[derive(Clone, Debug)]
pub struct Lifecycle {
    config: LifecycleConfig,
    shutdown: Shutdown,
    ops_shutdown: Shutdown,
    owned: TaskTracker,
    critical: TaskTracker,
}

impl Lifecycle {
    /// Creates a lifecycle with untriggered tokens.
    #[must_use]
    pub fn new(config: LifecycleConfig) -> Self {
        Self {
            config,
            shutdown: Shutdown::new(),
            ops_shutdown: Shutdown::new(),
            owned: TaskTracker::new(),
            critical: TaskTracker::new(),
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
    /// It fires after the main drain finishes or the deadline passes.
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

    /// The drain deadline: `ARCO_SHUTDOWN_TIMEOUT_SECONDS` after the first
    /// shutdown trigger, wherever in startup or serving that happened.
    #[must_use]
    pub fn deadline_at(&self) -> Option<Instant> {
        self.shutdown
            .triggered_at()
            .map(|triggered| triggered + self.config.shutdown_timeout)
    }

    /// Returns whether the drain deadline has passed.
    #[must_use]
    pub fn deadline_passed(&self) -> bool {
        self.deadline_at()
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    /// A `'static` future that resolves at the drain deadline (never before a
    /// shutdown trigger).
    pub fn deadline(&self) -> impl Future<Output = ()> + Send + use<> {
        let shutdown = self.shutdown.clone();
        let timeout = self.config.shutdown_timeout;
        async move {
            shutdown.wait().await;
            let triggered = shutdown.triggered_at().unwrap_or_else(Instant::now);
            tokio::time::sleep_until((triggered + timeout).into()).await;
        }
    }

    /// Runs `startup` unless a shutdown signal arrives first.
    ///
    /// Returns `None` when the signal won: nothing has been admitted yet, so
    /// the caller should exit cleanly instead of starting to serve.
    pub async fn unless_shutdown<F>(&self, startup: F) -> Option<F::Output>
    where
        F: IntoFuture,
    {
        let startup = startup.into_future();
        tokio::select! {
            biased;
            () = self.shutdown.wait() => {
                tracing::info!("shutdown signal received during startup; exiting before serving");
                None
            }
            output = startup => Some(output),
        }
    }

    /// Spawns `work` as a task this lifecycle owns: it is cancelled at the
    /// drain deadline and [`Self::run`] waits for it before returning.
    ///
    /// The handle yields `None` when the deadline cancelled the work.
    pub fn spawn_owned<F>(&self, work: F) -> JoinHandle<Option<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.owned
            .spawn(cancel_at_deadline(self.deadline(), None, work))
    }

    /// Spawns owned work into `group` as well, so the caller can wait for the
    /// group alone. `shield` exempts the work from the deadline while held.
    #[cfg_attr(not(feature = "http-server"), allow(dead_code))]
    pub(crate) fn spawn_owned_in<F>(
        &self,
        group: &TaskTracker,
        shield: Option<ConnectionShield>,
        work: F,
    ) where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let work = group.track_future(cancel_at_deadline(self.deadline(), shield, work));
        drop(self.owned.spawn(work));
    }

    /// Spawns a durable-write critical section that the drain deadline never
    /// cancels; [`Self::run`] waits for it before returning.
    ///
    /// Returns `None`, without starting `work`, when the deadline has already
    /// passed: work may be abandoned only before its first durable write. The
    /// work must bound itself with its own timeouts. A handler that waits for
    /// the result over a connection should first [hold](ConnectionShield::hold)
    /// that connection's shield, so the response is still delivered.
    pub fn spawn_critical<F>(&self, work: F) -> Option<JoinHandle<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        if self.deadline_passed() {
            return None;
        }
        Some(self.critical.spawn(work))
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
        let bound = listener.local_addr()?;
        tracing::info!(
            ops_addr = %bound,
            "internal operations listener enabled (/metrics, /health, /ready); keep it on an internal interface"
        );
        Ok(Some(listener))
    }

    /// Runs `work` under the drain contract and waits for everything the
    /// lifecycle owns.
    ///
    /// - When `work` finishes before any signal, its result is returned
    ///   (for example a listener error) after the shutdown is triggered so
    ///   background loops stop too.
    /// - After a signal, `work` runs until the drain deadline. A drain that
    ///   hits the deadline is logged and reported as success.
    /// - The operations listener is then told to stop, owned tasks are
    ///   awaited (the deadline cancels any still running, unless shielded),
    ///   and critical sections are awaited to their end.
    ///
    /// # Errors
    ///
    /// Returns the error produced by `work` when it fails.
    pub async fn run<W, E>(&self, service: &'static str, work: W) -> std::result::Result<(), E>
    where
        W: IntoFuture<Output = std::result::Result<(), E>>,
    {
        let work = work.into_future();
        let deadline = self.deadline();
        tokio::pin!(work, deadline);
        let result = tokio::select! {
            output = &mut work => Some(output),
            () = &mut deadline => None,
        };
        // A listener failure must stop the loops and start the deadline too.
        self.shutdown.trigger();
        let result = result.unwrap_or_else(|| {
            log_deadline(service, self.config.shutdown_timeout);
            Ok(())
        });

        self.ops_shutdown.trigger();
        self.owned.close();
        self.owned.wait().await;
        self.critical.close();
        if !self.critical.is_empty() {
            tracing::warn!(
                service,
                pending = self.critical.len(),
                "waiting for durable-write critical sections to finish"
            );
        }
        self.critical.wait().await;
        if self.shutdown.is_triggered() {
            tracing::info!(service, "drain complete; exiting");
        }
        result
    }
}

fn log_deadline(service: &'static str, timeout: Duration) {
    tracing::warn!(
        service,
        timeout_secs = timeout.as_secs(),
        "drain deadline reached with work still in flight; cancelling it"
    );
}

/// Drives `work` until it finishes or `deadline` resolves. A held `shield`
/// at the deadline exempts the work for good.
async fn cancel_at_deadline<D, F>(
    deadline: D,
    shield: Option<ConnectionShield>,
    work: F,
) -> Option<F::Output>
where
    D: Future<Output = ()>,
    F: Future,
{
    let cancel = async move {
        deadline.await;
        if shield.as_ref().is_some_and(ConnectionShield::is_held) {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        biased;
        () = cancel => None,
        output = work => Some(output),
    }
}

/// Runs `work` until it finishes, or until `timeout` after `shutdown` was
/// first triggered.
///
/// `work` is expected to observe the same token and wind down by itself.
/// Before the token fires the work runs unbounded. Dropping the work on
/// timeout does not cancel tasks it spawned; use [`Lifecycle`] for that.
pub async fn run_until_drained<F>(
    shutdown: &Shutdown,
    timeout: Duration,
    work: F,
) -> Drain<F::Output>
where
    F: IntoFuture,
{
    let lifecycle = Lifecycle {
        config: LifecycleConfig {
            shutdown_timeout: timeout,
            metrics_addr: None,
        },
        shutdown: shutdown.clone(),
        ops_shutdown: Shutdown::new(),
        owned: TaskTracker::new(),
        critical: TaskTracker::new(),
    };
    let work = work.into_future();
    let deadline = lifecycle.deadline();
    tokio::pin!(work, deadline);
    tokio::select! {
        output = &mut work => Drain::Completed(output),
        () = &mut deadline => Drain::TimedOut,
    }
}

/// Outcome of [`run_until_drained`].
#[derive(Debug, PartialEq, Eq)]
pub enum Drain<T> {
    /// The work finished, either on its own or within the drain window.
    Completed(T),
    /// The drain window elapsed first; the work was dropped.
    TimedOut,
}

#[cfg(test)]
mod tests;
