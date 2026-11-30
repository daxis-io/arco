//! Process lifecycle helpers shared by Arco service binaries.
//!
//! Every long-running Arco binary follows the same shutdown contract:
//!
//! 1. `SIGTERM` or `SIGINT` triggers a [`Shutdown`] token. One drain deadline
//!    starts at that moment, `ARCO_SHUTDOWN_TIMEOUT_SECONDS` (default 30)
//!    later, whether the signal arrives during startup or while serving. A
//!    signal during startup abandons the startup ([`Lifecycle::unless_shutdown`]).
//! 2. Listeners stop accepting connections (`axum`/`tonic` graceful
//!    shutdown), new work is refused, and background loops start no new
//!    cycle. In-flight requests and running cycles finish.
//! 3. When everything has drained the process exits 0.
//! 4. At the deadline the process-level watchdog
//!    ([`Lifecycle::enforce_deadline_on_process`]) logs what is still in
//!    flight and exits the process with [`DEADLINE_EXIT_CODE`], so nothing
//!    outlives the deadline. The one exception is a durable-write critical
//!    section ([`Lifecycle::enter_critical`]): the exit waits for active
//!    critical sections, but never past `ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS`
//!    (default 60) after the signal.
//! 5. A second signal exits immediately with status 1.
//!
//! The optional internal operations listener (`ARCO_METRICS_ADDR`) never
//! stops accepting: it answers `/ready` with `503 shutting down` until the
//! process exits.

use std::future::{Future, IntoFuture};
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures::Stream;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::task::TaskTracker;

use crate::error::{Error, Result};

mod healthcheck;
mod in_flight;
mod metrics_gate;

pub use healthcheck::{
    DEFAULT_HEALTHCHECK_TIMEOUT, HEALTHCHECK_USAGE, HealthcheckArgs, ProbeOutcome, ProbeTarget,
    USAGE_ERROR_EXIT_CODE, probe, run_healthcheck,
};
#[cfg(feature = "tower")]
pub use in_flight::InFlightService;
pub use in_flight::{InFlight, InFlightGuard};
pub use metrics_gate::MetricsGate;

/// Environment variable holding the drain window in whole seconds.
pub const SHUTDOWN_TIMEOUT_ENV: &str = "ARCO_SHUTDOWN_TIMEOUT_SECONDS";

/// Environment variable holding the hard cap, in whole seconds after the
/// signal, for durable-write critical sections.
pub const CRITICAL_GRACE_ENV: &str = "ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS";

/// Environment variable holding the optional internal operations listener address.
pub const METRICS_ADDR_ENV: &str = "ARCO_METRICS_ADDR";

/// Default drain window when `ARCO_SHUTDOWN_TIMEOUT_SECONDS` is unset.
pub const DEFAULT_SHUTDOWN_TIMEOUT_SECONDS: u64 = 30;

/// Default critical-section cap when `ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS` is unset.
pub const DEFAULT_CRITICAL_GRACE_SECONDS: u64 = 60;

/// Largest accepted value for either window.
pub const MAX_SHUTDOWN_SECONDS: u64 = 3600;

/// Exit status when the drain deadline (or the critical-section cap) ends
/// the process, and after a second signal.
pub const DEADLINE_EXIT_CODE: i32 = 1;

/// After the last critical section finishes past the deadline, its handler
/// has returned but the response may still be in the socket buffer; wait
/// this long (within the cap) before exiting so it reaches the caller.
const CRITICAL_RESPONSE_LINGER: Duration = Duration::from_millis(250);

/// Poll interval of the deadline watchdog while it waits for critical
/// sections.
const WATCHDOG_POLL: Duration = Duration::from_millis(20);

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
    /// The future is executor-agnostic. If every clone of the token is
    /// dropped without triggering, it never resolves: dropping a handle is
    /// not a shutdown request.
    pub fn wait(&self) -> impl Future<Output = ()> + Send + use<> {
        let mut receiver = self.sender.subscribe();
        async move {
            if receiver.wait_for(Option::is_some).await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// Installs `SIGTERM` and `SIGINT` handlers (`Ctrl+C` on Windows) that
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
            std::process::exit(DEADLINE_EXIT_CODE);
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
    /// How long after a shutdown signal the process may keep draining.
    pub shutdown_timeout: Duration,
    /// How long after a shutdown signal active critical sections may run.
    /// The process exits at most `max(shutdown_timeout, critical_grace)`
    /// after the signal.
    pub critical_grace: Duration,
    /// Address of the optional internal operations listener (`/metrics`,
    /// `/health`, `/ready`). `None` disables it.
    pub metrics_addr: Option<SocketAddr>,
}

impl Default for LifecycleConfig {
    fn default() -> Self {
        Self {
            shutdown_timeout: Duration::from_secs(DEFAULT_SHUTDOWN_TIMEOUT_SECONDS),
            critical_grace: Duration::from_secs(DEFAULT_CRITICAL_GRACE_SECONDS),
            metrics_addr: None,
        }
    }
}

impl LifecycleConfig {
    /// Reads and validates `ARCO_SHUTDOWN_TIMEOUT_SECONDS`,
    /// `ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS` and `ARCO_METRICS_ADDR`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] when a variable is set to an invalid
    /// value.
    pub fn from_env() -> Result<Self> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Reads and validates the lifecycle settings through `lookup`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] when a value is invalid.
    pub fn from_lookup<F>(mut lookup: F) -> Result<Self>
    where
        F: FnMut(&str) -> Option<String>,
    {
        Ok(Self {
            shutdown_timeout: parse_shutdown_timeout(lookup(SHUTDOWN_TIMEOUT_ENV).as_deref())?,
            critical_grace: parse_critical_grace(lookup(CRITICAL_GRACE_ENV).as_deref())?,
            metrics_addr: parse_metrics_addr(lookup(METRICS_ADDR_ENV).as_deref())?,
        })
    }
}

/// Parses `ARCO_SHUTDOWN_TIMEOUT_SECONDS`: unset or blank selects 30;
/// otherwise a whole number of seconds from 1 to 3600.
///
/// # Errors
///
/// Returns [`Error::InvalidInput`] for non-numeric, zero or out-of-range values.
pub fn parse_shutdown_timeout(raw: Option<&str>) -> Result<Duration> {
    parse_seconds(SHUTDOWN_TIMEOUT_ENV, raw, DEFAULT_SHUTDOWN_TIMEOUT_SECONDS)
}

/// Parses `ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS`: unset or blank selects 60;
/// otherwise a whole number of seconds from 1 to 3600.
///
/// # Errors
///
/// Returns [`Error::InvalidInput`] for non-numeric, zero or out-of-range values.
pub fn parse_critical_grace(raw: Option<&str>) -> Result<Duration> {
    parse_seconds(CRITICAL_GRACE_ENV, raw, DEFAULT_CRITICAL_GRACE_SECONDS)
}

fn parse_seconds(name: &str, raw: Option<&str>, default: u64) -> Result<Duration> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(Duration::from_secs(default));
    };
    let seconds = raw.parse::<u64>().map_err(|_| {
        Error::InvalidInput(format!(
            "{name} must be a whole number of seconds, got {raw:?}"
        ))
    })?;
    if seconds == 0 || seconds > MAX_SHUTDOWN_SECONDS {
        return Err(Error::InvalidInput(format!(
            "{name} must be between 1 and {MAX_SHUTDOWN_SECONDS} seconds, got {seconds}"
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
// Critical sections
// ============================================================================

/// A durable-write critical section in progress.
///
/// While any [`CriticalSection`] is alive, [`Lifecycle::run`] keeps waiting
/// and the deadline watchdog holds the process exit, up to
/// `ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS` after the signal. Clones count
/// separately: hand one to the task doing the writes and keep one in the
/// request handler that returns its result.
#[derive(Debug)]
pub struct CriticalSection {
    active: Arc<watch::Sender<usize>>,
}

impl CriticalSection {
    fn enter(active: &Arc<watch::Sender<usize>>) -> Self {
        active.send_modify(|count| *count += 1);
        Self {
            active: Arc::clone(active),
        }
    }
}

impl Clone for CriticalSection {
    fn clone(&self) -> Self {
        Self::enter(&self.active)
    }
}

impl Drop for CriticalSection {
    fn drop(&mut self) {
        self.active
            .send_modify(|count| *count = count.saturating_sub(1));
    }
}

// ============================================================================
// Deadline verdict
// ============================================================================

/// What the deadline watchdog found and did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeadlineVerdict {
    /// Exit status the process exits with.
    pub exit_code: i32,
    /// In-flight requests per registered counter at the drain deadline.
    pub in_flight: Vec<(&'static str, usize)>,
    /// Background tasks still running at the drain deadline.
    pub background: usize,
    /// Critical sections active at the drain deadline.
    pub critical_at_deadline: usize,
    /// Critical sections still active when the watchdog gave up (0 when
    /// they all finished within the cap).
    pub critical_abandoned: usize,
}

// ============================================================================
// Lifecycle
// ============================================================================

/// Lifecycle handle for one service process.
///
/// Holds the validated [`LifecycleConfig`], the shutdown token, the tracked
/// background tasks, the critical-section count and the in-flight request
/// counters. Clones share all of it.
#[derive(Clone, Debug)]
pub struct Lifecycle {
    config: LifecycleConfig,
    shutdown: Shutdown,
    background: TaskTracker,
    critical: Arc<watch::Sender<usize>>,
    in_flight: Arc<Mutex<Vec<InFlight>>>,
}

impl Lifecycle {
    /// Creates a lifecycle with an untriggered token.
    #[must_use]
    pub fn new(config: LifecycleConfig) -> Self {
        let (critical, _receiver) = watch::channel(0);
        Self {
            config,
            shutdown: Shutdown::new(),
            background: TaskTracker::new(),
            critical: Arc::new(critical),
            in_flight: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Creates a lifecycle from validated environment settings.
    ///
    /// Call this first in `main`, so invalid settings fail before any
    /// listener binds.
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

    /// Returns the shutdown token.
    #[must_use]
    pub const fn shutdown(&self) -> &Shutdown {
        &self.shutdown
    }

    /// Installs `SIGTERM`/`SIGINT` handlers that trigger [`Self::shutdown`].
    ///
    /// # Errors
    ///
    /// Returns an error when the platform refuses to register a handler.
    pub fn install_signal_handlers(&self) -> io::Result<()> {
        self.shutdown.install_signal_handlers()
    }

    /// Starts the process-level deadline watchdog on its own OS thread.
    ///
    /// Once the shutdown token fires, the thread waits for the drain
    /// deadline, then runs [`Self::wait_for_deadline`] and exits the process
    /// with its verdict's status. A drain that completes first ends the
    /// process normally, before the watchdog acts. Because it is an OS
    /// thread, it acts even if the async runtime is stalled.
    ///
    /// # Errors
    ///
    /// Returns an error when the thread cannot be spawned.
    pub fn enforce_deadline_on_process(&self) -> io::Result<()> {
        let lifecycle = self.clone();
        std::thread::Builder::new()
            .name("arco-shutdown-deadline".to_string())
            .spawn(move || {
                let verdict = lifecycle.wait_for_deadline();
                std::process::exit(verdict.exit_code);
            })
            .map(drop)
    }

    /// Installs the signal handlers and the process-level deadline
    /// watchdog. Service binaries call this once, at startup.
    ///
    /// # Errors
    ///
    /// Returns an error when a handler or the watchdog thread cannot be set up.
    pub fn install_for_process(&self) -> io::Result<()> {
        self.install_signal_handlers()?;
        self.enforce_deadline_on_process()
    }

    /// The drain deadline: `ARCO_SHUTDOWN_TIMEOUT_SECONDS` after the first
    /// shutdown trigger, wherever in startup or serving that happened.
    #[must_use]
    pub fn deadline_at(&self) -> Option<Instant> {
        self.shutdown
            .triggered_at()
            .map(|triggered| triggered + self.config.shutdown_timeout)
    }

    /// The hard cap for critical sections:
    /// `max(ARCO_SHUTDOWN_TIMEOUT_SECONDS, ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS)`
    /// after the first shutdown trigger.
    #[must_use]
    pub fn critical_deadline_at(&self) -> Option<Instant> {
        self.shutdown.triggered_at().map(|triggered| {
            triggered + self.config.shutdown_timeout.max(self.config.critical_grace)
        })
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

    /// Spawns a background task that [`Self::run`] waits for before it
    /// returns. The task should observe [`Self::shutdown`] and finish its
    /// current cycle; the deadline watchdog bounds it otherwise.
    pub fn spawn_background<F>(&self, work: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.background.spawn(work)
    }

    /// Enters a durable-write critical section, or returns `None` once
    /// shutdown has begun: new critical work is refused, so the caller can
    /// answer 503 before anything durable happens.
    #[must_use]
    pub fn enter_critical(&self) -> Option<CriticalSection> {
        if self.shutdown.is_triggered() {
            return None;
        }
        Some(CriticalSection::enter(&self.critical))
    }

    /// Number of active critical sections.
    #[must_use]
    pub fn critical_sections(&self) -> usize {
        *self.critical.borrow()
    }

    /// Registers a named in-flight request counter, reported by the deadline
    /// watchdog. With the `tower` feature it is also a tower layer.
    #[must_use]
    pub fn in_flight(&self, name: &'static str) -> InFlight {
        let counter = InFlight::new(name);
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(counter.clone());
        counter
    }

    fn in_flight_snapshot(&self) -> Vec<(&'static str, usize)> {
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|counter| (counter.name(), counter.count()))
            .collect()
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

    /// Runs `work` (the service's listeners with graceful shutdown), then
    /// waits for background tasks and critical sections.
    ///
    /// When `work` ends before any signal (a listener failure), the
    /// shutdown is triggered so background loops stop too. The deadline
    /// watchdog, not this function, bounds the drain.
    ///
    /// # Errors
    ///
    /// Returns the error produced by `work`.
    pub async fn run<W, E>(&self, service: &'static str, work: W) -> std::result::Result<(), E>
    where
        W: IntoFuture<Output = std::result::Result<(), E>>,
    {
        let result = work.into_future().await;
        self.shutdown.trigger();
        self.background.close();
        self.background.wait().await;
        let mut critical = self.critical.subscribe();
        if critical.wait_for(|active| *active == 0).await.is_err() {
            tracing::warn!(service, "critical-section count closed unexpectedly");
        }
        tracing::info!(service, "drain complete; exiting");
        result
    }

    /// Blocks the calling OS thread until the shutdown token fires and the
    /// drain deadline passes, logs what is still in flight, waits for active
    /// critical sections up to [`Self::critical_deadline_at`], and returns
    /// the verdict. [`Self::enforce_deadline_on_process`] exits with it.
    ///
    /// Must not be called from an async task.
    #[must_use]
    pub fn wait_for_deadline(&self) -> DeadlineVerdict {
        futures::executor::block_on(self.shutdown.wait());
        let triggered = self.shutdown.triggered_at().unwrap_or_else(Instant::now);
        sleep_until(triggered + self.config.shutdown_timeout);

        let in_flight = self.in_flight_snapshot();
        let background = self.background.len();
        let critical_at_deadline = self.critical_sections();
        tracing::warn!(
            timeout_secs = self.config.shutdown_timeout.as_secs(),
            in_flight = ?in_flight,
            background,
            critical = critical_at_deadline,
            "drain deadline reached with work still in flight; exiting"
        );

        let cap = triggered + self.config.shutdown_timeout.max(self.config.critical_grace);
        let critical_abandoned = if critical_at_deadline == 0 {
            0
        } else {
            self.wait_for_critical_sections(cap)
        };
        DeadlineVerdict {
            exit_code: DEADLINE_EXIT_CODE,
            in_flight,
            background,
            critical_at_deadline,
            critical_abandoned,
        }
    }

    fn wait_for_critical_sections(&self, cap: Instant) -> usize {
        tracing::warn!(
            critical = self.critical_sections(),
            remaining_secs = cap.saturating_duration_since(Instant::now()).as_secs(),
            "waiting for durable-write critical sections before exiting"
        );
        loop {
            let active = self.critical_sections();
            if active == 0 {
                // Let the finished handler's response reach its caller.
                sleep_until((Instant::now() + CRITICAL_RESPONSE_LINGER).min(cap));
                tracing::info!("critical sections finished; exiting");
                return 0;
            }
            if Instant::now() >= cap {
                tracing::error!(
                    critical = active,
                    grace_secs = self.config.critical_grace.as_secs(),
                    "critical-section cap reached; exiting with critical sections still active"
                );
                return active;
            }
            std::thread::sleep(WATCHDOG_POLL.min(cap.saturating_duration_since(Instant::now())));
        }
    }
}

fn sleep_until(deadline: Instant) {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if !remaining.is_zero() {
        std::thread::sleep(remaining);
    }
}

// ============================================================================
// Helpers for listeners and one-shot jobs
// ============================================================================

/// Adapts a listener into an accept stream that ends, and closes the
/// listener, once `shutdown` fires.
///
/// Use it for `tonic`, which keeps its incoming stream alive while it
/// drains: closing the socket makes new connections fail fast instead of
/// queueing in the kernel backlog until the process exits.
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

/// Runs `work` until it finishes, or until `timeout` after `shutdown` was
/// first triggered. Before the token fires the work runs unbounded.
pub async fn run_until_drained<F>(
    shutdown: &Shutdown,
    timeout: Duration,
    work: F,
) -> Drain<F::Output>
where
    F: IntoFuture,
{
    let work = work.into_future();
    let deadline = {
        let shutdown = shutdown.clone();
        async move {
            shutdown.wait().await;
            let triggered = shutdown.triggered_at().unwrap_or_else(Instant::now);
            tokio::time::sleep_until((triggered + timeout).into()).await;
        }
    };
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

/// Aborts a spawned task when dropped, so a listener task never outlives
/// the future that owns it (for example a cancelled `run`).
#[derive(Debug)]
pub struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> AbortOnDrop<T> {
    /// Wraps `handle`.
    #[must_use]
    pub const fn new(handle: JoinHandle<T>) -> Self {
        Self(handle)
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod tests;
