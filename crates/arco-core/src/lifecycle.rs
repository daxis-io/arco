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
//! 3. A binary that armed the process exit ([`Lifecycle::arm_process_exit`])
//!    ends through exactly one of two paths, settled by a single atomic
//!    claim:
//!    - **clean**: the drain completed and `main` calls
//!      [`ProcessExit::finish`] before the deadline, which exits with
//!      `main`'s status;
//!    - **forced**: the deadline watchdog, on its own OS thread, reaches the
//!      deadline first. Crossing the deadline is a failure, so the outcome is
//!      fixed there as [`DEADLINE_EXIT_CODE`]. The watchdog then waits for
//!      active durable-write critical sections ([`Lifecycle::enter_critical`])
//!      but never past
//!      `max(ARCO_SHUTDOWN_TIMEOUT_SECONDS, ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS)`
//!      after the signal, and exits. Its only output is one best-effort line
//!      on stderr (at most 100 ms of waiting).
//! 4. A second signal takes the forced path immediately, and also ends the
//!    watchdog's wait for critical sections when it already owns the exit.
//!
//! Library entry points (for example `arco_api::server::Server::serve`)
//! install signal handlers but never arm the process exit: an embedder that
//! drains cleanly is never killed later.
//!
//! The deadline clock starts when the Tokio signal task observes the signal.
//! A runtime that is already stalled before the signal arrives never starts
//! it, and relies on the platform's `SIGKILL` after its grace period.
//!
//! The optional internal operations listener (`ARCO_METRICS_ADDR`) never
//! stops accepting: it answers `/ready` with `503 shutting down` until the
//! process exits.

use std::fmt;
use std::future::{Future, IntoFuture};
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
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

/// Longest the forced exit waits for its one stderr line to be written.
const REPORT_WAIT: Duration = Duration::from_millis(100);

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
    /// The drain window that elapsed.
    pub timeout: Duration,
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

impl DeadlineVerdict {
    /// The one-line report the forced exit writes to stderr.
    #[must_use]
    pub fn summary(&self) -> String {
        let in_flight = self
            .in_flight
            .iter()
            .map(|(name, count)| format!("{name}={count}"))
            .collect::<Vec<_>>()
            .join(" ");
        format!(
            "arco shutdown: drain deadline ({}s) reached; in_flight[{in_flight}] background={} critical={} abandoned_critical={}; exiting {}",
            self.timeout.as_secs(),
            self.background,
            self.critical_at_deadline,
            self.critical_abandoned,
            self.exit_code
        )
    }
}

// ============================================================================
// Process exit
// ============================================================================

const EXIT_UNCLAIMED: u8 = 0;
const EXIT_CLEAN: u8 = 1;
const EXIT_FORCED: u8 = 2;

/// Settles which path ends the process: one atomic claim, one winner.
#[derive(Debug, Default)]
struct ExitArbiter {
    state: AtomicU8,
    armed: AtomicBool,
    /// Set by a second signal: the watchdog's critical-section wait and its
    /// response linger end at once, so the exit owner exits now.
    hurry: AtomicBool,
    #[cfg(test)]
    watchdog_phase: watch::Sender<WatchdogPhase>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum WatchdogPhase {
    #[default]
    Draining,
    Grace,
    Linger,
    Hurried,
}

/// Outcome of [`Lifecycle::claim_exit`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExitClaim {
    /// Claimed before the drain deadline: exit with `main`'s status.
    Clean,
    /// The drain deadline had passed: the caller now owns the forced exit
    /// and exits with [`DEADLINE_EXIT_CODE`].
    Forced,
    /// Another owner (the deadline watchdog or a second signal) holds the
    /// exit; the caller must not exit.
    Taken,
}

impl ExitArbiter {
    fn claim(&self, outcome: u8) -> bool {
        self.state
            .compare_exchange(EXIT_UNCLAIMED, outcome, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

/// The armed process exit of a service binary.
///
/// Returned by [`Lifecycle::arm_process_exit`], which also starts the
/// deadline watchdog. `main` ends with [`Self::finish`].
#[derive(Debug)]
#[must_use = "a service binary must end with ProcessExit::finish"]
pub struct ProcessExit {
    lifecycle: Lifecycle,
}

impl ProcessExit {
    /// Ends the process with `result`: status 0 for `Ok`, status 1 for `Err`.
    /// An `Err` is reported as `main` would (`Error: {error:?}`), as one
    /// best-effort stderr line written with the same bounded wait as the
    /// forced exit, so a blocked stderr never keeps the process alive.
    ///
    /// The claim is deadline-aware ([`Lifecycle::claim_exit`]). Before the
    /// drain deadline it wins the clean exit. Once the deadline has passed,
    /// `main` finishing late is still a failure: if the watchdog has not
    /// claimed yet (it woke late), this takes the forced exit itself and
    /// exits with [`DEADLINE_EXIT_CODE`]. If the watchdog or a second signal
    /// already owns the exit, this never returns and does nothing. Exactly
    /// one path exits the process.
    ///
    /// Both outcomes end with [`std::process::exit`]: the explicit drain has
    /// already finished, so runtime teardown and destructors are skipped on
    /// purpose. Nothing that remains can then hold the exit up.
    pub fn finish<E: fmt::Debug>(self, result: std::result::Result<(), E>) -> ! {
        match self.lifecycle.claim_exit() {
            ExitClaim::Clean => match result {
                Ok(()) => std::process::exit(0),
                Err(error) => {
                    report_best_effort(format!("Error: {error:?}"));
                    std::process::exit(1)
                }
            },
            ExitClaim::Forced => {
                let timeout = self.lifecycle.config.shutdown_timeout.as_secs();
                report_best_effort(match result {
                    Ok(()) => format!(
                        "arco shutdown: drain finished after the {timeout}s deadline; exiting {DEADLINE_EXIT_CODE}"
                    ),
                    Err(error) => format!(
                        "Error: {error:?} (after the {timeout}s drain deadline); exiting {DEADLINE_EXIT_CODE}"
                    ),
                });
                std::process::exit(DEADLINE_EXIT_CODE)
            }
            ExitClaim::Taken => loop {
                std::thread::park();
            },
        }
    }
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
    exit: Arc<ExitArbiter>,
    linger: Duration,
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
            exit: Arc::new(ExitArbiter::default()),
            linger: CRITICAL_RESPONSE_LINGER,
        }
    }

    /// Test hook: a longer response linger, so a test can act inside it.
    #[cfg(test)]
    pub(crate) const fn with_linger(mut self, linger: Duration) -> Self {
        self.linger = linger;
        self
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

    /// Installs `SIGTERM` and `SIGINT` handlers (`Ctrl+C` on Windows) that
    /// trigger [`Self::shutdown`].
    ///
    /// The handlers are registered before this returns, so a signal that
    /// arrives right after is not lost. On the first signal the token is
    /// triggered, which starts the deadline clock, and the signal is logged
    /// from a separate OS thread, so a blocked stdout never delays the wait
    /// for a second signal. A second signal ends the process at once
    /// (status 1, no logging) when the process exit is armed: it takes the
    /// forced exit itself, or, when the watchdog already owns it and is
    /// waiting for critical sections, ends that wait so the watchdog exits
    /// now. Without an armed exit it is ignored.
    ///
    /// Must be called from within a Tokio runtime. The handler runs as a
    /// Tokio task, so a runtime already stalled when the signal arrives
    /// never starts the clock; that case relies on the platform's `SIGKILL`.
    ///
    /// # Errors
    ///
    /// Returns an error when the platform refuses to register a handler.
    pub fn install_signal_handlers(&self) -> io::Result<()> {
        let mut signals = Signals::install()?;
        let lifecycle = self.clone();
        tokio::spawn(async move {
            let first = signals.recv().await;
            lifecycle.shutdown.trigger();
            // Off the signal task: a blocked stdout must not delay the
            // second-signal exit below.
            let _ = std::thread::Builder::new()
                .name("arco-shutdown-log".to_string())
                .spawn(move || {
                    tracing::info!(
                        signal = first,
                        "shutdown signal received; refusing new work and draining in-flight work"
                    );
                });
            loop {
                let _second = signals.recv().await;
                // Tell an exit owner already waiting for critical sections to
                // stop waiting, then try to become the owner.
                lifecycle.request_immediate_exit();
                if lifecycle.exit.armed.load(Ordering::Acquire) && lifecycle.claim_forced_exit() {
                    std::process::exit(DEADLINE_EXIT_CODE);
                }
            }
        });
        Ok(())
    }

    /// Arms the process exit: call it once, in a service binary's `main`,
    /// and end `main` with [`ProcessExit::finish`]. Library entry points
    /// never call it.
    ///
    /// Starts the deadline watchdog on its own OS thread. Once the shutdown
    /// token fires it waits for the drain deadline and claims the forced
    /// exit there. If `main` claimed the clean exit before the deadline, the
    /// watchdog stands down. Otherwise the outcome is fixed at status 1: the
    /// watchdog waits for active critical sections (up to the cap), writes
    /// one best-effort line to stderr and exits with [`DEADLINE_EXIT_CODE`].
    ///
    /// # Errors
    ///
    /// Returns an error when the watchdog thread cannot be spawned.
    pub fn arm_process_exit(&self) -> io::Result<ProcessExit> {
        let lifecycle = self.clone();
        std::thread::Builder::new()
            .name("arco-shutdown-deadline".to_string())
            .spawn(move || {
                if let Some(verdict) = lifecycle.resolve_deadline() {
                    report_best_effort(verdict.summary());
                    std::process::exit(verdict.exit_code);
                }
            })?;
        self.exit.armed.store(true, Ordering::Release);
        Ok(ProcessExit {
            lifecycle: self.clone(),
        })
    }

    /// Test hook: arms the process exit without starting the deadline
    /// watchdog, so a test can play a watchdog that wakes late. Compiled only
    /// into this crate's own test harness.
    #[cfg(test)]
    pub(crate) fn arm_process_exit_without_watchdog(&self) -> ProcessExit {
        self.exit.armed.store(true, Ordering::Release);
        ProcessExit {
            lifecycle: self.clone(),
        }
    }

    /// Claims the exit for `main`, aware of the drain deadline.
    ///
    /// - Before the deadline, the first claim wins [`ExitClaim::Clean`].
    /// - Once the deadline has passed (from the stored trigger instant), a
    ///   clean exit is no longer possible: the caller gets
    ///   [`ExitClaim::Forced`] if it can still take the forced exit (the
    ///   watchdog woke late), or [`ExitClaim::Taken`].
    /// - A clean claim that lands just as the deadline passes is converted to
    ///   [`ExitClaim::Forced`]; the caller still owns the exit.
    ///
    /// Exactly one owner ever exits the process.
    #[must_use]
    pub fn claim_exit(&self) -> ExitClaim {
        if self.deadline_passed() {
            return if self.claim_forced_exit() {
                ExitClaim::Forced
            } else {
                ExitClaim::Taken
            };
        }
        if !self.exit.claim(EXIT_CLEAN) {
            return ExitClaim::Taken;
        }
        if self.deadline_passed() {
            // This caller owns the exit; crossing the deadline makes it forced.
            self.exit.state.store(EXIT_FORCED, Ordering::Release);
            return ExitClaim::Forced;
        }
        ExitClaim::Clean
    }

    /// Whether the forced exit has been claimed (by the watchdog, a second
    /// signal, or a late `main`).
    #[must_use]
    pub fn forced_exit_claimed(&self) -> bool {
        self.exit.state.load(Ordering::Acquire) == EXIT_FORCED
    }

    fn deadline_passed(&self) -> bool {
        self.deadline_at()
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    /// What a second signal does: ends the exit owner's critical-section
    /// wait at once.
    pub(crate) fn request_immediate_exit(&self) {
        self.exit.hurry.store(true, Ordering::Release);
    }

    /// Claims the forced exit (the watchdog and the second-signal path use
    /// this). Returns `false` when the exit was already claimed; exactly one
    /// claim ever succeeds.
    #[must_use]
    pub fn claim_forced_exit(&self) -> bool {
        self.exit.claim(EXIT_FORCED)
    }

    /// The watchdog's decision. Blocks until the shutdown token fires and
    /// the drain deadline passes, then claims the forced exit.
    ///
    /// Returns `None` when another owner holds the exit: `main` claimed the
    /// clean exit before the deadline, or (watchdog woke late) `main` or a
    /// second signal already took the forced exit.
    /// Otherwise crossing the deadline is a failure, and the outcome is fixed:
    /// the forced claim is taken *at* the deadline, before the wait for
    /// critical sections. A critical section that finishes during the grace
    /// window shortens that wait but cannot turn the exit into a clean one.
    /// Returns the verdict after the wait. Performs no I/O.
    ///
    /// Must not be called from an async task.
    #[must_use]
    pub fn resolve_deadline(&self) -> Option<DeadlineVerdict> {
        futures::executor::block_on(self.shutdown.wait());
        let triggered = self.shutdown.triggered_at().unwrap_or_else(Instant::now);
        sleep_until(triggered + self.config.shutdown_timeout);
        if !self.claim_forced_exit() {
            return None;
        }
        Some(self.drain_after_deadline(triggered))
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
        // Register first, then check: an admitted section is counted before
        // its admission is decided, so the watchdog, which reads the count
        // only after the token fired, never misses one.
        let section = CriticalSection::enter(&self.critical);
        if self.shutdown.is_triggered() {
            drop(section);
            return None;
        }
        Some(section)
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

    /// After the deadline: snapshots what is still in flight and waits for
    /// active critical sections up to [`Self::critical_deadline_at`].
    fn drain_after_deadline(&self, triggered: Instant) -> DeadlineVerdict {
        let in_flight = self.in_flight_snapshot();
        let background = self.background.len();
        let critical_at_deadline = self.critical_sections();
        let cap = triggered + self.config.shutdown_timeout.max(self.config.critical_grace);
        let critical_abandoned = if critical_at_deadline == 0 {
            0
        } else {
            self.wait_for_critical_sections(cap)
        };
        DeadlineVerdict {
            exit_code: DEADLINE_EXIT_CODE,
            timeout: self.config.shutdown_timeout,
            in_flight,
            background,
            critical_at_deadline,
            critical_abandoned,
        }
    }

    fn wait_for_critical_sections(&self, cap: Instant) -> usize {
        // The exit claim precedes the critical-section snapshot. Only here may
        // tests release a guard that must have been counted at the deadline.
        #[cfg(test)]
        self.exit.watchdog_phase.send_replace(WatchdogPhase::Grace);
        loop {
            let active = self.critical_sections();
            if active == 0 {
                // Let the finished handler's response reach its caller,
                // unless a second signal asks to exit now (checked
                // throughout the linger).
                #[cfg(test)]
                self.exit.watchdog_phase.send_replace(WatchdogPhase::Linger);
                self.sleep_unless_hurried((Instant::now() + self.linger).min(cap));
                return 0;
            }
            if self.immediate_exit_requested() || Instant::now() >= cap {
                return active;
            }
            std::thread::sleep(WATCHDOG_POLL.min(cap.saturating_duration_since(Instant::now())));
        }
    }
}

impl Lifecycle {
    /// Sleeps until `until` in [`WATCHDOG_POLL`] slices, returning early once
    /// a second signal set the hurry flag.
    fn sleep_unless_hurried(&self, until: Instant) {
        loop {
            if self.immediate_exit_requested() {
                return;
            }
            let remaining = until.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return;
            }
            std::thread::sleep(WATCHDOG_POLL.min(remaining));
        }
    }

    fn immediate_exit_requested(&self) -> bool {
        let hurried = self.exit.hurry.load(Ordering::Acquire);
        #[cfg(test)]
        if hurried {
            self.exit
                .watchdog_phase
                .send_replace(WatchdogPhase::Hurried);
        }
        hurried
    }

    /// The channel keeps only the latest phase. Hold a critical section while waiting for grace.
    #[cfg(test)]
    async fn wait_for_watchdog(&self, phase: WatchdogPhase) {
        let mut phases = self.exit.watchdog_phase.subscribe();
        let timeout = self.config.shutdown_timeout + self.config.critical_grace;
        tokio::time::timeout(timeout, phases.wait_for(|p| *p == phase))
            .await
            .unwrap_or_else(|_| panic!("watchdog did not reach {phase:?}"))
            .expect("lifecycle holds the sender");
    }
}

/// Writes `line` to stderr from a helper thread, waiting at most
/// [`REPORT_WAIT`] for it: a blocked stderr never holds up the exit.
fn report_best_effort(line: String) {
    let (done, wait) = mpsc::channel();
    let spawned = std::thread::Builder::new()
        .name("arco-shutdown-report".to_string())
        .spawn(move || {
            let _ = writeln!(io::stderr(), "{line}");
            let _ = done.send(());
        });
    if spawned.is_ok() {
        let _ = wait.recv_timeout(REPORT_WAIT);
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
/// When polled after shutdown, the stream drops the listener and disconnects
/// clients queued in its accept backlog. Connections already accepted by
/// `tonic` can finish draining.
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

#[cfg(test)]
#[cfg(unix)]
mod process_tests;
