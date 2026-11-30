//! Real-process exit status of an armed [`Lifecycle`].
//!
//! Each test re-runs this crate's unit-test binary as a child process with
//! `ARCO_LIFECYCLE_EXIT_CHILD=<scenario>`, running only the ignored
//! [`child_entry`] (`--ignored --exact`). The
//! child arms the process exit and takes it; the parent sends the signals and
//! checks the exit status and timing. Living in the crate's own test harness
//! lets the late-watchdog scenario use the `#[cfg(test)]` hook, which never
//! exists outside test builds.
//!
//! Parent and child synchronize through acknowledgments the child appends to
//! a side file (`ARCO_LIFECYCLE_EXIT_ACKS`), never through sleeps. A marker in
//! the file proves its condition held before the child exited.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use super::{DEADLINE_EXIT_CODE, Lifecycle, LifecycleConfig};

const CHILD_ENV: &str = "ARCO_LIFECYCLE_EXIT_CHILD";
const ACKS_ENV: &str = "ARCO_LIFECYCLE_EXIT_ACKS";
const CHILD_TEST: &str = "lifecycle::process_tests::child_entry";

// ----------------------------------------------------------------------------
// Child side
// ----------------------------------------------------------------------------

fn lifecycle(shutdown_timeout: Duration, critical_grace: Duration) -> Lifecycle {
    Lifecycle::new(LifecycleConfig {
        shutdown_timeout,
        critical_grace,
        metrics_addr: None,
    })
}

/// Appends `marker` to the acknowledgment file.
fn ack(marker: &str) {
    let path = std::env::var(ACKS_ENV).expect("acks path");
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(path)
        .expect("open acks");
    writeln!(file, "{marker}").expect("write ack");
    file.sync_all().expect("sync ack");
}

#[derive(Clone, Copy)]
enum Stream {
    Stdout,
    Stderr,
}

/// Takes `stream`'s lock on a helper thread and never releases it, writing
/// into a pipe the parent never reads. Returns once the lock is held and
/// `marker` is acknowledged: from then on every other writer of that stream
/// in this process blocks, as behind a full pipe.
fn hold_stream_lock(stream: Stream, marker: &'static str) {
    fn flood(out: &mut dyn std::io::Write) -> ! {
        let chunk = [b'x'; 1024];
        loop {
            if out.write_all(&chunk).is_err() {
                loop {
                    std::thread::park();
                }
            }
        }
    }
    let (held, wait) = mpsc::channel();
    std::thread::spawn(move || match stream {
        Stream::Stdout => {
            let mut lock = std::io::stdout().lock();
            ack(marker);
            let _ = held.send(());
            flood(&mut lock)
        }
        Stream::Stderr => {
            let mut lock = std::io::stderr().lock();
            ack(marker);
            let _ = held.send(());
            flood(&mut lock)
        }
    });
    wait.recv().expect("the helper holds the lock");
}

async fn wait_for_shutdown_then_ack(lifecycle: &Lifecycle) {
    lifecycle.shutdown().wait().await;
    ack("first-signal");
}

async fn wait_for_forced_claim(lifecycle: &Lifecycle) {
    while !lifecycle.forced_exit_claimed() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[allow(clippy::too_many_lines, reason = "one arm per scenario")]
async fn child(scenario: &str) {
    match scenario {
        // A critical section still active at the drain deadline is released
        // inside the grace window: the wait ends early, but the deadline was
        // crossed with work in flight, so the status is 1.
        "dispatch-finishes-in-grace" => {
            let lifecycle = lifecycle(Duration::from_millis(300), Duration::from_secs(10));
            lifecycle.install_signal_handlers().expect("signals");
            let exit = lifecycle.arm_process_exit().expect("arm");
            let critical = lifecycle.enter_critical().expect("admitted");
            ack("ready");
            wait_for_shutdown_then_ack(&lifecycle).await;
            wait_for_forced_claim(&lifecycle).await;
            ack("deadline-passed");
            drop(critical);
            ack("released");
            let drained = lifecycle.run("child", async { Ok::<(), String>(()) }).await;
            exit.finish(drained)
        }
        // Everything drains before the deadline: status 0.
        "drains-before-deadline" => {
            let lifecycle = lifecycle(Duration::from_secs(5), Duration::from_secs(5));
            lifecycle.install_signal_handlers().expect("signals");
            let exit = lifecycle.arm_process_exit().expect("arm");
            ack("ready");
            wait_for_shutdown_then_ack(&lifecycle).await;
            let drained = lifecycle.run("child", async { Ok::<(), String>(()) }).await;
            exit.finish(drained)
        }
        // The watchdog is held back (it wakes late): `main` finishing after
        // the deadline takes the forced exit itself, status 1.
        "late-watchdog-finish-after-deadline" => {
            let lifecycle = lifecycle(Duration::from_millis(200), Duration::from_secs(5));
            lifecycle.install_signal_handlers().expect("signals");
            let exit = lifecycle.arm_process_exit_without_watchdog();
            ack("ready");
            wait_for_shutdown_then_ack(&lifecycle).await;
            let deadline = lifecycle.deadline_at().expect("triggered");
            while Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(!lifecycle.forced_exit_claimed(), "nothing claimed yet");
            ack("past-deadline");
            let drained = lifecycle.run("child", async { Ok::<(), String>(()) }).await;
            exit.finish(drained)
        }
        // After the deadline the watchdog owns the exit and waits (30 s
        // grace) for a stuck critical section; a second signal ends the wait.
        "second-signal-during-grace" => {
            let lifecycle = lifecycle(Duration::from_millis(300), Duration::from_secs(30));
            lifecycle.install_signal_handlers().expect("signals");
            let exit = lifecycle.arm_process_exit().expect("arm");
            let _stuck = lifecycle.enter_critical().expect("admitted");
            ack("ready");
            wait_for_shutdown_then_ack(&lifecycle).await;
            wait_for_forced_claim(&lifecycle).await;
            ack("in-grace");
            std::future::pending::<()>().await;
            exit.finish(Ok::<(), String>(()))
        }
        // The last critical section finished and the watchdog lingers (20 s
        // here) for its response, with no guard held; a second signal ends
        // the linger.
        "second-signal-during-linger" => {
            let lifecycle = lifecycle(Duration::from_millis(300), Duration::from_secs(30))
                .with_linger(Duration::from_secs(20));
            lifecycle.install_signal_handlers().expect("signals");
            let exit = lifecycle.arm_process_exit().expect("arm");
            let critical = lifecycle.enter_critical().expect("admitted");
            ack("ready");
            wait_for_shutdown_then_ack(&lifecycle).await;
            wait_for_forced_claim(&lifecycle).await;
            drop(critical);
            assert_eq!(lifecycle.critical_sections(), 0);
            while !lifecycle.lingering() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            ack("lingering");
            std::future::pending::<()>().await;
            exit.finish(Ok::<(), String>(()))
        }
        // `finish(Err)` reports on a stderr whose lock another thread holds
        // for good: the bounded report still lets the process exit 1.
        "error-with-blocked-stderr" => {
            let lifecycle = lifecycle(Duration::from_secs(30), Duration::from_secs(30));
            let exit = lifecycle.arm_process_exit().expect("arm");
            hold_stream_lock(Stream::Stderr, "stderr-locked");
            exit.finish(Err::<(), _>("listener failed"))
        }
        // The first signal's log line blocks on a stdout whose lock another
        // thread holds for good; the second signal still forces the exit.
        "second-signal-with-blocked-stdout" => {
            tracing_subscriber::fmt()
                .with_writer(std::io::stdout)
                .with_ansi(false)
                .init();
            let lifecycle = lifecycle(Duration::from_secs(30), Duration::from_secs(30));
            lifecycle.install_signal_handlers().expect("signals");
            let exit = lifecycle.arm_process_exit().expect("arm");
            let _critical = lifecycle.enter_critical().expect("admitted");
            hold_stream_lock(Stream::Stdout, "stdout-locked");
            wait_for_shutdown_then_ack(&lifecycle).await;
            std::future::pending::<()>().await;
            exit.finish(Ok::<(), String>(()))
        }
        other => panic!("unknown scenario {other:?}"),
    }
}

/// Entry point of the child process.
///
/// Ignored so an ordinary test run never executes it: a scenario ends with
/// `process::exit`, which would take down every test sharing the process if
/// a run inherited the scenario variables. Only [`Scenario::start`] runs it,
/// in its own process, with `--ignored --exact`.
#[test]
#[ignore = "subprocess child; run only by the process_tests runner"]
fn child_entry() {
    let Ok(scenario) = std::env::var(CHILD_ENV) else {
        return;
    };
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(child(&scenario));
}

// ----------------------------------------------------------------------------
// Parent side
// ----------------------------------------------------------------------------

/// A running child scenario; killed, reaped and cleaned up on drop.
struct Scenario {
    child: Child,
    acks: PathBuf,
}

impl Scenario {
    /// Starts `scenario`. Piped streams are never read.
    fn start(scenario: &str, pipe_stdout: bool, pipe_stderr: bool) -> Self {
        let stream = |piped: bool| {
            if piped { Stdio::piped() } else { Stdio::null() }
        };
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let acks = std::env::temp_dir().join(format!(
            "arco-lifecycle-exit-{}-{scenario}-{unique}.acks",
            std::process::id()
        ));
        let child = Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--ignored",
                "--exact",
                CHILD_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_ENV, scenario)
            .env(ACKS_ENV, &acks)
            .stdin(Stdio::null())
            .stdout(stream(pipe_stdout))
            .stderr(stream(pipe_stderr))
            .spawn()
            .expect("spawn child");
        Self { child, acks }
    }

    fn acked(&self, marker: &str) -> bool {
        acked(&self.acks, marker)
    }

    /// Waits until the child acknowledged `marker`. A child that exited is
    /// re-checked once more, since it may have acked just before exiting.
    fn wait_for_ack(&mut self, marker: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if self.acked(marker) {
                return;
            }
            if let Some(status) = self.child.try_wait().expect("poll child") {
                assert!(
                    self.acked(marker),
                    "child exited with {status} without acking {marker:?}"
                );
                return;
            }
            assert!(Instant::now() < deadline, "child never acked {marker:?}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn signal(&self) {
        let sent = Command::new("kill")
            .arg("-TERM")
            .arg(self.child.id().to_string())
            .status()
            .expect("send SIGTERM");
        assert!(sent.success());
    }

    /// Waits for the exit; returns its code and when it was observed.
    fn wait_exit(&mut self) -> (Option<i32>, Instant) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = self.child.try_wait().expect("poll child") {
                return (status.code(), Instant::now());
            }
            assert!(Instant::now() < deadline, "child never exited");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Scenario {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.acks);
    }
}

/// Whether the acknowledgment file holds `marker`. Called after the child's
/// exit, the file is complete: the child wrote every marker before exiting.
fn acked(path: &Path, marker: &str) -> bool {
    std::fs::read_to_string(path).is_ok_and(|acks| acks.lines().any(|line| line == marker))
}

#[test]
fn a_dispatch_finishing_within_grace_still_exits_1() {
    let mut child = Scenario::start("dispatch-finishes-in-grace", false, false);
    child.wait_for_ack("ready");
    child.signal();
    let (code, _) = child.wait_exit();
    assert_eq!(code, Some(DEADLINE_EXIT_CODE));
    // Read after the exit, the markers prove the order: deadline crossed,
    // then the guard released, then the exit (well before the 10 s cap).
    assert!(child.acked("deadline-passed"));
    assert!(child.acked("released"), "the exit came after the release");
}

#[test]
fn a_drain_before_the_deadline_exits_0() {
    let mut child = Scenario::start("drains-before-deadline", false, false);
    child.wait_for_ack("ready");
    child.signal();
    let (code, _) = child.wait_exit();
    assert!(child.acked("first-signal"));
    assert_eq!(code, Some(0));
}

#[test]
fn a_clean_finish_after_the_deadline_with_a_late_watchdog_exits_1() {
    let mut child = Scenario::start("late-watchdog-finish-after-deadline", false, false);
    child.wait_for_ack("ready");
    child.signal();
    let (code, _) = child.wait_exit();
    assert!(child.acked("past-deadline"));
    assert_eq!(
        code,
        Some(DEADLINE_EXIT_CODE),
        "finish(Ok) after the deadline must not exit 0"
    );
}

#[test]
fn a_second_signal_during_the_grace_wait_exits_1_promptly() {
    let mut child = Scenario::start("second-signal-during-grace", false, false);
    child.wait_for_ack("ready");
    child.signal();
    child.wait_for_ack("first-signal");
    child.wait_for_ack("in-grace");
    let signalled = Instant::now();
    child.signal();
    let (code, exited) = child.wait_exit();
    assert_eq!(code, Some(DEADLINE_EXIT_CODE));
    let after = exited.duration_since(signalled);
    assert!(
        after < Duration::from_secs(3),
        "the second signal ends the 30 s grace wait: {after:?}"
    );
}

#[test]
fn a_second_signal_during_the_linger_exits_1_promptly() {
    let mut child = Scenario::start("second-signal-during-linger", false, false);
    child.wait_for_ack("ready");
    child.signal();
    child.wait_for_ack("first-signal");
    child.wait_for_ack("lingering");
    let signalled = Instant::now();
    child.signal();
    let (code, exited) = child.wait_exit();
    assert_eq!(code, Some(DEADLINE_EXIT_CODE));
    let after = exited.duration_since(signalled);
    assert!(
        after < Duration::from_secs(3),
        "the second signal ends the 20 s linger: {after:?}"
    );
}

#[test]
fn finish_with_an_error_exits_1_even_with_stderr_blocked() {
    let mut child = Scenario::start("error-with-blocked-stderr", false, true);
    child.wait_for_ack("stderr-locked");
    let locked = Instant::now();
    let (code, exited) = child.wait_exit();
    assert_eq!(code, Some(1));
    let after = exited.duration_since(locked);
    assert!(
        after < Duration::from_secs(3),
        "the error report is bounded: {after:?}"
    );
}

#[test]
fn a_second_signal_exits_1_even_with_stdout_blocked() {
    let mut child = Scenario::start("second-signal-with-blocked-stdout", true, false);
    child.wait_for_ack("stdout-locked");
    child.signal();
    child.wait_for_ack("first-signal");
    let signalled = Instant::now();
    child.signal();
    let (code, exited) = child.wait_exit();
    assert_eq!(code, Some(DEADLINE_EXIT_CODE));
    let after = exited.duration_since(signalled);
    assert!(
        after < Duration::from_secs(3),
        "the blocked first-signal log line must not delay the second signal: {after:?}"
    );
}
