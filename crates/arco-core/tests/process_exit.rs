//! Real-process exit status of an armed [`Lifecycle`].
//!
//! Each test re-runs this test binary as a child process with
//! `ARCO_LIFECYCLE_EXIT_CHILD=<scenario>`. The child's `child_entry` arms the
//! process exit and takes it, and the parent checks the exit status and
//! timing. Run normally (variable unset), `child_entry` does nothing.

#![cfg(unix)]
// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking.
#![allow(clippy::expect_used, clippy::panic)]

use std::io::Write as _;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use arco_core::lifecycle::{DEADLINE_EXIT_CODE, Lifecycle, LifecycleConfig};

const CHILD_ENV: &str = "ARCO_LIFECYCLE_EXIT_CHILD";

fn lifecycle(shutdown_timeout: Duration, critical_grace: Duration) -> Lifecycle {
    Lifecycle::new(LifecycleConfig {
        shutdown_timeout,
        critical_grace,
        metrics_addr: None,
    })
}

fn signal_self() {
    let sent = Command::new("kill")
        .arg("-TERM")
        .arg(std::process::id().to_string())
        .status()
        .expect("send SIGTERM");
    assert!(sent.success());
}

/// Fills a pipe that the parent never reads: the writer blocks for good,
/// holding the stream's lock.
fn flood(stream: fn() -> Box<dyn std::io::Write + Send>) {
    std::thread::spawn(move || {
        let mut out = stream();
        let chunk = [b'x'; 1024];
        loop {
            if out.write_all(&chunk).is_err() {
                return;
            }
        }
    });
    // Long enough for a 64 KiB pipe buffer to fill.
    std::thread::sleep(Duration::from_millis(300));
}

async fn child(scenario: &str) {
    match scenario {
        // A critical section still active at the drain deadline finishes
        // inside the grace window: the wait ends early, but the deadline was
        // crossed with work in flight, so the status is 1.
        "dispatch-finishes-in-grace" => {
            let lifecycle = lifecycle(Duration::from_millis(300), Duration::from_secs(10));
            lifecycle.install_signal_handlers().expect("signals");
            let exit = lifecycle.arm_process_exit().expect("arm");
            let critical = lifecycle.enter_critical().expect("admitted");
            let shutdown = lifecycle.shutdown().clone();
            tokio::spawn(async move {
                shutdown.wait().await;
                tokio::time::sleep(Duration::from_millis(600)).await;
                drop(critical);
            });
            signal_self();
            let drained = lifecycle.run("child", async { Ok::<(), String>(()) }).await;
            exit.finish(drained)
        }
        // Everything drains before the deadline: status 0.
        "drains-before-deadline" => {
            let lifecycle = lifecycle(Duration::from_secs(5), Duration::from_secs(5));
            lifecycle.install_signal_handlers().expect("signals");
            let exit = lifecycle.arm_process_exit().expect("arm");
            signal_self();
            lifecycle.shutdown().wait().await;
            let drained = lifecycle.run("child", async { Ok::<(), String>(()) }).await;
            exit.finish(drained)
        }
        // `finish(Err)` reports on a stderr that never drains: the bounded
        // report still lets the process exit 1.
        "error-with-blocked-stderr" => {
            let lifecycle = lifecycle(Duration::from_secs(30), Duration::from_secs(30));
            let exit = lifecycle.arm_process_exit().expect("arm");
            flood(|| Box::new(std::io::stderr()));
            exit.finish(Err::<(), _>("listener failed"))
        }
        // The first signal's log line blocks on a stdout that never drains;
        // the second signal still forces the exit at once.
        "second-signal-with-blocked-stdout" => {
            tracing_subscriber::fmt()
                .with_writer(std::io::stdout)
                .with_ansi(false)
                .init();
            let lifecycle = lifecycle(Duration::from_secs(30), Duration::from_secs(30));
            lifecycle.install_signal_handlers().expect("signals");
            let exit = lifecycle.arm_process_exit().expect("arm");
            let _critical = lifecycle.enter_critical().expect("admitted");
            flood(|| Box::new(std::io::stdout()));
            signal_self();
            tokio::time::sleep(Duration::from_millis(300)).await;
            signal_self();
            std::future::pending::<()>().await;
            exit.finish(Ok::<(), String>(()))
        }
        other => panic!("unknown scenario {other:?}"),
    }
}

/// Entry point of the child process; a no-op in a normal test run.
#[test]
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

/// Runs `scenario` in a child process; returns its exit code and runtime.
/// Piped streams are never read, so writes to them block once full.
fn run_child(scenario: &str, pipe_stdout: bool, pipe_stderr: bool) -> (Option<i32>, Duration) {
    let stream = |piped: bool| {
        if piped { Stdio::piped() } else { Stdio::null() }
    };
    let started = Instant::now();
    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "child_entry", "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, scenario)
        .stdin(Stdio::null())
        .stdout(stream(pipe_stdout))
        .stderr(stream(pipe_stderr))
        .spawn()
        .expect("spawn child");
    loop {
        if let Some(status) = child.try_wait().expect("poll child") {
            return (status.code(), started.elapsed());
        }
        if started.elapsed() > Duration::from_secs(20) {
            let _ = child.kill();
            let _ = child.wait();
            panic!("scenario {scenario:?} never exited");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_dispatch_finishing_within_grace_still_exits_1() {
    let (code, elapsed) = run_child("dispatch-finishes-in-grace", false, false);
    assert_eq!(code, Some(DEADLINE_EXIT_CODE));
    assert!(
        elapsed < Duration::from_secs(5),
        "the finished dispatch shortens the 10 s grace wait: {elapsed:?}"
    );
}

#[test]
fn a_drain_before_the_deadline_exits_0() {
    let (code, elapsed) = run_child("drains-before-deadline", false, false);
    assert_eq!(code, Some(0));
    assert!(elapsed < Duration::from_secs(4), "{elapsed:?}");
}

#[test]
fn finish_with_an_error_exits_1_even_with_stderr_blocked() {
    let (code, elapsed) = run_child("error-with-blocked-stderr", false, true);
    assert_eq!(code, Some(1));
    assert!(
        elapsed < Duration::from_secs(5),
        "the error report is bounded: {elapsed:?}"
    );
}

#[test]
fn a_second_signal_exits_1_even_with_stdout_blocked() {
    let (code, elapsed) = run_child("second-signal-with-blocked-stdout", true, false);
    assert_eq!(code, Some(DEADLINE_EXIT_CODE));
    assert!(
        elapsed < Duration::from_secs(5),
        "the second signal is not held up by the blocked log line: {elapsed:?}"
    );
}
