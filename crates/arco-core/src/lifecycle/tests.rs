use std::sync::atomic::{AtomicBool, Ordering};

use super::*;

fn lifecycle(timeout: Duration, grace: Duration) -> Lifecycle {
    Lifecycle::new(LifecycleConfig {
        shutdown_timeout: timeout,
        critical_grace: grace,
        metrics_addr: None,
    })
}

/// Runs the deadline watchdog on its own OS thread, as the process does,
/// expecting it to take the forced exit.
fn watchdog(lifecycle: &Lifecycle) -> std::thread::JoinHandle<(DeadlineVerdict, Instant)> {
    let lifecycle = lifecycle.clone();
    std::thread::spawn(move || {
        let verdict = lifecycle
            .resolve_deadline()
            .expect("nothing claimed the clean exit before the deadline");
        (verdict, Instant::now())
    })
}

#[test]
fn shutdown_timeout_and_critical_grace_have_defaults() {
    assert_eq!(
        parse_shutdown_timeout(None).unwrap(),
        Duration::from_secs(30)
    );
    assert_eq!(
        parse_shutdown_timeout(Some("  ")).unwrap(),
        Duration::from_secs(30)
    );
    assert_eq!(parse_critical_grace(None).unwrap(), Duration::from_secs(60));
}

#[test]
fn shutdown_windows_accept_bounded_whole_seconds() {
    assert_eq!(
        parse_shutdown_timeout(Some("1")).unwrap(),
        Duration::from_secs(1)
    );
    assert_eq!(
        parse_critical_grace(Some(" 3600 ")).unwrap(),
        Duration::from_secs(3600)
    );
}

#[test]
fn shutdown_windows_reject_zero_out_of_range_and_garbage() {
    for raw in ["0", "3601", "-5", "1.5", "30s", "abc"] {
        let err = parse_shutdown_timeout(Some(raw)).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput(message) if message.contains(SHUTDOWN_TIMEOUT_ENV)),
            "{raw}: {err}"
        );
        let err = parse_critical_grace(Some(raw)).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput(message) if message.contains(CRITICAL_GRACE_ENV)),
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
fn metrics_addr_parses_ipv4_ipv6_and_ephemeral_literals() {
    for raw in ["127.0.0.1:9464", "[::1]:9464", "127.0.0.1:0"] {
        assert_eq!(
            parse_metrics_addr(Some(raw)).unwrap(),
            Some(raw.parse().unwrap())
        );
    }
}

#[test]
fn metrics_addr_rejects_hostnames_and_bare_ports() {
    for raw in ["localhost:9464", "9464", "127.0.0.1"] {
        let err = parse_metrics_addr(Some(raw)).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput(message) if message.contains(METRICS_ADDR_ENV)),
            "{raw}: {err}"
        );
    }
}

#[test]
fn lifecycle_config_reads_every_variable() {
    let config = LifecycleConfig::from_lookup(|name| match name {
        SHUTDOWN_TIMEOUT_ENV => Some("7".to_string()),
        CRITICAL_GRACE_ENV => Some("90".to_string()),
        METRICS_ADDR_ENV => Some("127.0.0.1:9464".to_string()),
        _ => None,
    })
    .unwrap();
    assert_eq!(config.shutdown_timeout, Duration::from_secs(7));
    assert_eq!(config.critical_grace, Duration::from_secs(90));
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
async fn shutdown_keeps_the_first_trigger_time() {
    let shutdown = Shutdown::new();
    assert_eq!(shutdown.triggered_at(), None);
    shutdown.trigger();
    let first = shutdown.triggered_at().unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    shutdown.trigger();
    assert_eq!(shutdown.triggered_at(), Some(first));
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

#[test]
fn deadlines_are_anchored_at_the_signal() {
    let lifecycle = lifecycle(Duration::from_secs(10), Duration::from_secs(60));
    assert_eq!(lifecycle.deadline_at(), None);
    assert_eq!(lifecycle.critical_deadline_at(), None);
    lifecycle.shutdown().trigger();
    let triggered = lifecycle.shutdown().triggered_at().unwrap();
    assert_eq!(
        lifecycle.deadline_at(),
        Some(triggered + Duration::from_secs(10))
    );
    assert_eq!(
        lifecycle.critical_deadline_at(),
        Some(triggered + Duration::from_secs(60))
    );

    // A critical grace shorter than the drain window never shortens it.
    let short_grace = self::lifecycle(Duration::from_secs(10), Duration::from_secs(5));
    short_grace.shutdown().trigger();
    assert_eq!(
        short_grace.critical_deadline_at(),
        short_grace.deadline_at()
    );
}

#[tokio::test]
async fn startup_is_abandoned_when_a_signal_arrives_first() {
    let lifecycle = lifecycle(Duration::from_secs(5), Duration::from_secs(5));
    let trigger = lifecycle.shutdown().clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        trigger.trigger();
    });
    let started = Instant::now();
    let outcome = lifecycle
        .unless_shutdown(std::future::pending::<()>())
        .await;
    assert_eq!(outcome, None);
    assert!(started.elapsed() < Duration::from_secs(2));

    let lifecycle = self::lifecycle(Duration::from_secs(5), Duration::from_secs(5));
    assert_eq!(lifecycle.unless_shutdown(async { 7 }).await, Some(7));
}

#[tokio::test]
async fn run_until_drained_returns_work_or_times_out() {
    let shutdown = Shutdown::new();
    let outcome = run_until_drained(&shutdown, Duration::from_millis(10), async { 7_u8 }).await;
    assert_eq!(outcome, Drain::Completed(7));

    shutdown.trigger();
    let started = Instant::now();
    let outcome = run_until_drained(
        &shutdown,
        Duration::from_millis(100),
        std::future::pending::<()>(),
    )
    .await;
    assert_eq!(outcome, Drain::TimedOut);
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn critical_sections_are_refused_once_shutdown_begins() {
    let lifecycle = lifecycle(Duration::from_secs(5), Duration::from_secs(5));
    let first = lifecycle
        .enter_critical()
        .expect("admitted before shutdown");
    let second = first.clone();
    assert_eq!(lifecycle.critical_sections(), 2);
    lifecycle.shutdown().trigger();
    assert!(lifecycle.enter_critical().is_none());
    // Sections admitted before the signal keep counting.
    assert_eq!(lifecycle.critical_sections(), 2);
    drop(first);
    drop(second);
    assert_eq!(lifecycle.critical_sections(), 0);
}

#[tokio::test]
async fn run_waits_for_background_tasks_and_critical_sections() {
    let lifecycle = lifecycle(Duration::from_secs(5), Duration::from_secs(5));
    let finished = Arc::new(AtomicBool::new(false));
    let shutdown = lifecycle.shutdown().clone();
    let background_finished = Arc::clone(&finished);
    drop(lifecycle.spawn_background(async move {
        shutdown.wait().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        background_finished.store(true, Ordering::SeqCst);
    }));
    let critical = lifecycle.enter_critical().expect("admitted");
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        drop(critical);
    });

    let started = Instant::now();
    lifecycle.shutdown().trigger();
    lifecycle
        .run("test", async { Ok::<(), String>(()) })
        .await
        .unwrap();
    assert!(finished.load(Ordering::SeqCst));
    assert_eq!(lifecycle.critical_sections(), 0);
    assert!(started.elapsed() >= Duration::from_millis(150));
}

#[tokio::test]
async fn run_returns_work_errors_and_stops_background_loops() {
    let lifecycle = lifecycle(Duration::from_secs(5), Duration::from_secs(5));
    let shutdown = lifecycle.shutdown().clone();
    let background = lifecycle.spawn_background(async move { shutdown.wait().await });
    let result = lifecycle
        .run("test", async { Err::<(), _>("listener failed") })
        .await;
    assert_eq!(result, Err("listener failed"));
    assert!(lifecycle.shutdown().is_triggered());
    background.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watchdog_exits_at_the_deadline_and_reports_what_is_in_flight() {
    let lifecycle = lifecycle(Duration::from_millis(200), Duration::from_secs(5));
    let http = lifecycle.in_flight("http");
    let _stuck_request = http.enter();
    let shutdown = lifecycle.shutdown().clone();
    drop(lifecycle.spawn_background(async move {
        shutdown.wait().await;
        std::future::pending::<()>().await;
    }));
    let watchdog = watchdog(&lifecycle);

    lifecycle.shutdown().trigger();
    let triggered = lifecycle.shutdown().triggered_at().unwrap();
    let (verdict, exited) = tokio::task::spawn_blocking(move || watchdog.join().unwrap())
        .await
        .unwrap();
    let elapsed = exited.duration_since(triggered);
    assert!(elapsed >= Duration::from_millis(200), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
    assert_eq!(
        verdict,
        DeadlineVerdict {
            exit_code: DEADLINE_EXIT_CODE,
            timeout: Duration::from_millis(200),
            in_flight: vec![("http", 1)],
            background: 1,
            critical_at_deadline: 0,
            critical_abandoned: 0,
        }
    );
    assert_eq!(
        verdict.summary(),
        "arco shutdown: drain deadline (0s) reached; in_flight[http=1] background=1 critical=0 abandoned_critical=0; exiting 1"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watchdog_waits_past_the_deadline_for_a_critical_section() {
    let lifecycle = lifecycle(Duration::from_millis(100), Duration::from_secs(10));
    let critical = lifecycle.enter_critical().expect("admitted");
    let watchdog = watchdog(&lifecycle);
    lifecycle.shutdown().trigger();
    let triggered = lifecycle.shutdown().triggered_at().unwrap();

    lifecycle.wait_for_watchdog(WatchdogPhase::Grace).await;
    assert!(
        !watchdog.is_finished(),
        "the exit must wait for the critical section"
    );
    let released = Instant::now();
    drop(critical);

    let (verdict, exited) = tokio::task::spawn_blocking(move || watchdog.join().unwrap())
        .await
        .unwrap();
    assert!(
        exited >= released,
        "exit only after the critical section ended"
    );
    assert!(exited.duration_since(triggered) < Duration::from_secs(5));
    assert_eq!(verdict.critical_at_deadline, 1);
    assert_eq!(verdict.critical_abandoned, 0);
    assert_eq!(verdict.exit_code, DEADLINE_EXIT_CODE);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watchdog_gives_up_on_critical_sections_at_the_grace_cap() {
    let lifecycle = lifecycle(Duration::from_millis(100), Duration::from_millis(400));
    let _stuck = lifecycle.enter_critical().expect("admitted");
    let watchdog = watchdog(&lifecycle);
    lifecycle.shutdown().trigger();
    let triggered = lifecycle.shutdown().triggered_at().unwrap();

    let (verdict, exited) = tokio::task::spawn_blocking(move || watchdog.join().unwrap())
        .await
        .unwrap();
    let elapsed = exited.duration_since(triggered);
    assert!(elapsed >= Duration::from_millis(400), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");
    assert_eq!(verdict.critical_at_deadline, 1);
    assert_eq!(verdict.critical_abandoned, 1);
}

#[tokio::test]
async fn incoming_stream_ends_and_closes_listener_on_shutdown() {
    use futures::StreamExt as _;
    use tokio::io::AsyncReadExt as _;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Shutdown::new();
    let mut incoming = Box::pin(incoming_until_shutdown(listener, shutdown.clone()));

    let _client = TcpStream::connect(addr).await.unwrap();
    assert!(incoming.next().await.unwrap().is_ok());

    // A queued connection belongs to this listener even if its port is reused.
    let mut queued = TcpStream::connect(addr).await.unwrap();
    shutdown.trigger();
    assert!(incoming.next().await.is_none());
    let read = tokio::time::timeout(Duration::from_secs(5), queued.read(&mut [0]))
        .await
        .expect("closing the listener disconnects its queued client");
    match read {
        Ok(bytes) => assert_eq!(bytes, 0),
        Err(err) => assert!(
            matches!(
                err.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
            ),
            "{err}"
        ),
    }
}

#[tokio::test]
async fn abort_on_drop_stops_the_task() {
    let finished = Arc::new(AtomicBool::new(false));
    let task = {
        let finished = Arc::clone(&finished);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            finished.store(true, Ordering::SeqCst);
        })
    };
    drop(AbortOnDrop::new(task));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!finished.load(Ordering::SeqCst));
}

#[test]
#[allow(
    clippy::needless_collect,
    reason = "every thread must be spawned before any is joined"
)]
fn critical_admission_is_counted_before_it_is_decided() {
    use std::sync::Barrier;

    // Admitters hold every section they get; the "watchdog" reads the count
    // right after the trigger. Every admitted section must already be
    // counted then, because its registration precedes its shutdown check,
    // which precedes the trigger.
    const ADMITTERS: usize = 8;
    for _round in 0..20 {
        let lifecycle = lifecycle(Duration::from_secs(5), Duration::from_secs(5));
        let start = Arc::new(Barrier::new(ADMITTERS + 1));
        let admitters: Vec<_> = (0..ADMITTERS)
            .map(|_| {
                let lifecycle = lifecycle.clone();
                let start = Arc::clone(&start);
                std::thread::spawn(move || {
                    start.wait();
                    let mut held = Vec::new();
                    while let Some(section) = lifecycle.enter_critical() {
                        held.push(section);
                    }
                    held
                })
            })
            .collect();
        start.wait();
        std::thread::yield_now();
        lifecycle.shutdown().trigger();
        let seen_by_watchdog = lifecycle.critical_sections();
        let admitted: Vec<Vec<CriticalSection>> = admitters
            .into_iter()
            .map(|admitter| admitter.join().unwrap())
            .collect();
        let admitted_count: usize = admitted.iter().map(Vec::len).sum();
        assert!(
            seen_by_watchdog >= admitted_count,
            "watchdog saw {seen_by_watchdog} sections but {admitted_count} were admitted"
        );
        // Refusals leave no residue.
        assert_eq!(lifecycle.critical_sections(), admitted_count);
        drop(admitted);
        assert_eq!(lifecycle.critical_sections(), 0);
    }
}

#[test]
#[allow(
    clippy::needless_collect,
    reason = "every thread must be spawned before any is joined"
)]
fn exactly_one_exit_claim_wins_under_contention() {
    for _round in 0..50 {
        let lifecycle = lifecycle(Duration::from_secs(5), Duration::from_secs(5));
        let claims: Vec<_> = (0..8)
            .map(|index| {
                let lifecycle = lifecycle.clone();
                std::thread::spawn(move || {
                    if index % 2 == 0 {
                        lifecycle.claim_exit() != ExitClaim::Taken
                    } else {
                        lifecycle.claim_forced_exit()
                    }
                })
            })
            .collect();
        let winners = claims
            .into_iter()
            .map(|claim| claim.join().unwrap())
            .filter(|won| *won)
            .count();
        assert_eq!(winners, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clean_exit_claimed_first_makes_the_watchdog_stand_down() {
    let lifecycle = lifecycle(Duration::from_millis(150), Duration::from_secs(5));
    let watchdog = {
        let lifecycle = lifecycle.clone();
        std::thread::spawn(move || lifecycle.resolve_deadline())
    };
    lifecycle.shutdown().trigger();
    // `main` drained before the deadline and claims the clean exit.
    assert_eq!(lifecycle.claim_exit(), ExitClaim::Clean);
    let resolved = tokio::task::spawn_blocking(move || watchdog.join().unwrap())
        .await
        .unwrap();
    assert_eq!(
        resolved, None,
        "the watchdog must not exit after a clean exit"
    );
    assert!(!lifecycle.claim_forced_exit());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forced_exit_claimed_first_makes_the_clean_exit_lose() {
    let lifecycle = lifecycle(Duration::from_millis(100), Duration::from_secs(5));
    let watchdog = {
        let lifecycle = lifecycle.clone();
        std::thread::spawn(move || lifecycle.resolve_deadline())
    };
    lifecycle.shutdown().trigger();
    let resolved = tokio::task::spawn_blocking(move || watchdog.join().unwrap())
        .await
        .unwrap();
    let verdict = resolved.expect("the watchdog wins when nothing claimed the clean exit");
    assert_eq!(verdict.exit_code, DEADLINE_EXIT_CODE);
    // `main` finishing late loses: `ProcessExit::finish` would park instead
    // of exiting with its own status.
    assert_eq!(lifecycle.claim_exit(), ExitClaim::Taken);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crossing_the_deadline_fixes_the_forced_outcome_through_the_grace_wait() {
    let lifecycle = lifecycle(Duration::from_millis(100), Duration::from_secs(30));
    let critical = lifecycle.enter_critical().expect("admitted");
    let watchdog = {
        let lifecycle = lifecycle.clone();
        std::thread::spawn(move || lifecycle.resolve_deadline())
    };
    lifecycle.shutdown().trigger();
    lifecycle.wait_for_watchdog(WatchdogPhase::Grace).await;
    // The deadline passed with a critical section still active: the outcome
    // is already forced. `main` finishing now (as after the dispatch
    // completes) cannot turn it into a clean exit.
    assert_eq!(lifecycle.claim_exit(), ExitClaim::Taken);
    assert!(
        !watchdog.is_finished(),
        "the watchdog still waits for the dispatch"
    );

    // The dispatch finishes inside the grace window: the wait ends early,
    // long before the 30 s cap, but the status stays 1.
    let released = Instant::now();
    drop(critical);
    let resolved = tokio::task::spawn_blocking(move || watchdog.join().unwrap())
        .await
        .unwrap();
    let verdict = resolved.expect("the forced exit is sticky once the deadline passed");
    assert_eq!(verdict.exit_code, DEADLINE_EXIT_CODE);
    assert_eq!(verdict.critical_at_deadline, 1);
    assert_eq!(verdict.critical_abandoned, 0);
    assert!(
        released.elapsed() < Duration::from_secs(2),
        "a finished critical section shortens the wait"
    );
    assert_eq!(lifecycle.claim_exit(), ExitClaim::Taken);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clean_claim_after_the_deadline_takes_the_forced_exit_when_the_watchdog_is_late() {
    let lifecycle = lifecycle(Duration::from_millis(100), Duration::from_secs(5));
    lifecycle.shutdown().trigger();
    // The watchdog is held back: it has not run at all when `main` finishes,
    // after the deadline.
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(!lifecycle.forced_exit_claimed());
    assert_eq!(
        lifecycle.claim_exit(),
        ExitClaim::Forced,
        "a clean exit cannot win after the deadline; `main` takes the forced exit (status 1)"
    );
    assert!(lifecycle.forced_exit_claimed());

    // The late watchdog then finds the exit owned and stands down.
    let late_watchdog = {
        let lifecycle = lifecycle.clone();
        std::thread::spawn(move || lifecycle.resolve_deadline())
    };
    let resolved = tokio::task::spawn_blocking(move || late_watchdog.join().unwrap())
        .await
        .unwrap();
    assert_eq!(
        resolved, None,
        "one owner: the late watchdog must not exit too"
    );
    assert_eq!(lifecycle.claim_exit(), ExitClaim::Taken);
}

#[test]
fn a_clean_claim_before_the_deadline_wins_and_stays_clean() {
    let lifecycle = lifecycle(Duration::from_secs(30), Duration::from_secs(30));
    lifecycle.shutdown().trigger();
    assert_eq!(lifecycle.claim_exit(), ExitClaim::Clean);
    assert!(!lifecycle.forced_exit_claimed());
    assert!(!lifecycle.claim_forced_exit());
    assert_eq!(lifecycle.claim_exit(), ExitClaim::Taken);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_signal_ends_the_grace_wait() {
    let lifecycle = lifecycle(Duration::from_millis(100), Duration::from_secs(30));
    let _stuck = lifecycle.enter_critical().expect("admitted");
    let watchdog = {
        let lifecycle = lifecycle.clone();
        std::thread::spawn(move || lifecycle.resolve_deadline())
    };
    lifecycle.shutdown().trigger();
    lifecycle.wait_for_watchdog(WatchdogPhase::Grace).await;
    assert!(!watchdog.is_finished());

    // The second signal cannot claim (the watchdog owns the exit), but it
    // ends the wait so the owner exits now instead of after 30 s.
    let signalled = Instant::now();
    lifecycle.request_immediate_exit();
    assert!(!lifecycle.claim_forced_exit());
    let resolved = tokio::task::spawn_blocking(move || watchdog.join().unwrap())
        .await
        .unwrap();
    let verdict = resolved.expect("the watchdog owns the exit");
    assert_eq!(
        *lifecycle.exit.watchdog_phase.borrow(),
        WatchdogPhase::Hurried
    );
    assert!(
        signalled.elapsed() < Duration::from_secs(10),
        "second signal took {:?} to end the grace wait",
        signalled.elapsed()
    );
    assert_eq!(verdict.critical_abandoned, 1);
    assert_eq!(verdict.exit_code, DEADLINE_EXIT_CODE);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_signal_during_the_response_linger_ends_it() {
    let lifecycle = lifecycle(Duration::from_millis(100), Duration::from_secs(30))
        .with_linger(Duration::from_secs(20));
    let critical = lifecycle.enter_critical().expect("admitted");
    let watchdog = {
        let lifecycle = lifecycle.clone();
        std::thread::spawn(move || lifecycle.resolve_deadline())
    };
    lifecycle.shutdown().trigger();
    lifecycle.wait_for_watchdog(WatchdogPhase::Grace).await;
    // The last critical section finishes: the watchdog now lingers (20 s)
    // for its response, with no guard held.
    drop(critical);
    lifecycle.wait_for_watchdog(WatchdogPhase::Linger).await;
    assert_eq!(lifecycle.critical_sections(), 0);

    let signalled = Instant::now();
    lifecycle.request_immediate_exit();
    let resolved = tokio::task::spawn_blocking(move || watchdog.join().unwrap())
        .await
        .unwrap();
    let verdict = resolved.expect("the watchdog owns the exit");
    assert_eq!(
        *lifecycle.exit.watchdog_phase.borrow(),
        WatchdogPhase::Hurried
    );
    assert!(
        signalled.elapsed() < Duration::from_secs(10),
        "second signal took {:?} to end the linger wait",
        signalled.elapsed()
    );
    assert_eq!(verdict.critical_at_deadline, 1);
    assert_eq!(verdict.critical_abandoned, 0);
    assert_eq!(verdict.exit_code, DEADLINE_EXIT_CODE);
}
