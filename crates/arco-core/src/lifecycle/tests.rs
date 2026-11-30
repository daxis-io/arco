use std::sync::atomic::AtomicBool;

use super::*;

fn lifecycle(timeout: Duration) -> Lifecycle {
    Lifecycle::new(LifecycleConfig {
        shutdown_timeout: timeout,
        metrics_addr: None,
    })
}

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

#[tokio::test]
async fn deadline_is_anchored_at_the_signal_not_at_run() {
    let lifecycle = lifecycle(Duration::from_millis(200));
    assert!(lifecycle.deadline_at().is_none());
    // The signal arrives during startup...
    lifecycle.shutdown().trigger();
    let signalled = Instant::now();
    tokio::time::sleep(Duration::from_millis(150)).await;
    // ...and serving starts later: the remaining window is what is left.
    let waited = Instant::now();
    lifecycle.deadline().await;
    assert!(waited.elapsed() < Duration::from_millis(150));
    assert!(signalled.elapsed() >= Duration::from_millis(200));
    assert!(lifecycle.deadline_passed());
}

#[tokio::test]
async fn startup_is_abandoned_when_a_signal_arrives_first() {
    let lifecycle = lifecycle(Duration::from_secs(5));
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

    let lifecycle = self::lifecycle(Duration::from_secs(5));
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
async fn owned_work_is_cancelled_at_the_deadline_and_joined_by_run() {
    let lifecycle = lifecycle(Duration::from_millis(100));
    let finished = Arc::new(AtomicBool::new(false));
    let task = lifecycle.spawn_owned({
        let finished = Arc::clone(&finished);
        async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            finished.store(true, Ordering::SeqCst);
        }
    });
    lifecycle.shutdown().trigger();
    let started = Instant::now();
    lifecycle
        .run("test", async { Ok::<(), String>(()) })
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(
        task.is_finished(),
        "run must not return before owned work is gone"
    );
    assert_eq!(task.await.unwrap(), None);
    assert!(!finished.load(Ordering::SeqCst));
}

#[tokio::test]
async fn owned_work_that_finishes_inside_the_window_completes() {
    let lifecycle = lifecycle(Duration::from_secs(5));
    let shutdown = lifecycle.shutdown().clone();
    let task = lifecycle.spawn_owned(async move {
        shutdown.wait().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        "drained"
    });
    lifecycle.shutdown().trigger();
    lifecycle
        .run("test", async { Ok::<(), String>(()) })
        .await
        .unwrap();
    assert_eq!(task.await.unwrap(), Some("drained"));
}

#[tokio::test]
async fn held_shield_exempts_owned_work_from_the_deadline() {
    let lifecycle = lifecycle(Duration::from_millis(50));
    let group = TaskTracker::new();
    let shield = ConnectionShield::default();
    let guard = shield.hold();
    let finished = Arc::new(AtomicBool::new(false));
    lifecycle.spawn_owned_in(&group, Some(shield.clone()), {
        let finished = Arc::clone(&finished);
        async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            finished.store(true, Ordering::SeqCst);
        }
    });
    lifecycle.shutdown().trigger();
    lifecycle
        .run("test", async { Ok::<(), String>(()) })
        .await
        .unwrap();
    assert!(finished.load(Ordering::SeqCst));
    drop(guard);
    assert!(!shield.is_held());
}

#[tokio::test]
async fn critical_work_outlives_the_deadline_and_run_waits_for_it() {
    let lifecycle = lifecycle(Duration::from_millis(50));
    let finished = Arc::new(AtomicBool::new(false));
    let task = lifecycle
        .spawn_critical({
            let finished = Arc::clone(&finished);
            async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                finished.store(true, Ordering::SeqCst);
                "published"
            }
        })
        .expect("before the deadline critical work starts");
    lifecycle.shutdown().trigger();
    let started = Instant::now();
    lifecycle
        .run("test", async { Ok::<(), String>(()) })
        .await
        .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(250));
    assert!(finished.load(Ordering::SeqCst));
    assert_eq!(task.await.unwrap(), "published");
}

#[tokio::test]
async fn critical_work_is_refused_once_the_deadline_passed() {
    let lifecycle = lifecycle(Duration::from_millis(10));
    lifecycle.shutdown().trigger();
    lifecycle.deadline().await;
    assert!(lifecycle.spawn_critical(async {}).is_none());
}

#[tokio::test]
async fn run_stops_ops_listener_only_after_main_drain() {
    let lifecycle = lifecycle(Duration::from_secs(5));
    let ops_shutdown = lifecycle.ops_shutdown().clone();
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
    lifecycle.run("test", work).await.unwrap();
    assert!(ops_shutdown.is_triggered());
}

#[tokio::test]
async fn run_reports_a_deadline_drain_as_success() {
    let lifecycle = lifecycle(Duration::from_millis(50));
    lifecycle.shutdown().trigger();
    let result = lifecycle
        .run(
            "test",
            std::future::pending::<std::result::Result<(), String>>(),
        )
        .await;
    assert_eq!(result, Ok(()));
    assert!(lifecycle.ops_shutdown().is_triggered());
}

#[tokio::test]
async fn run_returns_work_errors_and_stops_owned_loops() {
    let lifecycle = lifecycle(Duration::from_secs(5));
    let shutdown = lifecycle.shutdown().clone();
    let background = lifecycle.spawn_owned(async move { shutdown.wait().await });
    let result = lifecycle
        .run("test", async { Err::<(), _>("listener failed") })
        .await;
    assert_eq!(result, Err("listener failed"));
    assert!(lifecycle.shutdown().is_triggered());
    assert_eq!(background.await.unwrap(), Some(()));
}
