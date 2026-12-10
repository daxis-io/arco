//! An in-flight request drained by a real `SIGTERM`.
//!
//! This binary holds exactly one test: it installs the lifecycle's signal
//! handlers and signals its own process, which would disturb any other test
//! sharing the process.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking.
#![allow(clippy::expect_used, clippy::panic)]

#[path = "support/lifecycle.rs"]
mod lifecycle_support;

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigterm_drains_an_in_flight_request() {
    use std::sync::Arc;
    use std::time::Duration;

    use arco_core::storage::StorageBackend;
    use lifecycle_support::{
        GatedBackend, client, dev_server, lifecycle, local, spawn_run, wait_until_refused,
    };

    let storage = GatedBackend::gating_ready_check();
    let shared: Arc<dyn StorageBackend> = storage.clone();
    let lifecycle = lifecycle(Duration::from_secs(10), false);
    lifecycle
        .install_signal_handlers()
        .expect("install signal handlers");
    let bound = dev_server(shared)
        .bind(lifecycle.clone())
        .await
        .expect("bind");
    let http = local(bound.http_addr());
    let run = spawn_run(bound);

    let in_flight = tokio::spawn({
        let client = client();
        async move { client.get(format!("http://{http}/ready")).send().await }
    });
    tokio::time::timeout(Duration::from_secs(5), storage.entered.notified())
        .await
        .expect("GET /ready reached storage");

    // A real SIGTERM to this process; the installed handler turns it into a
    // drain instead of the default termination.
    let sent = std::process::Command::new("kill")
        .arg("-TERM")
        .arg(std::process::id().to_string())
        .status()
        .expect("send SIGTERM");
    assert!(sent.success());
    tokio::time::timeout(Duration::from_secs(5), lifecycle.shutdown().wait())
        .await
        .expect("SIGTERM triggered the shutdown");

    wait_until_refused(http).await;
    assert!(
        !run.is_finished(),
        "server must wait for the in-flight request"
    );

    storage.release();
    let response = in_flight
        .await
        .expect("in-flight task")
        .expect("in-flight request completes after SIGTERM");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("server exits after the drain")
        .expect("run task")
        .expect("drained server returns Ok");
}
