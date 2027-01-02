//! A sweeper in protected mode is admitted before it enqueues, not only before
//! it appends, and a refresh has no part in that.

use super::*;
use crate::orchestration::compactor::protection::fixtures::{
    activate, overwrite, protected_component,
};
use crate::orchestration::fold_capabilities::test_admission::admit_completion_record;
use crate::orchestration_manifest_pointer_path;

/// One task of a protected workspace whose first dispatch never left the outbox.
/// The sweeper runs an hour later, so it enqueues that dispatch.
async fn stuck_dispatch(
    storage: &ScopedStorage,
    inspection: &ScopedStorage,
) -> (SweeperServiceState, Arc<RecordingQueue>) {
    activate(inspection).await;
    dispatch_never_sent(storage).await
}

/// The same for a workspace that is activated already.
async fn dispatch_never_sent(
    storage: &ScopedStorage,
) -> (SweeperServiceState, Arc<RecordingQueue>) {
    let queue = Arc::new(RecordingQueue::default());
    let mut state = test_state(storage.clone(), SweeperClock::system());
    (state.compactor, state.ledger) = protected_component(storage);
    state.task_queue = queue.clone();
    let plan = accepted_plan(HEALTHY_RUN);
    let sha256 = plan
        .persist(&state.storage, HEALTHY_RUN, &plan_id_of(HEALTHY_RUN))
        .await
        .expect("persist accepted plan");
    append_and_compact(&state, plan.publication_events(&sha256)).await;
    assert_eq!(dispatch_ready_attempts(&state).await.len(), 1);
    (at(&state, Utc::now() + chrono::Duration::hours(1)), queue)
}

fn two_handles() -> (Arc<ListDeniedBackend>, ScopedStorage, ScopedStorage) {
    let backend = Arc::new(ListDeniedBackend::default());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("storage");
    let inspection = ScopedStorage::new(backend.full_access(), TENANT, WORKSPACE).expect("storage");
    (backend, storage, inspection)
}

/// Puts the ordinary form of the selected pointer in its place.
async fn put_ordinary_pointer_back(inspection: &ScopedStorage) {
    let path = orchestration_manifest_pointer_path();
    let stored = inspection.get_raw(path).await.expect("read pointer");
    let stored: serde_json::Value = serde_json::from_slice(&stored).expect("pointer JSON");
    let ordinary = serde_json::to_vec(&stored["pointer"]).expect("pointer JSON");
    overwrite(inspection, path, ordinary).await;
}

#[tokio::test]
async fn a_protected_workspace_is_swept() {
    let _admission = admit_completion_record();
    let (_, storage, inspection) = two_handles();
    let (state, queue) = stuck_dispatch(&storage, &inspection).await;
    let appended = read_ledger_events(&inspection).await.len();

    let (status, body) = post_run_summary(state).await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(queue.envelopes.lock().expect("queue lock").len(), 1);
    assert!(read_ledger_events(&inspection).await.len() > appended);
}

/// The pass loads a protected workspace, and the pointer changes before the pass
/// enqueues. The check before its append would come too late.
#[tokio::test]
async fn a_workspace_refused_during_the_pass_gets_no_dispatch() {
    let _admission = admit_completion_record();
    let (backend, storage, inspection) = two_handles();
    let (state, queue) = stuck_dispatch(&storage, &inspection).await;
    let appended = read_ledger_events(&inspection).await.len();

    // The first lock read of a pass is the freshness check after the load.
    let (reached, release) = backend.pause_next_lock_read();
    let ((status, body), ()) = tokio::join!(post_run_summary(state), async {
        reached.notified().await;
        put_ordinary_pointer_back(&inspection).await;
        release.notify_one();
    });

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(queue.envelopes.lock().expect("queue lock").len(), 0);
    assert_eq!(read_ledger_events(&inspection).await.len(), appended);
}

/// A first pass waits for the compactor's answer to its refresh. Passes that start
/// meanwhile get no help from that answer, and must stop by themselves. This runs
/// in its own process, because the refresh has one slot per process.
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
#[tokio::test]
async fn a_pass_that_overlaps_a_refresh_in_flight_is_refused_without_its_answer() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    const CHILD: &str = "ARCO_TEST_REFRESH_IN_FLIGHT_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "orchestration::sweeper_service::tests::protected_workspace::a_pass_that_overlaps_a_refresh_in_flight_is_refused_without_its_answer",
            ])
            .env(CHILD, "1")
            .output()
            .expect("run isolated test");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}");
        assert!(stdout.contains("1 passed"), "{stdout}");
        return;
    }

    let _admission = admit_completion_record();
    let (backend, storage, inspection) = two_handles();
    let (requests, asked, answer) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(Notify::new()),
        Arc::new(Notify::new()),
    );
    let app = Router::new().fallback({
        let (requests, asked, answer) = (requests.clone(), asked.clone(), answer.clone());
        move || async move {
            requests.fetch_add(1, Ordering::SeqCst);
            asked.notify_one();
            answer.notified().await;
            crate::service::flow_conflict_response_with_code(
                crate::error::PROTECTED_WORKSPACE_CODE,
                "it is protected",
            )
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    // A pending pointer is admitted and has no lease expiry marker yet, so this
    // pass sends a refresh.
    activate(&inspection).await;
    let mut first = test_state(inspection.clone(), SweeperClock::system());
    (first.compactor, first.ledger) = protected_component(&inspection);
    first.orch_compactor_url = Some(url.clone().into());
    let first = tokio::spawn(post_run_summary(first));
    asked.notified().await;

    // Meanwhile the workspace gets a dispatch to repair, and a second pass loads it.
    let (mut second, queue) = dispatch_never_sent(&storage).await;
    second.orch_compactor_url = Some(url.into());
    let appended = read_ledger_events(&inspection).await.len();
    let (reached, release) = backend.pause_next_lock_read();
    let ((status, body), ()) = tokio::join!(post_run_summary(second.clone()), async {
        reached.notified().await;
        put_ordinary_pointer_back(&inspection).await;
        release.notify_one();
    });
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    // A third pass is refused when it loads.
    let (status, body) = post_run_summary(second).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    // The one request is still without an answer.
    assert!(!first.is_finished());
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    answer.notify_one();
    let (status, body) = first.await.expect("first pass");
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    server.abort();
    assert_eq!(queue.envelopes.lock().expect("queue lock").len(), 0);
    assert_eq!(read_ledger_events(&inspection).await.len(), appended);
}
