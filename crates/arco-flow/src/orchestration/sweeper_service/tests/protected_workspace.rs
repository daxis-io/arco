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

/// Neither of two overlapping passes needs an answer from the compactor to stop.
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
#[tokio::test]
async fn overlapping_passes_on_a_refused_workspace_do_nothing_and_ask_nobody() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _admission = admit_completion_record();
    let (_, storage, inspection) = two_handles();
    let (mut state, queue) = stuck_dispatch(&storage, &inspection).await;
    put_ordinary_pointer_back(&inspection).await;
    let appended = read_ledger_events(&inspection).await.len();
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = requests.clone();
    let app = Router::new().fallback(move || {
        counter.fetch_add(1, Ordering::SeqCst);
        async { StatusCode::NOT_FOUND }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    state.orch_compactor_url = Some(format!("http://{}", listener.local_addr().unwrap()).into());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let (first, second) = tokio::join!(post_run_summary(state.clone()), post_run_summary(state));

    server.abort();
    for (status, body) in [first, second] {
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
    }
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    assert_eq!(queue.envelopes.lock().expect("queue lock").len(), 0);
    assert_eq!(read_ledger_events(&inspection).await.len(), appended);
}
