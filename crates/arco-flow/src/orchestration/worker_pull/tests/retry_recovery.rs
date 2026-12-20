//! Deterministic retry recovery with a lost retry-wake readback.
//!
//! `rivers_retry_replays_a_lost_completion_and_dispatches_only_when_due` covers a
//! lost completion response and a clean retry wake. This schedule adds the
//! case the model's `CommitReadbackFail` action names: the retry wake's pointer
//! CAS takes effect, but the caller's readback of the selected pointer fails.
//! The schedule then cold-reopens, replays the wake and the old completion, and
//! checks that exactly one attempt-2 dispatch exists and that the replayed
//! completion leaves the selected revision and the permit unchanged.
//!
//! Model: `crates/arco-flow/formal/worker_pull_retry/WorkerPullRetry.tla`
//! (`BeginComplete`/`CommitLostResp`, `BeginWake`/`CommitReadbackFail`,
//! `ReplayComplete`/`ReplayWake`, `BeginClaim`).

use super::*;

/// Operator-invoked advance through the normal control route, surfacing errors.
async fn control_advance(host: &WorkerPull) -> (StatusCode, Value) {
    post(
        &host.router(),
        "/run",
        config().control_token.expose_str(),
        &Value::Null,
    )
    .await
}

fn pointer_write_count(backend: &FaultBackend) -> usize {
    backend.pointer_writes.lock().unwrap().len()
}

/// The injected fault must have been consumed by the call under test.
fn assert_fault_consumed(backend: &FaultBackend) {
    assert_eq!(
        backend.armed.load(Ordering::SeqCst),
        Fault::None as u8,
        "the injected storage fault was never reached"
    );
}

/// Exactly one pointer CAS was attempted since `before`, and it took effect.
fn assert_committed_since(backend: &FaultBackend, before: usize) {
    let writes = backend.pointer_writes.lock().unwrap();
    assert_eq!(
        writes.len(),
        before + 1,
        "expected exactly one pointer CAS for the faulted call"
    );
    assert!(
        matches!(writes[before].1, WriteResult::Success { .. }),
        "the faulted pointer CAS did not take effect"
    );
}

#[tokio::test]
async fn lost_retry_wake_readback_dispatches_one_attempt_and_replays_the_old_completion() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let scope = backend.scope();
    let clock = ManualClock::new();
    let reopen = || clock.attach(WorkerPull::new(scope.clone(), config()).unwrap());
    let host = reopen();
    let mut accepted = plan("run", 1);
    accepted.version = 2;
    run_labels(&mut accepted).insert(RETRY_LABEL.into(), COMPAT_PROFILE.into());
    let hash = assert_rivers_admission(&host, &accepted).await;
    clock.jump(1);
    let original = grant(host.claim("left", "first").await.unwrap());
    assert_eq!(
        callback(
            &host,
            &original,
            "started",
            &started_request(&original, "left")
        )
        .await
        .0,
        StatusCode::OK
    );
    clock.jump(1);
    let failed_at = (host.clock)();
    let mut failed = completed_request(&original, "left");
    failed.outcome = WorkerOutcome::Failed;
    failed.completed_at = Some(failed_at - TimeDelta::days(1));
    failed.error = Some(TaskError {
        category: ErrorCategory::Infrastructure,
        message: "retry this attempt".into(),
        stack_trace: None,
        retryable: Some(true),
    });

    // 1. The retryable completion CAS takes effect; the caller sees 503.
    let writes = pointer_write_count(&backend);
    backend.arm(Fault::After);
    let (status, body) = callback(&host, &original, "completed", &failed).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_fault_consumed(&backend);
    assert_committed_since(&backend, writes);
    drop(host);

    // 2. Cold reopen. The identical completion replays from the selected receipt.
    let host = reopen();
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    let authority = selected.worker_pull.clone().unwrap();
    assert_eq!(authority.permits, [None]);
    let completion = authority.receipts["first"].completion.clone().unwrap();
    assert_eq!(completion.accepted_at, failed_at);
    let deadline = failed_at + TimeDelta::seconds(30);
    let task_key = ("run".to_string(), original.envelope.task_key.clone());
    let task = &fold.tasks[&task_key];
    assert_eq!(task.state, TaskState::RetryWait);
    assert_eq!(task.retry_not_before, Some(deadline));
    assert_eq!(task.attempt, 1);

    let writes = pointer_write_count(&backend);
    let (status, body) = callback(&host, &original, "completed", &failed).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["finalState"], completion.state);
    assert_eq!(
        body["serverTime"],
        serde_json::json!(completion.accepted_at)
    );
    assert_eq!(
        pointer_write_count(&backend),
        writes,
        "an identical completion replay must not publish"
    );
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        selected.revision_ulid
    );

    // 3. Before the persisted deadline, neither a wake nor a claim dispatches attempt 2.
    clock.jump(29);
    let idle = manual_advance(&host).await;
    assert_eq!(idle.advanced, 0);
    assert_eq!(idle.next_deadline, Some(deadline));
    assert!(matches!(
        host.claim("right", "retry").await.unwrap(),
        ClaimReply::Empty
    ));
    assert_eq!(
        pointer_write_count(&backend),
        writes,
        "a not-yet-due wake or an empty claim must not publish"
    );

    // 4. Advance precisely to the persisted deadline. The wake's CAS takes effect,
    //    but the caller's readback of the selected pointer fails.
    clock.jump(1);
    assert_eq!((host.clock)(), deadline);
    let writes = pointer_write_count(&backend);
    backend.arm(Fault::ReadBack);
    let (status, body) = control_advance(&host).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_fault_consumed(&backend);
    assert_committed_since(&backend, writes);

    // 5. Cold reopen. Replaying the wake finds the committed dispatch and writes nothing.
    drop(host);
    let host = reopen();
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(
        fold.dispatch_outbox
            .values()
            .filter(|row| row.attempt == 2)
            .count(),
        1
    );
    let task = &fold.tasks[&task_key];
    assert_eq!(task.state, TaskState::Dispatched);
    assert_eq!(task.attempt, 2);
    let writes = pointer_write_count(&backend);
    let replay = manual_advance(&host).await;
    assert_eq!(replay.advanced, 0);
    assert_eq!(replay.observed_revision, selected.revision_ulid);
    assert_eq!(replay.next_deadline, None);
    assert!(!replay.immediate_work);
    assert_eq!(
        pointer_write_count(&backend),
        writes,
        "replaying a committed wake must not publish"
    );

    // 6. The claim obtains attempt 2, and its own replay keeps the same generation.
    let retry = grant(host.claim("right", "retry").await.unwrap());
    assert_eq!(retry.envelope.attempt, 2);
    assert_ne!(retry.envelope.attempt_id, original.envelope.attempt_id);
    assert!(retry.generation > original.generation);
    let writes = pointer_write_count(&backend);
    assert_eq!(
        grant(host.claim("right", "retry").await.unwrap()).generation,
        retry.generation
    );
    assert_eq!(pointer_write_count(&backend), writes);

    // 7. Replaying the old completion after attempt 2 is claimed changes nothing:
    //    same accepted reply, same revision, and the permit stays with attempt 2.
    let (before, _) = host.compactor.load_state().await.unwrap();
    let writes = pointer_write_count(&backend);
    let (status, body) = callback(&host, &original, "completed", &failed).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["finalState"], completion.state);
    assert_eq!(
        body["serverTime"],
        serde_json::json!(completion.accepted_at)
    );
    assert_eq!(pointer_write_count(&backend), writes);
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(selected.revision_ulid, before.revision_ulid);
    let authority = selected.worker_pull.unwrap();
    assert_eq!(authority.permits, [Some(retry.generation)]);
    assert_eq!(authority.receipts["first"].phase, Phase::Completed);
    assert_eq!(authority.receipts["first"].generation, original.generation);
    assert_eq!(authority.receipts["first"].completion, Some(completion));
    assert_eq!(authority.receipts["retry"].phase, Phase::Active);
    assert_eq!(authority.receipts["retry"].generation, retry.generation);
    assert_eq!(
        fold.dispatch_outbox
            .values()
            .filter(|row| row.attempt == 2)
            .count(),
        1
    );
    // The claim does not start the attempt: the task stays dispatched at attempt 2,
    // and the accepted plan identity is the one admitted at the start.
    let task = &fold.tasks[&task_key];
    assert_eq!(task.state, TaskState::Dispatched);
    assert_eq!(task.attempt, 2);
    assert_eq!(authority.accepted_runs["run"].sha256, hash);
}
