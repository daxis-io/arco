//! Tasks that their run counts twice.
//!
//! A completion can lose its task row while the run keeps its count (see the parent module).
//! Once `lease_expiry.v1` is selected, a checked expiry ends the silent attempt, and the task is
//! retried. The success of the retry is counted again. The run row then says that every task
//! is complete while another task is not.
//!
//! The loss has to happen before a fold capability is selected. Whether the deltas that carry
//! it were consolidated into a base snapshot makes no difference, and the test runs both ways.
//! The controls retry a task without an earlier loss.
//!
//! A cancellation can be counted twice in the same way, without a checked expiry. It needs a
//! cancellation with an older ID than the dispatch of a task, published after that dispatch. The
//! dispatch then hides the cancelled row, and the sweeper asks for the cancellation again.
//!
//! The cancel endpoint of a run does not give that order by itself, because it takes the
//! compaction lock before it mints the ID. A control-plane transaction accepts a cancellation
//! with the ID that its caller chose, within a time window, and takes the lock afterwards. The
//! test appends such an event directly. It does not go through the transaction route.

use chrono::{DateTime, Duration};

use super::*;
use crate::orchestration::callbacks::{
    ErrorCategory, TaskError, TaskStartedRequest, handle_task_started,
};

/// What a worker reports about a task of which the run has not seen the end.
#[derive(Debug, Clone, Copy)]
enum LastReport {
    Succeeded,
    /// A failure that must not be retried.
    Failed,
}

/// How the first attempt of a control ends.
#[derive(Debug, Clone, Copy)]
enum FirstAttempt {
    /// The worker reports a failure that may be retried.
    Failed,
    /// The worker reports nothing, and a sweep expires the attempt.
    Silent,
}

/// When the success of attempt 1 is published, relative to attempt 2.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Second {
    /// Attempt 1 has failed. Attempt 2 is not admitted.
    Waiting,
    Dispatched,
    Running,
    Succeeded,
}

async fn report_failure(state: &SweeperServiceState, task_key: &str, retryable: bool) {
    let (ctx, lookup) = callback(state, publisher(state)).await;
    let task = task_row(&lookup.state, task_key);
    let request = TaskCompletedRequest {
        attempt: task.attempt,
        attempt_id: task.attempt_id.expect("attempt"),
        worker_id: "worker-1".to_string(),
        traceparent: None,
        outcome: WorkerOutcome::Failed,
        completed_at: None,
        output: None,
        error: Some(TaskError {
            category: ErrorCategory::UserCode,
            message: "failed".to_string(),
            stack_trace: None,
            retryable: Some(retryable),
        }),
        metrics: None,
        cancelled_during_phase: None,
        partial_progress: None,
    };
    let task_id = callback_task_id(RUN_ID, task_key);
    let answer = Box::pin(handle_task_completed(
        &ctx, &task_id, "token", request, &lookup,
    ))
    .await;
    assert!(matches!(answer, CallbackResult::Ok(_)), "{answer:?}");
}

/// The time of the last publication that the selected manifest covers.
async fn watermark(state: &SweeperServiceState) -> DateTime<Utc> {
    let (manifest, _) = state.compactor.load_state().await.expect("load state");
    manifest.watermarks.last_processed_at
}

/// Sweeps when attempt 1 of `extract` is silent, checks that this fails it, and returns the
/// time of the sweep. The margins are those of `sweep_after_silence`.
async fn expire_first_attempt(state: &SweeperServiceState) -> DateTime<Utc> {
    let before = Cut::load(state).await.expiries();
    let now = watermark(state).await + Duration::seconds(100);
    let (status, summary) = post_run_summary(at(state, now)).await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(summary["skipped_due_to_lag"], 0, "{summary}");
    assert_eq!(Cut::load(state).await.expiries(), before + 1);
    now
}

/// Sweeps when the retry of `extract` is due, and checks that this dispatches attempt 2. The
/// sweep is later than `previous`, so that the time of the sweeps never goes back.
async fn dispatch_second_attempt(state: &SweeperServiceState, previous: DateTime<Utc>) {
    let waiting = Cut::load(state).await.task(TASK_KEY);
    assert_eq!((waiting.state, waiting.attempt), (TaskState::RetryWait, 1));
    let deadline = waiting.retry_not_before.expect("retry deadline");
    let due = deadline.max(previous) + Duration::seconds(1);
    let (status, summary) = post_run_summary(at(state, due)).await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    let dispatched = Cut::load(state).await.task(TASK_KEY);
    assert_eq!(
        (dispatched.state, dispatched.attempt),
        (TaskState::Dispatched, 2)
    );
    assert_ne!(dispatched.attempt_id, waiting.attempt_id);
}

/// Starts the dispatched attempt of `extract` through the callback route.
async fn start_second_attempt(state: &SweeperServiceState) {
    let (ctx, lookup) = callback(state, publisher(state)).await;
    let task = task_row(&lookup.state, TASK_KEY);
    let request = TaskStartedRequest {
        attempt: task.attempt,
        attempt_id: task.attempt_id.expect("attempt"),
        worker_id: "worker-1".to_string(),
        traceparent: None,
        started_at: None,
    };
    let task_id = callback_task_id(RUN_ID, TASK_KEY);
    let answer = Box::pin(handle_task_started(
        &ctx, &task_id, "token", request, &lookup,
    ))
    .await;
    assert!(matches!(answer, CallbackResult::Ok(_)), "{answer:?}");
    let started = Cut::load(state).await.task(TASK_KEY);
    assert_eq!((started.state, started.attempt), (TaskState::Running, 2));
}

impl Cut {
    /// The only dispatch of `extract`.
    fn dispatch(&self) -> &OrchestrationEvent {
        self.only(|data| {
            matches!(data, OrchestrationEventData::DispatchRequested { task_key, .. }
                if task_key == TASK_KEY)
        })
    }
}

fn assert_second_attempt_succeeded(cut: &Cut) {
    let task = cut.task(TASK_KEY);
    assert_eq!((task.state, task.attempt), (TaskState::Succeeded, 2));
}

/// Brings `extract`, whose success was counted and then lost, to the end of attempt 2.
async fn retry_a_counted_task(consolidated: bool) -> SweeperServiceState {
    // Attempt 1 succeeds. Its row is lost, and its count and its released dependent stay.
    let state = seed(true).await;
    complete_overtaken_by(&state, heartbeat(&state)).await;
    let cut = Cut::load(&state).await;
    assert!(cut.capabilities.is_empty());
    cut.assert_completion_lost();
    assert_eq!(cut.run(), (RunState::Running, 1, 1));
    assert_eq!(cut.task(PEER_TASK_KEY).state, TaskState::Ready);

    // The capability and the base snapshot both keep what is already wrong.
    enable(&state, LEASE_EXPIRY_V1).await;
    if consolidated {
        consolidate(&state).await;
    }
    let cut = Cut::load(&state).await;
    assert_eq!(cut.consolidated, consolidated);
    cut.assert_completion_lost();
    assert_eq!(cut.run(), (RunState::Running, 1, 1));

    // The checked expiry applies and leaves the count alone.
    let expired_at = expire_first_attempt(&state).await;
    assert_eq!(Cut::load(&state).await.run(), (RunState::Running, 1, 1));
    dispatch_second_attempt(&state, expired_at).await;
    start_second_attempt(&state).await;
    let cut = Cut::load(&state).await;
    assert_eq!(cut.run(), (RunState::Running, 1, 1));
    assert_eq!(cut.task(PEER_TASK_KEY).state, TaskState::Ready);

    complete(&state, TASK_KEY).await;
    state
}

#[tokio::test]
async fn known_fault_a_retry_of_a_counted_task_ends_the_run_before_its_last_task() {
    for consolidated in [false, true] {
        let state = retry_a_counted_task(consolidated).await;
        let cut = Cut::load(&state).await;
        assert_second_attempt_succeeded(&cut);
        // The dependent has not even been dispatched.
        let dependent = cut.task(PEER_TASK_KEY);
        assert_eq!((dependent.state, dependent.attempt), (TaskState::Ready, 0));
        assert!(!cut.ledger.iter().any(|event| {
            matches!(&event.data, OrchestrationEventData::DispatchRequested { task_key, .. }
                if task_key == PEER_TASK_KEY)
        }));
        // Desired: (RunState::Running, 1, 1).
        assert_eq!(cut.run(), (RunState::Succeeded, 2, 2));
        assert!(run_row(&cut.fold).completed_at.is_some());
    }
}

#[tokio::test]
async fn known_fault_the_last_task_of_a_run_that_ended_early_is_counted_above_the_total() {
    for last in [LastReport::Succeeded, LastReport::Failed] {
        let state = retry_a_counted_task(false).await;
        let ended = run_row(&Cut::load(&state).await.fold).completed_at;

        // The dependent is still dispatched, and its report is accepted and counted.
        start_ready_tasks(&state).await;
        let (task_state, succeeded, failed) = match last {
            LastReport::Succeeded => {
                complete(&state, PEER_TASK_KEY).await;
                (TaskState::Succeeded, 3, 0)
            }
            LastReport::Failed => {
                report_failure(&state, PEER_TASK_KEY, false).await;
                (TaskState::Failed, 2, 1)
            }
        };
        let cut = Cut::load(&state).await;
        assert_eq!(cut.task(PEER_TASK_KEY).state, task_state);
        // Desired: two completed tasks, and a FAILED run if the dependent failed.
        assert_eq!(cut.run(), (RunState::Succeeded, 3, succeeded), "{last:?}");
        let run = run_row(&cut.fold);
        assert_eq!(run.tasks_failed, failed, "{last:?}");
        assert_eq!(run.completed_at, ended, "{last:?}");
    }
}

#[tokio::test]
async fn a_retried_task_without_an_earlier_loss_is_counted_once() {
    for first in [FirstAttempt::Failed, FirstAttempt::Silent] {
        let state = seed(true).await;
        enable(&state, LEASE_EXPIRY_V1).await;
        let ended_at = match first {
            FirstAttempt::Failed => {
                report_failure(&state, TASK_KEY, true).await;
                watermark(&state).await
            }
            FirstAttempt::Silent => expire_first_attempt(&state).await,
        };
        let cut = Cut::load(&state).await;
        assert_eq!(cut.run(), (RunState::Running, 0, 0), "{first:?}");
        assert_eq!(cut.task(PEER_TASK_KEY).state, TaskState::Blocked);

        dispatch_second_attempt(&state, ended_at).await;
        start_second_attempt(&state).await;
        complete(&state, TASK_KEY).await;
        let cut = Cut::load(&state).await;
        assert_second_attempt_succeeded(&cut);
        assert_eq!(cut.run(), (RunState::Running, 1, 1), "{first:?}");
        assert_eq!(cut.task(PEER_TASK_KEY).state, TaskState::Ready);

        start_ready_tasks(&state).await;
        complete(&state, PEER_TASK_KEY).await;
        let cut = Cut::load(&state).await;
        assert_eq!(cut.run(), (RunState::Succeeded, 2, 2), "{first:?}");
    }
}

/// Attempt 1 succeeds, but a sweep fails it before the success is published. Wherever attempt 2
/// then stands, the late success is not applied, and the task is counted once.
#[tokio::test]
async fn a_late_success_of_an_expired_attempt_is_not_counted() {
    for capability in [None, Some(CAPABILITIES[0]), Some(CAPABILITIES[1])] {
        for second in [
            Second::Waiting,
            Second::Dispatched,
            Second::Running,
            Second::Succeeded,
        ] {
            let case = format!("{capability:?} {second:?}");
            let state = seed(true).await;
            if let Some(capability) = capability {
                enable(&state, capability).await;
            }
            // The lookup of these tests does not read receipts, so the answer to the late
            // report says nothing. The ledger and the selected state do.
            let first_attempt = Cut::load(&state).await.task(TASK_KEY).attempt_id;
            let mut expired_at = None;
            complete_overtaken_by(&state, async {
                let now = expire_first_attempt(&state).await;
                expired_at = Some(now);
                if second >= Second::Dispatched {
                    dispatch_second_attempt(&state, now).await;
                }
                if second >= Second::Running {
                    start_second_attempt(&state).await;
                }
                if second >= Second::Succeeded {
                    complete(&state, TASK_KEY).await;
                }
            })
            .await;

            let late = Cut::load(&state).await;
            let counted = u32::from(second == Second::Succeeded);
            assert_eq!(late.run(), (RunState::Running, counted, counted), "{case}");
            let (expected, attempt) = match second {
                Second::Waiting => (TaskState::RetryWait, 1),
                Second::Dispatched => (TaskState::Dispatched, 2),
                Second::Running => (TaskState::Running, 2),
                Second::Succeeded => (TaskState::Succeeded, 2),
            };
            let task = late.task(TASK_KEY);
            assert_eq!((task.state, task.attempt), (expected, attempt), "{case}");
            // The late report was not dropped: the ledger has the success of attempt 1, with an
            // ID from before the row that stands.
            let success = late.only(|data| {
                matches!(data, OrchestrationEventData::TaskCompletionRecorded {
                    task_key, attempt: 1, attempt_id, outcome: TaskOutcome::Succeeded, ..
                } if task_key == TASK_KEY && Some(attempt_id) == first_attempt.as_ref())
            });
            assert!(success.event_id < task.row_version, "{case}");

            if second < Second::Dispatched {
                dispatch_second_attempt(&state, expired_at.expect("expired")).await;
            }
            if second < Second::Running {
                start_second_attempt(&state).await;
            }
            if second < Second::Succeeded {
                complete(&state, TASK_KEY).await;
            }
            let cut = Cut::load(&state).await;
            assert_second_attempt_succeeded(&cut);
            assert_eq!(cut.run(), (RunState::Running, 1, 1), "{case}");
            assert_eq!(cut.task(PEER_TASK_KEY).state, TaskState::Ready, "{case}");
        }
    }
}

/// Cancels a run with an event whose ID is minted before its tasks are dispatched and that is
/// published after that, while one of the two tasks is running. Returns the state before and
/// after the next sweep.
async fn cancel_overtaken_by_dispatch(capability: Option<&str>) -> (Cut, Cut) {
    let state = test_state(memory_storage(), SweeperClock::system());
    if let Some(capability) = capability {
        enable(&state, capability).await;
    }
    append_and_compact(&state, vec![run_triggered()]).await;
    // An hour, so that the running task is not silent at the sweep however slow the test is.
    let plan = plan_created_for(&[TASK_KEY, PEER_TASK_KEY], 3600);
    append_and_compact(&state, vec![plan]).await;

    let cancel = OrchestrationEventData::RunCancelRequested {
        run_id: RUN_ID.to_string(),
        requested_by: "tester".to_string(),
        reason: None,
    };
    let cancel = OrchestrationEvent::new(TENANT, WORKSPACE, cancel);
    let attempts = dispatch_ready_attempts(&state).await;
    let (task_key, attempt, attempt_id) = attempts
        .into_iter()
        .find(|(task_key, ..)| task_key == PEER_TASK_KEY)
        .expect("dispatched");
    let started = OrchestrationEventData::TaskStarted {
        run_id: RUN_ID.to_string(),
        task_key,
        attempt,
        attempt_id,
        worker_id: "worker-1".to_string(),
    };
    let started = OrchestrationEvent::new(TENANT, WORKSPACE, started);
    append_and_compact(&state, vec![started]).await;
    append_and_compact(&state, vec![cancel.clone()]).await;
    let cancelled = Cut::load(&state).await;
    cancelled.assert_receipt(&cancel);

    // The cancellation is older by its ID and was published later.
    assert!(cancel.event_id < cancelled.dispatch().event_id);

    let now = watermark(&state).await + Duration::seconds(1);
    let (status, summary) = post_run_summary(at(&state, now)).await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    let swept = Cut::load(&state).await;
    for cut in [&cancelled, &swept] {
        assert_eq!(cut.task(PEER_TASK_KEY).state, TaskState::Running);
    }
    assert_eq!(swept.task(TASK_KEY).state, TaskState::Cancelled);
    (cancelled, swept)
}

#[tokio::test]
async fn known_fault_a_cancelled_task_behind_a_newer_dispatch_is_counted_twice() {
    // With a capability the cancelled row survives, and the sweep has nothing to add.
    let capability = Some(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1);
    let (cancelled, swept) = cancel_overtaken_by_dispatch(capability).await;
    for cut in [&cancelled, &swept] {
        assert_eq!(cut.task(TASK_KEY).state, TaskState::Cancelled);
        assert_eq!(cut.run(), (RunState::Running, 1, 0));
        assert_eq!(run_row(&cut.fold).tasks_cancelled, 1);
    }

    let (cancelled, swept) = cancel_overtaken_by_dispatch(None).await;
    assert!(cancelled.capabilities.is_empty());
    assert_eq!(cancelled.run(), (RunState::Running, 1, 0));
    assert_eq!(run_row(&cancelled.fold).tasks_cancelled, 1);
    // Desired: (RunState::Running, 1, 0) with one cancelled task, because the other still runs.
    assert_eq!(swept.run(), (RunState::Cancelled, 2, 0));
    assert_eq!(run_row(&swept.fold).tasks_cancelled, 2);
    // The cause: the row of the dispatch stands. Desired: TaskState::Cancelled.
    let task = cancelled.task(TASK_KEY);
    assert_eq!(task.state, TaskState::Dispatched);
    assert_eq!(task.row_version, cancelled.dispatch().event_id);
}
