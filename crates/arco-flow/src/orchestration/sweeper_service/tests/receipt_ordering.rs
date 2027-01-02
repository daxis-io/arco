//! Completions that are published after an event with a higher ID.
//!
//! A server mints an event ID first and takes the compaction lock afterwards, so the order of
//! publication can differ from the order of the IDs. In a workspace whose manifest carries no
//! fold capability, a reload merges task and run rows by ID, while receipts are kept whatever
//! their order. A completion that is published late then loses its row and keeps its receipt.
//! Such a workspace does not converge while the completion receipt is kept. With tombstone
//! emission enabled, a receipt can be pruned after its 30-day retention.
//!
//! A capability prevents new losses. It does not repair old ones, and neither does the
//! consolidation of the deltas into a base snapshot.
//!
//! Tests named `known_fault_*` assert that outcome as it is today. A fix must turn them red,
//! and the comment beside each assertion says what it should become.
//!
//! Every report goes through the real callback handler and is appended, folded and reloaded by
//! the production code. Nothing sets an ID or a clock to get the order: the IDs of one process
//! only increase, and a test holds one report between the minting of its event and the lock.

use std::collections::BTreeSet;

use tokio::sync::Notify;

use super::*;
use crate::orchestration::callbacks::{HeartbeatRequest, HeartbeatResponse, handle_heartbeat};
use crate::orchestration::compactor::LEASE_EXPIRY_V1;
use crate::orchestration::flow_service::establish_fold_capability_barrier;
use crate::orchestration::fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;

mod retry_count;

const CAPABILITIES: [&str; 2] = [LEASE_EXPIRY_V1, DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1];

/// A publisher that holds its minted event until it may take the compaction lock.
struct WaitingLedger {
    publisher: LockedCompactingLedger,
    minted: Arc<Notify>,
    proceed: Arc<Notify>,
}

impl OrchestrationLedgerWriter for WaitingLedger {
    async fn write_event(&self, event: &OrchestrationEvent) -> Result<(), String> {
        self.write_events(vec![event.clone()]).await
    }

    async fn write_events(&self, events: Vec<OrchestrationEvent>) -> Result<(), String> {
        self.minted.notify_one();
        self.proceed.notified().await;
        self.publisher.write_events(events).await
    }
}

/// The selected projection beside the ledger.
struct Cut {
    capabilities: BTreeSet<String>,
    consolidated: bool,
    fold: FoldState,
    ledger: Vec<OrchestrationEvent>,
}

impl Cut {
    async fn load(state: &SweeperServiceState) -> Self {
        let (manifest, fold) = state.compactor.load_state().await.expect("load state");
        Self {
            capabilities: manifest.fold_capabilities,
            consolidated: manifest.base_snapshot.snapshot_id.is_some(),
            fold,
            ledger: read_ledger_events(&state.storage).await,
        }
    }

    fn task(&self, task_key: &str) -> TaskRow {
        task_row(&self.fold, task_key)
    }

    /// The run's state, and its completed and succeeded tasks.
    fn run(&self) -> (RunState, u32, u32) {
        let run = run_row(&self.fold);
        assert_eq!(run.tasks_total, 2);
        (run.state, run.tasks_completed, run.tasks_succeeded)
    }

    /// The only completion that a worker reported for the task.
    fn completion(&self, reported: &str) -> &OrchestrationEvent {
        self.only(|data| {
            matches!(data, OrchestrationEventData::TaskCompletionRecorded { task_key, .. }
                if task_key == reported)
        })
    }

    fn heartbeat(&self) -> &OrchestrationEvent {
        self.only(|data| matches!(data, OrchestrationEventData::TaskHeartbeat { .. }))
    }

    fn only(&self, wanted: impl Fn(&OrchestrationEventData) -> bool) -> &OrchestrationEvent {
        let mut found = self.ledger.iter().filter(|event| wanted(&event.data));
        let event = found.next().expect("the event is in the ledger");
        assert!(found.next().is_none(), "more than one such event");
        event
    }

    /// The sweeper's failures of silent tasks in the ledger, unconditional and checked.
    fn expiries(&self) -> usize {
        let expiries = self.ledger.iter().filter(|event| match &event.data {
            OrchestrationEventData::TaskFinished { worker_id, .. } => worker_id == "anti-entropy",
            OrchestrationEventData::TaskLeaseExpired { .. } => true,
            _ => false,
        });
        expiries.count()
    }

    fn assert_receipt(&self, event: &OrchestrationEvent) {
        let receipt = self.fold.idempotency_keys.get(&event.idempotency_key);
        let receipt = receipt.expect("the fold keeps the receipt");
        assert_eq!(receipt.event_id, event.event_id);
    }

    /// `extract` has reported success, and the reload shows it running at the heartbeat.
    fn assert_completion_lost(&self) {
        let (completion, heartbeat) = (self.completion(TASK_KEY), self.heartbeat());
        assert!(completion.event_id < heartbeat.event_id);
        self.assert_receipt(completion);
        let task = self.task(TASK_KEY);
        // Desired: SUCCEEDED, at the completion.
        assert_eq!(task.state, TaskState::Running);
        assert_eq!(task.row_version, heartbeat.event_id);
    }
}

/// Publishes a run of `extract` and `publish` and starts every root task.
async fn seed(publish_depends_on_extract: bool) -> SweeperServiceState {
    let state = test_state(memory_storage(), SweeperClock::system());
    append_and_compact(&state, vec![run_triggered()]).await;
    let mut plan = plan_created_for(&[TASK_KEY, PEER_TASK_KEY], 60);
    if let OrchestrationEventData::PlanCreated { tasks, .. } = &mut plan.data
        && publish_depends_on_extract
    {
        tasks[1].depends_on = vec![TASK_KEY.to_string()];
    }
    append_and_compact(&state, vec![plan]).await;
    start_ready_tasks(&state).await;
    state
}

async fn start_ready_tasks(state: &SweeperServiceState) {
    let attempts = dispatch_ready_attempts(state).await;
    assert!(!attempts.is_empty(), "no task was ready");
    let started = attempts
        .into_iter()
        .map(|(task_key, attempt, attempt_id)| {
            let data = OrchestrationEventData::TaskStarted {
                run_id: RUN_ID.to_string(),
                task_key,
                attempt,
                attempt_id,
                worker_id: "worker-1".to_string(),
            };
            OrchestrationEvent::new(TENANT, WORKSPACE, data)
        })
        .collect();
    append_and_compact(state, started).await;
}

/// Selects `capability` the way a deployment does.
async fn enable(state: &SweeperServiceState, capability: &str) {
    if capability == LEASE_EXPIRY_V1 {
        enable_lease_expiry(state).await;
    } else {
        let requested = BTreeSet::from([capability.to_string()]);
        establish_fold_capability_barrier(&state.storage, &state.compactor, None, &requested)
            .await
            .expect("establish the barrier");
    }
    let selected = Cut::load(state).await.capabilities;
    assert!(selected.contains(capability), "{selected:?}");
}

fn publisher(state: &SweeperServiceState) -> LockedCompactingLedger {
    LockedCompactingLedger {
        ledger: state.ledger.clone(),
    }
}

/// What a callback route holds after it loaded its state: the context and the lookup.
async fn callback<W: OrchestrationLedgerWriter>(
    state: &SweeperServiceState,
    ledger: W,
) -> (CallbackContext<W, AllowAllTokens>, FoldStateLookup) {
    let (_, fold) = state.compactor.load_state().await.expect("load state");
    let ctx = CallbackContext::new(
        Arc::new(ledger),
        Arc::new(AllowAllTokens),
        TENANT,
        WORKSPACE,
    );
    (ctx, FoldStateLookup { state: fold })
}

async fn report_success<W: OrchestrationLedgerWriter>(
    state: &SweeperServiceState,
    ledger: W,
    task_key: &str,
) -> CallbackResult<TaskCompletedResponse> {
    let (ctx, lookup) = callback(state, ledger).await;
    let task = task_row(&lookup.state, task_key);
    let request = TaskCompletedRequest {
        attempt: task.attempt,
        attempt_id: task.attempt_id.expect("attempt"),
        worker_id: "worker-1".to_string(),
        traceparent: None,
        outcome: WorkerOutcome::Succeeded,
        completed_at: None,
        output: None,
        error: None,
        metrics: None,
        cancelled_during_phase: None,
        partial_progress: None,
    };
    let task_id = callback_task_id(RUN_ID, task_key);
    Box::pin(handle_task_completed(
        &ctx, &task_id, "token", request, &lookup,
    ))
    .await
}

async fn complete(state: &SweeperServiceState, task_key: &str) {
    let answer = report_success(state, publisher(state), task_key).await;
    assert!(matches!(answer, CallbackResult::Ok(_)), "{answer:?}");
}

/// Sends a heartbeat of `extract`.
async fn heartbeat(state: &SweeperServiceState) {
    let (ctx, lookup) = callback(state, publisher(state)).await;
    let task = task_row(&lookup.state, TASK_KEY);
    let request = HeartbeatRequest {
        attempt: task.attempt,
        attempt_id: task.attempt_id.expect("attempt"),
        worker_id: "worker-1".to_string(),
        traceparent: None,
        heartbeat_at: None,
        progress_pct: None,
        message: None,
    };
    let task_id = callback_task_id(RUN_ID, TASK_KEY);
    let answer: CallbackResult<HeartbeatResponse> =
        Box::pin(handle_heartbeat(&ctx, &task_id, "token", request, &lookup)).await;
    assert!(matches!(answer, CallbackResult::Ok(_)), "{answer:?}");
}

/// Completes `extract`, and runs `overtaking` after the completion has its ID and before it
/// takes the compaction lock.
async fn complete_overtaken_by(state: &SweeperServiceState, overtaking: impl Future<Output = ()>) {
    let (minted, proceed) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let ledger = WaitingLedger {
        publisher: publisher(state),
        minted: minted.clone(),
        proceed: proceed.clone(),
    };
    let mut completion = Box::pin(report_success(state, ledger, TASK_KEY));
    tokio::select! {
        answer = &mut completion => panic!("answered before it was published: {answer:?}"),
        () = minted.notified() => {}
    }
    overtaking.await;
    proceed.notify_one();
    let answer = completion.await;
    assert!(matches!(answer, CallbackResult::Ok(_)), "{answer:?}");
}

/// Publishes unrelated runs until the deltas are consolidated into a base snapshot.
async fn consolidate(state: &SweeperServiceState) {
    let limit = state.compactor.load_state().await.expect("load state").0;
    for run in 0..=limit.l0_limits.max_count {
        if Cut::load(state).await.consolidated {
            return;
        }
        let unrelated = in_run(&format!("unrelated-{run}"), run_triggered());
        append_and_compact(state, vec![unrelated]).await;
    }
    assert!(Cut::load(state).await.consolidated, "no base snapshot");
}

/// Sweeps 100 s after the selected watermark and returns how many silent tasks it failed.
///
/// That is inside the five-minute lag guard. Every heartbeat and start is older than the
/// watermark, so its task is past the 60 s timeout and 30 s grace however slow the test is.
async fn sweep_after_silence(state: &SweeperServiceState) -> usize {
    let before = Cut::load(state).await.expiries();
    let (manifest, _) = state.compactor.load_state().await.expect("load state");
    let now = manifest.watermarks.last_processed_at + chrono::Duration::seconds(100);
    let (status, summary) = post_run_summary(at(state, now)).await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(summary["skipped_due_to_lag"], 0, "{summary}");
    Cut::load(state).await.expiries() - before
}

#[tokio::test]
async fn known_fault_legacy_reload_drops_a_completion_published_after_a_newer_heartbeat() {
    let state = seed(true).await;
    complete_overtaken_by(&state, heartbeat(&state)).await;

    let cut = Cut::load(&state).await;
    assert!(cut.capabilities.is_empty());
    cut.assert_completion_lost();
    // The other rows that the completion changed had lower versions and survive.
    assert_eq!(cut.task(PEER_TASK_KEY).state, TaskState::Ready);
    assert_eq!(cut.run(), (RunState::Running, 1, 1));

    // The run can finish around the task.
    start_ready_tasks(&state).await;
    complete(&state, PEER_TASK_KEY).await;
    let cut = Cut::load(&state).await;
    assert_eq!(cut.run(), (RunState::Succeeded, 2, 2));
    cut.assert_completion_lost();
}

#[tokio::test]
async fn known_fault_legacy_expiry_cannot_end_a_task_while_the_dropped_completion_has_a_receipt() {
    let state = seed(true).await;
    complete_overtaken_by(&state, heartbeat(&state)).await;

    for _ in 0..2 {
        // Desired: 0, because the task has SUCCEEDED.
        assert_eq!(sweep_after_silence(&state).await, 1);
        // The failure uses the idempotency key of the completion, so the fold ignores it.
        Cut::load(&state).await.assert_completion_lost();
    }
}

#[tokio::test]
async fn known_fault_a_capability_selected_after_the_loss_does_not_restore_the_completion() {
    for capability in CAPABILITIES {
        let state = seed(true).await;
        complete_overtaken_by(&state, heartbeat(&state)).await;
        Cut::load(&state).await.assert_completion_lost();

        enable(&state, capability).await;
        Cut::load(&state).await.assert_completion_lost();
        consolidate(&state).await;
        Cut::load(&state).await.assert_completion_lost();

        // Desired: 0, because the task has SUCCEEDED.
        assert_eq!(sweep_after_silence(&state).await, 1, "{capability}");
        let cut = Cut::load(&state).await;
        if capability == LEASE_EXPIRY_V1 {
            // A checked expiry has its own key and applies, so the finished work runs again.
            // Desired: SUCCEEDED.
            assert_eq!(cut.task(TASK_KEY).state, TaskState::RetryWait);
            cut.assert_receipt(cut.completion(TASK_KEY));
        } else {
            cut.assert_completion_lost();
        }
    }
}

#[tokio::test]
async fn known_fault_legacy_reload_drops_a_run_count_when_completions_publish_out_of_id_order() {
    let state = seed(false).await;
    complete_overtaken_by(&state, complete(&state, PEER_TASK_KEY)).await;
    // Both tasks are terminal, so a later sweep has nothing to repair.
    assert_eq!(sweep_after_silence(&state).await, 0);

    let cut = Cut::load(&state).await;
    assert!(cut.capabilities.is_empty());
    let (late, early) = (cut.completion(TASK_KEY), cut.completion(PEER_TASK_KEY));
    assert!(late.event_id < early.event_id);
    for (task_key, completion) in [(TASK_KEY, late), (PEER_TASK_KEY, early)] {
        cut.assert_receipt(completion);
        assert_eq!(cut.task(task_key).state, TaskState::Succeeded);
    }
    // Desired: (RunState::Succeeded, 2, 2), at the late completion.
    assert_eq!(cut.run(), (RunState::Running, 1, 1));
    assert_eq!(run_row(&cut.fold).row_version, early.event_id);
}

#[tokio::test]
async fn known_fault_a_capability_selected_after_the_loss_does_not_restore_the_run_count() {
    for capability in CAPABILITIES {
        let state = seed(false).await;
        complete_overtaken_by(&state, complete(&state, PEER_TASK_KEY)).await;
        enable(&state, capability).await;
        for consolidated in [false, true] {
            if consolidated {
                consolidate(&state).await;
            }
            assert_eq!(sweep_after_silence(&state).await, 0);
            let cut = Cut::load(&state).await;
            assert_eq!(cut.consolidated, consolidated);
            for task_key in [TASK_KEY, PEER_TASK_KEY] {
                assert_eq!(cut.task(task_key).state, TaskState::Succeeded);
            }
            // Desired: (RunState::Succeeded, 2, 2).
            assert_eq!(cut.run(), (RunState::Running, 1, 1), "{capability}");
        }
    }
}

#[tokio::test]
async fn completions_published_in_id_order_apply_without_a_capability() {
    let state = seed(false).await;
    heartbeat(&state).await;
    complete(&state, TASK_KEY).await;
    complete(&state, PEER_TASK_KEY).await;

    let cut = Cut::load(&state).await;
    assert!(cut.capabilities.is_empty());
    let completion = cut.completion(TASK_KEY);
    assert!(completion.event_id > cut.heartbeat().event_id);
    assert_eq!(cut.task(TASK_KEY).state, TaskState::Succeeded);
    assert_eq!(cut.task(TASK_KEY).row_version, completion.event_id);
    assert_eq!(cut.run(), (RunState::Succeeded, 2, 2));
}

/// The sweep of the known fault does end a task that never reported.
#[tokio::test]
async fn legacy_expiry_ends_a_silent_task_without_a_completion() {
    let state = seed(true).await;
    heartbeat(&state).await;
    assert_eq!(sweep_after_silence(&state).await, 1);
    let cut = Cut::load(&state).await;
    assert_eq!(cut.task(TASK_KEY).state, TaskState::RetryWait);
}

#[tokio::test]
async fn a_capability_prevents_the_loss_of_a_completion_published_after_a_newer_heartbeat() {
    for capability in CAPABILITIES {
        // The capability is selected before the run's work, or only just before the completion.
        for selected_first in [true, false] {
            let state = seed(true).await;
            if selected_first {
                enable(&state, capability).await;
            }
            complete_overtaken_by(&state, async {
                heartbeat(&state).await;
                if !selected_first {
                    enable(&state, capability).await;
                }
            })
            .await;

            let cut = Cut::load(&state).await;
            let completion = cut.completion(TASK_KEY);
            assert!(completion.event_id < cut.heartbeat().event_id);
            cut.assert_receipt(completion);
            let task = cut.task(TASK_KEY);
            assert_eq!(task.state, TaskState::Succeeded, "{capability}");
            assert_eq!(task.row_version, completion.event_id);
            assert_eq!(cut.task(PEER_TASK_KEY).state, TaskState::Ready);
            assert_eq!(cut.run(), (RunState::Running, 1, 1));
            assert_eq!(sweep_after_silence(&state).await, 0);
        }
    }
}

#[tokio::test]
async fn a_capability_prevents_the_loss_of_a_run_count() {
    for capability in CAPABILITIES {
        let state = seed(false).await;
        enable(&state, capability).await;
        complete_overtaken_by(&state, complete(&state, PEER_TASK_KEY)).await;

        let cut = Cut::load(&state).await;
        let (late, early) = (cut.completion(TASK_KEY), cut.completion(PEER_TASK_KEY));
        assert!(late.event_id < early.event_id);
        assert_eq!(cut.run(), (RunState::Succeeded, 2, 2), "{capability}");
    }
}
