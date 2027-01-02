//! A completion that is durable in the ledger but was never selected by a publication.
//!
//! A later, independent publication closes the append epoch and the workspace looks current
//! again. The next sweep then fails the finished task. Tests named `known_fault_*` assert that
//! outcome as it is today. A fix must turn them red, and the comment beside each assertion
//! says what it should become. The dead-worker tests run the same schedule without a
//! completion and must keep passing.
//!
//! Times are seconds of the schedule in ADR-046. The compactor stamps a watermark with the
//! real clock, so second 310, where the recovery publishes, is the real time at which a test
//! starts. Everything earlier has explicit event IDs and timestamps, and the fixture ages the
//! one stored watermark to match. Sweeps run at a pinned clock. On a slow machine the recovery
//! is stamped later than 310, and the last sweep then moves with it.

use std::ops::Range;

use arco_core::lock::WorkspaceAppend;
use arco_core::storage::{ObjectMeta, WriteResult};
use bytes::Bytes;
use serde_json::{Value, json};

use super::unused_evidence::backfill_created;
use super::*;
use crate::orchestration::controllers::{BackfillController, PartitionResolver};
use crate::orchestration::flow_service::{
    append_events_at_epoch, fence_earlier_publishers, load_backfill_cut,
};
use crate::orchestration_manifest_pointer_path;

/// The first sweep. The watermark is older than the five-minute lag guard.
const RECOVERY: i64 = 310;
/// The last sweep, unless the recovery is stamped late. A task started at 0 is past its 300 s
/// timeout and 30 s grace.
const EXPIRY: i64 = 340;

#[derive(Debug, Clone, Copy)]
enum Schedule {
    /// A sweep admits a due retry. The completion is lost before the sweep takes the lock.
    IdleRetry,
    /// The planner closes the lost epoch with an empty repair, then publishes a chunk.
    Backfill,
    /// A start minted at 0 is published after a retry refreshed the watermark. The
    /// completion is lost, and an empty fence makes the lock sequence exact.
    DelayedStart,
}

const SCHEDULES: [Schedule; 3] = [
    Schedule::IdleRetry,
    Schedule::Backfill,
    Schedule::DelayedStart,
];

/// How the worker's only report ends. Every case takes the lock exactly once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Worker {
    /// The completion object is written, but the pointer write fails.
    Finished,
    /// The worker reports nothing. Another writer takes the lock and appends nothing.
    Dead,
    /// The completion is selected, but the pointer write reports an error.
    ResponseLost,
    /// The write of the completion object itself fails.
    WriteFailed,
}

#[derive(Debug, Clone, Copy)]
enum Fault {
    LedgerWrite,
    PointerWrite,
    PointerResponse,
}

/// Fails the next write that the armed fault names.
struct FaultyBackend {
    objects: Arc<MemoryBackend>,
    armed: Mutex<Option<Fault>>,
}

#[async_trait::async_trait]
impl StorageBackend for FaultyBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.objects.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.objects.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.objects.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let fault = self
            .armed
            .lock()
            .expect("armed fault")
            .take_if(|fault| match fault {
                Fault::LedgerWrite => path.contains(FlowPaths::ORCHESTRATION_LEDGER_PREFIX),
                Fault::PointerWrite | Fault::PointerResponse => {
                    path.ends_with(orchestration_manifest_pointer_path())
                }
            });
        if matches!(fault, Some(Fault::LedgerWrite | Fault::PointerWrite)) {
            return Err(arco_core::Error::storage("injected: nothing was written"));
        }
        let result = self.objects.put(path, data, precondition).await?;
        if fault.is_some() {
            return Err(arco_core::Error::storage("injected: the response was lost"));
        }
        Ok(result)
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.objects.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.objects.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.objects.head(path).await
    }

    async fn signed_url(
        &self,
        path: &str,
        expiry: std::time::Duration,
    ) -> arco_core::Result<String> {
        self.objects.signed_url(path, expiry).await
    }
}

/// The backfill here names its partitions, so nothing asks for a range.
#[derive(Debug)]
struct NoRanges;

impl PartitionResolver for NoRanges {
    fn count_range(&self, _asset_key: &str, _start: &str, _end: &str) -> u32 {
        0
    }

    fn list_range_chunk(
        &self,
        _asset_key: &str,
        _start: &str,
        _end: &str,
        _offset: u32,
        _limit: u32,
    ) -> Vec<String> {
        Vec::new()
    }
}

fn dispatched(run_id: &str) -> OrchestrationEventData {
    let dispatch_id = DispatchOutboxRow::dispatch_id(run_id, TASK_KEY, 1);
    OrchestrationEventData::DispatchRequested {
        run_id: run_id.to_string(),
        task_key: TASK_KEY.to_string(),
        attempt: 1,
        attempt_id: first_attempt_id(run_id),
        worker_queue: "default-queue".to_string(),
        dispatch_id,
    }
}

fn first_attempt_id(run_id: &str) -> String {
    deterministic_attempt_id(&DispatchOutboxRow::dispatch_id(run_id, TASK_KEY, 1))
}

/// The selected state beside the lock sequence and the ledger.
struct Cut {
    revision: String,
    epoch: u64,
    sequence: u64,
    /// The workspace's entry in the lock record.
    evidence: Option<WorkspaceAppend>,
    /// The committed event ID and when it was processed.
    watermark: (Option<String>, chrono::DateTime<Utc>),
    fold: FoldState,
    /// For each completion object of the task, whether the fold holds its receipt.
    completions: Vec<bool>,
    /// The attempts of the task that were ever dispatched.
    dispatches: Vec<u32>,
    /// The sweeper's failures of the task in the ledger.
    expiries: usize,
}

impl Cut {
    fn task(&self) -> TaskRow {
        task_row(&self.fold, TASK_KEY)
    }

    fn dependent(&self) -> TaskState {
        task_row(&self.fold, PEER_TASK_KEY).state
    }
}

struct World {
    zero: chrono::DateTime<Utc>,
    final_attempt: bool,
    checked: bool,
    /// The sweeper's storage, which can hold a sweep at a lock read.
    sweeps: Arc<ListDeniedBackend>,
    sweeper: SweeperServiceState,
    /// The same objects as every other writer reaches them, with injected faults.
    faults: Arc<FaultyBackend>,
    worker: SweeperServiceState,
}

impl World {
    /// Task `extract` of one run, with a dependent, beside a due retry or a backfill. The
    /// last publication is at 1.
    async fn new(schedule: Schedule, final_attempt: bool, checked: bool) -> Self {
        let sweeps = Arc::new(ListDeniedBackend::default());
        let faults = Arc::new(FaultyBackend {
            objects: sweeps.full_access(),
            armed: Mutex::new(None),
        });
        let sweeper = ScopedStorage::new(sweeps.clone(), TENANT, WORKSPACE).expect("storage");
        let worker = ScopedStorage::new(faults.clone(), TENANT, WORKSPACE).expect("storage");
        let provisioned = MicroCompactor::provision_workspace(&worker).await;
        provisioned.expect("provision");
        // Whole milliseconds, like the event IDs and the stored rows.
        let present = chrono::DateTime::from_timestamp_millis(Utc::now().timestamp_millis());
        let world = Self {
            zero: present.expect("present") - chrono::Duration::seconds(RECOVERY),
            final_attempt,
            checked,
            sweeps,
            sweeper: test_state(sweeper, SweeperClock::system()),
            faults,
            worker: test_state(worker, SweeperClock::system()),
        };

        let mut plan = plan_created_for(&[TASK_KEY, PEER_TASK_KEY], 300).data;
        if let OrchestrationEventData::PlanCreated { tasks, .. } = &mut plan {
            tasks[0].max_attempts = if final_attempt { 1 } else { 3 };
            tasks[1].depends_on = vec![TASK_KEY.to_string()];
        }
        let has_retry = !matches!(schedule, Schedule::Backfill);
        let in_retrying = |event| in_run(RETRYING_RUN_ID, event).data;
        if has_retry {
            world.publish(-20, in_retrying(run_triggered())).await;
            world.publish(-19, in_retrying(plan_created(300))).await;
            world.publish(-18, dispatched(RETRYING_RUN_ID)).await;
        }
        world.publish(-9, run_triggered().data).await;
        world.publish(-8, plan).await;
        world.publish(-5, dispatched(RUN_ID)).await;
        if !matches!(schedule, Schedule::DelayedStart) {
            world.publish(0, Self::started()).await;
        }
        if has_retry {
            // The retry of this failure is due from 31.
            let mut failed = completed(TASK_KEY, 1, first_attempt_id(RETRYING_RUN_ID));
            if let OrchestrationEventData::TaskFinished { outcome, .. } = &mut failed.data {
                *outcome = TaskOutcome::Failed;
            }
            world.publish(1, in_retrying(failed)).await;
        } else {
            world.publish(1, backfill_created().data).await;
        }
        if checked {
            enable_lease_expiry(&world.worker).await;
        }
        world.age_watermark().await;

        let cut = world.cut().await;
        assert_eq!(cut.epoch, cut.sequence, "the seeded workspace is current");
        assert_eq!(cut.watermark.1, world.at(1));
        assert_eq!(cut.dependent(), TaskState::Blocked);
        world
    }

    fn at(&self, second: i64) -> chrono::DateTime<Utc> {
        self.zero + chrono::Duration::seconds(second)
    }

    /// An event minted at `second`. Each second names one event.
    fn event(&self, second: i64, data: OrchestrationEventData) -> OrchestrationEvent {
        let at = self.at(second);
        let millis = u64::try_from(at.timestamp_millis()).expect("after 1970");
        let id = Ulid::from_parts(millis, 0).to_string();
        let mut event = OrchestrationEvent::new_with_event_id(TENANT, WORKSPACE, data, id);
        event.timestamp = at;
        event
    }

    async fn publish(&self, second: i64, data: OrchestrationEventData) {
        append_and_compact(&self.worker, vec![self.event(second, data)]).await;
    }

    fn started() -> OrchestrationEventData {
        OrchestrationEventData::TaskStarted {
            run_id: RUN_ID.to_string(),
            task_key: TASK_KEY.to_string(),
            attempt: 1,
            attempt_id: first_attempt_id(RUN_ID),
            worker_id: "worker-1".to_string(),
        }
    }

    /// Gives the selected manifest the watermark time of a publication at 1.
    async fn age_watermark(&self) {
        let storage = &self.worker.storage;
        let pointer = storage.get_raw(orchestration_manifest_pointer_path()).await;
        let pointer: Value = serde_json::from_slice(&pointer.expect("pointer")).expect("pointer");
        let path = pointer["manifest_path"].as_str().expect("manifest path");
        let manifest = storage.get_raw(path).await.expect("manifest");
        let mut manifest: Value = serde_json::from_slice(&manifest).expect("manifest");
        manifest["watermarks"]["last_processed_at"] = json!(self.at(1));
        let manifest = serde_json::to_vec(&manifest).expect("manifest").into();
        let stored = storage
            .put_raw(path, manifest, WritePrecondition::None)
            .await;
        stored.expect("store the aged manifest");
    }

    async fn cut(&self) -> Cut {
        let storage = &self.worker.storage;
        let (manifest, fold) = self.worker.compactor.load_state().await.expect("state");
        let lock_path = orchestration_compaction_lock_path();
        let lock = DistributedLock::new(storage.backend().clone(), lock_path)
            .with_workspace_appends(TENANT, WORKSPACE);
        let record = lock.read_lock_info().await.expect("read").expect("record");
        let evidence = lock.read_workspace_append().await.expect("read the entry");
        assert!(record.is_expired(), "the lock must be free");
        let (mut completions, mut dispatches, mut expiries) = (Vec::new(), Vec::new(), 0);
        for event in read_ledger_events(storage).await {
            if event.data.run_id() != Some(RUN_ID) {
                continue;
            }
            match &event.data {
                OrchestrationEventData::TaskCompletionRecorded { .. } => {
                    let receipt = fold.idempotency_keys.get(&event.idempotency_key);
                    completions.push(receipt.is_some_and(|row| row.event_id == event.event_id));
                }
                OrchestrationEventData::DispatchRequested { attempt, .. } => {
                    dispatches.push(*attempt);
                }
                OrchestrationEventData::TaskLeaseExpired { .. } => expiries += 1,
                OrchestrationEventData::TaskFinished { worker_id, .. }
                    if worker_id == "anti-entropy" =>
                {
                    expiries += 1;
                }
                _ => {}
            }
        }
        Cut {
            revision: manifest.revision_ulid,
            epoch: manifest.epoch,
            sequence: record.sequence_number,
            evidence,
            watermark: (
                manifest.watermarks.last_committed_event_id,
                manifest.watermarks.last_processed_at,
            ),
            fold,
            completions,
            dispatches,
            expiries,
        }
    }

    async fn sweep(&self, now: chrono::DateTime<Utc>) -> Value {
        let (status, summary) = post_run_summary(at(&self.sweeper, now)).await;
        assert_eq!(status, StatusCode::OK, "{summary}");
        summary
    }

    /// When the last sweep runs: as scheduled, or as long after the last stamped publication
    /// as the schedule intends, whichever is later.
    fn expiry_time(&self, cut: &Cut) -> chrono::DateTime<Utc> {
        let interval = chrono::Duration::seconds(EXPIRY - RECOVERY);
        self.at(EXPIRY).max(cut.watermark.1 + interval)
    }

    async fn sweep_at_expiry(&self) -> Value {
        let now = self.expiry_time(&self.cut().await);
        self.sweep(now).await
    }

    /// Checks that only the task's silence can matter at `now`: the watermark is older than
    /// `now` and inside the lag guard, and the task is past its timeout and grace.
    fn assert_recent_watermark(&self, cut: &Cut, now: chrono::DateTime<Utc>) {
        let lag = now - cut.watermark.1;
        let guard = chrono::Duration::minutes(5);
        assert!(lag > chrono::Duration::zero() && lag < guard, "lag {lag}");
        assert!(now - self.at(0) > chrono::Duration::seconds(330));
    }

    async fn call_back(&self) -> CallbackResult<TaskCompletedResponse> {
        let attempt_id = first_attempt_id(RUN_ID);
        let outcome = WorkerOutcome::Succeeded;
        complete_attempt_through_callback(&self.worker, 1, &attempt_id, outcome).await
    }

    /// Ends the worker's report through the real callback route and the real publication.
    async fn report(&self, worker: Worker) -> Cut {
        let before = self.cut().await;
        assert_eq!(before.task().state, TaskState::Running);
        let fault = match worker {
            Worker::Finished => Some(Fault::PointerWrite),
            Worker::ResponseLost => Some(Fault::PointerResponse),
            Worker::WriteFailed => Some(Fault::LedgerWrite),
            Worker::Dead => None,
        };
        if fault.is_some() {
            *self.faults.armed.lock().expect("armed fault") = fault;
            let answer = self.call_back().await;
            assert!(
                matches!(answer, CallbackResult::InternalError(_)),
                "{worker:?} must not be acknowledged: {answer:?}"
            );
            let armed = self.faults.armed.lock().expect("armed fault").take();
            assert!(armed.is_none(), "the fault did not fire: {armed:?}");
        } else {
            // The lock of every real writer, released like a publication that failed.
            let storage = &self.worker.storage;
            let lock_path = orchestration_compaction_lock_path();
            let guard = DistributedLock::new(storage.backend().clone(), lock_path)
                .with_workspace_appends(TENANT, WORKSPACE)
                .acquire(DEFAULT_LOCK_TTL, 1)
                .await
                .expect("acquire");
            guard.release().await.expect("release");
        }

        let after = self.cut().await;
        assert_eq!(after.sequence, before.sequence + 1, "{worker:?}");
        // The lock record says the same about every worker, so it cannot tell them apart.
        let open = WorkspaceAppend {
            sequence: after.sequence,
            published: false,
        };
        assert_eq!(after.evidence, Some(open), "{worker:?}");
        if worker == Worker::ResponseLost {
            assert_eq!(after.epoch, after.sequence);
            assert_eq!(after.completions, [true]);
            assert_eq!(after.task().state, TaskState::Succeeded);
        } else {
            assert_eq!(after.revision, before.revision, "{worker:?}");
            assert_eq!(after.epoch, before.epoch, "{worker:?}");
            assert_eq!(after.watermark, before.watermark, "{worker:?}");
            let durable = usize::from(worker == Worker::Finished);
            assert_eq!(after.completions, vec![false; durable], "{worker:?}");
        }
        after
    }

    /// Releases a held sweep at 310 after `meanwhile`, and checks that its retry published.
    async fn recover_idle_retry(&self, meanwhile: impl Future<Output = ()>) {
        let sweeper = at(&self.sweeper, self.at(RECOVERY));
        let (sweep, release) =
            hold_sweep_at_lock_read(&self.sweeps, sweeper, SETTLEMENT_ACQUISITION).await;
        meanwhile.await;
        let before = self.cut().await;
        release.notify_one();
        let (status, summary) = sweep.await.expect("sweeper task");
        assert_eq!(status, StatusCode::OK, "{summary}");
        assert_eq!(summary["repairs_created"], 1, "{summary}");
        assert_eq!(summary["skipped_due_to_lag"], 0, "{summary}");
        let after = self.cut().await;
        assert_eq!(after.sequence, before.sequence + 1);
        let retried = task_in(&after.fold, RETRYING_RUN_ID);
        assert_eq!((retried.state, retried.attempt), (TaskState::Dispatched, 2));
    }

    async fn plan_backfill(&self, reported: &Cut) {
        let SweeperServiceState {
            ledger, compactor, ..
        } = &self.worker;
        let (manifest, fold, freshness) = load_backfill_cut(ledger, compactor, None)
            .await
            .expect("cut");
        // The repair closes the epoch and leaves the watermark alone.
        let repaired = self.cut().await;
        let lost = u64::from(reported.epoch != reported.sequence);
        assert_eq!(repaired.sequence, reported.sequence + lost);
        assert_eq!(repaired.epoch, repaired.sequence);
        assert_eq!(repaired.watermark, reported.watermark);
        assert_eq!(repaired.task(), reported.task());

        let events = BackfillController::new(Arc::new(NoRanges)).reconcile(
            freshness,
            &fold.backfills,
            &fold.backfill_chunks,
            &fold.runs,
        );
        assert_eq!(events.len(), 2, "one chunk and its run request: {events:?}");
        let admitted = append_events_at_epoch(ledger, None, events, manifest.epoch).await;
        assert!(admitted.expect("publish the chunk"));
        let planned = self.cut().await;
        assert_eq!(planned.sequence, repaired.sequence + 1);
        assert!(planned.watermark.0 > repaired.watermark.0);
        assert_eq!(planned.fold.backfill_chunks.len(), 1);
    }

    /// Publishes the start that was minted at 0, after the watermark has passed it.
    async fn publish_delayed_start(&self) {
        let before = self.cut().await;
        let waiting = before.task();
        assert_eq!(waiting.state, TaskState::Dispatched);
        let started = self.event(0, Self::started());
        assert!(started.event_id > waiting.row_version);
        assert!(Some(&started.event_id) < before.watermark.0.as_ref());
        append_and_compact(&self.worker, vec![started.clone()]).await;
        let after = self.cut().await;
        assert_eq!(after.epoch, before.epoch + 1);
        assert_eq!(after.watermark, before.watermark);
        assert_eq!(after.task().row_version, started.event_id);
        assert_eq!(after.task().started_at, Some(self.at(0)));
    }

    async fn publish_empty_fence(&self) {
        let before = self.cut().await;
        let storage = &self.worker.storage;
        let lock_path = orchestration_compaction_lock_path();
        let guard = DistributedLock::new(storage.backend().clone(), lock_path)
            .with_workspace_appends(TENANT, WORKSPACE)
            .acquire(DEFAULT_LOCK_TTL, 1)
            .await
            .expect("acquire");
        let sequence = guard.fencing_token().sequence();
        let published =
            fence_earlier_publishers(&MicroCompactor::new(storage.clone()), None, sequence).await;
        assert!(published.expect("fence"));
        guard.release_published().await.expect("release");
        let after = self.cut().await;
        assert_eq!(after.sequence, before.sequence + 1);
        assert_eq!(after.watermark, before.watermark);
    }

    async fn publish_in_sibling(&self) {
        let backend = self.worker.storage.backend().clone();
        let sibling = ScopedStorage::new(backend, TENANT, "other-workspace").expect("storage");
        let provisioned = MicroCompactor::provision_workspace(&sibling).await;
        provisioned.expect("provision");
        let event = OrchestrationEvent::new(TENANT, "other-workspace", run_triggered().data);
        append_events_and_compact(&LedgerWriter::new(sibling), None, vec![event])
            .await
            .expect("publish in the sibling");
    }

    /// Plays a schedule up to its recovery publication. The workspace then looks current,
    /// and the task is as the worker's report left it.
    async fn play(schedule: Schedule, worker: Worker, final_attempt: bool, checked: bool) -> Self {
        let world = Self::new(schedule, final_attempt, checked).await;
        let reported = match schedule {
            Schedule::IdleRetry => {
                let mut reported = None;
                Box::pin(
                    world.recover_idle_retry(async { reported = Some(world.report(worker).await) }),
                )
                .await;
                reported.expect("the report ran")
            }
            Schedule::Backfill => {
                let reported = world.report(worker).await;
                world.plan_backfill(&reported).await;
                reported
            }
            Schedule::DelayedStart => {
                world.recover_idle_retry(async {}).await;
                world.publish_delayed_start().await;
                let reported = world.report(worker).await;
                world.publish_empty_fence().await;
                reported
            }
        };
        let cut = world.cut().await;
        let case = format!("{schedule:?} {worker:?} checked={checked}");
        assert_eq!(cut.epoch, cut.sequence, "{case}: no epoch looks open");
        world.assert_recent_watermark(&cut, world.expiry_time(&cut));
        assert_eq!(cut.task(), reported.task(), "{case}");
        assert_eq!(cut.completions, reported.completions, "{case}");
        assert_eq!((cut.dispatches, cut.expiries), (vec![1], 0), "{case}");
        world
    }

    /// Asserts that the sweeper failed the only attempt. With attempts left, also lets the
    /// next sweep dispatch the second one.
    async fn assert_expired(&self) {
        let cut = self.cut().await;
        let task = cut.task();
        let reason = if self.checked {
            "lease_expired"
        } else {
            "heartbeat_timeout_anti_entropy"
        };
        assert_eq!(task.error_message.as_deref(), Some(reason));
        assert_eq!((task.attempt, cut.expiries), (1, 1));
        assert!(
            !cut.completions.contains(&true),
            "no completion is selected"
        );
        if self.final_attempt {
            assert_eq!(task.state, TaskState::Failed);
            assert_eq!(cut.dependent(), TaskState::Skipped);
            assert_eq!(run_row(&cut.fold).state, RunState::Failed);
            assert_eq!(cut.dispatches, [1]);
            return;
        }
        assert_eq!(task.state, TaskState::RetryWait);
        assert_eq!(cut.dependent(), TaskState::Blocked);
        let due = task.retry_not_before.expect("retry deadline") + chrono::Duration::seconds(1);
        self.sweep(due).await;
        let cut = self.cut().await;
        let task = cut.task();
        assert_eq!((task.state, task.attempt), (TaskState::Dispatched, 2));
        assert_eq!(cut.dispatches, [1, 2]);
        let dispatch_id = DispatchOutboxRow::dispatch_id(RUN_ID, TASK_KEY, 2);
        let row = &cut.fold.dispatch_outbox[&dispatch_id];
        assert_eq!(row.status, DispatchStatus::Pending);
    }

    /// Replays the completion of an expired attempt.
    async fn assert_replay_is_refused(&self) {
        // Desired: the replay is accepted, and `assert_succeeded` holds.
        let before = self.cut().await;
        let replay = self.call_back().await;
        assert!(matches!(replay, CallbackResult::Conflict(_)), "{replay:?}");
        let after = self.cut().await;
        assert_eq!(after.revision, before.revision);
        assert_eq!(after.task(), before.task());
    }

    async fn assert_succeeded(&self) {
        let cut = self.cut().await;
        assert_eq!(cut.task().state, TaskState::Succeeded);
        assert_eq!(cut.dependent(), TaskState::Ready);
        assert!(cut.completions.contains(&true), "a completion is selected");
        assert_eq!((cut.dispatches, cut.expiries), (vec![1], 0));
    }
}

/// KNOWN FAULT. The worker finished and its completion is durable, but the sweep fails the
/// attempt, exactly as it does for a dead worker.
async fn assert_finished_task_is_expired(schedule: Schedule, final_attempt: bool, checked: bool) {
    let world = Box::pin(World::play(
        schedule,
        Worker::Finished,
        final_attempt,
        checked,
    ))
    .await;
    let summary = world.sweep_at_expiry().await;
    // Desired: no expiry and no second dispatch. Instead of `assert_expired`, the cut has
    // `expiries == 0` and `dispatches == [1]`.
    assert_eq!(summary["repairs_created"], 1, "{summary}");
    world.assert_expired().await;
    world.assert_replay_is_refused().await;
}

async fn assert_unreported_task_expires(schedule: Schedule, worker: Worker, checked: bool) {
    for final_attempt in [false, true] {
        let world = Box::pin(World::play(schedule, worker, final_attempt, checked)).await;
        let summary = world.sweep_at_expiry().await;
        assert_eq!(summary["repairs_created"], 1, "{summary}");
        world.assert_expired().await;
    }
}

/// The worker saw an error, but its completion was selected. No later publication, here or
/// in another workspace, takes the success back.
async fn assert_selected_completion_survives(checked: bool) {
    for schedule in SCHEDULES {
        let world = Box::pin(World::play(schedule, Worker::ResponseLost, true, checked)).await;
        world.sweep_at_expiry().await;
        world.assert_succeeded().await;
        world.publish_in_sibling().await;
        world.sweep_at_expiry().await;
        world.assert_succeeded().await;
    }
}

#[tokio::test]
async fn known_fault_legacy_idle_retry_recovery_fails_a_finished_task() {
    assert_finished_task_is_expired(Schedule::IdleRetry, true, false).await;
}

#[tokio::test]
async fn known_fault_checked_idle_retry_recovery_fails_a_finished_task() {
    assert_finished_task_is_expired(Schedule::IdleRetry, true, true).await;
}

#[tokio::test]
async fn known_fault_legacy_idle_retry_recovery_dispatches_a_finished_task_again() {
    assert_finished_task_is_expired(Schedule::IdleRetry, false, false).await;
}

#[tokio::test]
async fn known_fault_checked_idle_retry_recovery_dispatches_a_finished_task_again() {
    assert_finished_task_is_expired(Schedule::IdleRetry, false, true).await;
}

#[tokio::test]
async fn legacy_idle_retry_recovery_still_expires_a_dead_worker() {
    assert_unreported_task_expires(Schedule::IdleRetry, Worker::Dead, false).await;
}

#[tokio::test]
async fn checked_idle_retry_recovery_still_expires_a_dead_worker() {
    assert_unreported_task_expires(Schedule::IdleRetry, Worker::Dead, true).await;
}

#[tokio::test]
async fn known_fault_legacy_backfill_planning_fails_a_finished_task() {
    assert_finished_task_is_expired(Schedule::Backfill, true, false).await;
}

#[tokio::test]
async fn known_fault_checked_backfill_planning_fails_a_finished_task() {
    assert_finished_task_is_expired(Schedule::Backfill, true, true).await;
}

#[tokio::test]
async fn known_fault_legacy_backfill_planning_dispatches_a_finished_task_again() {
    assert_finished_task_is_expired(Schedule::Backfill, false, false).await;
}

#[tokio::test]
async fn known_fault_checked_backfill_planning_dispatches_a_finished_task_again() {
    assert_finished_task_is_expired(Schedule::Backfill, false, true).await;
}

#[tokio::test]
async fn legacy_backfill_planning_still_expires_a_dead_worker() {
    assert_unreported_task_expires(Schedule::Backfill, Worker::Dead, false).await;
}

#[tokio::test]
async fn checked_backfill_planning_still_expires_a_dead_worker() {
    assert_unreported_task_expires(Schedule::Backfill, Worker::Dead, true).await;
}

#[tokio::test]
async fn known_fault_legacy_empty_fence_after_a_delayed_start_fails_a_finished_task() {
    assert_finished_task_is_expired(Schedule::DelayedStart, true, false).await;
}

#[tokio::test]
async fn known_fault_checked_empty_fence_after_a_delayed_start_fails_a_finished_task() {
    assert_finished_task_is_expired(Schedule::DelayedStart, true, true).await;
}

#[tokio::test]
async fn known_fault_legacy_empty_fence_after_a_delayed_start_dispatches_a_finished_task_again() {
    assert_finished_task_is_expired(Schedule::DelayedStart, false, false).await;
}

#[tokio::test]
async fn known_fault_checked_empty_fence_after_a_delayed_start_dispatches_a_finished_task_again() {
    assert_finished_task_is_expired(Schedule::DelayedStart, false, true).await;
}

#[tokio::test]
async fn legacy_empty_fence_after_a_delayed_start_still_expires_a_dead_worker() {
    assert_unreported_task_expires(Schedule::DelayedStart, Worker::Dead, false).await;
}

#[tokio::test]
async fn checked_empty_fence_after_a_delayed_start_still_expires_a_dead_worker() {
    assert_unreported_task_expires(Schedule::DelayedStart, Worker::Dead, true).await;
}

/// Storage holds nothing that separates this worker from a dead one.
#[tokio::test]
async fn legacy_expiry_treats_a_completion_that_was_never_written_like_a_dead_worker() {
    for schedule in SCHEDULES {
        assert_unreported_task_expires(schedule, Worker::WriteFailed, false).await;
    }
}

/// Storage holds nothing that separates this worker from a dead one.
#[tokio::test]
async fn checked_expiry_treats_a_completion_that_was_never_written_like_a_dead_worker() {
    for schedule in SCHEDULES {
        assert_unreported_task_expires(schedule, Worker::WriteFailed, true).await;
    }
}

#[tokio::test]
async fn legacy_expiry_spares_a_selected_completion_whose_response_was_lost() {
    assert_selected_completion_survives(false).await;
}

#[tokio::test]
async fn checked_expiry_spares_a_selected_completion_whose_response_was_lost() {
    assert_selected_completion_survives(true).await;
}

/// KNOWN FAULT. The empty fence alone exposes the finished task. Before it, the watermark is
/// just as recent and the task just as silent, but the open epoch holds legacy expiry back.
#[tokio::test]
async fn known_fault_legacy_expiry_waits_on_the_open_epoch_until_an_empty_fence() {
    let world = Box::pin(World::new(Schedule::DelayedStart, true, false)).await;
    world.recover_idle_retry(async {}).await;
    world.publish_delayed_start().await;
    let reported = world.report(Worker::Finished).await;
    let now = world.expiry_time(&reported);

    let summary = world.sweep(now).await;
    assert_eq!(summary["repairs_created"], 0, "{summary}");
    assert_eq!(summary["skipped_due_to_lag"], 1, "{summary}");
    let waiting = world.cut().await;
    world.assert_recent_watermark(&waiting, now);
    assert!(waiting.sequence > waiting.epoch, "the epoch is open");
    assert_eq!(waiting.sequence, reported.sequence);
    assert_eq!(waiting.revision, reported.revision);
    let task = waiting.task();
    assert_eq!((task.state, task.attempt), (TaskState::Running, 1));
    assert_eq!((waiting.dispatches, waiting.expiries), (vec![1], 0));

    world.publish_empty_fence().await;
    let fenced = world.cut().await;
    assert_eq!(fenced.epoch, fenced.sequence);
    assert_eq!(fenced.task(), task);
    world.assert_recent_watermark(&fenced, now);
    let summary = world.sweep(now).await;
    // Desired: as before the fence, the cut has `expiries == 0` and `dispatches == [1]`.
    assert_eq!(summary["repairs_created"], 1, "{summary}");
    world.assert_expired().await;
    world.assert_replay_is_refused().await;
}

/// A publication in another workspace moves the shared lock sequence and nothing else. The
/// due retry and the legacy expiry both wait, so the completion can still be replayed. A dead
/// worker is found once this workspace publishes again.
#[tokio::test]
async fn legacy_expiry_waits_while_only_another_workspace_publishes() {
    for worker in [Worker::Finished, Worker::Dead] {
        let world = Box::pin(World::new(Schedule::IdleRetry, true, false)).await;
        let reported = world.report(worker).await;
        world.publish_in_sibling().await;
        for (second, skipped) in [(RECOVERY, 1), (EXPIRY, 2)] {
            let summary = world.sweep(world.at(second)).await;
            assert_eq!(summary["repairs_created"], 0, "{worker:?}: {summary}");
            assert_eq!(summary["skipped_due_to_lag"], skipped, "{summary}");
        }
        let waiting = world.cut().await;
        assert_eq!(waiting.revision, reported.revision);
        assert_eq!(waiting.sequence, reported.sequence + 1);
        assert_eq!(waiting.task().state, TaskState::Running);

        if worker == Worker::Finished {
            let replay = world.call_back().await;
            assert!(matches!(replay, CallbackResult::Ok(_)), "{replay:?}");
            world.sweep_at_expiry().await;
            world.assert_succeeded().await;
        } else {
            let ordinary = in_run("run_ordinary", run_triggered());
            append_and_compact(&world.worker, vec![ordinary]).await;
            world.sweep_at_expiry().await;
            world.assert_expired().await;
        }
    }
}

/// KNOWN FAULT. Checked expiry compares the selected row, which a lost completion did not
/// change. It fails the task on a visibly open epoch, with no later publication at all.
#[tokio::test]
async fn known_fault_checked_expiry_fails_a_finished_task_on_an_open_epoch() {
    let world = Box::pin(World::new(Schedule::IdleRetry, true, true)).await;
    let reported = world.report(Worker::Finished).await;
    assert!(reported.sequence > reported.epoch);
    let summary = world.sweep_at_expiry().await;
    // Desired: `repairs_created` is 0, and the cut has `expiries == 0`.
    assert_eq!(summary["repairs_created"], 1, "{summary}");
    world.assert_expired().await;
}
