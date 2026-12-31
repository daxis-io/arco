//! What a workspace entry in the shared lock record may and may not change.
//!
//! In a bucket whose entries are stripped from every write, the exact lock sequence
//! decides alone. The same steps in both kinds of bucket show where the entry makes a
//! difference. This compares two rules in this code, not two releases of it.

use std::fmt::Write as _;
use std::ops::Range;
use std::sync::Mutex;

use arco_core::lock::LockInfo;
use arco_core::storage::{ObjectMeta, WritePrecondition, WriteResult};
use bytes::Bytes;

use super::*;
use crate::orchestration::events::{BackfillState, PartitionSelector};
use crate::orchestration::flow_service::{append_events_at_epoch, load_backfill_cut};
use crate::orchestration_manifest_pointer_path;

/// An acquisition that lands between two steps of a sweep or a planner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fence {
    /// Another workspace takes the lock and releases it.
    Sibling,
    /// This workspace publishes an empty compaction.
    Empty,
    /// This workspace takes the lock and publishes nothing.
    Unpublished,
}

#[derive(Debug)]
struct Bucket {
    inner: Arc<MemoryBackend>,
    keeps_entries: bool,
    /// The fence to run just before the given access to the lock record, counted from 1.
    pending: Mutex<Option<(usize, Fence)>>,
    fault: Mutex<Option<Fault>>,
}

/// A failure of manifest-pointer requests while the lock is held.
#[derive(Debug)]
struct Fault {
    kind: FaultKind,
    /// Acquisitions to leave alone first.
    skip: usize,
    active: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FaultKind {
    /// Reads between the acquisition and the first append. The compactor reads later.
    Recheck,
    /// Writes, so that nothing is published.
    Publication,
}

impl Bucket {
    fn new(keeps_entries: bool) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::default(),
            keeps_entries,
            pending: Mutex::new(None),
            fault: Mutex::new(None),
        })
    }

    async fn state(self: &Arc<Self>) -> SweeperServiceState {
        let storage = ScopedStorage::new(self.clone(), TENANT, WORKSPACE).expect("storage");
        MicroCompactor::provision_workspace(&storage)
            .await
            .expect("provision");
        test_state(storage, SweeperClock::system())
    }

    fn interpose(&self, access: usize, fence: Fence) {
        *self.pending.lock().expect("pending") = Some((access, fence));
    }

    fn fail(&self, kind: FaultKind, skip: usize) {
        *self.fault.lock().expect("fault") = Some(Fault {
            kind,
            skip,
            active: false,
        });
    }

    fn check_pointer(&self, path: &str, request: FaultKind) -> arco_core::Result<()> {
        let fault = self.fault.lock().expect("fault");
        if path.ends_with(orchestration_manifest_pointer_path())
            && (fault.as_ref()).is_some_and(|fault| fault.active && fault.kind == request)
        {
            return Err(arco_core::Error::storage("injected: throttled"));
        }
        drop(fault);
        Ok(())
    }

    /// Follows the lock and the ledger, to know when the fault applies.
    fn after_write(&self, path: &str, data: &Bytes) {
        let mut fault = self.fault.lock().expect("fault");
        let Some(fault) = fault.as_mut() else {
            return;
        };
        if path == orchestration_compaction_lock_path() {
            let record: LockInfo = serde_json::from_slice(data).expect("record");
            fault.active = !record.is_expired() && fault.skip == 0;
            if !record.is_expired() {
                fault.skip = fault.skip.saturating_sub(1);
            }
        } else if fault.kind == FaultKind::Recheck && path.contains("/ledger/orchestration/") {
            fault.active = false;
        }
    }

    async fn before_access(&self, path: &str) {
        if path != orchestration_compaction_lock_path() {
            return;
        }
        let due = {
            let mut pending = self.pending.lock().expect("pending");
            match pending.take() {
                Some((1, fence)) => Some(fence),
                Some((left, fence)) => {
                    *pending = Some((left - 1, fence));
                    None
                }
                None => None,
            }
        };
        if let Some(fence) = due {
            let bucket: Arc<dyn StorageBackend> = Arc::new(Self {
                inner: self.inner.clone(),
                keeps_entries: self.keeps_entries,
                pending: Mutex::new(None),
                fault: Mutex::new(None),
            });
            Box::pin(run_fence(bucket, fence)).await;
        }
    }
}

/// Runs `fence`, unless the lock is held.
async fn run_fence(bucket: Arc<dyn StorageBackend>, fence: Fence) {
    let workspace = match fence {
        Fence::Sibling => "other-workspace",
        Fence::Empty | Fence::Unpublished => WORKSPACE,
    };
    let lock_path = orchestration_compaction_lock_path();
    let lock =
        DistributedLock::new(bucket.clone(), lock_path).with_workspace_appends(TENANT, workspace);
    let record = lock.read_lock_info().await.expect("read the lock");
    if record.is_some_and(|record| !record.is_expired()) {
        return;
    }
    let guard = lock.acquire(DEFAULT_LOCK_TTL, 1).await.expect("acquire");
    if fence == Fence::Empty {
        let storage = ScopedStorage::new(bucket, TENANT, WORKSPACE).expect("storage");
        let sequence = guard.fencing_token().sequence();
        let result = MicroCompactor::new(storage)
            .compact_events_fenced(Vec::new(), sequence, lock_path)
            .await;
        assert!(result.expect("compact").published);
        guard.release_published().await.expect("release");
    } else {
        guard.release().await.expect("release");
    }
}

#[async_trait::async_trait]
impl StorageBackend for Bucket {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.before_access(path).await;
        self.check_pointer(path, FaultKind::Recheck)?;
        self.inner.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.before_access(path).await;
        self.check_pointer(path, FaultKind::Recheck)?;
        self.inner.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        mut data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.before_access(path).await;
        if path == orchestration_compaction_lock_path() && !self.keeps_entries {
            let mut record: serde_json::Value = serde_json::from_slice(&data).expect("record");
            record.as_object_mut().expect("object").remove("workspaces");
            data = serde_json::to_vec(&record).expect("record").into();
        }
        self.check_pointer(path, FaultKind::Publication)?;
        let result = self.inner.put(path, data.clone(), precondition).await?;
        if matches!(result, WriteResult::Success { .. }) {
            self.after_write(path, &data);
        }
        Ok(result)
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.before_access(path).await;
        self.check_pointer(path, FaultKind::Recheck)?;
        self.inner.head(path).await
    }

    async fn signed_url(
        &self,
        path: &str,
        expiry: std::time::Duration,
    ) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// The accesses to the lock record that follow the freshness check of a planner or sweep.
const ACQUISITION: usize = 2;

fn backfill_created() -> OrchestrationEvent {
    let data = OrchestrationEventData::BackfillCreated {
        backfill_id: "backfill".into(),
        client_request_id: "backfill".into(),
        asset_selection: vec!["analytics.extract".into()],
        code_version: None,
        partition_selector: PartitionSelector::Explicit {
            partition_keys: vec!["region=s:YQ".into()],
        },
        total_partitions: 1,
        chunk_size: 1,
        max_concurrent_runs: 1,
        parent_backfill_id: None,
    };
    OrchestrationEvent::new(TENANT, WORKSPACE, data)
}

/// Publishes one proposal like the backfill planner, with `retries` more attempts.
async fn plan(state: &SweeperServiceState, retries: usize, now: chrono::DateTime<Utc>) -> bool {
    TEST_FOLD_TIME.set(Some(now));
    let mut published = false;
    for _ in 0..=retries {
        let (cut, fold, freshness) = load_backfill_cut(&state.ledger, &state.compactor, None)
            .await
            .expect("cut");
        if !freshness.allows_planning() {
            continue;
        }
        let run = format!("planned_{}", Ulid::new());
        let events = vec![in_run(&run, run_triggered())];
        published = append_events_at_epoch(&state.ledger, None, events, &cut, &fold)
            .await
            .expect("admit or refuse");
        if published {
            break;
        }
    }
    TEST_FOLD_TIME.set(None);
    published
}

/// The planner reads an exact cut, and another workspace takes the lock before the
/// append. Publishing on the entry would refresh the watermark and make the sequence
/// exact, so the next sweep would fail a task whose completion was lost earlier.
#[tokio::test]
async fn a_planner_out_of_retries_never_leads_to_a_legacy_expiry() {
    for lands_late in [false, true] {
        for keeps_entries in [false, true] {
            let case = format!("late: {lands_late}, entries: {keeps_entries}");
            let bucket = Bucket::new(keeps_entries);
            let state = bucket.state().await;
            append_and_compact(&state, vec![backfill_created()]).await;
            let completion = start_other_run(&state, 300).await;
            lose_behind_an_ordinary_publish(&state, completion, lands_late).await;
            let epoch = epoch_of(&state).await;
            let lagging = lagging_clock(&state).await;

            bucket.interpose(ACQUISITION, Fence::Sibling);
            assert!(!plan(&state, 0, lagging).await, "{case}");
            assert_eq!(epoch_of(&state).await, epoch, "{case}");
            for seconds in [1, 2] {
                let now = lagging + chrono::Duration::seconds(seconds);
                let summary = sweep_at(&state, now).await;
                assert_eq!(summary["repairs_created"], 0, "{case}: {summary}");
            }
            compact_all_ledger_events(&state).await;
            let (_, fold) = state.compactor.load_state().await.expect("state");
            assert_eq!(other_task(&fold).state, TaskState::Succeeded, "{case}");
        }
    }
}

/// The fold checks this expiry against the row, so it needs nothing from the entry. A
/// fence between every scan and its publication must not hold it back.
#[tokio::test]
async fn a_checked_expiry_is_published_whatever_happened_to_the_entry() {
    for beside_a_retry in [false, true] {
        for keeps_entries in [false, true] {
            let case = format!("retry: {beside_a_retry}, entries: {keeps_entries}");
            let bucket = Bucket::new(keeps_entries);
            let state = bucket.state().await;
            if beside_a_retry {
                seed_idle_retry_wait(&state, false).await;
            }
            start_other_run(&state, 300).await;
            enable_lease_expiry(&state).await;
            let mut now = lagging_clock(&state).await;
            for pass in 0..3 {
                run_fence(bucket.clone(), Fence::Sibling).await;
                bucket.interpose(ACQUISITION, Fence::Empty);
                let summary = sweep_at(&state, now).await;
                let (_, fold) = state.compactor.load_state().await.expect("state");
                assert_eq!(other_task(&fold).state, TaskState::Failed, "{case}, {pass}");
                if pass == 0 {
                    // The retry needs the entry, and waits.
                    assert_eq!(summary["repairs_created"], 1, "{case}: {summary}");
                    let withheld = usize::from(beside_a_retry);
                    assert_eq!(summary["skipped_due_to_lag"], withheld, "{case}: {summary}");
                }
                if beside_a_retry {
                    // The expiry refreshed the watermark, so the next pass records it.
                    let attempt = task_row(&fold, TASK_KEY).attempt;
                    assert_eq!(attempt, if pass == 0 { 1 } else { 2 }, "{case}, {pass}");
                }
                now += chrono::Duration::seconds(1);
            }
        }
    }
}

/// Only the entry-dependent repairs need the manifest read under the lock. While that read
/// fails, a checked expiry is still published, and an expiry alone does not even make it.
#[tokio::test]
async fn a_failed_recheck_never_holds_back_a_checked_expiry() {
    for beside_a_retry in [false, true] {
        let bucket = Bucket::new(true);
        let state = bucket.state().await;
        if beside_a_retry {
            seed_idle_retry_wait(&state, false).await;
        }
        start_other_run(&state, 300).await;
        enable_lease_expiry(&state).await;
        let mut now = lagging_clock(&state).await;
        bucket.fail(FaultKind::Recheck, 0);
        for pass in 0..3 {
            let case = format!("retry: {beside_a_retry}, pass {pass}");
            run_fence(bucket.clone(), Fence::Sibling).await;
            TEST_FOLD_TIME.set(Some(now));
            let (status, summary) = post_run_summary(at(&state, now)).await;
            TEST_FOLD_TIME.set(None);
            let (_, fold) = state.compactor.load_state().await.expect("state");
            let expired = other_task(&fold).state;
            assert_eq!(expired, TaskState::Failed, "{case}: {status} {summary}");
            // A published expiry must not look like a failed sweep.
            assert_eq!(status, StatusCode::OK, "{case}: {summary}");
            if pass == 0 {
                assert_eq!(summary["repairs_created"], 1, "{case}: {summary}");
                let withheld = usize::from(beside_a_retry);
                assert_eq!(summary["skipped_due_to_lag"], withheld, "{case}: {summary}");
            }
            if beside_a_retry {
                // The expiry refreshed the watermark, so the next pass needs no entry.
                let attempt = task_row(&fold, TASK_KEY).attempt;
                assert_eq!(attempt, if pass == 0 { 1 } else { 2 }, "{case}");
            }
            now += chrono::Duration::seconds(1);
        }
        let events = read_ledger_events(&state.storage).await;
        let expiries = events
            .iter()
            .filter(|event| matches!(event.data, OrchestrationEventData::TaskLeaseExpired { .. }));
        assert_eq!(expiries.count(), 1);
    }
}

/// A lagging sweep publishes its repairs first and the cancellation separately. If the
/// second publication fails, a later sweep finishes the cancellation and repeats nothing.
#[tokio::test]
async fn a_settlement_that_fails_after_the_repairs_is_finished_by_a_later_sweep() {
    for fault in [FaultKind::Recheck, FaultKind::Publication] {
        let bucket = Bucket::new(true);
        let state = bucket.state().await;
        seed_failure_after_cancel(&state, &[TASK_KEY]).await;
        seed_due_retry(&state).await;
        start_other_run(&state, 300).await;
        enable_lease_expiry(&state).await;
        run_fence(bucket.clone(), Fence::Sibling).await;
        let now = lagging_clock(&state).await;

        bucket.fail(fault, 1);
        TEST_FOLD_TIME.set(Some(now));
        let (status, _) = post_run_summary(at(&state, now)).await;
        TEST_FOLD_TIME.set(None);
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{fault:?}");
        *bucket.fault.lock().expect("fault") = None;
        let check_repairs = async |settled: bool| {
            let (_, fold) = state.compactor.load_state().await.expect("state");
            let retried = task_in(&fold, RETRYING_RUN_ID);
            assert_eq!((retried.state, retried.attempt), (TaskState::Dispatched, 2));
            assert_eq!(other_task(&fold).state, TaskState::Failed, "{fault:?}");
            let cancelled = run_row(&fold).state == RunState::Cancelled;
            assert_eq!(cancelled, settled, "{fault:?}");
            let task = task_row(&fold, TASK_KEY).state;
            assert_eq!(task == TaskState::Cancelled, settled, "{fault:?}");
            let (mut expiries, mut retries) = (0, 0);
            for event in read_ledger_events(&state.storage).await {
                match event.data {
                    OrchestrationEventData::TaskLeaseExpired { .. } => expiries += 1,
                    OrchestrationEventData::DispatchRequested { attempt: 2, .. } => retries += 1,
                    _ => {}
                }
            }
            assert_eq!((expiries, retries), (1, 1), "{fault:?}");
        };
        check_repairs(false).await;
        // The failed publication left its request in the ledger, unpublished.
        let lost = usize::from(fault == FaultKind::Publication);
        assert_eq!(settlement_count(&state).await, lost, "{fault:?}");

        for seconds in 1..=3 {
            sweep_at(&state, now + chrono::Duration::seconds(seconds)).await;
            check_repairs(true).await;
            assert_eq!(settlement_count(&state).await, lost + 1, "{fault:?}");
        }
        // Folding the lost request later changes nothing.
        compact_all_ledger_events(&state).await;
        check_repairs(true).await;
    }
}

/// With an undisturbed entry, one pass records both.
#[tokio::test]
async fn an_undisturbed_entry_admits_a_retry_beside_a_checked_expiry() {
    let bucket = Bucket::new(true);
    let state = bucket.state().await;
    seed_idle_retry_wait(&state, false).await;
    start_other_run(&state, 300).await;
    enable_lease_expiry(&state).await;
    let now = lagging_clock(&state).await;
    run_fence(bucket.clone(), Fence::Sibling).await;
    let summary = sweep_at(&state, now).await;
    assert_eq!(summary["repairs_created"], 2, "{summary}");
    assert_eq!(summary["skipped_due_to_lag"], 0, "{summary}");
    let (_, fold) = state.compactor.load_state().await.expect("state");
    assert_eq!(other_task(&fold).state, TaskState::Failed);
    assert_eq!(task_row(&fold, TASK_KEY).attempt, 2);
}

/// After the lock record was lost, an open entry can contradict an exact sequence. Where
/// the entry does not count, that must not change the answer either.
#[tokio::test]
async fn an_open_entry_is_ignored_where_the_entry_does_not_count() {
    for running in [true, false] {
        let bucket = Bucket::new(true);
        let state = bucket.state().await;
        append_and_compact(&state, vec![in_run("first", run_triggered())]).await;
        if running {
            start_other_run(&state, 3_600).await;
        }
        let lock_path = orchestration_compaction_lock_path();
        let bytes = bucket.get(lock_path).await.expect("record");
        let mut record: serde_json::Value = serde_json::from_slice(&bytes).expect("record");
        for entry in record["workspaces"]
            .as_object_mut()
            .expect("map")
            .values_mut()
        {
            entry["published"] = false.into();
            entry["sequence"] = 1.into();
        }
        record["sequenceNumber"] = 2.max(epoch_of(&state).await).into();
        if !running {
            append_and_compact(&state, vec![in_run("second", run_triggered())]).await;
        }
        let bytes = serde_json::to_vec(&record).expect("record").into();
        let written = bucket.put(lock_path, bytes, WritePrecondition::None);
        written.await.expect("replace the record");

        let (manifest, fold) = state.compactor.load_state().await.expect("state");
        assert_eq!(record["sequenceNumber"], manifest.epoch);
        let expected = if running {
            LedgerFreshness::Current
        } else {
            LedgerFreshness::Stale
        };
        let freshness = orchestration_ledger_freshness(&state.storage, &manifest, &fold).await;
        assert_eq!(freshness, expected);
        let guarded = vec![in_run("guarded", run_triggered())];
        let admitted = publish_unless_hiding(
            &state.ledger,
            &state.compactor,
            None,
            Vec::new(),
            guarded,
            |_| false,
        );
        assert_eq!(admitted.await.expect("decide"), running);
    }
}

/// A small generator, so that every run tests the same interleavings.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % limit as u64).expect("small")
    }

    fn fence(&mut self) -> Fence {
        [Fence::Sibling, Fence::Empty, Fence::Unpublished][self.below(3)]
    }
}

#[derive(Debug, Clone, Copy)]
enum Step {
    Sweep,
    Plan { retries: usize },
    Fence(Fence),
    Publish,
    LoseCompletion,
}

/// Everything about a workspace that does not depend on generated IDs.
#[derive(Debug, PartialEq)]
struct Observed {
    result: serde_json::Value,
    epoch: u64,
    sequence: u64,
    freshness: LedgerFreshness,
    watermark: chrono::DateTime<Utc>,
    ledger_events: usize,
    tasks: BTreeMap<(String, String), (TaskState, u32)>,
    run: RunState,
    awaits_settlement: bool,
}

struct World {
    bucket: Arc<Bucket>,
    state: SweeperServiceState,
    completion: OrchestrationEvent,
}

impl World {
    async fn new(checked: bool, cancelled: bool, now: chrono::DateTime<Utc>) -> Self {
        TEST_FOLD_TIME.set(Some(now));
        let bucket = Bucket::new(true);
        let state = bucket.state().await;
        append_and_compact(&state, vec![backfill_created()]).await;
        if cancelled {
            seed_failure_after_cancel(&state, &[TASK_KEY]).await;
        } else {
            seed_idle_retry_wait(&state, false).await;
        }
        let completion = start_other_run(&state, 300).await;
        if checked {
            enable_lease_expiry(&state).await;
        }
        TEST_FOLD_TIME.set(None);
        let (_, fold) = state.compactor.load_state().await.expect("state");
        assert_eq!(fold.backfills["backfill"].state, BackfillState::Running);
        Self {
            bucket,
            state,
            completion,
        }
    }

    /// The same objects in a bucket of their own.
    async fn copy(&self, keeps_entries: bool) -> Self {
        let bucket = Bucket::new(keeps_entries);
        for object in self.bucket.list("").await.expect("list") {
            let data = self.bucket.get(&object.path).await.expect("get");
            let copied = bucket.put(&object.path, data, WritePrecondition::None);
            copied.await.expect("put");
        }
        let storage = ScopedStorage::new(bucket.clone(), TENANT, WORKSPACE).expect("storage");
        Self {
            bucket,
            state: test_state(storage, SweeperClock::system()),
            completion: self.completion.clone(),
        }
    }

    async fn run(
        &self,
        step: Step,
        interposed: Option<(usize, Fence)>,
        now: chrono::DateTime<Utc>,
    ) -> Observed {
        // Event IDs of different steps must differ in their time, or their order is random.
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        *self.bucket.pending.lock().expect("pending") = interposed;
        let state = &self.state;
        let mut result = serde_json::Value::Null;
        TEST_FOLD_TIME.set(Some(now));
        match step {
            Step::Sweep => result = sweep_at(state, now).await,
            Step::Plan { retries } => result = plan(state, retries, now).await.into(),
            Step::Fence(fence) => run_fence(self.bucket.clone(), fence).await,
            Step::Publish => {
                let run = format!("ordinary_{}", Ulid::new());
                append_and_compact(state, vec![in_run(&run, run_triggered())]).await;
            }
            Step::LoseCompletion => {
                let lost = OrchestrationEvent::new(TENANT, WORKSPACE, self.completion.data.clone());
                state.ledger.append(lost).await.expect("append");
                run_fence(self.bucket.clone(), Fence::Unpublished).await;
            }
        }
        TEST_FOLD_TIME.set(None);
        *self.bucket.pending.lock().expect("pending") = None;

        let (manifest, fold) = state.compactor.load_state().await.expect("state");
        let lock_path = orchestration_compaction_lock_path();
        let lock = DistributedLock::new(self.bucket.clone(), lock_path);
        let record = lock.read_lock_info().await.expect("read").expect("record");
        Observed {
            result,
            epoch: manifest.epoch,
            sequence: record.sequence_number,
            freshness: orchestration_ledger_freshness(&state.storage, &manifest, &fold).await,
            watermark: manifest.watermarks.last_processed_at,
            ledger_events: read_ledger_events(&state.storage).await.len(),
            tasks: (fold.tasks.iter())
                .map(|(key, task)| (key.clone(), (task.state, task.attempt)))
                .collect(),
            run: fold.runs[RUN_ID].state,
            awaits_settlement: cancel_requested(&fold, RUN_ID),
        }
    }
}

fn is_running(observed: &Observed) -> bool {
    let key = (OTHER_RUN_ID.to_string(), TASK_KEY.to_string());
    observed.tasks[&key].0 == TaskState::Running
}

/// Runs random steps, with random fences inside them, on a bucket that keeps the entries
/// and on one that does not. Calls `compare` with both results after each step, until it
/// returns false.
async fn compare_rules(
    checked: bool,
    trials: u64,
    mut compare: impl FnMut(&str, Step, &Observed, &Observed) -> bool,
) {
    let start = Utc::now();
    let seeded = [
        World::new(checked, false, start).await,
        World::new(checked, true, start).await,
    ];
    for seed in 1..=trials {
        let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let cancelled = seed % 2 == 0;
        let with_entries = seeded[usize::from(cancelled)].copy(true).await;
        let without = seeded[usize::from(cancelled)].copy(false).await;
        let mut now = start + chrono::Duration::seconds([30, 400][random.below(2)]);
        if random.below(2) == 0 {
            run_fence(with_entries.bucket.clone(), Fence::Sibling).await;
            run_fence(without.bucket.clone(), Fence::Sibling).await;
        }
        let mut trace = format!("seed {seed}, checked {checked}, cancelled {cancelled}");
        for _ in 0..12 {
            now += chrono::Duration::seconds([1, 20, 400][random.below(3)]);
            let step = match random.below(10) {
                0..=2 => Step::Sweep,
                3..=5 => Step::Plan {
                    retries: random.below(3),
                },
                6 | 7 => Step::Fence(random.fence()),
                8 => Step::Publish,
                _ => Step::LoseCompletion,
            };
            let interposed = (matches!(step, Step::Sweep | Step::Plan { .. })
                && random.below(3) > 0)
                // Half of them land just before the publication, unless a repair comes first.
                .then(|| {
                    let access = [ACQUISITION, 1 + random.below(6)][random.below(2)];
                    (access, random.fence())
                });
            write!(trace, "\n{step:?} {interposed:?}").expect("write to a string");
            let new = with_entries.run(step, interposed, now).await;
            let old = without.run(step, interposed, now).await;
            if !compare(&trace, step, &new, &old) {
                break;
            }
        }
    }
}

/// With legacy expiry beside a RUNNING task, the entry changes nothing at all.
#[tokio::test]
async fn beside_a_task_with_legacy_expiry_the_entry_changes_nothing() {
    let (mut published, mut refused, mut expired) = (0, 0, 0);
    Box::pin(compare_rules(false, 40, |trace, step, new, old| {
        assert_eq!(new, old, "{trace}");
        if matches!(step, Step::Plan { .. }) {
            published += usize::from(new.result == true);
            refused += usize::from(new.result == false);
        }
        expired += usize::from(!is_running(new));
        is_running(new)
    }))
    .await;
    // The interleavings reach every kind of outcome.
    assert!(published > 0 && refused > 0 && expired > 0);
}

/// With checked expiry, whatever the exact sequence alone expires or settles, the entry
/// does too.
#[tokio::test]
async fn an_entry_never_holds_back_a_checked_expiry_or_a_settlement() {
    let (mut expired, mut settled, mut by_entry) = (0, 0, 0);
    Box::pin(compare_rules(true, 100, |trace, _, new, old| {
        assert!(is_running(old) || !is_running(new), "{trace}");
        assert!(
            old.run != RunState::Cancelled || new.run == RunState::Cancelled,
            "{trace}"
        );
        expired += usize::from(!is_running(old));
        settled += usize::from(old.run == RunState::Cancelled);
        by_entry += usize::from(new.freshness == LedgerFreshness::CurrentForWorkspace);
        is_running(old) || old.awaits_settlement
    }))
    .await;
    assert!(expired > 0 && settled > 0 && by_entry > 0);
}
