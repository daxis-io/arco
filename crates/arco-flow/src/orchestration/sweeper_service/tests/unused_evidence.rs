//! The workspace entries in the shared lock record are evidence that nothing uses.
//!
//! The same steps run on buckets that differ only in the entries each write of the record
//! stores: the real ones, none, false ones, random ones, or no usable map. The freshness,
//! the planner's admission, every sweep and the requests to the record must be the same.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::ops::Range;

use arco_core::storage::{ObjectMeta, WriteResult};
use bytes::Bytes;
use serde_json::{Value, json};

use super::*;
use crate::orchestration::controllers::LedgerFreshness;
use crate::orchestration::events::{BackfillState, PartitionSelector};
use crate::orchestration::flow_service::{append_events_at_epoch, load_backfill_cut};
use crate::orchestration_manifest_pointer_path;

/// What a bucket stores in place of the entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Entries {
    Stripped,
    Kept,
    /// Every workspace seen so far is published at this workspace's visible epoch.
    Confirmed,
    /// Every workspace seen so far is open at the newest acquisition.
    Open,
    Random,
    Malformed,
}

const OTHERS: [Entries; 5] = [
    Entries::Kept,
    Entries::Confirmed,
    Entries::Open,
    Entries::Random,
    Entries::Malformed,
];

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

#[derive(Debug, Default)]
struct Shared {
    objects: MemoryBackend,
    /// The hashed workspaces that ever had an entry.
    keys: Mutex<BTreeSet<String>>,
    random: Mutex<Random>,
}

#[derive(Debug)]
struct Bucket {
    shared: Arc<Shared>,
    entries: Entries,
    /// The fence to run just before the given access to the lock record, counted from 1.
    pending: Mutex<Option<(usize, Fence)>>,
    /// Requests for the lock record.
    accesses: Mutex<usize>,
}

impl Bucket {
    fn over(shared: Arc<Shared>, entries: Entries) -> Arc<Self> {
        Arc::new(Self {
            shared,
            entries,
            pending: Mutex::new(None),
            accesses: Mutex::new(0),
        })
    }

    fn new(entries: Entries) -> Arc<Self> {
        Self::over(Arc::default(), entries)
    }

    fn state(self: &Arc<Self>) -> SweeperServiceState {
        let storage = ScopedStorage::new(self.clone(), TENANT, WORKSPACE).expect("storage");
        test_state(storage, SweeperClock::system())
    }

    async fn before_access(&self, path: &str) {
        if path != orchestration_compaction_lock_path() {
            return;
        }
        *self.accesses.lock().expect("accesses") += 1;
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
            Box::pin(run_fence(
                Self::over(self.shared.clone(), self.entries),
                fence,
            ))
            .await;
        }
    }

    async fn visible_epoch(&self) -> u64 {
        let path = format!(
            "tenant={TENANT}/workspace={WORKSPACE}/{}",
            orchestration_manifest_pointer_path()
        );
        let pointer = self.shared.objects.get(&path).await.expect("pointer");
        let pointer: Value = serde_json::from_slice(&pointer).expect("pointer");
        // A provisioned workspace has no epoch before its first publish.
        pointer["epoch"].as_u64().unwrap_or(0)
    }

    /// Replaces the entries of a lock record that is about to be stored.
    async fn replace_entries(&self, data: &Bytes) -> Bytes {
        let mut record: Value = serde_json::from_slice(data).expect("record");
        let sequence = record["sequenceNumber"].as_u64().expect("sequence");
        let epoch = self.visible_epoch().await;
        let written = record.as_object_mut().expect("object").remove("workspaces");
        let mut keys = self.shared.keys.lock().expect("keys");
        if let Some(Value::Object(map)) = &written {
            keys.extend(map.keys().cloned());
        }
        let mut random = self.shared.random.lock().expect("random");
        let mut every = |entry: &mut dyn FnMut(&mut Random) -> (u64, bool)| {
            let map = keys.iter().map(|key| {
                let (sequence, published) = entry(&mut random);
                let entry = json!({ "sequence": sequence, "published": published });
                (key.clone(), entry)
            });
            Some(Value::Object(map.collect()))
        };
        let replaced = match self.entries {
            Entries::Stripped => None,
            Entries::Kept => written,
            Entries::Confirmed => every(&mut |_| (epoch.clamp(1, sequence), true)),
            Entries::Open => every(&mut |_| (sequence, false)),
            Entries::Random => every(&mut |random| {
                let back = random.below(4) as u64;
                (sequence.saturating_sub(back).max(1), random.below(2) == 0)
            }),
            Entries::Malformed => Some(json!({ "x": { "sequence": "y" } })),
        };
        if let Some(replaced) = replaced {
            record["workspaces"] = replaced;
        }
        serde_json::to_vec(&record).expect("record").into()
    }
}

/// Runs `fence`, unless the lock is held.
async fn run_fence(bucket: Arc<Bucket>, fence: Fence) {
    let workspace = match fence {
        Fence::Sibling => "other-workspace",
        Fence::Empty | Fence::Unpublished => WORKSPACE,
    };
    let lock_path = orchestration_compaction_lock_path();
    let lock =
        DistributedLock::new(bucket.clone(), lock_path).with_workspace_appends(TENANT, workspace);
    if lock.is_locked().await.expect("read the lock") {
        return;
    }
    let guard = lock.acquire(DEFAULT_LOCK_TTL, 1).await.expect("acquire");
    if fence == Fence::Empty {
        let sequence = guard.fencing_token().sequence();
        let result = bucket
            .state()
            .compactor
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
        self.shared.objects.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.before_access(path).await;
        let objects = &self.shared.objects;
        objects.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.shared.objects.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        mut data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.before_access(path).await;
        if path == orchestration_compaction_lock_path() {
            data = self.replace_entries(&data).await;
        }
        self.shared.objects.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.shared.objects.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.shared.objects.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.before_access(path).await;
        self.shared.objects.head(path).await
    }

    async fn signed_url(
        &self,
        path: &str,
        expiry: std::time::Duration,
    ) -> arco_core::Result<String> {
        self.shared.objects.signed_url(path, expiry).await
    }
}

async fn sweep_at(state: &SweeperServiceState, now: chrono::DateTime<Utc>) -> Value {
    let (status, summary) = post_run_summary(at(state, now)).await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    summary
}

pub(super) fn backfill_created() -> OrchestrationEvent {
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
async fn plan(state: &SweeperServiceState, retries: usize) -> bool {
    for _ in 0..=retries {
        let (cut, _, freshness) = load_backfill_cut(&state.ledger, &state.compactor, None)
            .await
            .expect("cut");
        if freshness != LedgerFreshness::Current {
            continue;
        }
        let run = format!("planned_{}", Ulid::new());
        let events = vec![in_run(&run, run_triggered())];
        let admitted = append_events_at_epoch(&state.ledger, None, events, cut.epoch).await;
        if admitted.expect("admit or refuse") {
            return true;
        }
    }
    false
}

/// A small generator, so that every run tests the same interleavings.
#[derive(Debug)]
struct Random(u64);

impl Default for Random {
    fn default() -> Self {
        Self(0x9E37_79B9_7F4A_7C15)
    }
}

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
    result: Value,
    epoch: u64,
    sequence: u64,
    lock_requests: usize,
    freshness: LedgerFreshness,
    ledger_events: usize,
    tasks: BTreeMap<(String, String), (TaskState, u32)>,
    run: RunState,
}

struct World {
    bucket: Arc<Bucket>,
    state: SweeperServiceState,
    completion: OrchestrationEvent,
}

impl World {
    async fn new(checked: bool, cancelled: bool) -> Self {
        let bucket = Bucket::new(Entries::Kept);
        let state = bucket.state();
        let provisioned = MicroCompactor::provision_workspace(&state.storage).await;
        provisioned.expect("provision");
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
        let (_, fold) = state.compactor.load_state().await.expect("state");
        assert_eq!(fold.backfills["backfill"].state, BackfillState::Running);
        Self {
            bucket,
            state,
            completion,
        }
    }

    /// The same objects in a bucket of their own.
    async fn copy(&self, entries: Entries) -> Self {
        let bucket = Bucket::new(entries);
        let mut objects = self.bucket.list("").await.expect("list");
        // The record comes last, because its false entries depend on the pointer.
        objects.sort_by_key(|object| object.path == orchestration_compaction_lock_path());
        for object in objects {
            let data = self.bucket.get(&object.path).await.expect("get");
            let copied = bucket.put(&object.path, data, WritePrecondition::None);
            copied.await.expect("put");
        }
        *bucket.accesses.lock().expect("accesses") = 0;
        Self {
            state: bucket.state(),
            bucket,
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
        let mut result = Value::Null;
        match step {
            Step::Sweep => result = sweep_at(state, now).await,
            Step::Plan { retries } => result = plan(state, retries).await.into(),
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
        *self.bucket.pending.lock().expect("pending") = None;

        let (manifest, fold) = state.compactor.load_state().await.expect("state");
        let lock_path = orchestration_compaction_lock_path();
        let lock = DistributedLock::new(self.bucket.clone(), lock_path);
        let record = lock.read_lock_info().await.expect("read").expect("record");
        let lock_requests = *self.bucket.accesses.lock().expect("accesses");
        if self.bucket.entries == Entries::Confirmed {
            // The lie is the strongest one: it always names the visible epoch.
            // Another handle, so that this read is not counted.
            let bucket = Bucket::over(self.bucket.shared.clone(), Entries::Confirmed);
            let lock =
                DistributedLock::new(bucket, lock_path).with_workspace_appends(TENANT, WORKSPACE);
            let append = lock.read_workspace_append().await.expect("read");
            let append = append.expect("entry");
            assert_eq!((append.sequence, append.published), (manifest.epoch, true));
        }
        Observed {
            result,
            epoch: manifest.epoch,
            sequence: record.sequence_number,
            lock_requests,
            freshness: orchestration_ledger_freshness(&state.storage, &manifest).await,
            ledger_events: read_ledger_events(&state.storage).await.len(),
            tasks: (fold.tasks.iter())
                .map(|(key, task)| (key.clone(), (task.state, task.attempt)))
                .collect(),
            run: fold.runs[RUN_ID].state,
        }
    }
}

/// Runs random steps, with random fences inside them, and compares every bucket with the
/// one whose record has no entries.
async fn compare_buckets(checked: bool, cancelled: bool) {
    let (mut planned, mut refused, mut stale) = (0, 0, 0);
    let (mut expired, mut retried, mut settled) = (0, 0, 0);
    let world = Box::pin(World::new(checked, cancelled)).await;
    let scenario = u64::from(checked) * 2 + u64::from(cancelled);
    for trial in 1..=10 {
        let seed = scenario * 100 + trial;
        let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let stripped = world.copy(Entries::Stripped).await;
        let mut others = Vec::new();
        for entries in OTHERS {
            others.push(world.copy(entries).await);
        }
        let mut trace = format!("seed {seed}");
        for _ in 0..8 {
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
                .then(|| (1 + random.below(6), random.fence()));
            // The first clock is within the compaction-lag guard, the second is not.
            let ahead = [100, 400][random.below(2)];
            let now = Utc::now() + chrono::Duration::seconds(ahead);
            write!(trace, "\n{step:?} {interposed:?} +{ahead}s").expect("write to a string");

            let expected = stripped.run(step, interposed, now).await;
            for other in &others {
                let observed = other.run(step, interposed, now).await;
                assert_eq!(observed, expected, "{:?}: {trace}", other.bucket.entries);
            }
            planned += usize::from(expected.result == true);
            refused += usize::from(expected.result == false);
            stale += usize::from(expected.freshness == LedgerFreshness::Stale);
            let task = |run: &str| expected.tasks[&(run.to_string(), TASK_KEY.to_string())];
            expired += usize::from(task(OTHER_RUN_ID).0 == TaskState::Failed);
            retried += usize::from(task(RUN_ID).1 == 2);
            settled += usize::from(expected.run == RunState::Cancelled);
        }
    }
    // The interleavings reach every kind of outcome.
    let ended = if cancelled { settled } else { retried };
    let reached = [planned, refused, stale, expired, ended];
    assert!(reached.iter().all(|count| *count > 0), "{reached:?}");
}

#[tokio::test]
async fn no_entry_changes_anything_beside_legacy_expiry_and_a_retry() {
    Box::pin(compare_buckets(false, false)).await;
}

#[tokio::test]
async fn no_entry_changes_anything_beside_legacy_expiry_and_a_cancelled_run() {
    Box::pin(compare_buckets(false, true)).await;
}

#[tokio::test]
async fn no_entry_changes_anything_beside_checked_expiry_and_a_retry() {
    Box::pin(compare_buckets(true, false)).await;
}

#[tokio::test]
async fn no_entry_changes_anything_beside_checked_expiry_and_a_cancelled_run() {
    Box::pin(compare_buckets(true, true)).await;
}

/// The schedule that keeps the evidence unused. Were a retry published on the entry, it
/// would refresh the watermark. A start with an older event ID leaves the watermark there,
/// its completion is lost, and an empty fence makes the sequence exact. Legacy expiry would
/// then fail the task. Without the entry, the retry waits and so does the expiry.
///
/// This does not replay the whole schedule. The compactor stamps the watermark with the
/// real clock, so a retry that did publish would not make it recent for a sweep that runs
/// minutes ahead. What this pins is that the retry waits, and that a start older than the
/// last publication leaves the watermark alone.
#[tokio::test]
async fn a_due_retry_waits_after_another_workspace_took_the_lock() {
    for entries in std::iter::once(Entries::Stripped).chain(OTHERS) {
        let bucket = Bucket::new(entries);
        let state = bucket.state();
        // The false entries need a pointer.
        let provisioned = MicroCompactor::provision_workspace(&state.storage).await;
        provisioned.expect("provision");
        seed_idle_retry_wait(&state, false).await;
        plan_other_run(&state, 300).await;
        let attempts = dispatch_ready_attempts(&state).await;
        let (_, attempt, attempt_id) = attempts.into_iter().next().expect("attempt");
        let started = OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::TaskStarted {
                run_id: OTHER_RUN_ID.into(),
                task_key: TASK_KEY.into(),
                attempt,
                attempt_id: attempt_id.clone(),
                worker_id: "worker-1".into(),
            },
        );
        // Event IDs order by their millisecond.
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        append_and_compact(&state, vec![in_run("later", run_triggered())]).await;
        run_fence(bucket.clone(), Fence::Sibling).await;

        let lagging = lagging_clock(&state).await;
        let summary = sweep_at(&state, lagging).await;
        assert_eq!(summary["repairs_created"], 0, "{entries:?}: {summary}");

        let watermarks = async || {
            let (manifest, _) = state.compactor.load_state().await.expect("state");
            let watermarks = manifest.watermarks;
            (
                watermarks.last_committed_event_id,
                watermarks.last_processed_at,
            )
        };
        let before = watermarks().await;
        assert!(Some(&started.event_id) < before.0.as_ref(), "{entries:?}");
        append_and_compact(&state, vec![started]).await;
        assert_eq!(watermarks().await, before, "{entries:?}");
        let completion = in_other_run(completed(TASK_KEY, attempt, attempt_id));
        state.ledger.append(completion).await.expect("append");
        run_fence(bucket.clone(), Fence::Unpublished).await;
        run_fence(bucket.clone(), Fence::Empty).await;

        let now = lagging + chrono::Duration::seconds(30);
        sweep_at(&state, now).await;
        let (_, fold) = state.compactor.load_state().await.expect("state");
        assert_eq!(other_task(&fold).state, TaskState::Running, "{entries:?}");
    }
}
