//! Correctness regression tests for orchestration invariants.

// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::similar_names, clippy::unnecessary_wraps)]

use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{Duration, Utc};
use ulid::Ulid;

use arco_core::MemoryBackend;
use arco_core::ScopedStorage;
use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{AssetId, RunId, TaskId};
use arco_flow::dispatch::memory::InMemoryTaskQueue;
use arco_flow::dispatch::{EnqueueOptions, EnqueueResult, TaskEnvelope, TaskQueue};
use arco_flow::error::{Error, Result};
use arco_flow::orchestration::LedgerWriter;
use arco_flow::orchestration::compactor::fold::{FoldState, TaskRow, TaskState};
use arco_flow::orchestration::compactor::manifest::OrchestrationManifest;
use arco_flow::orchestration::compactor::{CompactionVisibility, MicroCompactor};
use arco_flow::orchestration::controllers::{
    AntiEntropySweeper, DispatcherController, ReadyDispatchAction, ReadyDispatchController,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, SourceRef, TaskDef, TaskOutcome, TriggerInfo,
};
use arco_flow::plan::{AssetKey, ResourceRequirements};
use arco_flow::task_key::{TaskKey, TaskOperation};

fn run_triggered_event(run_id: &str, plan_id: &str) -> OrchestrationEvent {
    OrchestrationEvent::new(
        "tenant",
        "workspace",
        OrchestrationEventData::RunTriggered {
            run_id: run_id.to_string(),
            plan_id: plan_id.to_string(),
            trigger: TriggerInfo::Manual {
                user_id: "tester".to_string(),
            },
            root_assets: Vec::new(),
            run_key: None,
            labels: std::collections::HashMap::new(),
            code_version: None,
        },
    )
}

fn plan_created_event(run_id: &str, plan_id: &str, tasks: Vec<TaskDef>) -> OrchestrationEvent {
    OrchestrationEvent::new(
        "tenant",
        "workspace",
        OrchestrationEventData::PlanCreated {
            run_id: run_id.to_string(),
            plan_id: plan_id.to_string(),
            tasks,
        },
    )
}

fn task_started_event(
    run_id: &str,
    task_key: &str,
    attempt: u32,
    attempt_id: &str,
) -> OrchestrationEvent {
    OrchestrationEvent::new(
        "tenant",
        "workspace",
        OrchestrationEventData::TaskStarted {
            run_id: run_id.to_string(),
            task_key: task_key.to_string(),
            attempt,
            attempt_id: attempt_id.to_string(),
            worker_id: "worker-1".to_string(),
        },
    )
}

fn task_finished_event(
    run_id: &str,
    task_key: &str,
    attempt: u32,
    attempt_id: &str,
    outcome: TaskOutcome,
) -> OrchestrationEvent {
    OrchestrationEvent::new(
        "tenant",
        "workspace",
        OrchestrationEventData::TaskFinished {
            run_id: run_id.to_string(),
            task_key: task_key.to_string(),
            attempt,
            attempt_id: attempt_id.to_string(),
            worker_id: "worker-1".to_string(),
            outcome,
            materialization_id: None,
            error_message: None,
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: None,
            partition_key: None,
            code_version: None,
        },
    )
}

fn default_task_def(key: &str, depends_on: Vec<&str>) -> TaskDef {
    TaskDef {
        key: key.to_string(),
        depends_on: depends_on.into_iter().map(ToString::to_string).collect(),
        asset_key: None,
        partition_key: None,
        max_attempts: 3,
        heartbeat_timeout_sec: 60,
        requires_visible_output: false,
    }
}

fn fresh_manifest() -> OrchestrationManifest {
    let mut manifest = OrchestrationManifest::new("01HQTESTREV");
    manifest.watermarks.last_processed_at = Utc::now() - Duration::seconds(5);
    manifest
}

fn fold_events_sorted(events: Vec<OrchestrationEvent>) -> FoldState {
    let mut sorted = events;
    sorted.sort_by(|a, b| a.event_id.cmp(&b.event_id));
    let mut state = FoldState::new();
    for event in &sorted {
        state.fold_event(event);
    }
    state
}

#[test]
fn test_order_independence() -> Result<()> {
    let run_id = "run-order";
    let plan_id = "plan-order";
    let attempt_id = Ulid::new().to_string();

    let tasks = vec![
        default_task_def("extract", vec![]),
        default_task_def("transform", vec!["extract"]),
    ];

    let events = vec![
        run_triggered_event(run_id, plan_id),
        plan_created_event(run_id, plan_id, tasks),
        task_started_event(run_id, "extract", 1, &attempt_id),
        task_finished_event(run_id, "extract", 1, &attempt_id, TaskOutcome::Succeeded),
    ];

    let state_forward = fold_events_sorted(events.clone());
    let mut reverse = events;
    reverse.reverse();
    let state_reverse = fold_events_sorted(reverse);

    assert_eq!(state_forward.runs, state_reverse.runs);
    assert_eq!(state_forward.tasks, state_reverse.tasks);
    assert_eq!(
        state_forward.dep_satisfaction,
        state_reverse.dep_satisfaction
    );
    assert_eq!(state_forward.dispatch_outbox, state_reverse.dispatch_outbox);
    assert_eq!(state_forward.timers, state_reverse.timers);

    Ok(())
}

#[test]
fn test_duplicate_event_is_noop() -> Result<()> {
    let run_id = "run-dup";
    let plan_id = "plan-dup";
    let attempt_id = Ulid::new().to_string();

    let tasks = vec![default_task_def("extract", vec![])];

    let mut state = FoldState::new();
    state.fold_event(&run_triggered_event(run_id, plan_id));
    state.fold_event(&plan_created_event(run_id, plan_id, tasks));

    let event = task_finished_event(run_id, "extract", 1, &attempt_id, TaskOutcome::Succeeded);
    state.fold_event(&event);

    let snapshot = (
        state.runs.clone(),
        state.tasks.clone(),
        state.dep_satisfaction.clone(),
        state.dispatch_outbox.clone(),
        state.timers.clone(),
    );

    state.fold_event(&event);

    assert_eq!(snapshot.0, state.runs);
    assert_eq!(snapshot.1, state.tasks);
    assert_eq!(snapshot.2, state.dep_satisfaction);
    assert_eq!(snapshot.3, state.dispatch_outbox);
    assert_eq!(snapshot.4, state.timers);

    Ok(())
}

#[test]
fn test_controller_determinism_ready_dispatch() -> Result<()> {
    let run_id = "run-ready";
    let plan_id = "plan-ready";

    let tasks = vec![default_task_def("extract", vec![])];

    let mut state = FoldState::new();
    state.fold_event(&run_triggered_event(run_id, plan_id));
    state.fold_event(&plan_created_event(run_id, plan_id, tasks));

    let manifest = fresh_manifest();
    let controller = ReadyDispatchController::with_defaults();

    let actions1 = controller.reconcile(&manifest, &state);
    let actions2 = controller.reconcile(&manifest, &state);

    assert_eq!(actions1, actions2);
    Ok(())
}

#[test]
fn test_two_ready_dispatch_instances_converge_on_single_outbox_entry() -> Result<()> {
    let run_id = "run-ready-ha";
    let plan_id = "plan-ready-ha";
    let tasks = vec![default_task_def("extract", vec![])];

    let mut state = FoldState::new();
    state.fold_event(&run_triggered_event(run_id, plan_id));
    state.fold_event(&plan_created_event(run_id, plan_id, tasks));

    let manifest = fresh_manifest();
    let instance_a = ReadyDispatchController::with_defaults();
    let instance_b = ReadyDispatchController::with_defaults();

    let actions_a = instance_a.reconcile(&manifest, &state);
    let actions_b = instance_b.reconcile(&manifest, &state);
    assert_eq!(actions_a, actions_b);

    let ReadyDispatchAction::EmitDispatchRequested { dispatch_id, .. } = &actions_a[0] else {
        panic!("expected dispatch request from first controller instance");
    };

    let event_data = actions_a[0]
        .clone()
        .into_event_data()
        .expect("dispatch event data");
    let mut event_a = OrchestrationEvent::new("tenant", "workspace", event_data.clone());
    event_a.event_id = "01K00000000000000000000001".to_string();
    let mut event_b = OrchestrationEvent::new("tenant", "workspace", event_data);
    event_b.event_id = "01K00000000000000000000002".to_string();

    state.fold_event(&event_a);
    state.fold_event(&event_b);

    assert_eq!(state.dispatch_outbox.len(), 1);
    assert!(state.dispatch_outbox.contains_key(dispatch_id));
    assert!(
        instance_a
            .reconcile(&manifest, &state)
            .iter()
            .all(|action| !matches!(action, ReadyDispatchAction::EmitDispatchRequested { .. }))
    );
    Ok(())
}

#[test]
fn test_fold_uses_event_id_order_when_producer_timestamps_are_skewed() -> Result<()> {
    let run_id = "run-clock-skew";
    let plan_id = "plan-clock-skew";
    let now = Utc::now();

    let mut run = run_triggered_event(run_id, plan_id);
    run.event_id = "01K00000000000000000000001".to_string();
    run.timestamp = now + Duration::minutes(5);

    let mut plan = plan_created_event(run_id, plan_id, vec![default_task_def("extract", vec![])]);
    plan.event_id = "01K00000000000000000000002".to_string();
    plan.timestamp = now - Duration::minutes(5);

    let state = fold_events_sorted(vec![plan, run]);
    let row = state.runs.get(run_id).expect("run row");
    assert_eq!(row.tasks_total, 1);
    assert!(
        state
            .tasks
            .contains_key(&(run_id.to_string(), "extract".to_string()))
    );
    Ok(())
}

#[test]
fn test_controller_determinism_dispatcher() -> Result<()> {
    let run_id = "run-dispatch";
    let plan_id = "plan-dispatch";
    let attempt_id = Ulid::new().to_string();

    let tasks = vec![default_task_def("extract", vec![])];

    let mut state = FoldState::new();
    state.fold_event(&run_triggered_event(run_id, plan_id));
    state.fold_event(&plan_created_event(run_id, plan_id, tasks));

    let dispatch_event = OrchestrationEvent::new(
        "tenant",
        "workspace",
        OrchestrationEventData::DispatchRequested {
            run_id: run_id.to_string(),
            task_key: "extract".to_string(),
            attempt: 1,
            attempt_id,
            worker_queue: "default-queue".to_string(),
            dispatch_id: format!("dispatch:{run_id}:extract:1"),
        },
    );
    state.fold_event(&dispatch_event);

    let manifest = fresh_manifest();
    let controller = DispatcherController::with_defaults();
    let outbox_rows: Vec<_> = state.dispatch_outbox.values().cloned().collect();

    let actions1 = controller.reconcile(&manifest, &outbox_rows);
    let actions2 = controller.reconcile(&manifest, &outbox_rows);

    assert_eq!(actions1, actions2);
    Ok(())
}

#[tokio::test]
async fn test_task_queue_idempotency() -> Result<()> {
    let queue = InMemoryTaskQueue::new("test");
    let envelope = TaskEnvelope::new(
        TaskId::generate(),
        RunId::generate(),
        AssetId::generate(),
        TaskKey::new(AssetKey::new("raw", "events"), TaskOperation::Materialize),
        "tenant",
        "workspace",
        1,
        ResourceRequirements::default(),
    );

    let result1 = queue
        .enqueue(envelope.clone(), EnqueueOptions::default())
        .await?;
    let result2 = queue.enqueue(envelope, EnqueueOptions::default()).await?;

    assert!(matches!(result1, EnqueueResult::Enqueued { .. }));
    assert!(matches!(result2, EnqueueResult::Deduplicated { .. }));

    Ok(())
}

#[test]
fn test_anti_entropy_recovers_orphaned_tasks() -> Result<()> {
    let now = Utc::now();
    let sweeper = AntiEntropySweeper::with_defaults();

    let task = TaskRow {
        fold_capabilities: std::collections::BTreeSet::default(),
        materialization_code_version: None,
        materialization_event_id: None,
        held_output_visibility: Vec::new(),
        run_id: "run-orphan".to_string(),
        task_key: "extract".to_string(),
        state: TaskState::Ready,
        attempt: 0,
        attempt_id: Some("01HQ123ATT".to_string()),
        started_at: None,
        completed_at: None,
        error_message: None,
        deps_total: 0,
        deps_satisfied_count: 0,
        max_attempts: 3,
        heartbeat_timeout_sec: 60,
        last_heartbeat_at: None,
        ready_at: Some(now - Duration::minutes(10)),
        asset_key: None,
        partition_key: None,
        requires_visible_output: false,
        materialization_id: None,
        output_visibility_state: None,
        published_at: None,
        publish_error: None,
        publication: None,
        retry_not_before: None,
        delta_table: None,
        delta_version: None,
        delta_partition: None,
        execution_lineage_ref: None,
        row_version: "01HQ123EVT".to_string(),
    };

    let repairs = sweeper.scan(&fresh_manifest().watermarks, &[task], &[], now);

    assert_eq!(repairs.len(), 1);
    assert!(matches!(
        repairs[0],
        arco_flow::orchestration::controllers::Repair::CreateDispatchOutbox { .. }
    ));

    Ok(())
}

#[test]
fn test_dependency_correctness() -> Result<()> {
    let run_id = "run-deps";
    let plan_id = "plan-deps";
    let attempt_id = Ulid::new().to_string();

    let tasks = vec![
        default_task_def("A", vec![]),
        default_task_def("B", vec!["A"]),
        default_task_def("C", vec!["B"]),
    ];

    let mut state = FoldState::new();
    state.fold_event(&run_triggered_event(run_id, plan_id));
    state.fold_event(&plan_created_event(run_id, plan_id, tasks));

    state.fold_event(&task_started_event(run_id, "A", 1, &attempt_id));

    let task_b_key = (run_id.to_string(), "B".to_string());
    let task_c_key = (run_id.to_string(), "C".to_string());

    let task_b = state
        .tasks
        .get(&task_b_key)
        .ok_or_else(|| Error::configuration("missing task B"))?;
    let task_c = state
        .tasks
        .get(&task_c_key)
        .ok_or_else(|| Error::configuration("missing task C"))?;

    assert_eq!(task_b.state, TaskState::Blocked);
    assert_eq!(task_c.state, TaskState::Blocked);

    state.fold_event(&task_finished_event(
        run_id,
        "A",
        1,
        &attempt_id,
        TaskOutcome::Succeeded,
    ));

    let task_b = state
        .tasks
        .get(&task_b_key)
        .ok_or_else(|| Error::configuration("missing task B"))?;
    let task_c = state
        .tasks
        .get(&task_c_key)
        .ok_or_else(|| Error::configuration("missing task C"))?;

    assert_eq!(task_b.state, TaskState::Ready);
    assert_eq!(task_c.state, TaskState::Blocked);

    Ok(())
}

#[tokio::test]
async fn test_controller_never_reads_ledger() -> Result<()> {
    let backend = Arc::new(CountingBackend::new());
    let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace")?;
    MicroCompactor::provision_workspace(&storage)
        .await
        .expect("new fixture workspace");
    let ledger = LedgerWriter::new(storage.clone());
    let compactor = MicroCompactor::new(storage);

    let run_id = "run-ledger";
    let plan_id = "plan-ledger";
    let tasks = vec![default_task_def("extract", vec![])];

    let events = vec![
        run_triggered_event(run_id, plan_id),
        plan_created_event(run_id, plan_id, tasks),
    ];

    let mut paths = Vec::new();
    for event in events {
        let path = LedgerWriter::event_path(&event);
        ledger.append(event).await?;
        paths.push(path);
    }

    compactor.compact_events(paths).await?;
    backend.reset_ledger_reads();

    let _ = compactor.load_state().await?;

    assert_eq!(backend.ledger_reads(), 0);
    Ok(())
}

#[derive(Debug)]
struct CountingBackend {
    inner: MemoryBackend,
    ledger_reads: AtomicUsize,
    manifest_reads: AtomicUsize,
    pointer_requests: Mutex<Vec<&'static str>>,
    bound_reads: bool,
    fail_pointer_reads: AtomicBool,
    rewrite_pointer_after_get: AtomicBool,
}

impl CountingBackend {
    fn new() -> Self {
        Self {
            inner: MemoryBackend::new(),
            ledger_reads: AtomicUsize::new(0),
            manifest_reads: AtomicUsize::new(0),
            pointer_requests: Mutex::new(Vec::new()),
            bound_reads: false,
            fail_pointer_reads: AtomicBool::new(false),
            rewrite_pointer_after_get: AtomicBool::new(false),
        }
    }

    fn ledger_reads(&self) -> usize {
        self.ledger_reads.load(Ordering::Relaxed)
    }

    fn reset_ledger_reads(&self) {
        self.ledger_reads.store(0, Ordering::Relaxed);
    }

    fn record_pointer_request(&self, path: &str, method: &'static str) -> arco_core::Result<()> {
        if path.ends_with(arco_flow::orchestration_manifest_pointer_path()) {
            self.pointer_requests
                .lock()
                .map_err(|_| arco_core::Error::storage("pointer request lock poisoned"))?
                .push(method);
        }
        Ok(())
    }

    fn check_pointer_read(&self, path: &str) -> arco_core::Result<()> {
        if path.ends_with(arco_flow::orchestration_manifest_pointer_path())
            && self.fail_pointer_reads.load(Ordering::SeqCst)
        {
            return Err(arco_core::Error::storage(
                "injected transient pointer read failure",
            ));
        }
        Ok(())
    }

    fn take_pointer_requests(&self) -> Result<Vec<&'static str>> {
        self.pointer_requests
            .lock()
            .map(|mut requests| std::mem::take(&mut *requests))
            .map_err(|_| arco_core::Error::storage("pointer request lock poisoned").into())
    }

    fn record_if_ledger(&self, path: &str) {
        if path.contains("/ledger/") {
            self.ledger_reads.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[async_trait]
impl StorageBackend for CountingBackend {
    fn has_non_reusable_version_cas(&self) -> bool {
        self.bound_reads && self.inner.has_non_reusable_version_cas()
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::error::Result<(Bytes, ObjectMeta)> {
        if !self.bound_reads {
            return Err(arco_core::Error::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            });
        }
        self.record_pointer_request(path, "GET+metadata")?;
        self.check_pointer_read(path)?;
        self.inner.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get(&self, path: &str) -> arco_core::error::Result<Bytes> {
        self.record_if_ledger(path);
        self.record_pointer_request(path, "GET")?;
        self.check_pointer_read(path)?;
        if path.contains("/state/orchestration/manifests/") {
            self.manifest_reads.fetch_add(1, Ordering::Relaxed);
        }
        let bytes = self.inner.get(path).await?;
        if path.ends_with(arco_flow::orchestration_manifest_pointer_path())
            && self.rewrite_pointer_after_get.load(Ordering::SeqCst)
        {
            assert!(matches!(
                self.inner
                    .put(path, bytes.clone(), WritePrecondition::None)
                    .await?,
                WriteResult::Success { .. }
            ));
        }
        Ok(bytes)
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::error::Result<Bytes> {
        self.record_if_ledger(path);
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::error::Result<WriteResult> {
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::error::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::error::Result<Vec<ObjectMeta>> {
        self.record_if_ledger(prefix);
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::error::Result<Option<ObjectMeta>> {
        self.record_if_ledger(path);
        self.record_pointer_request(path, "HEAD")?;
        self.inner.head(path).await
    }

    async fn signed_url(
        &self,
        path: &str,
        expiry: std::time::Duration,
    ) -> arco_core::error::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[derive(Debug)]
struct FailOncePathBackend {
    inner: MemoryBackend,
    fail_once: AtomicBool,
    path_substring: String,
}

impl FailOncePathBackend {
    fn new(path_substring: impl Into<String>) -> Self {
        Self {
            inner: MemoryBackend::new(),
            fail_once: AtomicBool::new(false),
            path_substring: path_substring.into(),
        }
    }
}

#[async_trait]
impl StorageBackend for FailOncePathBackend {
    async fn get(&self, path: &str) -> arco_core::error::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::error::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::error::Result<WriteResult> {
        if path.contains(self.path_substring.as_str())
            && !self.fail_once.swap(true, Ordering::SeqCst)
        {
            return Err(arco_core::Error::Storage {
                message: format!("injected manifest publish failure at {path}"),
                source: None,
            });
        }

        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::error::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::error::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::error::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(
        &self,
        path: &str,
        expiry: std::time::Duration,
    ) -> arco_core::error::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[tokio::test]
async fn test_compaction_replay_succeeds_without_legacy_manifest_side_effects() -> Result<()> {
    let backend = Arc::new(FailOncePathBackend::new(
        "state/orchestration/manifest.json",
    ));
    let storage = ScopedStorage::new(backend, "tenant", "workspace")?;
    MicroCompactor::provision_workspace(&storage)
        .await
        .expect("new fixture workspace");
    let ledger = LedgerWriter::new(storage.clone());
    let compactor = MicroCompactor::new(storage.clone());

    let run_id = "run-replay";
    let plan_id = "plan-replay";
    let tasks = vec![default_task_def("extract", vec![])];

    let events = vec![
        run_triggered_event(run_id, plan_id),
        plan_created_event(run_id, plan_id, tasks),
    ];

    let mut paths = Vec::new();
    for event in events {
        let path = LedgerWriter::event_path(&event);
        ledger.append(event).await?;
        paths.push(path);
    }

    // First compaction succeeds via pointer CAS and should ignore removed legacy side effects.
    let first = compactor.compact_events(paths.clone()).await?;
    assert_eq!(first.visibility_status, CompactionVisibility::Visible);
    assert!(
        !first.repair_pending,
        "removed legacy side effects must not surface repair_pending"
    );
    assert!(
        storage
            .head_raw("state/orchestration/manifest.json")
            .await?
            .is_none(),
        "legacy orchestration manifest should remain absent"
    );

    // Replay the same event set after restart; state must converge.
    MicroCompactor::new(storage.clone())
        .compact_events(paths)
        .await?;

    let (_, state) = MicroCompactor::new(storage).load_state().await?;
    assert!(state.runs.contains_key(run_id));
    assert!(
        state
            .tasks
            .contains_key(&(run_id.to_string(), "extract".to_string()))
    );
    assert_eq!(state.idempotency_keys.len(), 2);

    Ok(())
}

// ============================================================================
// Run Key Index + Conflict Detection Tests (Task 6.2)
// ============================================================================

fn run_requested_event(run_key: &str, fingerprint: &str) -> OrchestrationEvent {
    OrchestrationEvent::new(
        "tenant",
        "workspace",
        OrchestrationEventData::RunRequested {
            run_key: run_key.to_string(),
            request_fingerprint: fingerprint.to_string(),
            asset_selection: vec!["analytics.daily".to_string()],
            partition_selection: None,
            trigger_source_ref: SourceRef::Schedule {
                schedule_id: "sched_01".to_string(),
                tick_id: "tick_01".to_string(),
            },
            labels: std::collections::HashMap::new(),
            code_version: None,
        },
    )
}

#[test]
fn test_fold_run_requested_creates_run_key_index() {
    let mut state = FoldState::new();

    let event = run_requested_event("sched:daily-etl:1736935200", "fingerprint_v1");

    state.fold_event(&event);

    // Should create run_key_index entry
    let index = state.run_key_index.get("sched:daily-etl:1736935200");
    assert!(index.is_some(), "run_key_index entry should exist");

    let index = index.unwrap();
    assert_eq!(index.request_fingerprint, "fingerprint_v1");
    assert!(!index.run_id.is_empty(), "run_id should be generated");
}

#[test]
fn test_fold_run_requested_detects_conflict_on_fingerprint_mismatch() {
    let mut state = FoldState::new();

    // First request
    let event1 = run_requested_event("sched:daily-etl:1736935200", "fingerprint_v1");
    state.fold_event(&event1);

    // Second request with same run_key but different fingerprint
    let event2 = run_requested_event("sched:daily-etl:1736935200", "fingerprint_v2");
    state.fold_event(&event2);

    // Should record conflict
    assert_eq!(state.run_key_conflicts.len(), 1, "should have one conflict");

    let conflict = state.run_key_conflicts.values().next().unwrap();
    assert_eq!(conflict.run_key, "sched:daily-etl:1736935200");
    assert_eq!(conflict.existing_fingerprint, "fingerprint_v1");
    assert_eq!(conflict.conflicting_fingerprint, "fingerprint_v2");
}

#[test]
fn test_fold_run_requested_is_idempotent_on_same_fingerprint() {
    let mut state = FoldState::new();

    let event = run_requested_event("sched:daily-etl:1736935200", "fingerprint_v1");

    // Process twice
    state.fold_event(&event.clone());
    let index_after_first = state.run_key_index.len();

    state.fold_event(&event);
    let index_after_second = state.run_key_index.len();

    // Should not create duplicate entry
    assert_eq!(
        index_after_first, index_after_second,
        "duplicate event should not create new index entry"
    );
    assert!(
        state.run_key_conflicts.is_empty(),
        "same fingerprint should not create conflict"
    );
}

#[path = "orchestration_correctness_tests/pointer_envelopes.rs"]
mod pointer_envelopes;
