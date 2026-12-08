//! Disaster recovery from retained publication cuts and legacy ledger manifests.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{Duration, TimeZone, Utc};

use arco_core::DistributedLock;
use arco_core::ScopedStorage;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_flow::error::{Error as FlowError, Result};
use arco_flow::orchestration::compactor::{
    LedgerRebuildManifest, MicroCompactor, OrchestrationManifest, OrchestrationManifestPointer,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, TaskDef, TaskOutcome, TriggerInfo,
};
use arco_flow::orchestration::ledger::LedgerWriter;
use arco_flow::orchestration_compaction_lock_path;
#[cfg(feature = "test-utils")]
use proptest::prelude::*;
#[cfg(feature = "test-utils")]
use ulid::Ulid;

const TENANT: &str = "tenant";
const WORKSPACE: &str = "workspace";
const POINTER_PATH: &str = "state/orchestration/manifest.pointer.json";

#[derive(Debug)]
struct ListTrackingBackend {
    inner: Arc<MemoryBackend>,
    list_calls: AtomicUsize,
}

impl ListTrackingBackend {
    fn new() -> Self {
        Self {
            inner: Arc::new(MemoryBackend::new()),
            list_calls: AtomicUsize::new(0),
        }
    }

    fn list_calls(&self) -> usize {
        self.list_calls.load(Ordering::Relaxed)
    }

    fn reset_list_calls(&self) {
        self.list_calls.store(0, Ordering::Relaxed);
    }
}

#[async_trait]
impl StorageBackend for ListTrackingBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.list_calls.fetch_add(1, Ordering::Relaxed);
        Err(arco_core::Error::storage(format!(
            "LIST denied for exact-replay test: {prefix}"
        )))
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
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

fn run_triggered(event_id: &str, run_id: &str, plan_id: &str) -> OrchestrationEvent {
    let mut event = OrchestrationEvent::new_with_timestamp(
        TENANT,
        WORKSPACE,
        OrchestrationEventData::RunTriggered {
            run_id: run_id.to_string(),
            plan_id: plan_id.to_string(),
            trigger: TriggerInfo::Manual {
                user_id: "dr-test".to_string(),
            },
            root_assets: Vec::new(),
            run_key: None,
            labels: std::collections::HashMap::new(),
            code_version: None,
        },
        Utc::now(),
    );
    event.event_id = event_id.to_string();
    event
}

fn plan_created(event_id: &str, run_id: &str, plan_id: &str) -> OrchestrationEvent {
    let mut event = OrchestrationEvent::new_with_timestamp(
        TENANT,
        WORKSPACE,
        OrchestrationEventData::PlanCreated {
            run_id: run_id.to_string(),
            plan_id: plan_id.to_string(),
            tasks: vec![TaskDef {
                key: "extract".to_string(),
                depends_on: Vec::new(),
                asset_key: None,
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: false,
            }],
        },
        Utc::now(),
    );
    event.event_id = event_id.to_string();
    event
}

fn task_finished(event_id: &str, run_id: &str, attempt_id: &str) -> OrchestrationEvent {
    let mut event = OrchestrationEvent::new_with_timestamp(
        TENANT,
        WORKSPACE,
        OrchestrationEventData::TaskFinished {
            run_id: run_id.to_string(),
            task_key: "extract".to_string(),
            attempt: 1,
            attempt_id: attempt_id.to_string(),
            worker_id: "worker-dr".to_string(),
            outcome: TaskOutcome::Succeeded,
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
        Utc::now(),
    );
    event.event_id = event_id.to_string();
    event
}

#[cfg(feature = "test-utils")]
fn task_heartbeat(
    event_id: &str,
    run_id: &str,
    attempt_id: &str,
    second: u32,
) -> OrchestrationEvent {
    let mut event = OrchestrationEvent::new_with_timestamp(
        TENANT,
        WORKSPACE,
        OrchestrationEventData::TaskHeartbeat {
            run_id: run_id.to_string(),
            task_key: "extract".to_string(),
            attempt: 1,
            attempt_id: attempt_id.to_string(),
            worker_id: "worker-dr".to_string(),
            heartbeat_at: Some(Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, second).unwrap()),
            progress_pct: Some(50),
            message: None,
        },
        Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, second).unwrap(),
    );
    event.event_id = event_id.to_string();
    event.server_heartbeat_version = Some(2);
    event
}

#[cfg(feature = "test-utils")]
fn run_cancel_requested(event_id: &str, run_id: &str) -> OrchestrationEvent {
    let mut event = OrchestrationEvent::new_with_timestamp(
        TENANT,
        WORKSPACE,
        OrchestrationEventData::RunCancelRequested {
            run_id: run_id.to_string(),
            reason: Some("generated client cancel".to_string()),
            requested_by: "dr-property-client".to_string(),
        },
        Utc.with_ymd_and_hms(2026, 1, 1, 0, 1, 0).unwrap(),
    );
    event.event_id = event_id.to_string();
    event
}

async fn write_event(storage: &ScopedStorage, event: &OrchestrationEvent) -> Result<String> {
    let path = LedgerWriter::event_path(event);
    storage
        .put_raw(
            &path,
            Bytes::from(serde_json::to_vec(event).expect("serialize")),
            WritePrecondition::None,
        )
        .await?;
    Ok(path)
}

async fn write_raw_event_json(
    storage: &ScopedStorage,
    event_id: &str,
    raw_json: &str,
) -> Result<String> {
    let event: OrchestrationEvent = serde_json::from_str(raw_json).expect("parse raw event");
    assert_eq!(event.event_id, event_id);
    let path = LedgerWriter::event_path(&event);
    storage
        .put_raw(
            &path,
            Bytes::from(raw_json.as_bytes().to_vec()),
            WritePrecondition::None,
        )
        .await?;
    Ok(path)
}

#[tokio::test]
async fn salvage_from_ledger_manifest_reproduces_equivalent_projection_state() -> Result<()> {
    let baseline_backend = Arc::new(MemoryBackend::new());
    let baseline_storage = ScopedStorage::new(baseline_backend, TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&baseline_storage).await?;
    let baseline_compactor = MicroCompactor::new(baseline_storage.clone());

    let rebuild_backend = Arc::new(MemoryBackend::new());
    let rebuild_storage = ScopedStorage::new(rebuild_backend, TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&rebuild_storage).await?;
    let rebuild_compactor = MicroCompactor::new(rebuild_storage.clone());

    let run_id = "run-dr-equivalence";
    let plan_id = "plan-dr-equivalence";
    let attempt_id = "01J1DRREBUILDATTEMPT000000";

    let events = vec![
        run_triggered("01J1DRREBUILD00000000000001", run_id, plan_id),
        plan_created("01J1DRREBUILD00000000000002", run_id, plan_id),
        task_finished("01J1DRREBUILD00000000000003", run_id, attempt_id),
    ];

    let mut paths = Vec::new();
    for event in &events {
        let baseline_path = write_event(&baseline_storage, event).await?;
        let rebuild_path = write_event(&rebuild_storage, event).await?;
        assert_eq!(baseline_path, rebuild_path);
        paths.push(baseline_path);
    }

    baseline_compactor.compact_events(paths.clone()).await?;

    let rebuild_manifest = LedgerRebuildManifest {
        event_paths: vec![
            paths[2].clone(),
            paths[0].clone(),
            paths[1].clone(),
            paths[2].clone(),
        ],
    };
    rebuild_compactor
        .salvage_from_ledger_manifest(rebuild_manifest)
        .await?;

    let (baseline_manifest, baseline_state) = baseline_compactor.load_state().await?;
    let (rebuild_manifest, rebuild_state) = rebuild_compactor.load_state().await?;

    assert_eq!(baseline_state.runs, rebuild_state.runs);
    assert_eq!(baseline_state.tasks, rebuild_state.tasks);
    assert_eq!(
        baseline_state.dep_satisfaction,
        rebuild_state.dep_satisfaction
    );
    assert_eq!(
        baseline_state.idempotency_keys,
        rebuild_state.idempotency_keys
    );
    assert_eq!(
        baseline_manifest.watermarks.last_visible_event_id,
        rebuild_manifest.watermarks.last_visible_event_id
    );

    Ok(())
}

/// A selected cut retains publication boundaries.  This deliberately uses IDs
/// that are reverse ordered across batches, which a global ledger sort cannot
/// reproduce after the first batch has changed state.
#[tokio::test]
async fn exact_restore_replays_selected_batches_and_preserves_every_fold_row() -> Result<()> {
    let source_backend = Arc::new(MemoryBackend::new());
    let source_storage = ScopedStorage::new(source_backend, TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&source_storage).await?;
    let source = MicroCompactor::new(source_storage.clone());

    let run_id = "run-exact-selected-history";
    let plan_id = "plan-exact-selected-history";
    let events = [
        run_triggered("01J1DRREPLAY00000000000003", run_id, plan_id),
        plan_created("01J1DRREPLAY00000000000001", run_id, plan_id),
        task_finished(
            "01J1DRREPLAY00000000000002",
            run_id,
            "attempt-exact-selected-history",
        ),
    ];
    let paths = futures::future::try_join_all(
        events
            .iter()
            .map(|event| write_event(&source_storage, event)),
    )
    .await?;

    // The publication order is the acceptance order.  Each event is a distinct
    // selected batch even though their IDs do not form that order.
    for path in &paths {
        source.compact_events(vec![path.clone()]).await?;
    }
    let cut = source.export_selected_cut().await?;
    let (source_manifest, source_state) = source.load_state().await?;

    let destination_backend = Arc::new(MemoryBackend::new());
    let destination_storage = ScopedStorage::new(destination_backend.clone(), TENANT, WORKSPACE)?;
    let destination = MicroCompactor::new(destination_storage);
    let lock_path = orchestration_compaction_lock_path();
    let lock = DistributedLock::new(destination_backend, lock_path);
    let guard = lock.acquire(std::time::Duration::from_mins(1), 0).await?;

    destination
        .restore_selected_cut(&cut, None, guard.fencing_token().sequence(), lock_path)
        .await?;
    let (destination_manifest, destination_state) = destination.load_state().await?;

    // FoldState equality covers every persisted row collection, derived
    // indexes, idempotency records, and retention frontier inputs.
    assert_eq!(source_state, destination_state);
    assert_eq!(
        serde_json::to_value(&source_manifest.watermarks).expect("serialize source watermarks"),
        serde_json::to_value(&destination_manifest.watermarks)
            .expect("serialize destination watermarks"),
        "restore must preserve logical watermarks at the selected cut"
    );
    assert_eq!(
        source_manifest.publication_witness, destination_manifest.publication_witness,
        "restore must retain the original receipt identity"
    );
    assert_eq!(
        source_manifest.manifest_id,
        destination_manifest.manifest_id
    );
    assert_eq!(
        source_manifest.revision_ulid, destination_manifest.revision_ulid,
        "restore must preserve the selected immutable snapshot identity"
    );

    // The legacy salvage path globally sorts the same event inventory.  It is
    // intentionally a negative control: inventory equality alone does not
    // establish the accepted publication order.
    let salvage_backend = Arc::new(MemoryBackend::new());
    let salvage_storage = ScopedStorage::new(salvage_backend, TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&salvage_storage).await?;
    let salvage = MicroCompactor::new(salvage_storage.clone());
    let salvage_paths = futures::future::try_join_all(
        events
            .iter()
            .map(|event| write_event(&salvage_storage, event)),
    )
    .await?;
    salvage
        .salvage_from_ledger_manifest(LedgerRebuildManifest {
            event_paths: salvage_paths,
        })
        .await?;
    let (_, salvage_state) = salvage.load_state().await?;
    assert_ne!(
        source_state, salvage_state,
        "the global-sort salvage path must remain distinguishable from exact replay"
    );

    Ok(())
}

#[cfg(feature = "test-utils")]
fn shuffle_inventory(cut: &[u8]) -> Vec<u8> {
    #[derive(serde::Serialize)]
    struct Shuffled {
        #[serde(flatten)]
        metadata: serde_json::Map<String, serde_json::Value>,
        // RandomState gives the same retained bytes a different enumeration order.
        objects: std::collections::HashMap<String, String>,
    }
    let mut metadata: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(cut).unwrap();
    let objects = serde_json::from_value(metadata.remove("objects").unwrap()).unwrap();
    serde_json::to_vec(&Shuffled { metadata, objects }).unwrap()
}

#[cfg(feature = "test-utils")]
#[allow(clippy::indexing_slicing)]
fn generated_events(id_seeds: &[u32], clock_skew: &[u16]) -> Vec<OrchestrationEvent> {
    let primary_run = "run-generated-primary";
    let attempt = "attempt-generated-primary";
    let mut events = vec![
        run_triggered("placeholder", primary_run, "plan-generated-primary"),
        plan_created("placeholder", primary_run, "plan-generated-primary"),
        OrchestrationEvent::new_with_timestamp(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::TaskStarted {
                run_id: primary_run.to_string(),
                task_key: "extract".to_string(),
                attempt: 1,
                attempt_id: attempt.to_string(),
                worker_id: "worker-dr".to_string(),
            },
            Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
        ),
    ];
    events
        .extend((1..=12).map(|second| task_heartbeat("placeholder", primary_run, attempt, second)));
    events.extend([
        run_triggered(
            "placeholder",
            GENERATED_CANCELLED_RUN,
            "plan-generated-cancelled",
        ),
        plan_created(
            "placeholder",
            GENERATED_CANCELLED_RUN,
            "plan-generated-cancelled",
        ),
        run_cancel_requested("placeholder", GENERATED_CANCELLED_RUN),
    ]);
    let now = Utc::now().timestamp_millis().unsigned_abs();
    let last = events.len() - 1;
    for (index, event) in events.iter_mut().enumerate() {
        let entropy = (u64::from(id_seeds[index]) << 5) | u64::try_from(index).unwrap();
        let ms = match index {
            0 | 1 => now,
            _ if index == last => now,
            _ => now - u64::from(clock_skew[index]) * 1_000,
        };
        event.event_id = Ulid::from_parts(ms, u128::from(entropy)).to_string();
        if index == last {
            event.timestamp =
                chrono::DateTime::from_timestamp_millis(i64::try_from(ms).unwrap()).unwrap();
        }
    }
    events
}

#[cfg(feature = "test-utils")]
const GENERATED_CANCELLED_RUN: &str = "run-generated-cancelled";

#[cfg(feature = "test-utils")]
#[allow(clippy::indexing_slicing, clippy::too_many_lines)]
async fn check_generated_history(
    id_seeds: &[u32],
    clock_skew: &[u16],
    batch_breaks: &[bool],
) -> Result<()> {
    let source_backend = Arc::new(MemoryBackend::new());
    let source_storage = ScopedStorage::new(source_backend.clone(), TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&source_storage).await?;
    let source = MicroCompactor::new(source_storage.clone()).with_lease_expiry_fold_support(false);
    let events = generated_events(id_seeds, clock_skew);
    let mut write_order = (0..events.len()).collect::<Vec<_>>();
    write_order.sort_unstable_by_key(|index| id_seeds[*index]);
    let mut paths = vec![String::new(); events.len()];
    for index in write_order {
        paths[index] = write_event(&source_storage, &events[index]).await?;
    }

    // The capability-only boundary is selected before any dependent facts.
    let source = source.with_lease_expiry_fold_support(true);
    let mut batches = vec![Vec::new()];
    batches.extend(paths[..12].iter().map(|p| vec![p.clone()]));
    batches.push(Vec::new());
    let mut suffix = vec![paths[0].clone()];
    for (index, path) in paths[12..].iter().enumerate() {
        suffix.push(path.clone());
        if batch_breaks[index] || index >= 2 {
            batches.push(std::mem::take(&mut suffix));
        }
    }
    let lock_path = orchestration_compaction_lock_path();
    let source_lock = DistributedLock::new(source_backend, lock_path);
    let source_guard = source_lock
        .acquire(std::time::Duration::from_mins(1), 0)
        .await?;
    let mut accepted = Vec::new();
    for (index, batch) in batches.into_iter().enumerate() {
        let result = if index == 0 {
            source.compact_events(Vec::new()).await?
        } else {
            source
                .compact_events_fenced(
                    batch.clone(),
                    source_guard.fencing_token().sequence(),
                    lock_path,
                )
                .await?
        };
        // A retry can return the current head without selecting another occurrence.
        if accepted
            .last()
            .is_none_or(|(id, _)| id != &result.manifest_id)
        {
            let mut witness_paths = batch;
            witness_paths.sort();
            accepted.push((result.manifest_id, witness_paths));
        }
        if index == 3 {
            source.compact_events(vec![paths[2].clone()]).await?;
        }
    }
    source_guard.release().await?;
    let cut = shuffle_inventory(&source.export_selected_cut().await?);
    let (source_manifest, source_state) = MicroCompactor::new(source_storage).load_state().await?;
    assert!(source_manifest.base_snapshot.snapshot_id.is_some());
    assert!(source_state.runs[GENERATED_CANCELLED_RUN].cancel_requested);
    let destination_backend = Arc::new(ListTrackingBackend::new());
    let destination_storage = ScopedStorage::new(destination_backend.clone(), TENANT, WORKSPACE)?;
    let destination = MicroCompactor::new(destination_storage.clone());
    let lock = DistributedLock::new(destination_backend.clone(), lock_path);
    let guard = lock.acquire(std::time::Duration::from_mins(1), 0).await?;
    destination
        .restore_selected_cut(&cut, None, guard.fencing_token().sequence(), lock_path)
        .await?;
    let (destination_manifest, destination_state) = destination.load_state().await?;
    assert_eq!(source_state, destination_state);
    assert_eq!(
        serde_json::to_value(&source_manifest).unwrap(),
        serde_json::to_value(&destination_manifest).unwrap()
    );
    let mut revision = destination_manifest.clone();
    for (id, paths) in accepted.iter().rev() {
        assert_eq!(&revision.manifest_id, id);
        let witness = revision.publication_witness.as_ref().unwrap();
        assert_eq!(
            witness.events.iter().map(|e| &e.path).collect::<Vec<_>>(),
            paths.iter().collect::<Vec<_>>()
        );
        if let Some(parent) = &revision.previous_manifest_path {
            revision = serde_json::from_slice(&destination_storage.get_raw(parent).await?).unwrap();
        }
    }
    assert_eq!(
        destination_backend.list_calls(),
        0,
        "restore must not enumerate storage"
    );
    let (_, reloaded) = MicroCompactor::new(destination_storage)
        .load_state()
        .await?;
    assert_eq!(
        destination_state, reloaded,
        "cold reload must preserve the restored projection"
    );
    Ok(())
}

#[cfg(feature = "test-utils")]
proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]
    #[test]
    fn generated_accepted_history_restores_the_full_projection(
        id_seeds in prop::collection::vec(any::<u32>(), 18),
        clock_skew in prop::collection::vec(0_u16..3600,18),
        batch_breaks in prop::collection::vec(any::<bool>(), 6),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
            .block_on(check_generated_history(&id_seeds,&clock_skew,&batch_breaks)).unwrap();
    }
}

#[tokio::test]
async fn rebuild_orders_replay_by_event_id_when_event_timestamps_are_skewed() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&storage).await?;
    let compactor = MicroCompactor::new(storage.clone());

    let run_id = "run-dr-skewed-order";
    let plan_id = "plan-dr-skewed-order";

    let mut run_triggered = run_triggered("01J1DRREBUILD00000000000031", run_id, plan_id);
    run_triggered.timestamp = Utc.with_ymd_and_hms(2026, 2, 21, 12, 0, 10).unwrap();

    let mut plan_created = plan_created("01J1DRREBUILD00000000000032", run_id, plan_id);
    plan_created.timestamp = Utc.with_ymd_and_hms(2026, 2, 21, 12, 0, 0).unwrap();

    let run_path = write_event(&storage, &run_triggered).await?;
    let plan_path = write_event(&storage, &plan_created).await?;

    compactor
        .salvage_from_ledger_manifest(LedgerRebuildManifest {
            event_paths: vec![plan_path, run_path],
        })
        .await?;

    let (_, state) = compactor.load_state().await?;
    let run = state
        .runs
        .get(run_id)
        .expect("rebuild should create run row");
    assert_eq!(
        run.tasks_total, 1,
        "rebuild must use event_id order, not skewed wall-clock timestamps"
    );

    Ok(())
}

#[tokio::test]
async fn rebuild_accepts_legacy_task_finished_json_with_internal_partial_progress_blob()
-> Result<()> {
    let baseline_backend = Arc::new(MemoryBackend::new());
    let baseline_storage = ScopedStorage::new(baseline_backend, TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&baseline_storage).await?;
    let baseline_compactor = MicroCompactor::new(baseline_storage.clone());

    let rebuild_backend = Arc::new(MemoryBackend::new());
    let rebuild_storage = ScopedStorage::new(rebuild_backend, TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&rebuild_storage).await?;
    let rebuild_compactor = MicroCompactor::new(rebuild_storage.clone());

    let run_id = "run-dr-legacy-json";
    let plan_id = "plan-dr-legacy-json";

    let run_triggered = run_triggered("01J1DRREBUILD00000000000021", run_id, plan_id);
    let plan_created = plan_created("01J1DRREBUILD00000000000022", run_id, plan_id);
    let mut task_finished = OrchestrationEvent::new_with_timestamp_and_idempotency_key(
        TENANT,
        WORKSPACE,
        OrchestrationEventData::TaskFinished {
            run_id: run_id.to_string(),
            task_key: "extract".to_string(),
            attempt: 1,
            attempt_id: "01J1DRLEGACYATTEMPT000000".to_string(),
            worker_id: "worker-dr".to_string(),
            outcome: TaskOutcome::Succeeded,
            materialization_id: None,
            error_message: None,
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: Some("upload".to_string()),
            partial_progress_json: Some("{\"percent\":50}".to_string()),
            asset_key: None,
            partition_key: None,
            code_version: Some("git:legacy".to_string()),
        },
        "finished:run-dr-legacy-json:extract:1",
        Utc.with_ymd_and_hms(2026, 4, 9, 12, 0, 0).unwrap(),
    );
    task_finished.event_id = "01J1DRREBUILD00000000000023".to_string();

    let baseline_paths = vec![
        write_event(&baseline_storage, &run_triggered).await?,
        write_event(&baseline_storage, &plan_created).await?,
        write_event(&baseline_storage, &task_finished).await?,
    ];
    baseline_compactor.compact_events(baseline_paths).await?;

    let mut legacy_json =
        serde_json::to_value(&task_finished).expect("legacy event should serialize to JSON");
    legacy_json
        .as_object_mut()
        .expect("legacy envelope should be an object")
        .remove("correlation_id");
    legacy_json
        .get_mut("data")
        .and_then(serde_json::Value::as_object_mut)
        .expect("legacy data should be an object")
        .remove("code_version");

    let rebuild_paths = vec![
        write_event(&rebuild_storage, &run_triggered).await?,
        write_event(&rebuild_storage, &plan_created).await?,
        write_raw_event_json(
            &rebuild_storage,
            &task_finished.event_id,
            &serde_json::to_string_pretty(&legacy_json).expect("legacy JSON should render"),
        )
        .await?,
    ];

    rebuild_compactor
        .salvage_from_ledger_manifest(LedgerRebuildManifest {
            event_paths: rebuild_paths,
        })
        .await?;

    let (baseline_manifest, baseline_state) = baseline_compactor.load_state().await?;
    let (rebuild_manifest, rebuild_state) = rebuild_compactor.load_state().await?;

    assert_eq!(
        baseline_state.tasks, rebuild_state.tasks,
        "legacy stored task-finished JSON should replay equivalently"
    );
    assert_eq!(
        baseline_state.runs, rebuild_state.runs,
        "legacy stored task-finished JSON should preserve run state"
    );
    assert_eq!(
        baseline_manifest.watermarks.last_visible_event_id,
        rebuild_manifest.watermarks.last_visible_event_id,
        "legacy stored task-finished JSON should still advance replay watermarks"
    );

    Ok(())
}

#[tokio::test]
async fn rebuild_remains_correct_with_stale_watermark_and_without_ledger_listing() -> Result<()> {
    let backend = Arc::new(ListTrackingBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&ScopedStorage::new(
        backend.inner.clone(),
        TENANT,
        WORKSPACE,
    )?)
    .await?;
    let compactor = MicroCompactor::new(storage.clone());

    let run_id = "run-dr-stale";
    let plan_id = "plan-dr-stale";

    let first_event = run_triggered("01J1DRREBUILD00000000000011", run_id, plan_id);
    let second_event = plan_created("01J1DRREBUILD00000000000012", run_id, plan_id);

    let first_path = write_event(&storage, &first_event).await?;
    let second_path = write_event(&storage, &second_event).await?;
    compactor
        .compact_events(vec![first_path.clone(), second_path.clone()])
        .await?;

    let pointer_bytes = storage.get_raw(POINTER_PATH).await?;
    let pointer: OrchestrationManifestPointer =
        serde_json::from_slice(&pointer_bytes).expect("parse pointer");
    let manifest_bytes = storage.get_raw(&pointer.manifest_path).await?;
    let mut manifest: OrchestrationManifest =
        serde_json::from_slice(&manifest_bytes).expect("parse manifest");
    manifest.watermarks.last_processed_at = Utc::now() - Duration::minutes(30);

    storage
        .put_raw(
            &pointer.manifest_path,
            Bytes::from(serde_json::to_vec(&manifest).expect("serialize manifest")),
            WritePrecondition::None,
        )
        .await?;

    let third_event = task_finished(
        "01J1DRREBUILD00000000000013",
        run_id,
        "01J1DRREBUILDATTEMPT000000000001",
    );
    let third_path = write_event(&storage, &third_event).await?;

    backend.reset_list_calls();

    let rebuild_manifest = LedgerRebuildManifest {
        event_paths: vec![first_path.clone(), second_path.clone(), third_path.clone()],
    };
    compactor
        .salvage_from_ledger_manifest(rebuild_manifest)
        .await?;

    assert_eq!(backend.list_calls(), 0, "rebuild must not list ledger");

    let (manifest_after, state_after) = compactor.load_state().await?;
    assert_eq!(
        manifest_after.watermarks.last_visible_event_id.as_deref(),
        Some("01J1DRREBUILD00000000000013")
    );
    assert!(
        !state_after
            .idempotency_keys
            .contains_key(&third_event.idempotency_key),
        "rejected stale-attempt events must not consume idempotency keys"
    );

    Ok(())
}

#[tokio::test]
async fn rebuild_rejects_invalid_event_paths_as_invalid_input() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).expect("scoped storage");
    MicroCompactor::provision_workspace(&storage)
        .await
        .expect("new fixture workspace");
    let compactor = MicroCompactor::new(storage);

    let error = compactor
        .salvage_from_ledger_manifest(LedgerRebuildManifest {
            event_paths: vec!["ledger/orchestration/2026-02-21/".to_string()],
        })
        .await
        .expect_err("invalid event path must be rejected");

    assert!(matches!(
        error,
        FlowError::Core(arco_core::Error::InvalidInput(_))
    ));
}

#[tokio::test]
async fn rebuild_manifest_parse_error_is_invalid_input() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).expect("scoped storage");
    let compactor = MicroCompactor::new(storage.clone());

    let rebuild_manifest_path = "state/orchestration/rebuilds/invalid-manifest.json";
    storage
        .put_raw(
            rebuild_manifest_path,
            Bytes::from_static(br#"{"event_paths":"not-an-array"}"#),
            WritePrecondition::None,
        )
        .await
        .expect("write malformed rebuild manifest");

    let error = compactor
        .salvage_from_ledger_manifest_path(rebuild_manifest_path)
        .await
        .expect_err("invalid manifest payload must be rejected");

    assert!(matches!(
        error,
        FlowError::Core(arco_core::Error::InvalidInput(_))
    ));
}
