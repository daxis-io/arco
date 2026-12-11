//! Runtime orchestration end-to-end tests for automation reconciliation.
//!
//! Focus: `RunRequested` durable intent must be bridged into
//! `RunTriggered` + `PlanCreated` idempotently by the runtime processor.

use std::collections::HashMap;
use std::sync::Arc;

use arco_core::{ApiPaths, ScopedStorage, WritePrecondition, storage::MemoryBackend};
use bytes::Bytes;
use chrono::{TimeZone, Utc};

use arco_flow::orchestration::accepted_plan::{
    ACCEPTED_PLAN_SHA256_LABEL, populate_accepted_payload,
};
use arco_flow::orchestration::compactor::FoldState;
use arco_flow::orchestration::compactor::MicroCompactor;
use arco_flow::orchestration::compactor::fold::{
    RunKeyIndexRow, RunRow, RunState, ScheduleTickRow, SensorEvalRow,
};
use arco_flow::orchestration::controllers::{
    BackfillController, PartitionResolver, PlanBackfillChunkRequest, RunRequestProcessor,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, PartitionSelector, RunRequest, SensorEvalStatus,
    TickStatus, TriggerInfo, TriggerSource,
};
use arco_flow::orchestration::flow_service::append_events_and_compact;
use arco_flow::orchestration::ledger::LedgerWriter;
use arco_flow::orchestration::worker_contract::{
    DispatchEnvelopeSpec, dispatch_envelope_for_attempt,
};

#[derive(Debug)]
struct NoRangeResolver;

impl PartitionResolver for NoRangeResolver {
    fn count_range(&self, _: &str, _: &str, _: &str) -> u32 {
        0
    }
    fn list_range_chunk(&self, _: &str, _: &str, _: &str, _: u32, _: u32) -> Vec<String> {
        Vec::new()
    }
}

#[tokio::test]
async fn operator_pause_survives_l0_reload_after_newer_chunk_progress() {
    use arco_flow::orchestration::events::BackfillState;
    let storage = ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        "tenant-abc",
        "workspace-prod",
    )
    .unwrap();
    MicroCompactor::provision_workspace(&storage).await.unwrap();
    let ledger = LedgerWriter::new(storage.clone());
    let compactor = MicroCompactor::new(storage);
    let timestamp = ulid::Ulid::new().timestamp_ms();
    let mut created = OrchestrationEvent::new(
        "tenant-abc",
        "workspace-prod",
        OrchestrationEventData::BackfillCreated {
            backfill_id: "bf_l0".into(),
            client_request_id: "request".into(),
            asset_selection: vec!["a.total".into()],
            code_version: None,
            partition_selector: PartitionSelector::Explicit {
                partition_keys: vec!["region=s:YQ".into()],
            },
            total_partitions: 1,
            chunk_size: 1,
            max_concurrent_runs: 1,
            parent_backfill_id: None,
        },
    );
    created.event_id = ulid::Ulid::from_parts(timestamp, 1).to_string();
    let mut pause = OrchestrationEvent::new(
        "tenant-abc",
        "workspace-prod",
        OrchestrationEventData::BackfillStateChanged {
            backfill_id: "bf_l0".into(),
            from_state: BackfillState::Running,
            to_state: BackfillState::Paused,
            state_version: 2,
            changed_by: Some("operator".into()),
        },
    );
    pause.event_id = ulid::Ulid::from_parts(timestamp, 2).to_string();
    let mut progress = OrchestrationEvent::new(
        "tenant-abc",
        "workspace-prod",
        OrchestrationEventData::BackfillChunkPlanned {
            backfill_id: "bf_l0".into(),
            chunk_id: "bf_l0:0".into(),
            chunk_index: 0,
            partition_keys: vec!["region=s:YQ".into()],
            run_key: "backfill:bf_l0:chunk:0".into(),
            request_fingerprint: "fp".into(),
        },
    );
    progress.event_id = ulid::Ulid::from_parts(timestamp, 3).to_string();
    append_events_and_compact(&ledger, None, vec![created, progress.clone()])
        .await
        .unwrap();
    append_events_and_compact(&ledger, None, vec![pause.clone()])
        .await
        .unwrap();
    let (_, loaded) = compactor.load_state().await.unwrap();
    let row = &loaded.backfills["bf_l0"];
    assert_eq!(row.state, BackfillState::Paused);
    assert!(row.row_version >= progress.event_id);
    assert_eq!(row.state_version, 2);
    append_events_and_compact(&ledger, None, vec![pause])
        .await
        .unwrap();
    let (_, replayed) = compactor.load_state().await.unwrap();
    assert_eq!(replayed.backfills["bf_l0"].state_version, 2);
}

// G0-AUTO-DEPS, G0-AUTO-PLAN and G0-BACKFILL-PARTITIONS.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn backfill_persists_partitioned_graphs_and_worker_payloads() {
    let storage = manifest_storage().await;
    let manifest = br#"{"manifestId":"m1","tenantId":"tenant-abc","workspaceId":"workspace-prod","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"a","name":"first"},"id":"1"},{"key":{"namespace":"a","name":"second"},"id":"2"},{"key":{"namespace":"a","name":"joined"},"id":"3","dependencies":[{"upstreamKey":{"namespace":"a","name":"first"}},{"upstreamKey":{"namespace":"a","name":"second"}}]},{"key":{"namespace":"a","name":"total"},"id":"4","publishesOutput":false,"partitioning":{"dimensions":[{"name":"region","kind":"static","values":["a","b","c"]}]},"dependencies":[{"upstreamKey":{"namespace":"a","name":"joined"}}]}]}"#;
    storage
        .put_raw(
            &ApiPaths::manifest_path("m1"),
            Bytes::from_static(manifest),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    let ledger = LedgerWriter::new(storage.clone());
    let compactor = MicroCompactor::new(storage.clone());
    let partitions = vec![
        "region=s:YQ".to_string(),
        "region=s:Yg".to_string(),
        "region=s:Yw".to_string(),
    ];
    let assets = vec!["a.total".to_string()];
    let created = OrchestrationEvent::new(
        "tenant-abc",
        "workspace-prod",
        OrchestrationEventData::BackfillCreated {
            backfill_id: "bf".into(),
            client_request_id: "request".into(),
            asset_selection: assets.clone(),
            code_version: None,
            partition_selector: PartitionSelector::Explicit {
                partition_keys: partitions.clone(),
            },
            total_partitions: 3,
            chunk_size: 10,
            max_concurrent_runs: 3,
            parent_backfill_id: None,
        },
    );
    let mut intents = vec![created];
    intents.extend(
        BackfillController::new(Arc::new(NoRangeResolver))
            .plan_chunk(PlanBackfillChunkRequest {
                backfill_id: "bf",
                chunk_index: 0,
                partition_keys: &partitions,
                asset_selection: &assets,
                code_version: None,
                tenant_id: "tenant-abc",
                workspace_id: "workspace-prod",
            })
            .into_iter()
            .take(2),
    );
    append_events_and_compact(&ledger, None, intents)
        .await
        .unwrap();
    let (_, partial) = compactor.load_state().await.unwrap();
    let recovered = BackfillController::recover_missing_requests(&partial).unwrap();
    assert_eq!(recovered.len(), 2);
    let replayed_keys = BackfillController::recover_missing_requests(&partial)
        .unwrap()
        .into_iter()
        .map(|event| match event.data {
            OrchestrationEventData::RunRequested { run_key, .. } => run_key,
            _ => panic!("expected a recovered request"),
        })
        .collect::<Vec<_>>();
    let keys = recovered
        .iter()
        .map(|event| match &event.data {
            OrchestrationEventData::RunRequested { run_key, .. } => run_key.clone(),
            _ => panic!("expected a recovered request"),
        })
        .collect::<Vec<_>>();
    assert_eq!(keys, replayed_keys);
    append_events_and_compact(&ledger, None, recovered)
        .await
        .unwrap();
    let (_, pending) = compactor.load_state().await.unwrap();
    assert!(
        BackfillController::recover_missing_requests(&pending)
            .unwrap()
            .is_empty()
    );
    let processor = RunRequestProcessor::new();
    let plans = processor
        .reconcile_accepted(&storage, &pending)
        .await
        .unwrap();
    let mut frozen_bytes = Vec::new();
    for event in &plans {
        if let OrchestrationEventData::PlanCreated { plan_id, .. } = &event.data {
            let path = format!("accepted_plans/{plan_id}.json");
            frozen_bytes.push((path.clone(), storage.get_raw(&path).await.unwrap()));
        }
    }
    storage
        .put_raw(
            ApiPaths::manifest_latest_index_path(),
            Bytes::from_static(
                br#"{"latestManifestId":"newer","deployedAt":"2025-01-01T00:00:00Z"}"#,
            ),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    let replay = processor
        .reconcile_accepted(&storage, &pending)
        .await
        .unwrap();
    assert_eq!(
        arco_core::canonical_json::to_canonical_bytes(&plans).unwrap(),
        arco_core::canonical_json::to_canonical_bytes(&replay).unwrap()
    );
    for (path, bytes) in frozen_bytes {
        assert_eq!(storage.get_raw(&path).await.unwrap(), bytes);
    }
    append_events_and_compact(&ledger, None, plans)
        .await
        .unwrap();
    let (_, state) = compactor.load_state().await.unwrap();
    assert_eq!(state.runs.len(), 3);
    let mut found = std::collections::BTreeSet::new();
    for run in state.runs.values() {
        assert!(run.labels.contains_key(ACCEPTED_PLAN_SHA256_LABEL));
        assert_eq!(
            state
                .dep_satisfaction
                .values()
                .filter(|edge| edge.run_id == run.run_id)
                .count(),
            0
        );
        let task = state
            .tasks
            .get(&(run.run_id.clone(), "a.total".into()))
            .unwrap();
        assert!(!task.requires_visible_output);
        found.insert(task.partition_key.clone().unwrap());
        let mut envelope = dispatch_envelope_for_attempt(
            DispatchEnvelopeSpec {
                tenant_id: "tenant-abc".into(),
                workspace_id: "workspace-prod".into(),
                run_id: run.run_id.clone(),
                task_key: "a.total".into(),
                attempt: 1,
                attempt_id: "attempt".into(),
                dispatch_id: "dispatch".into(),
                worker_queue: "default".into(),
                callback_base_url: "http://localhost".into(),
                task_token: "token".into(),
                token_expires_at: Utc::now(),
            },
            Some(task),
        );
        populate_accepted_payload(&storage, run, &mut envelope)
            .await
            .unwrap();
        assert_eq!(envelope.payload["manifest"]["manifestId"], "m1");
        assert_eq!(envelope.payload["asset"]["publishesOutput"], false);
        assert_eq!(envelope.partition_key, task.partition_key);
    }
    assert_eq!(found, partitions.into_iter().collect());
    assert!(
        processor
            .reconcile_accepted(&storage, &state)
            .await
            .unwrap()
            .is_empty()
    );
}

#[allow(clippy::unwrap_used)]
async fn manifest_storage() -> ScopedStorage {
    let storage = ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        "tenant-abc",
        "workspace-prod",
    )
    .unwrap();
    MicroCompactor::provision_workspace(&storage).await.unwrap();
    storage
        .put_raw(
            ApiPaths::manifest_latest_index_path(),
            Bytes::from_static(br#"{"latestManifestId":"m1","deployedAt":"2025-01-01T00:00:00Z"}"#),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    storage.put_raw(&ApiPaths::manifest_path("m1"), Bytes::from_static(br#"{"manifestId":"m1","tenantId":"tenant-abc","workspaceId":"workspace-prod","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"analytics","name":"daily_summary"},"id":"daily"},{"key":{"namespace":"raw","name":"events"},"id":"events","partitioning":{"dimensions":[{"name":"date","kind":"time","granularity":"day"}]}}]}"#), WritePrecondition::None).await.unwrap();
    storage
}

fn seed_run_key_index(
    state: &mut FoldState,
    run_key: &str,
    run_id: &str,
    request_fingerprint: &str,
) {
    state.run_key_index.insert(
        run_key.to_string(),
        RunKeyIndexRow {
            tenant_id: "tenant-abc".to_string(),
            workspace_id: "workspace-prod".to_string(),
            run_key: run_key.to_string(),
            run_id: run_id.to_string(),
            request_fingerprint: request_fingerprint.to_string(),
            code_version: None,
            created_at: Utc.with_ymd_and_hms(2025, 1, 15, 10, 0, 0).unwrap(),
            row_version: "evt_runreq_idx".to_string(),
        },
    );
}

#[tokio::test]
async fn run_request_processor_emits_run_events_for_schedule_source() {
    let run_key = "sched:sched_01:1736935200";
    let run_id = "run_sched_01";
    let request_fingerprint = "fp_sched_01";
    let tick_id = "sched_01:1736935200";

    let mut state = FoldState::new();
    seed_run_key_index(&mut state, run_key, run_id, request_fingerprint);

    state.schedule_ticks.insert(
        tick_id.to_string(),
        ScheduleTickRow {
            tenant_id: "tenant-abc".to_string(),
            workspace_id: "workspace-prod".to_string(),
            tick_id: tick_id.to_string(),
            schedule_id: "sched_01".to_string(),
            scheduled_for: Utc.with_ymd_and_hms(2025, 1, 15, 10, 0, 0).unwrap(),
            definition_version: "def_v1".to_string(),
            asset_selection: vec!["analytics.daily_summary".to_string()],
            partition_selection: None,
            status: TickStatus::Triggered,
            run_key: Some(run_key.to_string()),
            run_id: None,
            request_fingerprint: Some(request_fingerprint.to_string()),
            row_version: "evt_tick".to_string(),
        },
    );

    let processor = RunRequestProcessor::new();
    let events = processor
        .reconcile_accepted(&manifest_storage().await, &state)
        .await
        .unwrap();

    assert_eq!(
        events.len(),
        2,
        "schedule-backed RunRequested should emit RunTriggered + PlanCreated"
    );

    match &events[0].data {
        OrchestrationEventData::RunTriggered {
            run_id: event_run_id,
            run_key: event_run_key,
            trigger,
            root_assets,
            ..
        } => {
            assert_eq!(event_run_id, run_id);
            assert_eq!(event_run_key.as_deref(), Some(run_key));
            assert_eq!(
                root_assets.as_slice(),
                ["analytics.daily_summary".to_string()].as_slice()
            );
            assert!(
                matches!(
                    trigger,
                    TriggerInfo::Cron { schedule_id } if schedule_id == "sched_01"
                ),
                "schedule sources should be emitted as cron triggers"
            );
        }
        other => panic!("expected RunTriggered first, got {other:?}"),
    }

    match &events[1].data {
        OrchestrationEventData::PlanCreated {
            run_id: event_run_id,
            tasks,
            ..
        } => {
            assert_eq!(event_run_id, run_id);
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].key, "analytics.daily_summary");
        }
        other => panic!("expected PlanCreated second, got {other:?}"),
    }
}

#[tokio::test]
async fn run_request_processor_rejects_existing_run_without_frozen_proof() {
    let run_key = "sched:sched_02:1736938800";
    let run_id = "run_sched_02";
    let request_fingerprint = "fp_sched_02";

    let mut state = FoldState::new();
    seed_run_key_index(&mut state, run_key, run_id, request_fingerprint);

    state.runs.insert(
        run_id.to_string(),
        RunRow {
            fold_capabilities: std::collections::BTreeSet::default(),
            run_id: run_id.to_string(),
            plan_id: "plan_existing".to_string(),
            state: RunState::Running,
            run_key: Some(run_key.to_string()),
            labels: HashMap::new(),
            code_version: None,
            cancel_requested: false,
            tasks_total: 1,
            tasks_completed: 0,
            tasks_succeeded: 0,
            tasks_failed: 0,
            tasks_skipped: 0,
            tasks_cancelled: 0,
            triggered_at: Utc.with_ymd_and_hms(2025, 1, 15, 10, 0, 0).unwrap(),
            completed_at: None,
            row_version: "evt_existing_run".to_string(),
        },
    );

    let processor = RunRequestProcessor::new();
    let events = processor
        .reconcile_accepted(&manifest_storage().await, &state)
        .await
        .unwrap();
    assert!(matches!(
        events.as_slice(),
        [OrchestrationEvent {
            data: OrchestrationEventData::RunRequestRejected { reason, .. },
            ..
        }] if reason == "FrozenPlanMissing"
    ));
}

#[tokio::test]
async fn run_request_processor_uses_sensor_eval_request_payload() {
    let run_key = "sensor:sensor_01:poll:cursor_v2";
    let run_id = "run_sensor_01";
    let request_fingerprint = "fp_sensor_01";

    let mut state = FoldState::new();
    seed_run_key_index(&mut state, run_key, run_id, request_fingerprint);

    state.sensor_evals.insert(
        "eval_sensor_01".to_string(),
        SensorEvalRow {
            tenant_id: "tenant-abc".to_string(),
            workspace_id: "workspace-prod".to_string(),
            eval_id: "eval_sensor_01".to_string(),
            sensor_id: "sensor_01".to_string(),
            cursor_before: Some("cursor_v1".to_string()),
            cursor_after: Some("cursor_v2".to_string()),
            expected_state_version: Some(3),
            trigger_source: TriggerSource::Poll {
                poll_epoch: 1_736_935_200,
            },
            run_requests: vec![RunRequest {
                run_key: run_key.to_string(),
                request_fingerprint: request_fingerprint.to_string(),
                asset_selection: vec!["raw.events".to_string()],
                partition_selection: Some(vec!["date=d:2025-01-15".to_string()]),
                code_version: None,
            }],
            status: SensorEvalStatus::Triggered,
            evaluated_at: Utc.with_ymd_and_hms(2025, 1, 15, 10, 0, 0).unwrap(),
            row_version: "evt_sensor_eval".to_string(),
        },
    );

    let processor = RunRequestProcessor::new();
    let events = processor
        .reconcile_accepted(&manifest_storage().await, &state)
        .await
        .unwrap();

    assert_eq!(events.len(), 2);

    match &events[0].data {
        OrchestrationEventData::RunTriggered {
            run_id: event_run_id,
            run_key: event_run_key,
            trigger,
            root_assets,
            ..
        } => {
            assert_eq!(event_run_id, run_id);
            assert_eq!(event_run_key.as_deref(), Some(run_key));
            assert_eq!(
                root_assets.as_slice(),
                ["raw.events".to_string()].as_slice()
            );
            assert!(
                matches!(
                    trigger,
                    TriggerInfo::Sensor { sensor_id, cursor }
                    if sensor_id == "sensor_01" && cursor == "cursor_v2"
                ),
                "sensor sources should preserve sensor_id and cursor context"
            );
        }
        other => panic!("expected RunTriggered first, got {other:?}"),
    }

    match &events[1].data {
        OrchestrationEventData::PlanCreated { tasks, .. } => {
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].partition_key.as_deref(), Some("date=d:2025-01-15"));
        }
        other => panic!("expected PlanCreated second, got {other:?}"),
    }
}
