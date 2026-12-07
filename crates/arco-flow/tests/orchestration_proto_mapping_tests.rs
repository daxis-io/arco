#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
#![allow(missing_docs)]

use std::collections::HashMap;

use chrono::{TimeZone, Utc};

use arco_flow::orchestration::callbacks::{
    ErrorCategory as CallbackErrorCategory, PublicationDescriptor, PublicationOwnerEvidence,
    TaskError as CallbackTaskError, TaskMetrics as CallbackTaskMetrics,
    TaskOutput as CallbackTaskOutput,
};
use arco_flow::orchestration::compactor::fold::{
    RunRow, RunState as FoldRunState, TaskRow, TaskState as FoldTaskState,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, PartitionSelector, SourceRef, TaskOutcome,
};
use arco_flow::orchestration::proto::{
    event_from_proto_envelope, event_to_proto_envelope, fold_run_state_to_proto,
    fold_task_state_to_proto, task_row_to_proto_execution,
};
use arco_proto::arco::orchestration::v1::{
    OutputVisibilityState, RunState as ProtoRunState, TaskState as ProtoTaskState,
    orchestration_event_envelope,
};

fn base_task_row(state: FoldTaskState) -> TaskRow {
    TaskRow {
        fold_capabilities: std::collections::BTreeSet::default(),
        materialization_code_version: None,
        materialization_event_id: None,
        held_output_visibility: Vec::new(),
        run_id: "run-01".to_string(),
        task_key: "extract".to_string(),
        state,
        attempt: 1,
        attempt_id: Some("attempt-01".to_string()),
        started_at: Some(Utc.with_ymd_and_hms(2026, 4, 9, 12, 0, 5).unwrap()),
        completed_at: Some(Utc.with_ymd_and_hms(2026, 4, 9, 12, 1, 5).unwrap()),
        error_message: None,
        deps_total: 0,
        deps_satisfied_count: 0,
        max_attempts: 3,
        heartbeat_timeout_sec: 300,
        last_heartbeat_at: Some(Utc.with_ymd_and_hms(2026, 4, 9, 12, 0, 45).unwrap()),
        ready_at: Some(Utc.with_ymd_and_hms(2026, 4, 9, 12, 0, 0).unwrap()),
        asset_key: Some("default.raw.events".to_string()),
        partition_key: Some("date=d:2026-04-09".to_string()),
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
        row_version: "01JTESTTASKROW".to_string(),
    }
}

#[test]
fn automation_code_versions_proto_round_trip_preserves_source_metadata() {
    let events = [
        OrchestrationEvent::new(
            "tenant-01",
            "workspace-01",
            OrchestrationEventData::RunRequested {
                run_key: "sched:daily-orders:1776000000".to_string(),
                request_fingerprint: "sha256:run-request".to_string(),
                asset_selection: vec!["analytics.daily_orders".to_string()],
                partition_selection: Some(vec!["2026-05-31".to_string()]),
                trigger_source_ref: SourceRef::Schedule {
                    schedule_id: "daily-orders".to_string(),
                    tick_id: "daily-orders:1776000000".to_string(),
                },
                labels: HashMap::default(),
                code_version: Some("manifest-v1".to_string()),
            },
        ),
        OrchestrationEvent::new(
            "tenant-01",
            "workspace-01",
            OrchestrationEventData::ScheduleDefinitionUpserted {
                schedule_id: "daily-orders".to_string(),
                cron_expression: "0 0 * * *".to_string(),
                timezone: "UTC".to_string(),
                catchup_window_minutes: 0,
                asset_selection: vec!["analytics.daily_orders".to_string()],
                code_version: Some("manifest-v1".to_string()),
                max_catchup_ticks: 1,
                enabled: true,
            },
        ),
        OrchestrationEvent::new(
            "tenant-01",
            "workspace-01",
            OrchestrationEventData::BackfillCreated {
                backfill_id: "bf-01".to_string(),
                client_request_id: "request-01".to_string(),
                asset_selection: vec!["analytics.daily_orders".to_string()],
                code_version: Some("manifest-v1".to_string()),
                partition_selector: PartitionSelector::Range {
                    start: "2026-05-28".to_string(),
                    end: "2026-05-31".to_string(),
                },
                total_partitions: 4,
                chunk_size: 2,
                max_concurrent_runs: 2,
                parent_backfill_id: None,
            },
        ),
    ];

    for event in events {
        let envelope = event_to_proto_envelope(&event).expect("event should map to proto");
        envelope
            .validate_contract()
            .expect("mapped proto event should satisfy the orchestration contract");
        let roundtrip = event_from_proto_envelope("tenant-01", "workspace-01", &envelope)
            .expect("proto event should map back to runtime");

        match roundtrip.data {
            OrchestrationEventData::RunRequested { code_version, .. }
            | OrchestrationEventData::ScheduleDefinitionUpserted { code_version, .. }
            | OrchestrationEventData::BackfillCreated { code_version, .. } => {
                assert_eq!(code_version.as_deref(), Some("manifest-v1"));
            }
            other => panic!("unexpected event after roundtrip: {other:?}"),
        }
    }
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "one round trip exercises every optional callback and publication field"
)]
fn task_finished_proto_round_trip_preserves_typed_callback_payloads_without_public_json_escape_hatch()
 {
    let event = OrchestrationEvent::new(
        "tenant-01",
        "workspace-01",
        OrchestrationEventData::TaskFinished {
            run_id: "run-01".to_string(),
            task_key: "extract".to_string(),
            attempt: 1,
            attempt_id: "attempt-01".to_string(),
            worker_id: "worker-01".to_string(),
            outcome: TaskOutcome::Succeeded,
            materialization_id: Some("mat-01".to_string()),
            error_message: Some("boom".to_string()),
            output: Some(CallbackTaskOutput {
                materialization_id: Some("mat-01".to_string()),
                row_count: Some(25),
                byte_size: Some(512),
                output_path: Some("s3://bucket/out/part-000.parquet".to_string()),
                delta_table: Some("default.raw.events".to_string()),
                delta_version: Some(7),
                delta_partition: Some("date=d:2026-04-09".to_string()),
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                publication: Some(PublicationDescriptor {
                    version: 1,
                    manifest_id: format!("sha256:{}", "a".repeat(64)),
                    object_path: "outputs/part-000.parquet".to_string(),
                    object_version: "7".to_string(),
                    checksum_sha256: "a".repeat(64),
                    byte_size: 512,
                    format: "parquet".to_string(),
                    schema_ref: "schema://default.raw.events/v1".to_string(),
                    owner_evidence: Some(PublicationOwnerEvidence {
                        verified_at: Utc.with_ymd_and_hms(2026, 4, 9, 12, 1, 6).unwrap(),
                        object_version: "7".to_string(),
                        etag: Some("etag-7".to_string()),
                    }),
                }),
            }),
            error: Some(CallbackTaskError {
                category: CallbackErrorCategory::UserCode,
                message: "boom".to_string(),
                stack_trace: Some("trace".to_string()),
                retryable: Some(false),
            }),
            metrics: Some(CallbackTaskMetrics {
                cpu_time_ms: Some(42),
                peak_memory_bytes: Some(1024),
                io_read_bytes: Some(2048),
                io_write_bytes: Some(4096),
            }),
            cancelled_during_phase: None,
            partial_progress_json: Some("{\"percent\":50}".to_string()),
            asset_key: Some("default.raw.events".to_string()),
            partition_key: Some("date=d:2026-04-09".to_string()),
            code_version: Some("git:abc123".to_string()),
        },
    );

    let envelope = event_to_proto_envelope(&event).expect("event should map to proto");
    envelope
        .validate_contract()
        .expect("mapped proto event should satisfy the orchestration contract");

    let orchestration_event_envelope::Event::TaskFinished(task_finished) =
        envelope.event.as_ref().expect("task_finished payload")
    else {
        panic!("expected task_finished payload");
    };

    let callback_output = task_finished
        .callback_output
        .as_ref()
        .expect("callback_output should be present");
    assert_eq!(
        callback_output.delta_table.as_deref(),
        Some("default.raw.events")
    );
    assert_eq!(callback_output.delta_version, Some(7));
    assert_eq!(
        callback_output
            .publication
            .as_ref()
            .expect("publication")
            .object_version,
        "7"
    );

    let roundtrip = event_from_proto_envelope("tenant-01", "workspace-01", &envelope)
        .expect("proto event should map back to runtime");

    let OrchestrationEventData::TaskFinished {
        output,
        error,
        metrics,
        partial_progress_json,
        ..
    } = roundtrip.data
    else {
        panic!("expected task_finished runtime event");
    };

    assert_eq!(
        output
            .as_ref()
            .and_then(|value| value.delta_table.as_deref())
            .unwrap(),
        "default.raw.events"
    );
    assert_eq!(
        output.as_ref().and_then(|value| value.delta_version),
        Some(7)
    );
    assert_eq!(
        output
            .as_ref()
            .and_then(|value| value.publication.as_ref())
            .and_then(|value| value.owner_evidence.as_ref())
            .and_then(|value| value.etag.as_deref()),
        Some("etag-7")
    );
    assert_eq!(
        error.as_ref().map(|value| value.message.as_str()),
        Some("boom")
    );
    assert_eq!(
        metrics.as_ref().and_then(|value| value.cpu_time_ms),
        Some(42)
    );
    assert!(
        partial_progress_json.is_none(),
        "public proto round-trip should not preserve internal partial progress blobs"
    );
}

#[test]
fn task_finished_proto_round_trip_preserves_synthetic_failure_error_message() {
    let event = OrchestrationEvent::new(
        "tenant-01",
        "workspace-01",
        OrchestrationEventData::TaskFinished {
            run_id: "run-02".to_string(),
            task_key: "extract".to_string(),
            attempt: 3,
            attempt_id: "attempt-03".to_string(),
            worker_id: "arco_flow_automation_reconciler".to_string(),
            outcome: TaskOutcome::Failed,
            materialization_id: None,
            error_message: Some("heartbeat timed out".to_string()),
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: Some("default.raw.events".to_string()),
            partition_key: Some("date=d:2026-04-10".to_string()),
            code_version: Some("git:def456".to_string()),
        },
    );

    let envelope = event_to_proto_envelope(&event).expect("event should map to proto");
    let roundtrip = event_from_proto_envelope("tenant-01", "workspace-01", &envelope)
        .expect("proto event should map back to runtime");

    let OrchestrationEventData::TaskFinished {
        error_message,
        error,
        ..
    } = roundtrip.data
    else {
        panic!("expected task_finished runtime event");
    };

    assert_eq!(error_message.as_deref(), Some("heartbeat timed out"));
    assert!(
        error.is_none(),
        "synthetic failure should stay message-only"
    );
}

#[test]
fn task_finished_proto_round_trip_preserves_top_level_materialization_id_without_callback_output() {
    let event = OrchestrationEvent::new(
        "tenant-01",
        "workspace-01",
        OrchestrationEventData::TaskFinished {
            run_id: "run-03".to_string(),
            task_key: "extract".to_string(),
            attempt: 1,
            attempt_id: "attempt-01".to_string(),
            worker_id: "worker-03".to_string(),
            outcome: TaskOutcome::Succeeded,
            materialization_id: Some("mat-03".to_string()),
            error_message: None,
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: Some("default.raw.events".to_string()),
            partition_key: Some("date=d:2026-04-11".to_string()),
            code_version: Some("git:ghi789".to_string()),
        },
    );

    let envelope = event_to_proto_envelope(&event).expect("event should map to proto");
    let roundtrip = event_from_proto_envelope("tenant-01", "workspace-01", &envelope)
        .expect("proto event should map back to runtime");

    let OrchestrationEventData::TaskFinished {
        materialization_id,
        output,
        ..
    } = roundtrip.data
    else {
        panic!("expected task_finished runtime event");
    };

    assert_eq!(materialization_id.as_deref(), Some("mat-03"));
    assert_eq!(
        output
            .as_ref()
            .and_then(|value| value.materialization_id.as_deref()),
        Some("mat-03")
    );
}

#[test]
fn fold_state_mapping_tracks_public_proto_states_without_old_api_collapsing() {
    let pending_run = RunRow {
        fold_capabilities: std::collections::BTreeSet::default(),
        run_id: "run-01".to_string(),
        plan_id: "plan-01".to_string(),
        state: FoldRunState::Triggered,
        run_key: None,
        labels: HashMap::default(),
        code_version: None,
        cancel_requested: false,
        tasks_total: 1,
        tasks_completed: 0,
        tasks_succeeded: 0,
        tasks_failed: 0,
        tasks_skipped: 0,
        tasks_cancelled: 0,
        triggered_at: Utc.with_ymd_and_hms(2026, 4, 9, 12, 0, 0).unwrap(),
        completed_at: None,
        row_version: "01JTESTRUNROW".to_string(),
    };
    assert_eq!(
        fold_run_state_to_proto(&pending_run),
        ProtoRunState::Pending
    );

    let cancelling_run = RunRow {
        cancel_requested: true,
        state: FoldRunState::Running,
        ..pending_run
    };
    assert_eq!(
        fold_run_state_to_proto(&cancelling_run),
        ProtoRunState::Cancelling
    );

    assert_eq!(
        fold_task_state_to_proto(&base_task_row(FoldTaskState::Blocked)),
        ProtoTaskState::Pending
    );
    assert_eq!(
        fold_task_state_to_proto(&base_task_row(FoldTaskState::Ready)),
        ProtoTaskState::Ready
    );
    assert_eq!(
        fold_task_state_to_proto(&base_task_row(FoldTaskState::Dispatched)),
        ProtoTaskState::Dispatched
    );
    assert_eq!(
        fold_task_state_to_proto(&base_task_row(FoldTaskState::RetryWait)),
        ProtoTaskState::RetryWait
    );
}

#[test]
fn task_row_public_output_uses_task_output_visibility_contract_not_callback_payload_shape() {
    let mut task = base_task_row(FoldTaskState::Succeeded);
    task.materialization_id = Some("mat-01".to_string());
    task.delta_table = Some("default.raw.events".to_string());
    task.delta_version = Some(7);
    task.delta_partition = Some("date=d:2026-04-09".to_string());

    let execution = task_row_to_proto_execution(&task);
    let output = execution.output.expect("task execution output");

    assert_eq!(output.materialization_id.as_deref(), Some("mat-01"));
    assert_eq!(
        OutputVisibilityState::try_from(output.visibility_state).unwrap(),
        OutputVisibilityState::Pending
    );
    assert!(
        output.files.is_empty(),
        "public output must not leak callback files"
    );
    assert!(
        output.row_count.is_none(),
        "public output must not reuse callback stats"
    );
    assert!(
        output.byte_size.is_none(),
        "public output must not reuse callback stats"
    );
    assert!(output.published_at.is_none());
    assert!(output.publish_error.is_none());
    output
        .validate_contract()
        .expect("derived public output should satisfy the proto contract");
}

/// The dependency-release binding is server-authored. The protobuf envelope
/// has no field that carries it, so a run or plan event a client submits as
/// protobuf always maps to an event without fold capabilities, even when it
/// was encoded from a server event that had them.
#[test]
fn client_protobuf_run_and_plan_events_cannot_carry_the_binding() {
    use arco_flow::orchestration::events::{TaskDef, TriggerInfo};
    use arco_flow::orchestration::fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;

    let bound = |data| {
        let mut event = OrchestrationEvent::new("tenant-01", "workspace-01", data);
        event
            .fold_capabilities
            .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
        event
    };
    let events = [
        bound(OrchestrationEventData::RunTriggered {
            run_id: "run-01".to_string(),
            plan_id: "plan-01".to_string(),
            trigger: TriggerInfo::Manual {
                user_id: "user-01".to_string(),
            },
            root_assets: vec!["analytics.daily_orders".to_string()],
            run_key: None,
            labels: HashMap::default(),
            code_version: None,
        }),
        bound(OrchestrationEventData::PlanCreated {
            run_id: "run-01".to_string(),
            plan_id: "plan-01".to_string(),
            tasks: vec![TaskDef {
                key: "analytics.daily_orders".to_string(),
                depends_on: Vec::new(),
                asset_key: Some("analytics.daily_orders".to_string()),
                partition_key: None,
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        }),
    ];
    for event in events {
        let envelope = event_to_proto_envelope(&event).expect("event should map to proto");
        envelope
            .validate_contract()
            .expect("mapped proto event should satisfy the orchestration contract");
        let client = event_from_proto_envelope("tenant-01", "workspace-01", &envelope)
            .expect("proto event should map back to runtime");
        assert_eq!(client.event_type, event.event_type);
        assert!(
            client.fold_capabilities.is_empty(),
            "{} kept a binding",
            client.event_type
        );
    }
}
