//! Replay of accepted run histories under the dependency-release rules.
//!
//! The first case folds a run accepted before the verified-output dependency
//! release rule existed. Its accepted plan and history have the old shape: the
//! frozen run event carries no dependency-release binding. ADR-020 forbids
//! changing the meaning of persisted events through an unversioned fold
//! change, so this history must fold to exactly the projection the fold
//! produced before the rule was added.
//! `fixtures/dependency_release_legacy_fold_v1.json` is that projection,
//! captured from the fold at base revision `f4e5ba26` (before the rule
//! existed) and compared here row for row.
//!
//! The second case binds the rule to the same plan and drives it through the
//! compactor, so the binding must survive the Parquet projection and a late
//! verification must release dependents in a later compaction.

// Test-target lint scope (#331): helpers signal failure by panicking.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arco_core::{MemoryBackend, ScopedStorage};
use arco_flow::orchestration::LedgerWriter;
use arco_flow::orchestration::accepted_plan::DEPENDENCY_RELEASE_LABEL;
use arco_flow::orchestration::accepted_plan::{AcceptedRunPlan, load_accepted_run_plan};
use arco_flow::orchestration::compactor::{FoldState, MicroCompactor, TaskState};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, OutputVisibilityState, OutputVisibilityUpdate,
    TaskDef, TaskOutcome, TriggerInfo,
};
use arco_flow::orchestration::flow_service::append_events_and_compact;
use arco_worker_contract::{ErrorCategory, PublicationDescriptor, TaskError, TaskOutput};
use chrono::{DateTime, Duration, TimeZone, Utc};
use serde_json::Value;
use ulid::Ulid;

const TENANT: &str = "tenant";
const WORKSPACE: &str = "workspace";
const RUN: &str = "run_legacy_release";
const PLAN: &str = "plan_legacy_release";
const PARTITION: &str = "2026-11-30";
const UP: &str = "analytics.up";
const SIDE: &str = "analytics.side";
const DOWN: &str = "analytics.down";
const TAIL: &str = "analytics.tail";

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 30, 12, 0, 0).unwrap()
}

/// Deterministic event identity and time for the `seq`-th ledger fact.
fn event(seq: u64, data: OrchestrationEventData) -> OrchestrationEvent {
    let timestamp = base_time() + Duration::seconds(i64::try_from(seq).unwrap());
    let millis = u64::try_from(timestamp.timestamp_millis()).unwrap();
    let mut event = OrchestrationEvent::new_with_timestamp(TENANT, WORKSPACE, data, timestamp);
    event.event_id = Ulid::from_parts(millis, u128::from(seq)).to_string();
    event
}

fn task(key: &str, depends_on: &[&str], requires_visible_output: bool) -> TaskDef {
    TaskDef {
        key: key.into(),
        depends_on: depends_on.iter().map(|key| (*key).to_string()).collect(),
        asset_key: Some(key.into()),
        partition_key: Some(PARTITION.into()),
        max_attempts: 3,
        heartbeat_timeout_sec: 300,
        requires_visible_output,
    }
}

/// An accepted plan in the shape every plan had before the dependency-release
/// binding existed: version 1, and no binding label on the run event.
fn old_shape_plan() -> AcceptedRunPlan {
    let run = event(
        0,
        OrchestrationEventData::RunTriggered {
            run_id: RUN.into(),
            plan_id: PLAN.into(),
            trigger: TriggerInfo::Manual {
                user_id: "user".into(),
            },
            root_assets: vec![TAIL.into()],
            run_key: Some("legacy-release".into()),
            labels: HashMap::from([("team".to_string(), "analytics".to_string())]),
            code_version: Some("legacy-v1".into()),
        },
    );
    let plan = event(
        1,
        OrchestrationEventData::PlanCreated {
            run_id: RUN.into(),
            plan_id: PLAN.into(),
            tasks: vec![
                task(UP, &[], true),
                task(SIDE, &[], false),
                task(DOWN, &[UP, SIDE], true),
                task(TAIL, &[DOWN], true),
            ],
        },
    );
    AcceptedRunPlan {
        version: 1,
        manifest: None,
        native_delta: None,
        events: vec![run, plan],
        task_payloads: [UP, SIDE, DOWN, TAIL]
            .into_iter()
            .map(|key| (key.to_string(), serde_json::json!({"asset": key})))
            .collect(),
    }
}

fn attempt_id(task_key: &str, attempt: u32) -> String {
    format!("{task_key}-attempt-{attempt}")
}

fn dispatched(seq: u64, task_key: &str, attempt: u32) -> OrchestrationEvent {
    event(
        seq,
        OrchestrationEventData::DispatchRequested {
            run_id: RUN.into(),
            task_key: task_key.into(),
            attempt,
            attempt_id: attempt_id(task_key, attempt),
            worker_queue: "default-queue".into(),
            dispatch_id: format!("dispatch:{RUN}:{task_key}:{attempt}"),
        },
    )
}

fn started(seq: u64, task_key: &str, attempt: u32) -> OrchestrationEvent {
    event(
        seq,
        OrchestrationEventData::TaskStarted {
            run_id: RUN.into(),
            task_key: task_key.into(),
            attempt,
            attempt_id: attempt_id(task_key, attempt),
            worker_id: "worker".into(),
        },
    )
}

fn descriptor(task_key: &str) -> PublicationDescriptor {
    let checksum = format!("{:064x}", task_key.len());
    PublicationDescriptor {
        version: 1,
        manifest_id: format!("sha256:{checksum}"),
        object_path: format!("outputs/{task_key}.parquet"),
        object_version: "v1".into(),
        checksum_sha256: checksum.clone(),
        byte_size: 64,
        format: "parquet".into(),
        schema_ref: format!("sha256:{checksum}#parquet-schema"),
        owner_evidence: None,
    }
}

fn output(task_key: &str, publication: Option<PublicationDescriptor>) -> TaskOutput {
    TaskOutput {
        materialization_id: Some(format!("mat-{task_key}")),
        row_count: Some(1),
        byte_size: Some(64),
        output_path: Some(format!("outputs/{task_key}.parquet")),
        delta_table: None,
        delta_version: None,
        delta_partition: None,
        output_visibility_state: None,
        published_at: None,
        publish_error: None,
        publication,
    }
}

/// A completion as the push callback records it: successful outputs carry a
/// pending visibility update when the task requires a visible output.
fn completed(
    seq: u64,
    task_key: &str,
    attempt: u32,
    outcome: TaskOutcome,
    publication: Option<PublicationDescriptor>,
    requires_visible_output: bool,
) -> OrchestrationEvent {
    let succeeded = outcome == TaskOutcome::Succeeded;
    let output_visibility =
        (succeeded && (publication.is_some() || requires_visible_output)).then(|| {
            OutputVisibilityUpdate {
                visibility_state: OutputVisibilityState::Pending,
                published_at: None,
                publish_error: None,
                publication: publication.clone(),
            }
        });
    let error = (!succeeded).then(|| TaskError {
        category: ErrorCategory::Infrastructure,
        message: "transient".into(),
        stack_trace: None,
        retryable: Some(true),
    });
    event(
        seq,
        OrchestrationEventData::TaskCompletionRecorded {
            run_id: RUN.into(),
            task_key: task_key.into(),
            attempt,
            attempt_id: attempt_id(task_key, attempt),
            worker_id: "worker".into(),
            outcome,
            materialization_id: succeeded.then(|| format!("mat-{task_key}")),
            error_message: (!succeeded).then(|| "transient".to_string()),
            output: succeeded.then(|| output(task_key, publication)),
            error,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: Some(task_key.into()),
            partition_key: Some(PARTITION.into()),
            code_version: Some("legacy-v1".into()),
            output_visibility,
        },
    )
}

fn visibility(
    seq: u64,
    task_key: &str,
    attempt: u32,
    state: OutputVisibilityState,
    publish_error: Option<&str>,
) -> OrchestrationEvent {
    let published_at =
        (state == OutputVisibilityState::Visible).then(|| base_time() + Duration::hours(1));
    event(
        seq,
        OrchestrationEventData::TaskOutputVisibilityChanged {
            run_id: RUN.into(),
            task_key: task_key.into(),
            attempt,
            attempt_id: attempt_id(task_key, attempt),
            visibility_state: state,
            published_at,
            publish_error: publish_error.map(ToString::to_string),
            publication: Some(descriptor(task_key)),
        },
    )
}

/// Worker history recorded under the old rule. `analytics.down` and
/// `analytics.tail` were dispatched while their upstream outputs were still
/// pending verification, and `analytics.up` later failed verification.
fn old_history() -> Vec<OrchestrationEvent> {
    use OutputVisibilityState::{Failed, Visible};
    use TaskOutcome::{Failed as Fail, Succeeded};
    vec![
        dispatched(10, UP, 1),
        dispatched(11, SIDE, 1),
        started(12, UP, 1),
        started(13, SIDE, 1),
        completed(14, SIDE, 1, Fail, None, false),
        dispatched(15, SIDE, 2),
        started(16, SIDE, 2),
        completed(17, SIDE, 2, Succeeded, None, false),
        // A missing publication: computation succeeded, output stays pending.
        completed(18, UP, 1, Succeeded, None, true),
        dispatched(19, DOWN, 1),
        started(20, DOWN, 1),
        completed(21, DOWN, 1, Succeeded, Some(descriptor(DOWN)), true),
        dispatched(22, TAIL, 1),
        visibility(23, DOWN, 1, Visible, None),
        visibility(24, UP, 1, Failed, Some("publication checksum mismatch")),
        started(25, TAIL, 1),
        completed(26, TAIL, 1, Succeeded, Some(descriptor(TAIL)), true),
        visibility(27, TAIL, 1, Visible, None),
    ]
}

/// The projection rows a fold produces, keyed and ordered deterministically.
fn snapshot(state: &FoldState) -> Value {
    fn rows<K: Ord + ToString, V: serde::Serialize>(rows: BTreeMap<K, &V>) -> Value {
        Value::Object(
            rows.into_iter()
                .map(|(key, row)| (key.to_string(), serde_json::to_value(row).unwrap()))
                .collect(),
        )
    }
    serde_json::json!({
        "runs": rows(state.runs.iter().map(|(k, v)| (k.clone(), v)).collect()),
        "tasks": rows(
            state
                .tasks
                .iter()
                .map(|((run, task), v)| (format!("{run}/{task}"), v))
                .collect()
        ),
        "dep_satisfaction": rows(
            state
                .dep_satisfaction
                .iter()
                .map(|((run, up, down), v)| (format!("{run}/{up}->{down}"), v))
                .collect()
        ),
        "partition_status": rows(
            state
                .partition_status
                .iter()
                .map(|((asset, partition), v)| (format!("{asset}@{partition}"), v))
                .collect()
        ),
        "dispatch_outbox": rows(state.dispatch_outbox.iter().map(|(k, v)| (k.clone(), v)).collect()),
        "catalog_run_index": rows(
            state
                .catalog_run_index
                .iter()
                .map(|((org, ws, run, task), v)| (format!("{org}/{ws}/{run}/{task}"), v))
                .collect()
        ),
        "idempotency_keys": rows(state.idempotency_keys.iter().map(|(k, v)| (k.clone(), v)).collect()),
    })
}

#[tokio::test]
async fn old_shape_history_folds_to_the_pre_rule_projection() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let sha256 = old_shape_plan().persist(&storage, RUN, PLAN).await.unwrap();
    let accepted = load_accepted_run_plan(&storage, RUN, PLAN, &sha256)
        .await
        .unwrap();

    let mut state = FoldState::new();
    for event in accepted
        .publication_events(&sha256)
        .iter()
        .chain(old_history().iter())
    {
        state.fold_event(event);
    }

    let expected: Value = serde_json::from_slice(include_bytes!(
        "fixtures/dependency_release_legacy_fold_v1.json"
    ))
    .unwrap();
    assert_eq!(snapshot(&state), expected);
}

#[tokio::test]
async fn bound_history_releases_dependents_only_after_verification_across_compactions() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let plan = old_shape_plan().with_verified_output_release().unwrap();
    let sha256 = plan.persist(&storage, RUN, PLAN).await.unwrap();
    let ledger = LedgerWriter::new(storage.clone());
    let load = || async {
        MicroCompactor::new(storage.clone())
            .load_state()
            .await
            .unwrap()
            .1
    };
    let task_state = |state: &FoldState, task_key: &str| {
        state.tasks[&(RUN.to_string(), task_key.to_string())].state
    };

    let mut first = plan.publication_events(&sha256);
    first.extend([
        dispatched(10, UP, 1),
        dispatched(11, SIDE, 1),
        started(12, UP, 1),
        started(13, SIDE, 1),
        completed(14, SIDE, 1, TaskOutcome::Succeeded, None, false),
        // Computation succeeded with no publication: the output is pending.
        completed(15, UP, 1, TaskOutcome::Succeeded, None, true),
    ]);
    append_events_and_compact(&ledger, None, first)
        .await
        .unwrap();

    let state = load().await;
    assert!(
        state.runs[RUN]
            .labels
            .contains_key(DEPENDENCY_RELEASE_LABEL)
    );
    assert_eq!(task_state(&state, UP), TaskState::Succeeded);
    assert_eq!(task_state(&state, DOWN), TaskState::Blocked);
    assert_eq!(
        state.tasks[&(RUN.to_string(), DOWN.to_string())].deps_satisfied_count,
        1,
        "only the computation-only upstream is released"
    );
    let up_partition = &state.partition_status[&(UP.to_string(), PARTITION.to_string())];
    assert_eq!(up_partition.last_materialization_run_id, None);

    // The publication is verified later, in a separate compaction.
    append_events_and_compact(
        &ledger,
        None,
        vec![visibility(16, UP, 1, OutputVisibilityState::Visible, None)],
    )
    .await
    .unwrap();

    let state = load().await;
    assert_eq!(task_state(&state, DOWN), TaskState::Ready);
    assert_eq!(task_state(&state, TAIL), TaskState::Blocked);
    let up_partition = &state.partition_status[&(UP.to_string(), PARTITION.to_string())];
    assert_eq!(
        up_partition.last_materialization_run_id.as_deref(),
        Some(RUN)
    );
    assert_eq!(
        up_partition.last_materialization_at,
        Some(base_time() + Duration::hours(1))
    );
}
