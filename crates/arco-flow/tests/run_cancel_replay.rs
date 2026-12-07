//! Replay of run cancellation for runs without the verified-output binding.
//!
//! A run bound to `dependency_release.verified_output.v1` whose tasks have all
//! finished, and that only awaits owner verification of an output, ignores a
//! cancellation request. That rule must not reach any other run: every run
//! accepted without the binding, including every history recorded before the
//! binding existed, must fold a cancellation exactly as before.
//!
//! `fixtures/run_cancel_ungated_fold_v1.json` is the projection the fold
//! produced for this history at main `74085e3e`, before the rule existed. The
//! history covers a cancellation after every task finished with outputs still
//! pending verification, a cancellation while a task executes, and a
//! cancellation before the run has a plan. Each is followed by the late
//! verification facts a worker can still record.

// Test-target lint scope (#331): helpers signal failure by panicking.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::collections::{BTreeMap, HashMap};

use arco_flow::orchestration::compactor::FoldState;
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, OutputVisibilityState, OutputVisibilityUpdate,
    TaskDef, TaskOutcome, TriggerInfo,
};
use chrono::{DateTime, Duration, TimeZone, Utc};
use serde_json::Value;
use ulid::Ulid;

const TENANT: &str = "tenant";
const WORKSPACE: &str = "workspace";
const PARTITION: &str = "2026-12-06";
/// Every task finished; its required outputs await verification.
const FINISHED: &str = "run_cancel_after_finish";
/// A task is executing when the cancellation arrives.
const EXECUTING: &str = "run_cancel_while_executing";
/// The cancellation arrives before the run has a plan.
const UNPLANNED: &str = "run_cancel_before_plan";

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 6, 12, 0, 0).unwrap()
}

/// Deterministic event identity and time for the `seq`-th ledger fact.
fn event(seq: u64, data: OrchestrationEventData) -> OrchestrationEvent {
    let timestamp = base_time() + Duration::seconds(i64::try_from(seq).unwrap());
    let millis = u64::try_from(timestamp.timestamp_millis()).unwrap();
    let mut event = OrchestrationEvent::new_with_timestamp(TENANT, WORKSPACE, data, timestamp);
    event.event_id = Ulid::from_parts(millis, u128::from(seq)).to_string();
    event
}

fn triggered(seq: u64, run_id: &str) -> OrchestrationEvent {
    event(
        seq,
        OrchestrationEventData::RunTriggered {
            run_id: run_id.into(),
            plan_id: format!("plan-{run_id}"),
            trigger: TriggerInfo::Manual {
                user_id: "operator".into(),
            },
            root_assets: vec![],
            run_key: None,
            labels: HashMap::new(),
            code_version: Some("code-v1".into()),
        },
    )
}

/// Plans `up` and `down` (which depends on `up`), both requiring a visible
/// output.
fn planned(seq: u64, run_id: &str) -> OrchestrationEvent {
    let task = |key: &str, depends_on: &[&str]| TaskDef {
        key: key.into(),
        depends_on: depends_on.iter().map(|key| (*key).to_string()).collect(),
        asset_key: Some(format!("{run_id}.{key}")),
        partition_key: Some(PARTITION.into()),
        max_attempts: 3,
        heartbeat_timeout_sec: 300,
        requires_visible_output: true,
    };
    event(
        seq,
        OrchestrationEventData::PlanCreated {
            run_id: run_id.into(),
            plan_id: format!("plan-{run_id}"),
            tasks: vec![task("up", &[]), task("down", &["up"])],
        },
    )
}

fn attempt_id(run_id: &str, task_key: &str) -> String {
    format!("{run_id}-{task_key}-1")
}

fn dispatched(seq: u64, run_id: &str, task_key: &str) -> OrchestrationEvent {
    event(
        seq,
        OrchestrationEventData::DispatchRequested {
            run_id: run_id.into(),
            task_key: task_key.into(),
            attempt: 1,
            attempt_id: attempt_id(run_id, task_key),
            worker_queue: "default-queue".into(),
            dispatch_id: format!("dispatch:{run_id}:{task_key}:1"),
        },
    )
}

fn started(seq: u64, run_id: &str, task_key: &str) -> OrchestrationEvent {
    event(
        seq,
        OrchestrationEventData::TaskStarted {
            run_id: run_id.into(),
            task_key: task_key.into(),
            attempt: 1,
            attempt_id: attempt_id(run_id, task_key),
            worker_id: "worker".into(),
        },
    )
}

/// A successful completion whose required output is pending verification.
fn succeeded(seq: u64, run_id: &str, task_key: &str) -> OrchestrationEvent {
    event(
        seq,
        OrchestrationEventData::TaskCompletionRecorded {
            run_id: run_id.into(),
            task_key: task_key.into(),
            attempt: 1,
            attempt_id: attempt_id(run_id, task_key),
            worker_id: "worker".into(),
            outcome: TaskOutcome::Succeeded,
            materialization_id: None,
            error_message: None,
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: Some(format!("{run_id}.{task_key}")),
            partition_key: Some(PARTITION.into()),
            code_version: Some("code-v1".into()),
            output_visibility: Some(OutputVisibilityUpdate {
                visibility_state: OutputVisibilityState::Pending,
                published_at: None,
                publish_error: None,
                publication: None,
            }),
        },
    )
}

fn verified(
    seq: u64,
    run_id: &str,
    task_key: &str,
    state: OutputVisibilityState,
) -> OrchestrationEvent {
    event(
        seq,
        OrchestrationEventData::TaskOutputVisibilityChanged {
            run_id: run_id.into(),
            task_key: task_key.into(),
            attempt: 1,
            attempt_id: attempt_id(run_id, task_key),
            visibility_state: state,
            published_at: (state == OutputVisibilityState::Visible)
                .then(|| base_time() + Duration::hours(1)),
            publish_error: (state == OutputVisibilityState::Failed)
                .then(|| "publication checksum mismatch".to_string()),
            publication: None,
        },
    )
}

fn cancelled(seq: u64, run_id: &str) -> OrchestrationEvent {
    event(
        seq,
        OrchestrationEventData::RunCancelRequested {
            run_id: run_id.into(),
            reason: Some("operator".into()),
            requested_by: "operator".into(),
        },
    )
}

fn history() -> Vec<OrchestrationEvent> {
    use OutputVisibilityState::{Failed, Visible};
    vec![
        // Both tasks finish with outputs pending verification, then a cancel.
        triggered(1, FINISHED),
        planned(2, FINISHED),
        dispatched(3, FINISHED, "up"),
        started(4, FINISHED, "up"),
        succeeded(5, FINISHED, "up"),
        dispatched(6, FINISHED, "down"),
        started(7, FINISHED, "down"),
        succeeded(8, FINISHED, "down"),
        cancelled(9, FINISHED),
        verified(10, FINISHED, "up", Visible),
        verified(11, FINISHED, "down", Failed),
        // `up` executes when the cancel arrives; `down` has not started.
        triggered(20, EXECUTING),
        planned(21, EXECUTING),
        dispatched(22, EXECUTING, "up"),
        started(23, EXECUTING, "up"),
        cancelled(24, EXECUTING),
        succeeded(25, EXECUTING, "up"),
        verified(26, EXECUTING, "up", Visible),
        // The cancel arrives before the plan.
        triggered(30, UNPLANNED),
        cancelled(31, UNPLANNED),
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

fn fold_history() -> FoldState {
    let mut state = FoldState::new();
    for event in history() {
        state.fold_event(&event);
    }
    state
}

#[test]
fn ungated_cancellation_folds_as_before_the_rule() {
    let state = fold_history();
    let expected: Value =
        serde_json::from_slice(include_bytes!("fixtures/run_cancel_ungated_fold_v1.json")).unwrap();
    assert_eq!(snapshot(&state), expected);

    // The fixture's meaning, spelled out.
    assert!(
        state
            .runs
            .values()
            .all(|run| run.fold_capabilities.is_empty())
    );
    assert_eq!(expected["runs"][FINISHED]["state"], "SUCCEEDED");
    assert_eq!(expected["runs"][FINISHED]["cancel_requested"], false);
    assert_eq!(expected["runs"][EXECUTING]["state"], "CANCELLED");
    assert_eq!(expected["runs"][EXECUTING]["cancel_requested"], true);
    assert_eq!(
        expected["tasks"][format!("{EXECUTING}/down")]["state"],
        "CANCELLED"
    );
    assert_eq!(expected["runs"][UNPLANNED]["state"], "CANCELLED");
}
