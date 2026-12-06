//! Fold tests for the verified-output dependency-release rule.

use std::collections::HashMap;

use super::*;
use crate::orchestration::callbacks::{ErrorCategory, TaskError, TaskOutput};
use crate::orchestration::dependency_release::{
    DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1, UPSTREAM_OUTPUT_UNVERIFIED,
};
use crate::orchestration::events::{OutputVisibilityUpdate, TaskDef, TriggerInfo};
use crate::orchestration::state::{
    OutputVisibilityStateView, RunStateView, TaskStateView, run_detail_from_state,
};

const RUN: &str = "run";
const PARTITION: &str = "2026-11-30";

fn event(data: OrchestrationEventData) -> OrchestrationEvent {
    OrchestrationEvent::new("tenant", "workspace", data)
}

/// Folds a run and its plan. Each task is `(key, upstreams, requires_visible_output)`.
fn run(bound: bool, tasks: &[(&str, &[&str], bool)]) -> FoldState {
    run_with_labels(bound, HashMap::new(), tasks)
}

fn run_with_labels(
    bound: bool,
    labels: HashMap<String, String>,
    tasks: &[(&str, &[&str], bool)],
) -> FoldState {
    let mut state = FoldState::new();
    state.fold_event(&run_triggered(bound, labels));
    state.fold_event(&plan_created(tasks));
    state
}

fn run_triggered(bound: bool, labels: HashMap<String, String>) -> OrchestrationEvent {
    let mut run_triggered = event(OrchestrationEventData::RunTriggered {
        run_id: RUN.into(),
        plan_id: "plan".into(),
        trigger: TriggerInfo::Manual {
            user_id: "user".into(),
        },
        root_assets: vec![],
        run_key: None,
        labels,
        code_version: Some("code-v1".into()),
    });
    if bound {
        run_triggered
            .fold_capabilities
            .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
    }
    run_triggered
}

/// Each task is `(key, upstreams, requires_visible_output)`.
fn plan_created(tasks: &[(&str, &[&str], bool)]) -> OrchestrationEvent {
    event(OrchestrationEventData::PlanCreated {
        run_id: RUN.into(),
        plan_id: "plan".into(),
        tasks: tasks
            .iter()
            .map(|(key, upstreams, required)| TaskDef {
                key: (*key).into(),
                depends_on: upstreams.iter().map(|key| (*key).to_string()).collect(),
                asset_key: Some((*key).into()),
                partition_key: Some(PARTITION.into()),
                max_attempts: 3,
                heartbeat_timeout_sec: 300,
                requires_visible_output: *required,
            })
            .collect(),
    })
}

fn attempt_id(task_key: &str, attempt: u32) -> String {
    format!("{task_key}-{attempt}")
}

fn start(state: &mut FoldState, task_key: &str, attempt: u32) {
    for event in start_events(task_key, attempt) {
        state.fold_event(&event);
    }
}

fn start_events(task_key: &str, attempt: u32) -> [OrchestrationEvent; 2] {
    [
        event(OrchestrationEventData::DispatchRequested {
            run_id: RUN.into(),
            task_key: task_key.into(),
            attempt,
            attempt_id: attempt_id(task_key, attempt),
            worker_queue: "default-queue".into(),
            dispatch_id: format!("dispatch:{task_key}:{attempt}"),
        }),
        event(OrchestrationEventData::TaskStarted {
            run_id: RUN.into(),
            task_key: task_key.into(),
            attempt,
            attempt_id: attempt_id(task_key, attempt),
            worker_id: "worker".into(),
        }),
    ]
}

/// Records a completion. A successful completion carries `visibility` as its
/// bound output-visibility update, as the push callback and the native Delta
/// pilot record it.
fn complete(
    state: &mut FoldState,
    task_key: &str,
    attempt: u32,
    outcome: TaskOutcome,
    visibility: Option<OutputVisibilityState>,
) {
    state.fold_event(&completion_event(task_key, attempt, outcome, visibility));
}

fn completion_event(
    task_key: &str,
    attempt: u32,
    outcome: TaskOutcome,
    visibility: Option<OutputVisibilityState>,
) -> OrchestrationEvent {
    let succeeded = outcome == TaskOutcome::Succeeded;
    event(OrchestrationEventData::TaskCompletionRecorded {
        run_id: RUN.into(),
        task_key: task_key.into(),
        attempt,
        attempt_id: attempt_id(task_key, attempt),
        worker_id: "worker".into(),
        outcome,
        materialization_id: None,
        error_message: None,
        output: succeeded.then(|| TaskOutput {
            materialization_id: None,
            row_count: None,
            byte_size: None,
            output_path: None,
            delta_table: Some(format!("table-{task_key}")),
            delta_version: Some(7),
            delta_partition: None,
            output_visibility_state: None,
            published_at: None,
            publish_error: None,
            publication: None,
        }),
        error: (!succeeded).then(|| TaskError {
            category: ErrorCategory::Infrastructure,
            message: "transient".into(),
            stack_trace: None,
            retryable: Some(true),
        }),
        metrics: None,
        cancelled_during_phase: None,
        partial_progress_json: None,
        asset_key: Some(task_key.into()),
        partition_key: Some(PARTITION.into()),
        code_version: Some("code-v1".into()),
        output_visibility: visibility.map(|visibility_state| OutputVisibilityUpdate {
            visibility_state,
            published_at: None,
            publish_error: None,
            publication: None,
        }),
    })
}

/// Records an owner verification result after the completion, as a late
/// publication or a slow verification does.
fn verify(state: &mut FoldState, task_key: &str, attempt: u32, result: OutputVisibilityState) {
    state.fold_event(&verification_event(task_key, attempt, result));
}

fn verification_event(
    task_key: &str,
    attempt: u32,
    result: OutputVisibilityState,
) -> OrchestrationEvent {
    let failed = result == OutputVisibilityState::Failed;
    event(OrchestrationEventData::TaskOutputVisibilityChanged {
        run_id: RUN.into(),
        task_key: task_key.into(),
        attempt,
        attempt_id: attempt_id(task_key, attempt),
        visibility_state: result,
        published_at: None,
        publish_error: failed.then(|| "publication checksum mismatch".to_string()),
        publication: None,
    })
}

fn task<'a>(state: &'a FoldState, task_key: &str) -> &'a TaskRow {
    &state.tasks[&(RUN.to_string(), task_key.to_string())]
}

fn edge<'a>(state: &'a FoldState, upstream: &str, downstream: &str) -> &'a DepSatisfactionRow {
    &state.dep_satisfaction[&(
        RUN.to_string(),
        upstream.to_string(),
        downstream.to_string(),
    )]
}

fn materialized_by(state: &FoldState, asset_key: &str) -> Option<String> {
    state.partition_status[&(asset_key.to_string(), PARTITION.to_string())]
        .last_materialization_run_id
        .clone()
}

fn public_run(state: &FoldState) -> crate::orchestration::state::RunDetail {
    run_detail_from_state(state, RUN).expect("run detail")
}

const UP_DOWN: &[(&str, &[&str], bool)] = &[("up", &[], true), ("down", &["up"], true)];

#[test]
fn required_output_pending_holds_dependents_and_keeps_run_running() {
    let mut state = run(true, UP_DOWN);
    start(&mut state, "up", 1);
    complete(
        &mut state,
        "up",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );

    assert_eq!(task(&state, "up").state, TaskState::Succeeded);
    assert_eq!(task(&state, "down").state, TaskState::Blocked);
    assert_eq!(task(&state, "down").deps_satisfied_count, 0);
    assert!(!edge(&state, "up", "down").satisfied);
    assert!(state.ready_tasks().is_empty());
    assert_eq!(state.runs[RUN].state, RunState::Running);
    assert_eq!(public_run(&state).state, RunStateView::Running);
    // The attempt is recorded, but no verified materialization exists yet.
    let partition = &state.partition_status[&("up".to_string(), PARTITION.to_string())];
    assert_eq!(partition.last_attempt_outcome, Some(TaskOutcome::Succeeded));
    assert_eq!(partition.last_materialization_run_id, None);
}

#[test]
fn late_visible_verification_releases_dependents_and_records_materialization() {
    let mut state = run(true, UP_DOWN);
    start(&mut state, "up", 1);
    // Computation succeeded without a publication; the descriptor and its
    // verification arrive in a later fold.
    complete(
        &mut state,
        "up",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    assert_eq!(task(&state, "down").state, TaskState::Blocked);

    verify(&mut state, "up", 1, OutputVisibilityState::Visible);

    let down = task(&state, "down");
    assert_eq!(down.state, TaskState::Ready);
    assert_eq!(down.deps_satisfied_count, 1);
    assert!(down.ready_at.is_some());
    let edge = edge(&state, "up", "down");
    assert!(edge.satisfied);
    assert_eq!(edge.resolution, Some(DepResolution::Success));
    assert_eq!(edge.satisfying_attempt, Some(1));
    let up = task(&state, "up");
    let partition = &state.partition_status[&("up".to_string(), PARTITION.to_string())];
    assert_eq!(partition.last_materialization_run_id.as_deref(), Some(RUN));
    assert_eq!(partition.last_materialization_at, up.published_at);
    assert_eq!(
        partition.last_materialization_code_version.as_deref(),
        Some("code-v1")
    );
    assert_eq!(partition.delta_table.as_deref(), Some("table-up"));
    assert_eq!(partition.delta_version, Some(7));
    assert_eq!(partition.execution_lineage_ref, up.execution_lineage_ref);
}

#[test]
fn visible_completion_releases_dependents_in_the_same_fold() {
    // The native Delta pilot binds Visible to the completion itself.
    let mut state = run(true, UP_DOWN);
    start(&mut state, "up", 1);
    complete(
        &mut state,
        "up",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Visible),
    );

    assert_eq!(task(&state, "down").state, TaskState::Ready);
    assert_eq!(materialized_by(&state, "up").as_deref(), Some(RUN));
}

#[test]
fn failed_verification_skips_dependents_and_fails_the_run() {
    let mut state = run(
        true,
        &[
            ("up", &[], true),
            ("down", &["up"], true),
            ("tail", &["down"], false),
        ],
    );
    start(&mut state, "up", 1);
    complete(
        &mut state,
        "up",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    verify(&mut state, "up", 1, OutputVisibilityState::Failed);

    for key in ["down", "tail"] {
        let row = task(&state, key);
        assert_eq!(row.state, TaskState::Skipped, "{key}");
        assert!(
            row.error_message
                .as_deref()
                .is_some_and(|reason| reason.starts_with(UPSTREAM_OUTPUT_UNVERIFIED)
                    && reason.contains("upstream task up")),
            "{key}: {:?}",
            row.error_message
        );
    }
    assert!(state.ready_tasks().is_empty());
    let edge = edge(&state, "up", "down");
    assert!(!edge.satisfied);
    assert_eq!(edge.resolution, Some(DepResolution::Failed));
    assert_eq!(materialized_by(&state, "up"), None);

    let up = task(&state, "up");
    assert_eq!(up.state, TaskState::Failed);
    assert_eq!(
        up.error_message.as_deref(),
        Some("output verification failed: publication checksum mismatch")
    );
    assert_eq!(
        state.partition_status[&("up".to_string(), PARTITION.to_string())].last_attempt_outcome,
        Some(TaskOutcome::Failed)
    );
    let run_row = &state.runs[RUN];
    assert_eq!(run_row.tasks_completed, 3);
    assert_eq!(run_row.tasks_succeeded, 0);
    assert_eq!(run_row.tasks_failed, 1);
    assert_eq!(run_row.tasks_skipped, 2);
    // The run row agrees with the public run state.
    assert_eq!(run_row.state, RunState::Failed);
    assert!(run_row.completed_at.is_some());
    let detail = public_run(&state);
    assert_eq!(detail.state, RunStateView::Failed);
    let down = detail
        .tasks
        .iter()
        .find(|summary| summary.task_key == "down")
        .expect("down summary");
    assert_eq!(down.state, TaskStateView::Skipped);
    let attribution = down.skip_attribution.as_ref().expect("skip attribution");
    assert_eq!(attribution.upstream_task_key, "up");
    assert_eq!(attribution.upstream_resolution, "FAILED");

    // The failed verification is final for the attempt.
    let before = state.clone();
    verify(&mut state, "up", 1, OutputVisibilityState::Visible);
    assert_eq!(state.tasks, before.tasks);
    assert_eq!(state.dep_satisfaction, before.dep_satisfaction);
    assert_eq!(state.partition_status, before.partition_status);
    assert_eq!(
        task(&state, "up").output_visibility_state,
        Some(OutputVisibilityState::Failed)
    );
    assert_eq!(task(&state, "up").state, TaskState::Failed);
    assert_eq!(public_run(&state).state, RunStateView::Failed);
}

#[test]
fn run_row_stays_running_until_every_required_output_is_verified() {
    // A leaf's pending output has no dependents to hold, but the run is not
    // complete until it is verified, in the run row as in the public state.
    let mut state = run(true, &[("leaf", &[], true)]);
    start(&mut state, "leaf", 1);
    complete(
        &mut state,
        "leaf",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    let run_row = &state.runs[RUN];
    assert_eq!(run_row.tasks_completed, 1);
    assert_eq!(run_row.state, RunState::Running);
    assert_eq!(run_row.completed_at, None);
    assert_eq!(public_run(&state).state, RunStateView::Running);

    verify(&mut state, "leaf", 1, OutputVisibilityState::Visible);
    let run_row = &state.runs[RUN];
    assert_eq!(run_row.state, RunState::Succeeded);
    assert!(run_row.completed_at.is_some());
    assert_eq!(public_run(&state).state, RunStateView::Succeeded);
    assert!(
        state
            .catalog_run_index
            .values()
            .all(|row| row.run_status == RunState::Succeeded)
    );
}

#[test]
fn failed_leaf_verification_fails_the_run_row_and_catalog_index() {
    let mut state = run(true, &[("leaf", &[], true), ("other", &[], false)]);
    start(&mut state, "leaf", 1);
    start(&mut state, "other", 1);
    complete(&mut state, "other", 1, TaskOutcome::Succeeded, None);
    complete(
        &mut state,
        "leaf",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    assert_eq!(state.runs[RUN].state, RunState::Running);

    verify(&mut state, "leaf", 1, OutputVisibilityState::Failed);
    let run_row = &state.runs[RUN];
    assert_eq!(run_row.state, RunState::Failed);
    assert_eq!(run_row.tasks_failed, 1);
    assert_eq!(run_row.tasks_succeeded, 1);
    assert_eq!(public_run(&state).state, RunStateView::Failed);
    assert!(!state.catalog_run_index.is_empty());
    assert!(
        state
            .catalog_run_index
            .values()
            .all(|row| row.run_status == RunState::Failed)
    );
}

#[test]
fn computation_only_upstream_releases_on_success() {
    let mut state = run(true, &[("up", &[], false), ("down", &["up"], true)]);
    start(&mut state, "up", 1);
    complete(&mut state, "up", 1, TaskOutcome::Succeeded, None);

    assert_eq!(task(&state, "down").state, TaskState::Ready);
    assert!(edge(&state, "up", "down").satisfied);
    // Computation-only partitions keep the documented materialization record.
    assert_eq!(materialized_by(&state, "up").as_deref(), Some(RUN));
}

#[test]
fn computation_only_failed_verification_does_not_skip_dependents() {
    let mut state = run(true, &[("up", &[], false), ("down", &["up"], true)]);
    start(&mut state, "up", 1);
    complete(
        &mut state,
        "up",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    verify(&mut state, "up", 1, OutputVisibilityState::Failed);

    assert_eq!(task(&state, "down").state, TaskState::Ready);
}

#[test]
fn mixed_upstreams_release_only_once_every_required_output_is_visible() {
    let mut state = run(
        true,
        &[
            ("required", &[], true),
            ("compute", &[], false),
            ("down", &["required", "compute"], true),
        ],
    );
    start(&mut state, "required", 1);
    start(&mut state, "compute", 1);
    complete(&mut state, "compute", 1, TaskOutcome::Succeeded, None);
    assert_eq!(task(&state, "down").deps_satisfied_count, 1);
    assert_eq!(task(&state, "down").state, TaskState::Blocked);

    complete(
        &mut state,
        "required",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    assert_eq!(task(&state, "down").deps_satisfied_count, 1);
    assert_eq!(task(&state, "down").state, TaskState::Blocked);

    verify(&mut state, "required", 1, OutputVisibilityState::Visible);
    assert_eq!(task(&state, "down").deps_satisfied_count, 2);
    assert_eq!(task(&state, "down").state, TaskState::Ready);
}

#[test]
fn repeated_visible_verification_does_not_rerecord_materialization() {
    let mut state = run(true, UP_DOWN);
    start(&mut state, "up", 1);
    complete(
        &mut state,
        "up",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    verify(&mut state, "up", 1, OutputVisibilityState::Visible);
    let partitions = state.partition_status.clone();
    let edges = state.dep_satisfaction.clone();
    let down = task(&state, "down").clone();

    verify(&mut state, "up", 1, OutputVisibilityState::Visible);

    assert_eq!(state.partition_status, partitions);
    assert_eq!(state.dep_satisfaction, edges);
    assert_eq!(task(&state, "down"), &down);
}

#[test]
fn retried_upstream_releases_only_after_its_successful_output_is_visible() {
    let mut state = run(true, UP_DOWN);
    start(&mut state, "up", 1);
    complete(&mut state, "up", 1, TaskOutcome::Failed, None);
    assert_eq!(task(&state, "up").state, TaskState::RetryWait);
    assert_eq!(task(&state, "down").state, TaskState::Blocked);

    start(&mut state, "up", 2);
    complete(
        &mut state,
        "up",
        2,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    assert_eq!(task(&state, "down").state, TaskState::Blocked);

    // A verification for the superseded attempt is stale.
    verify(&mut state, "up", 1, OutputVisibilityState::Visible);
    assert_eq!(task(&state, "down").state, TaskState::Blocked);

    verify(&mut state, "up", 2, OutputVisibilityState::Visible);
    assert_eq!(task(&state, "down").state, TaskState::Ready);
    assert_eq!(edge(&state, "up", "down").satisfying_attempt, Some(2));
}

#[test]
fn cancellation_while_waiting_cancels_dependents_and_late_visibility_keeps_them_cancelled() {
    let mut state = run(true, UP_DOWN);
    start(&mut state, "up", 1);
    complete(
        &mut state,
        "up",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    state.fold_event(&event(OrchestrationEventData::RunCancelRequested {
        run_id: RUN.into(),
        reason: None,
        requested_by: "operator".into(),
    }));
    assert_eq!(task(&state, "down").state, TaskState::Cancelled);
    assert_eq!(state.runs[RUN].state, RunState::Cancelled);

    verify(&mut state, "up", 1, OutputVisibilityState::Visible);

    assert_eq!(task(&state, "down").state, TaskState::Cancelled);
    assert_eq!(state.runs[RUN].state, RunState::Cancelled);
    assert_eq!(public_run(&state).state, RunStateView::Cancelled);
    assert_eq!(
        public_run(&state)
            .tasks
            .iter()
            .find(|summary| summary.task_key == "up")
            .and_then(|summary| summary.output_visibility_state),
        Some(OutputVisibilityStateView::Visible)
    );
}

#[test]
fn unbound_run_releases_on_computation_success_as_before() {
    let mut state = run(false, UP_DOWN);
    start(&mut state, "up", 1);
    complete(
        &mut state,
        "up",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    assert_eq!(task(&state, "down").state, TaskState::Ready);
    assert_eq!(materialized_by(&state, "up").as_deref(), Some(RUN));

    verify(&mut state, "up", 1, OutputVisibilityState::Failed);
    assert_eq!(task(&state, "down").state, TaskState::Ready);
    assert_eq!(task(&state, "down").error_message, None);
    assert_eq!(materialized_by(&state, "up").as_deref(), Some(RUN));
}

#[test]
fn historical_client_label_does_not_select_the_rule() {
    // Before the binding existed, clients could submit this exact label.
    let labels = HashMap::from([(
        "arco.dependency_release".to_string(),
        "verified-output-v1".to_string(),
    )]);
    let mut state = run_with_labels(false, labels, UP_DOWN);
    assert!(state.runs[RUN].fold_capabilities.is_empty());
    start(&mut state, "up", 1);
    complete(
        &mut state,
        "up",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    assert_eq!(task(&state, "down").state, TaskState::Ready);
}

fn cancel(state: &mut FoldState) {
    state.fold_event(&event(OrchestrationEventData::RunCancelRequested {
        run_id: RUN.into(),
        reason: None,
        requested_by: "operator".into(),
    }));
}

/// A bound run whose only task succeeded and whose output awaits owner
/// verification.
fn awaiting_publication() -> FoldState {
    let mut state = run(true, &[("leaf", &[], true)]);
    start(&mut state, "leaf", 1);
    complete(
        &mut state,
        "leaf",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    state
}

#[test]
fn cancel_of_a_run_awaiting_publication_is_a_no_op_and_verification_succeeds_it() {
    let mut state = awaiting_publication();
    assert!(state.run_awaits_publication(RUN));
    let before = state.runs[RUN].clone();

    cancel(&mut state);

    // Like a cancel on a terminal run: nothing is cancelled or recorded.
    assert_eq!(state.runs[RUN], before);
    assert!(!state.runs[RUN].cancel_requested);
    assert_eq!(public_run(&state).state, RunStateView::Running);

    verify(&mut state, "leaf", 1, OutputVisibilityState::Visible);
    assert_eq!(state.runs[RUN].state, RunState::Succeeded);
    assert_eq!(public_run(&state).state, RunStateView::Succeeded);
    assert!(!state.run_awaits_publication(RUN));
}

#[test]
fn cancel_of_a_run_awaiting_publication_then_failed_verification_fails_it() {
    let mut state = awaiting_publication();
    cancel(&mut state);
    assert_eq!(state.runs[RUN].state, RunState::Running);

    verify(&mut state, "leaf", 1, OutputVisibilityState::Failed);
    assert_eq!(state.runs[RUN].state, RunState::Failed);
    assert!(!state.runs[RUN].cancel_requested);
    assert_eq!(public_run(&state).state, RunStateView::Failed);
}

#[test]
fn gated_run_with_an_executing_task_stays_cancellable() {
    let mut state = run(true, UP_DOWN);
    start(&mut state, "up", 1);
    assert!(!state.run_awaits_publication(RUN));

    cancel(&mut state);
    assert!(state.runs[RUN].cancel_requested);
    assert_eq!(task(&state, "down").state, TaskState::Cancelled);
    assert_eq!(state.runs[RUN].state, RunState::Running);
    assert_eq!(public_run(&state).state, RunStateView::Cancelling);

    complete(
        &mut state,
        "up",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    assert_eq!(state.runs[RUN].state, RunState::Cancelled);
    verify(&mut state, "up", 1, OutputVisibilityState::Visible);
    assert_eq!(state.runs[RUN].state, RunState::Cancelled);
}

#[test]
fn unbound_run_never_awaits_publication() {
    let mut state = run(false, &[("leaf", &[], true)]);
    start(&mut state, "leaf", 1);
    complete(
        &mut state,
        "leaf",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    // The run row is terminal under the old rule, so a cancel is refused as
    // for any terminal run.
    assert_eq!(state.runs[RUN].state, RunState::Succeeded);
    assert!(!state.run_awaits_publication(RUN));
    let before = state.runs[RUN].clone();
    cancel(&mut state);
    assert_eq!(state.runs[RUN], before);
}

#[test]
fn settle_never_moves_a_run_out_of_a_terminal_state() {
    // Projections folded before cancellation refused runs awaiting
    // publication can hold such a run as Cancelled with no cancelled task.
    for (terminal, verdict) in [
        (RunState::Cancelled, OutputVisibilityState::Visible),
        (RunState::Cancelled, OutputVisibilityState::Failed),
        (RunState::Failed, OutputVisibilityState::Visible),
        (RunState::Succeeded, OutputVisibilityState::Failed),
    ] {
        let mut state = awaiting_publication();
        let completed_at = Utc::now();
        {
            let run = state.runs.get_mut(RUN).unwrap();
            run.state = terminal;
            run.completed_at = Some(completed_at);
        }

        verify(&mut state, "leaf", 1, verdict);

        let run = &state.runs[RUN];
        assert_eq!(run.state, terminal, "{terminal:?} after {verdict:?}");
        assert_eq!(run.completed_at, Some(completed_at));
    }
}

/// Folds a run in the order a replay sorted by event ID can produce when the
/// run's own `RunTriggered` sorts last: the plan, then a successful
/// completion of `leaf` whose required output awaits verification, and only
/// then the trigger.
fn late_triggered(bound: bool) -> FoldState {
    let mut state = FoldState::new();
    state.fold_event(&plan_created(&[("leaf", &[], true)]));
    start(&mut state, "leaf", 1);
    complete(
        &mut state,
        "leaf",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    assert!(!state.runs.contains_key(RUN));
    state.fold_event(&run_triggered(bound, HashMap::new()));
    state
}

fn catalog_run_statuses(state: &FoldState) -> Vec<RunState> {
    state
        .catalog_run_index
        .values()
        .filter(|row| row.run_id == RUN)
        .map(|row| row.run_status)
        .collect()
}

#[test]
fn late_trigger_creates_a_bound_run_awaiting_publication_as_running() {
    let mut state = late_triggered(true);

    let run = &state.runs[RUN];
    assert_eq!(run.state, RunState::Running);
    assert_eq!(run.completed_at, None);
    assert_eq!((run.tasks_completed, run.tasks_total), (1, 1));
    assert!(state.run_awaits_publication(RUN));
    assert_eq!(public_run(&state).state, RunStateView::Running);
    let statuses = catalog_run_statuses(&state);
    assert!(!statuses.is_empty());
    assert!(statuses.iter().all(|status| *status == RunState::Running));

    // Not cancellable: the cancel is a no-op.
    let before = state.runs[RUN].clone();
    cancel(&mut state);
    assert_eq!(state.runs[RUN], before);
}

#[test]
fn late_trigger_then_rejected_verification_fails_the_run_row_and_catalog_index() {
    let mut state = late_triggered(true);
    verify(&mut state, "leaf", 1, OutputVisibilityState::Failed);

    assert_eq!(task(&state, "leaf").state, TaskState::Failed);
    let run = &state.runs[RUN];
    assert_eq!(run.state, RunState::Failed);
    assert!(run.completed_at.is_some());
    assert_eq!(public_run(&state).state, RunStateView::Failed);
    let statuses = catalog_run_statuses(&state);
    assert!(!statuses.is_empty());
    assert!(statuses.iter().all(|status| *status == RunState::Failed));
}

#[test]
fn late_trigger_then_visible_verification_succeeds_the_run_row_and_catalog_index() {
    let mut state = late_triggered(true);
    verify(&mut state, "leaf", 1, OutputVisibilityState::Visible);

    let run = &state.runs[RUN];
    assert_eq!(run.state, RunState::Succeeded);
    assert!(run.completed_at.is_some());
    assert_eq!(public_run(&state).state, RunStateView::Succeeded);
    let statuses = catalog_run_statuses(&state);
    assert!(!statuses.is_empty());
    assert!(statuses.iter().all(|status| *status == RunState::Succeeded));
}

#[test]
fn late_trigger_derives_an_unbound_run_from_task_counts_as_before() {
    let state = late_triggered(false);
    let run = &state.runs[RUN];
    assert_eq!(run.state, RunState::Succeeded);
    assert_eq!(
        run.completed_at,
        task(&state, "leaf").completed_at,
        "an unbound run completes when its last task did"
    );
    assert!(!state.run_awaits_publication(RUN));
}

/// The late-trigger order with a dependent: the plan, then `up` succeeding
/// with its required output pending, and only then the run's `RunTriggered`.
/// A bound plan carries the binding itself, as the frozen run event does.
fn late_triggered_up_down(bound: bool) -> FoldState {
    let mut state = FoldState::new();
    let mut plan = plan_created(UP_DOWN);
    if bound {
        plan.fold_capabilities
            .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
    }
    state.fold_event(&plan);
    start(&mut state, "up", 1);
    complete(
        &mut state,
        "up",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    assert!(!state.runs.contains_key(RUN));
    if bound {
        assert_held(&state, "before the trigger");
    }
    state.fold_event(&run_triggered(bound, HashMap::new()));
    state
}

/// `down` is not released and `up` has no verified materialization.
fn assert_held(state: &FoldState, when: &str) {
    assert_eq!(task(state, "up").state, TaskState::Succeeded, "{when}");
    assert_eq!(task(state, "down").state, TaskState::Blocked, "{when}");
    assert_eq!(task(state, "down").deps_satisfied_count, 0, "{when}");
    assert!(!edge(state, "up", "down").satisfied, "{when}");
    assert!(state.ready_tasks().is_empty(), "{when}");
    let partition = &state.partition_status[&("up".to_string(), PARTITION.to_string())];
    assert_eq!(
        partition.last_attempt_outcome,
        Some(TaskOutcome::Succeeded),
        "{when}"
    );
    assert_eq!(partition.last_materialization_run_id, None, "{when}");
}

#[test]
fn late_trigger_holds_the_dependent_and_materialization_until_verified() {
    let mut state = late_triggered_up_down(true);
    assert_held(&state, "after the trigger");
    assert_eq!(state.runs[RUN].state, RunState::Running);

    verify(&mut state, "up", 1, OutputVisibilityState::Visible);
    assert_eq!(task(&state, "down").state, TaskState::Ready);
    assert!(edge(&state, "up", "down").satisfied);
    assert_eq!(materialized_by(&state, "up").as_deref(), Some(RUN));

    // Recorded once: a repeated verification changes nothing.
    let partitions = state.partition_status.clone();
    let edges = state.dep_satisfaction.clone();
    verify(&mut state, "up", 1, OutputVisibilityState::Visible);
    assert_eq!(state.partition_status, partitions);
    assert_eq!(state.dep_satisfaction, edges);
}

#[test]
fn late_trigger_then_rejection_skips_the_dependent_and_fails_the_run() {
    let mut state = late_triggered_up_down(true);
    verify(&mut state, "up", 1, OutputVisibilityState::Failed);

    assert_eq!(task(&state, "up").state, TaskState::Failed);
    let down = task(&state, "down");
    assert_eq!(down.state, TaskState::Skipped);
    assert!(
        down.error_message
            .as_deref()
            .is_some_and(|reason| reason.starts_with(UPSTREAM_OUTPUT_UNVERIFIED)),
        "{down:?}"
    );
    assert_eq!(materialized_by(&state, "up"), None);
    assert_eq!(state.runs[RUN].state, RunState::Failed);
    assert_eq!(public_run(&state).state, RunStateView::Failed);
    let statuses = catalog_run_statuses(&state);
    assert!(!statuses.is_empty());
    assert!(statuses.iter().all(|status| *status == RunState::Failed));
}

#[test]
fn late_trigger_without_a_binding_releases_on_computation_success_as_before() {
    let state = late_triggered_up_down(false);
    assert_eq!(task(&state, "down").state, TaskState::Ready);
    assert!(edge(&state, "up", "down").satisfied);
    assert_eq!(materialized_by(&state, "up").as_deref(), Some(RUN));
    assert_eq!(state.runs[RUN].state, RunState::Running);
}

/// The same bound history, folded with its `RunTriggered` first and folded with
/// it last (after the output's verification), records the same
/// materialization, including the code version that partition freshness
/// compares, and finishes the run at the same time.
#[test]
fn fold_order_does_not_change_the_materialization_or_the_run_completion() {
    use crate::orchestration::controllers::partition_status::{
        FreshnessPolicy, StalenessReason, compute_staleness,
    };

    let trigger = run_triggered(true, HashMap::new());
    let mut plan = plan_created(&[("leaf", &[], true)]);
    plan.fold_capabilities
        .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
    let [dispatched, started] = start_events("leaf", 1);
    let completed = completion_event(
        "leaf",
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    );
    let mut verified = verification_event("leaf", 1, OutputVisibilityState::Visible);
    // A callback verification records when the output was verified.
    let verified_at = verified.timestamp;
    if let OrchestrationEventData::TaskOutputVisibilityChanged { published_at, .. } =
        &mut verified.data
    {
        *published_at = Some(verified_at);
    }
    let history = [plan, dispatched, started, completed, verified];
    let fold = |trigger_first: bool| {
        let mut state = FoldState::new();
        if trigger_first {
            state.fold_event(&trigger);
        }
        for event in &history {
            state.fold_event(event);
        }
        if !trigger_first {
            state.fold_event(&trigger);
        }
        state
    };
    let first = fold(true);
    let last = fold(false);

    let key = ("leaf".to_string(), PARTITION.to_string());
    assert_eq!(
        first.partition_status[&key]
            .last_materialization_code_version
            .as_deref(),
        Some("code-v1")
    );
    assert_eq!(last.partition_status, first.partition_status);
    for state in [&first, &last] {
        assert_eq!(state.runs[RUN].state, RunState::Succeeded);
    }
    assert_eq!(last.runs[RUN].completed_at, first.runs[RUN].completed_at);
    assert_eq!(first.runs[RUN].completed_at, Some(verified_at));

    let policy = FreshnessPolicy {
        maximum_lag_minutes: u32::MAX,
    };
    let now = verified_at;
    for state in [&first, &last] {
        let partition = &state.partition_status[&key];
        assert_eq!(
            compute_staleness(partition, &policy, Some("code-v2"), now).reason,
            Some(StalenessReason::CodeChanged)
        );
        assert!(!compute_staleness(partition, &policy, Some("code-v1"), now).is_stale);
    }
}
