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

pub(super) const RUN: &str = "run";
const PARTITION: &str = "2026-11-30";

pub(super) fn event(data: OrchestrationEventData) -> OrchestrationEvent {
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

pub(super) fn run_triggered(bound: bool, labels: HashMap<String, String>) -> OrchestrationEvent {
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
pub(super) fn plan_created(tasks: &[(&str, &[&str], bool)]) -> OrchestrationEvent {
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

pub(super) fn attempt_id(task_key: &str, attempt: u32) -> String {
    format!("{task_key}-{attempt}")
}

fn start(state: &mut FoldState, task_key: &str, attempt: u32) {
    for event in start_events(task_key, attempt) {
        state.fold_event(&event);
    }
}

pub(super) fn start_events(task_key: &str, attempt: u32) -> [OrchestrationEvent; 2] {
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

pub(super) fn completion_event(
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

pub(super) fn verification_event(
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

pub(super) const UP_DOWN: &[(&str, &[&str], bool)] = &[("up", &[], true), ("down", &["up"], true)];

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

/// Sets an event's ID within a fixed historical time range, so a test
/// can give causally related facts IDs in any order.
pub(super) fn with_id(mut event: OrchestrationEvent, seq: u64) -> OrchestrationEvent {
    event.event_id = Ulid::from_parts(1_700_000_000_000 + seq, u128::from(seq)).to_string();
    event
}

fn claim(task_key: &str) -> arco_worker_contract::PublicationDescriptor {
    arco_worker_contract::PublicationDescriptor {
        version: 1,
        manifest_id: format!("sha256:{task_key}"),
        object_path: format!("outputs/{task_key}.parquet"),
        object_version: "v1".into(),
        checksum_sha256: format!("{:064x}", task_key.len()),
        byte_size: 64,
        format: "parquet".into(),
        schema_ref: format!("sha256:{task_key}#parquet-schema"),
        owner_evidence: None,
    }
}

/// A visibility fact for attempt 1 that carries `task_key`'s claim, as the
/// server records a late claim and its verdict.
fn claimed_visibility(task_key: &str, state: OutputVisibilityState) -> OrchestrationEvent {
    let mut fact = verification_event(task_key, 1, state);
    let at = fact.timestamp;
    if let OrchestrationEventData::TaskOutputVisibilityChanged {
        publication,
        published_at,
        ..
    } = &mut fact.data
    {
        *publication = Some(claim(task_key));
        *published_at = (state == OutputVisibilityState::Visible).then_some(at);
    }
    fact
}

fn fold_all<'a>(events: impl IntoIterator<Item = &'a OrchestrationEvent>) -> FoldState {
    let mut state = FoldState::new();
    for event in events {
        state.fold_event(event);
    }
    state
}

/// A deferred materialization is versioned by the completion that produced
/// it, so a verification whose event ID sorts below that completion still
/// records it, while a materialization by a later completion is not
/// overwritten by an earlier one verified afterwards.
#[test]
fn deferred_materialization_is_versioned_by_its_completion() {
    let plan = with_id(
        {
            let mut plan = plan_created(UP_DOWN);
            plan.fold_capabilities
                .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
            plan
        },
        2,
    );
    let trigger = with_id(run_triggered(true, HashMap::new()), 1);
    let [dispatched, started] = start_events("up", 1);
    let completed = with_id(
        completion_event(
            "up",
            1,
            TaskOutcome::Succeeded,
            Some(OutputVisibilityState::Pending),
        ),
        40,
    );
    // Verified by a replica whose clock is behind: a lower event ID.
    let verified = with_id(claimed_visibility("up", OutputVisibilityState::Visible), 30);
    let state = fold_all([
        &trigger,
        &plan,
        &with_id(dispatched.clone(), 3),
        &with_id(started.clone(), 4),
        &completed,
        &verified,
    ]);
    let partition = &state.partition_status[&("up".to_string(), PARTITION.to_string())];
    assert_eq!(partition.last_materialization_run_id.as_deref(), Some(RUN));
    assert_eq!(
        partition.last_materialization_code_version.as_deref(),
        Some("code-v1")
    );
    assert_eq!(partition.last_materialization_at, Some(verified.timestamp));
    assert_eq!(partition.row_version, completed.event_id);
    assert_eq!(task(&state, "down").state, TaskState::Ready);

    // A later run materializes the same partition before this run's output is
    // verified: the earlier completion's materialization does not overwrite it.
    let mut later_run = with_id(completion_event("up", 1, TaskOutcome::Succeeded, None), 50);
    if let OrchestrationEventData::TaskCompletionRecorded { run_id, .. } = &mut later_run.data {
        *run_id = "later".into();
    }
    later_run.idempotency_key = later_run.data.idempotency_key();
    let mut later_state = fold_all([&trigger, &plan]);
    for event in [&with_id(dispatched, 3), &with_id(started, 4), &completed] {
        later_state.fold_event(event);
    }
    // The later run's own plan and attempt.
    let mut later_plan = with_id(plan_created(&[("up", &[], false)]), 45);
    if let OrchestrationEventData::PlanCreated { run_id, .. } = &mut later_plan.data {
        *run_id = "later".into();
    }
    later_plan.idempotency_key = later_plan.data.idempotency_key();
    later_state.fold_event(&later_plan);
    for (seq, mut event) in (46..).zip(start_events("up", 1)) {
        match &mut event.data {
            OrchestrationEventData::DispatchRequested {
                run_id,
                dispatch_id,
                ..
            } => {
                *run_id = "later".into();
                *dispatch_id = "dispatch:later:up:1".into();
            }
            OrchestrationEventData::TaskStarted { run_id, .. } => *run_id = "later".into(),
            _ => {}
        }
        event.idempotency_key = event.data.idempotency_key();
        later_state.fold_event(&with_id(event, seq));
    }
    later_state.fold_event(&later_run);
    assert_eq!(
        later_state.partition_status[&("up".to_string(), PARTITION.to_string())]
            .last_materialization_run_id
            .as_deref(),
        Some("later"),
        "the later run materializes at its completion"
    );
    later_state.fold_event(&with_id(
        claimed_visibility("up", OutputVisibilityState::Visible),
        60,
    ));
    let partition = &later_state.partition_status[&("up".to_string(), PARTITION.to_string())];
    assert_eq!(
        partition.last_materialization_run_id.as_deref(),
        Some("later")
    );
    assert_eq!(partition.row_version, later_run.event_id);
}

/// With one task failed and another succeeded whose output is verified later,
/// the run is Failed and completes at its latest task completion, whether its
/// `RunTriggered` folds first, last, or in event-ID order.
#[test]
fn failed_run_completion_ignores_a_later_publication_in_any_fold_order() {
    let mut plan = with_id(plan_created(&[("a", &[], false), ("b", &[], true)]), 2);
    plan.fold_capabilities
        .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
    let trigger = with_id(run_triggered(true, HashMap::new()), 1);
    let [a_dispatched, a_started] = start_events("a", 1);
    let [b_dispatched, b_started] = start_events("b", 1);
    let mut a_failed = with_id(completion_event("a", 1, TaskOutcome::Failed, None), 7);
    // A non-retryable failure: the task fails and the run cannot retry it.
    if let OrchestrationEventData::TaskCompletionRecorded {
        error: Some(error), ..
    } = &mut a_failed.data
    {
        error.retryable = Some(false);
    }
    let b_succeeded = with_id(
        completion_event(
            "b",
            1,
            TaskOutcome::Succeeded,
            Some(OutputVisibilityState::Pending),
        ),
        8,
    );
    let b_verified = with_id(claimed_visibility("b", OutputVisibilityState::Visible), 9);
    let history = [
        with_id(a_dispatched, 3),
        with_id(a_started, 4),
        with_id(b_dispatched, 5),
        with_id(b_started, 6),
        a_failed,
        b_succeeded,
        b_verified,
    ];
    let trigger_first = fold_all(std::iter::once(&trigger).chain([&plan]).chain(&history));
    let trigger_last = fold_all(std::iter::once(&plan).chain(&history).chain([&trigger]));
    let mut by_id: Vec<&OrchestrationEvent> = std::iter::once(&trigger)
        .chain([&plan])
        .chain(&history)
        .collect();
    by_id.sort_by(|left, right| left.event_id.cmp(&right.event_id));
    let rebuilt = fold_all(by_id);

    let latest_completion = history[5].timestamp.max(history[4].timestamp);
    for state in [&trigger_first, &trigger_last, &rebuilt] {
        let run = &state.runs[RUN];
        assert_eq!(run.state, RunState::Failed);
        assert_eq!(run.completed_at, Some(latest_completion));
        assert_eq!(
            task(state, "b").output_visibility_state,
            Some(OutputVisibilityState::Visible)
        );
    }
}

/// One fixed set of gated facts, folded in acceptance order, in event-ID order
/// (a ledger rebuild) and with the run's trigger last, yields the same task
/// rows, dependency edges, partition rows, run row and catalog run index. The
/// late claim and its verdict were minted by a replica whose clock was behind,
/// so their IDs sort below the completion they follow; the independent `side`
/// task's facts also carry lower IDs.
#[test]
fn gated_projection_does_not_depend_on_fold_order() {
    const TASKS: &[(&str, &[&str], bool)] = &[
        ("up", &[], true),
        ("side", &[], false),
        ("down", &["up"], true),
    ];
    let trigger = with_id(run_triggered(true, HashMap::new()), 1);
    let mut plan = with_id(plan_created(TASKS), 2);
    plan.fold_capabilities
        .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
    let [up_dispatched, up_started] = start_events("up", 1);
    let [side_dispatched, side_started] = start_events("side", 1);
    let acceptance = vec![
        trigger.clone(),
        plan,
        with_id(up_dispatched, 10),
        with_id(up_started, 11),
        with_id(side_dispatched, 5),
        with_id(side_started, 6),
        with_id(completion_event("side", 1, TaskOutcome::Succeeded, None), 7),
        with_id(
            completion_event(
                "up",
                1,
                TaskOutcome::Succeeded,
                Some(OutputVisibilityState::Pending),
            ),
            40,
        ),
        with_id(claimed_visibility("up", OutputVisibilityState::Pending), 20),
        with_id(claimed_visibility("up", OutputVisibilityState::Visible), 30),
    ];
    let mut by_id = acceptance.clone();
    by_id.sort_by(|left, right| left.event_id.cmp(&right.event_id));
    let mut trigger_last: Vec<_> = acceptance
        .iter()
        .filter(|event| event.event_id != trigger.event_id)
        .cloned()
        .collect();
    trigger_last.push(trigger);

    let live = fold_all(&acceptance);
    assert_eq!(task(&live, "down").state, TaskState::Ready);
    assert_eq!(materialized_by(&live, "up").as_deref(), Some(RUN));
    for (order, state) in [
        ("event-ID order", fold_all(&by_id)),
        ("trigger last", fold_all(&trigger_last)),
    ] {
        assert_eq!(state.tasks, live.tasks, "{order}: task rows");
        assert_eq!(
            state.dep_satisfaction, live.dep_satisfaction,
            "{order}: edges"
        );
        assert_eq!(
            state.partition_status, live.partition_status,
            "{order}: partitions"
        );
        // A row's version names the last event that touched it in fold order;
        // every other field must agree.
        let without_version = |run: &RunRow| RunRow {
            row_version: String::new(),
            ..run.clone()
        };
        assert_eq!(
            without_version(&state.runs[RUN]),
            without_version(&live.runs[RUN]),
            "{order}: run row"
        );
        let catalog = |state: &FoldState| {
            let mut rows: Vec<_> = state
                .catalog_run_index
                .values()
                .map(|row| CatalogRunIndexRow {
                    row_version: String::new(),
                    updated_at: DateTime::<Utc>::MIN_UTC,
                    ..row.clone()
                })
                .collect();
            rows.sort_by(|left, right| left.task_key.cmp(&right.task_key));
            rows
        };
        assert_eq!(
            catalog(&state),
            catalog(&live),
            "{order}: catalog run index"
        );
    }
}

/// Retargets an event to `run` and recomputes its idempotency key, so a test
/// can fold a second run's facts on the same asset and partition.
pub(super) fn for_run(mut event: OrchestrationEvent, run: &str) -> OrchestrationEvent {
    match &mut event.data {
        OrchestrationEventData::RunTriggered { run_id, .. }
        | OrchestrationEventData::PlanCreated { run_id, .. }
        | OrchestrationEventData::TaskStarted { run_id, .. }
        | OrchestrationEventData::TaskCompletionRecorded { run_id, .. }
        | OrchestrationEventData::TaskOutputVisibilityChanged { run_id, .. } => {
            *run_id = run.into();
        }
        OrchestrationEventData::DispatchRequested {
            run_id,
            dispatch_id,
            ..
        } => {
            *run_id = run.into();
            *dispatch_id = format!("{dispatch_id}:{run}");
        }
        _ => {}
    }
    event.idempotency_key = event.data.idempotency_key();
    event
}

fn partition_of<'a>(state: &'a FoldState, asset_key: &str) -> &'a PartitionStatusRow {
    &state.partition_status[&(asset_key.to_string(), PARTITION.to_string())]
}

/// Run A completes `up` at 40 with its output awaiting verification; run B
/// then fails on the same partition at 50; A's output is verified afterwards.
/// B owns the latest attempt and A the latest materialization, whichever of
/// A's completion and B's failure folds first, and freshness sees A's verified
/// data.
#[test]
fn a_later_failed_attempt_does_not_supersede_a_verified_materialization() {
    use crate::orchestration::controllers::partition_status::{
        FreshnessPolicy, StalenessReason, compute_staleness,
    };

    let mut a_plan = with_id(plan_created(&[("up", &[], true)]), 2);
    a_plan
        .fold_capabilities
        .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
    let a_trigger = with_id(run_triggered(true, HashMap::new()), 1);
    let [a_dispatched, a_started] = start_events("up", 1);
    let a_completed = with_id(
        completion_event(
            "up",
            1,
            TaskOutcome::Succeeded,
            Some(OutputVisibilityState::Pending),
        ),
        40,
    );
    let b_setup = [
        with_id(for_run(run_triggered(false, HashMap::new()), "b"), 5),
        with_id(for_run(plan_created(&[("up", &[], false)]), "b"), 6),
    ];
    let [b_dispatched, b_started] = start_events("up", 1);
    let mut b_failed = with_id(
        for_run(completion_event("up", 1, TaskOutcome::Failed, None), "b"),
        50,
    );
    if let OrchestrationEventData::TaskCompletionRecorded {
        error: Some(error), ..
    } = &mut b_failed.data
    {
        error.retryable = Some(false);
    }
    let a_verified = with_id(claimed_visibility("up", OutputVisibilityState::Visible), 60);
    let a_events = [
        a_trigger,
        a_plan,
        with_id(a_dispatched, 3),
        with_id(a_started, 4),
    ];
    let b_events = [
        b_setup[0].clone(),
        b_setup[1].clone(),
        with_id(for_run(b_dispatched, "b"), 7),
        with_id(for_run(b_started, "b"), 8),
    ];
    let a_first =
        fold_all(
            a_events
                .iter()
                .chain(&b_events)
                .chain([&a_completed, &b_failed, &a_verified]),
        );
    let b_first =
        fold_all(
            a_events
                .iter()
                .chain(&b_events)
                .chain([&b_failed, &a_completed, &a_verified]),
        );
    for (order, state) in [
        ("A's completion first", &a_first),
        ("B's failure first", &b_first),
    ] {
        let partition = partition_of(state, "up");
        assert_eq!(
            partition.last_attempt_run_id.as_deref(),
            Some("b"),
            "{order}"
        );
        assert_eq!(
            partition.last_attempt_outcome,
            Some(TaskOutcome::Failed),
            "{order}"
        );
        assert_eq!(
            partition.last_materialization_run_id.as_deref(),
            Some(RUN),
            "{order}"
        );
        assert_eq!(
            partition.last_materialization_at,
            Some(a_verified.timestamp),
            "{order}"
        );
        let staleness = compute_staleness(
            partition,
            &FreshnessPolicy {
                maximum_lag_minutes: u32::MAX,
            },
            Some("code-v1"),
            a_verified.timestamp,
        );
        assert_ne!(
            staleness.reason,
            Some(StalenessReason::NeverMaterialized),
            "{order}"
        );
        assert!(!staleness.is_stale, "{order}");
    }
    assert_eq!(a_first.partition_status, b_first.partition_status);
}

/// A rejection with an event ID below the completion it judges still records
/// the attempt as failed: the attempt outcome is versioned by that completion.
#[test]
fn a_lower_id_rejection_records_the_failed_attempt() {
    let mut plan = with_id(plan_created(UP_DOWN), 2);
    plan.fold_capabilities
        .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
    let [dispatched, started] = start_events("up", 1);
    let completed = with_id(
        completion_event(
            "up",
            1,
            TaskOutcome::Succeeded,
            Some(OutputVisibilityState::Pending),
        ),
        40,
    );
    let state = fold_all([
        &with_id(run_triggered(true, HashMap::new()), 1),
        &plan,
        &with_id(dispatched, 3),
        &with_id(started, 4),
        &completed,
        &with_id(claimed_visibility("up", OutputVisibilityState::Failed), 30),
    ]);
    assert_eq!(task(&state, "up").state, TaskState::Failed);
    let partition = partition_of(&state, "up");
    assert_eq!(partition.last_attempt_outcome, Some(TaskOutcome::Failed));
    assert_eq!(partition.last_materialization_run_id, None);
}

/// Held facts are fenced to the attempt in flight and the next one, so facts
/// for far-off attempt numbers cannot accumulate on a task row, and a held
/// fact is discarded when its attempt ends without success.
#[test]
fn held_facts_are_bounded_and_discarded_with_their_attempt() {
    let mut state = run(true, &[("leaf", &[], true)]);
    start(&mut state, "leaf", 1);
    for attempt in 1..=20 {
        verify(&mut state, "leaf", attempt, OutputVisibilityState::Visible);
    }
    let held = &task(&state, "leaf").held_output_visibility;
    assert!(
        held.iter().all(|fact| fact.attempt <= 2),
        "{:?}",
        held.iter().map(|fact| fact.attempt).collect::<Vec<_>>()
    );
    assert!(held.len() <= 2, "{}", held.len());

    // The attempt ends without success: its held facts are discarded.
    complete(&mut state, "leaf", 1, TaskOutcome::Failed, None);
    assert!(
        task(&state, "leaf")
            .held_output_visibility
            .iter()
            .all(|fact| fact.attempt > 1)
    );

    // Cancelling the run discards whatever is still held.
    let mut state = run(true, &[("leaf", &[], true)]);
    state.fold_event(&start_events("leaf", 1)[0].clone());
    verify(&mut state, "leaf", 1, OutputVisibilityState::Visible);
    assert_eq!(task(&state, "leaf").held_output_visibility.len(), 1);
    cancel(&mut state);
    assert_eq!(task(&state, "leaf").state, TaskState::Cancelled);
    assert!(task(&state, "leaf").held_output_visibility.is_empty());
}

/// Events of a run `run`, bound to the verified-output rule or not, whose one
/// task `up` (requiring a visible output when `required`) is dispatched and
/// started; IDs start at `seq`.
fn run_on_up(run: &str, bound: bool, required: bool, seq: u64) -> Vec<OrchestrationEvent> {
    let mut plan = for_run(plan_created(&[("up", &[], required)]), run);
    if bound {
        plan.fold_capabilities
            .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
    }
    let [dispatched, started] = start_events("up", 1);
    vec![
        with_id(for_run(run_triggered(bound, HashMap::new()), run), seq),
        with_id(plan, seq + 1),
        with_id(for_run(dispatched, run), seq + 2),
        with_id(for_run(started, run), seq + 3),
    ]
}

fn failed_terminally(run: &str, seq: u64) -> OrchestrationEvent {
    let mut failed = with_id(
        for_run(completion_event("up", 1, TaskOutcome::Failed, None), run),
        seq,
    );
    if let OrchestrationEventData::TaskCompletionRecorded {
        error: Some(error), ..
    } = &mut failed.data
    {
        error.retryable = Some(false);
    }
    failed
}

/// The partition already holds a materialization recorded at its completion
/// (by unbound run `p` at 10). Run A completes at 40 awaiting verification,
/// bound run B fails on the same partition at 50, and A's output is then
/// verified. In both orders of A's completion and B's failure, B owns the
/// latest attempt and A the latest materialization, and freshness sees A's
/// data. A computation-only completion C at 45, folded after B, then owns the
/// latest materialization while B keeps the latest attempt.
#[test]
fn a_populated_partition_orders_attempts_and_materializations_independently() {
    use crate::orchestration::controllers::partition_status::{
        FreshnessPolicy, StalenessReason, compute_staleness,
    };

    let populated: Vec<_> = run_on_up("p", false, false, 1)
        .into_iter()
        .chain([with_id(
            for_run(completion_event("up", 1, TaskOutcome::Succeeded, None), "p"),
            10,
        )])
        .collect();
    let a_setup = run_on_up(RUN, true, true, 11);
    let b_setup = run_on_up("b", true, true, 21);
    let a_completed = with_id(
        completion_event(
            "up",
            1,
            TaskOutcome::Succeeded,
            Some(OutputVisibilityState::Pending),
        ),
        40,
    );
    let b_failed = failed_terminally("b", 50);
    let a_verified = with_id(claimed_visibility("up", OutputVisibilityState::Visible), 60);
    let base = || populated.iter().chain(&a_setup).chain(&b_setup);
    let a_first = fold_all(base().chain([&a_completed, &b_failed, &a_verified]));
    let b_first = fold_all(base().chain([&b_failed, &a_completed, &a_verified]));

    let policy = FreshnessPolicy {
        maximum_lag_minutes: u32::MAX,
    };
    for (order, state) in [
        ("A's completion first", &a_first),
        ("B's failure first", &b_first),
    ] {
        let partition = partition_of(state, "up");
        assert_eq!(
            partition.last_attempt_run_id.as_deref(),
            Some("b"),
            "{order}"
        );
        assert_eq!(
            partition.last_attempt_outcome,
            Some(TaskOutcome::Failed),
            "{order}"
        );
        assert_eq!(
            partition.last_materialization_run_id.as_deref(),
            Some(RUN),
            "{order}"
        );
        assert_eq!(
            partition.last_materialization_at,
            Some(a_verified.timestamp),
            "{order}"
        );
        assert_eq!(
            partition.last_materialization_code_version.as_deref(),
            Some("code-v1"),
            "{order}"
        );
        assert_eq!(
            partition.last_materialization_version.as_deref(),
            Some(a_completed.event_id.as_str()),
            "{order}"
        );
        let now = a_verified.timestamp;
        assert!(
            !compute_staleness(partition, &policy, Some("code-v1"), now).is_stale,
            "{order}"
        );
        assert_eq!(
            compute_staleness(partition, &policy, Some("code-v2"), now).reason,
            Some(StalenessReason::CodeChanged),
            "{order}"
        );
    }
    assert_eq!(a_first.partition_status, b_first.partition_status);

    // C, computation-only in an unbound run, completes at 45 after B's
    // failure: the row records an explicit materialization version, so C is
    // ordered against A's materialization, not B's attempt.
    let mut with_c = a_first;
    let c_completed = with_id(
        for_run(completion_event("up", 1, TaskOutcome::Succeeded, None), "c"),
        45,
    );
    for event in run_on_up("c", false, false, 31)
        .iter()
        .chain([&c_completed])
    {
        with_c.fold_event(event);
    }
    let partition = partition_of(&with_c, "up");
    assert_eq!(partition.last_attempt_run_id.as_deref(), Some("b"));
    assert_eq!(partition.last_materialization_run_id.as_deref(), Some("c"));
    assert_eq!(
        partition.last_materialization_at,
        Some(c_completed.timestamp)
    );
    assert_eq!(
        partition.last_materialization_version.as_deref(),
        Some(c_completed.event_id.as_str())
    );
    assert_eq!(partition.row_version, b_failed.event_id);
    assert!(
        !compute_staleness(partition, &policy, Some("code-v1"), c_completed.timestamp).is_stale
    );
}

mod exact_recovery {
    use super::*;
    use crate::orchestration::compactor::{MicroCompactor, OrchestrationManifest};
    use crate::orchestration::ledger::LedgerWriter;
    use crate::orchestration::state::validate_selected_orchestration_publication;
    use crate::paths::orchestration_compaction_lock_path;
    use arco_core::{DistributedLock, MemoryBackend, ScopedStorage, WritePrecondition};
    use std::sync::Arc;
    use std::time::Duration;

    async fn publish(
        compactor: &MicroCompactor,
        storage: &ScopedStorage,
        mut batch: Vec<OrchestrationEvent>,
    ) -> crate::error::Result<()> {
        for event in &mut batch {
            let millis = Ulid::from_string(&event.event_id).unwrap().timestamp_ms();
            event.timestamp =
                DateTime::from_timestamp_millis(i64::try_from(millis).unwrap()).unwrap();
        }
        let paths = batch.iter().map(LedgerWriter::event_path).collect();
        LedgerWriter::new(storage.clone()).append_all(batch).await?;
        compactor.compact_events(paths).await?;
        Ok(())
    }

    async fn assert_shipped_history_readable(
        storage: &ScopedStorage,
        pending_head: &OrchestrationManifest,
        restored: &FoldState,
    ) -> crate::error::Result<()> {
        // Recreate the shipped #547 manifest shape, which predates replay inputs.
        for object in storage.list_meta("state/orchestration/manifests/").await? {
            let path = object.path.to_string();
            let mut manifest: OrchestrationManifest =
                serde_json::from_slice(&storage.get_raw(&path).await?).unwrap();
            manifest.replay = None;
            storage
                .put_raw(
                    &path,
                    serde_json::to_vec_pretty(&manifest).unwrap().into(),
                    WritePrecondition::MatchesVersion(object.version),
                )
                .await?;
        }
        let legacy = MicroCompactor::new(storage.clone());
        assert_eq!(&legacy.load_state().await?.1, restored);
        validate_selected_orchestration_publication(
            &legacy,
            &pending_head.manifest_id,
            &pending_head.revision_ulid,
            pending_head.epoch,
            None,
            pending_head.publication_witness.as_ref().unwrap(),
        )
        .await?;
        let error = legacy
            .export_selected_cut()
            .await
            .expect_err("pre-format history lacks replay inputs");
        assert!(
            error.to_string().contains("missing replay inputs"),
            "{error}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn exact_restore_preserves_pending_then_verified_output_across_a_later_failed_attempt()
    -> crate::error::Result<()> {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
        MicroCompactor::provision_workspace(&storage).await?;
        let live = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(false);
        let mut populated = run_on_up("p", false, false, 1);
        populated.push(with_id(
            for_run(completion_event("up", 1, TaskOutcome::Succeeded, None), "p"),
            10,
        ));
        publish(&live, &storage, populated).await?;
        assert_eq!(
            materialized_by(&live.load_state().await?.1, "up").as_deref(),
            Some("p")
        );
        live.require_fold_capabilities(&BTreeSet::from([
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_owned()
        ]))
        .await?;
        publish(&live, &storage, run_on_up(RUN, true, true, 11)).await?;
        publish(&live, &storage, run_on_up("b", true, true, 21)).await?;
        let completed = with_id(
            completion_event(
                "up",
                1,
                TaskOutcome::Succeeded,
                Some(OutputVisibilityState::Pending),
            ),
            40,
        );
        publish(&live, &storage, vec![completed.clone()]).await?;
        let failed = failed_terminally("b", 50);
        publish(&live, &storage, vec![failed.clone()]).await?;

        let target = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
        let exact = MicroCompactor::new(target.clone()).with_lease_expiry_fold_support(true);
        let path = orchestration_compaction_lock_path();
        let guard = DistributedLock::new(target.backend().clone(), path)
            .acquire(Duration::from_secs(30), 1)
            .await?;
        let fence = guard.fencing_token().sequence();
        let prefix = exact
            .restore_selected_cut(&live.export_selected_cut().await?, None, fence, path)
            .await?;
        let (pending_head, pending) = exact.load_state().await?;
        assert_eq!(pending, live.load_state().await?.1);
        assert_eq!(
            task(&pending, "up").output_visibility_state,
            Some(OutputVisibilityState::Pending)
        );
        assert_eq!(materialized_by(&pending, "up").as_deref(), Some("p"));
        assert_eq!(
            partition_of(&pending, "up").last_attempt_run_id.as_deref(),
            Some("b")
        );
        assert_eq!(
            pending_head.fold_capabilities,
            BTreeSet::from([DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_owned()])
        );

        // Verification arrives after B's failure, with an ID below both completions.
        let mut verified = with_id(claimed_visibility("up", OutputVisibilityState::Visible), 35);
        let OrchestrationEventData::TaskOutputVisibilityChanged { published_at, .. } =
            &mut verified.data
        else {
            unreachable!("expected an output visibility fact");
        };
        // Owner publication time differs from envelope time and has sub-millisecond precision.
        *published_at = DateTime::from_timestamp(1_700_000_123, 546_467_319);
        publish(&live, &storage, vec![verified]).await?;
        let result = exact
            .restore_selected_cut(
                &live.export_selected_cut().await?,
                Some(&prefix.pointer_version),
                fence,
                path,
            )
            .await?;
        guard.release().await?;
        assert_eq!(result.events_processed, 1);
        let (_, restored) = exact.load_state().await?;
        assert_eq!(restored, live.load_state().await?.1);
        assert_eq!(
            task(&restored, "up").output_visibility_state,
            Some(OutputVisibilityState::Visible)
        );
        let row = partition_of(&restored, "up");
        assert_eq!(row.last_attempt_run_id.as_deref(), Some("b"));
        assert_eq!(row.last_attempt_outcome, Some(TaskOutcome::Failed));
        assert_eq!(row.row_version, failed.event_id);
        assert_eq!(row.last_materialization_run_id.as_deref(), Some(RUN));
        assert_eq!(
            row.last_materialization_version.as_ref(),
            Some(&completed.event_id)
        );
        assert_eq!(
            row.last_materialization_at,
            DateTime::from_timestamp_millis(1_700_000_123_546)
        );

        assert_shipped_history_readable(&storage, &pending_head, &restored).await
    }
}

/// Scoping: a partition touched only by runs without the binding keeps the
/// single legacy ordering and never records a materialization version, so
/// those rows serialize exactly as before.
#[test]
fn unbound_runs_keep_the_single_partition_ordering() {
    let state = fold_all(
        run_on_up("p", false, false, 1)
            .iter()
            .chain([&with_id(
                for_run(completion_event("up", 1, TaskOutcome::Succeeded, None), "p"),
                10,
            )])
            .chain(&run_on_up("q", false, false, 21))
            .chain([&failed_terminally("q", 50)]),
    );
    let partition = partition_of(&state, "up");
    assert_eq!(partition.last_materialization_run_id.as_deref(), Some("p"));
    assert_eq!(partition.last_attempt_run_id.as_deref(), Some("q"));
    assert_eq!(partition.last_materialization_version, None);
    let json = serde_json::to_value(partition).unwrap();
    assert!(json.get("last_materialization_version").is_none(), "{json}");
}

/// Sets the code version a completion records.
fn with_code_version(mut event: OrchestrationEvent, code: &str) -> OrchestrationEvent {
    if let OrchestrationEventData::TaskCompletionRecorded { code_version, .. } = &mut event.data {
        *code_version = Some(code.into());
    }
    event
}

/// Every order of `items`.
fn permutations<T: Copy>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut orders = Vec::new();
    for (index, first) in items.iter().enumerate() {
        let mut rest = items.to_vec();
        rest.remove(index);
        for mut order in permutations(&rest) {
            order.insert(0, *first);
            orders.push(order);
        }
    }
    orders
}

/// Folds `legacy` in a workspace that has not enabled the partition ordering
/// rule, then `events` after it has, as the compactor folds batches on either
/// side of that barrier.
fn fold_across_barrier<'a>(
    legacy: impl IntoIterator<Item = &'a OrchestrationEvent>,
    events: impl IntoIterator<Item = &'a OrchestrationEvent>,
) -> FoldState {
    let mut state = fold_all(legacy);
    state.partition_materialization_order = true;
    for event in events {
        state.fold_event(event);
    }
    state
}

/// A history on partition `up` that mixes bound and unbound runs.
///
/// Before the workspace enables the partition ordering rule, unbound run `p`
/// materializes at 10 with `code-p`. After it, bound run A (`RUN`) completes
/// at 40 with `code-a`, its output awaiting verification, and is verified at
/// 60; unbound run `b` fails terminally at 50; and unbound, computation-only
/// run `c` materializes at 45 with `code-c`.
struct MixedHistory {
    legacy: Vec<OrchestrationEvent>,
    setup: Vec<OrchestrationEvent>,
    a_completed: OrchestrationEvent,
    a_verified: OrchestrationEvent,
    b_failed: OrchestrationEvent,
    c_completed: OrchestrationEvent,
}

fn unbound_success(run: &str, seq: u64, code: &str) -> OrchestrationEvent {
    with_code_version(
        with_id(
            for_run(completion_event("up", 1, TaskOutcome::Succeeded, None), run),
            seq,
        ),
        code,
    )
}

fn mixed_history() -> MixedHistory {
    MixedHistory {
        legacy: run_on_up("p", false, false, 1)
            .into_iter()
            .chain([unbound_success("p", 10, "code-p")])
            .collect(),
        setup: [
            run_on_up(RUN, true, true, 11),
            run_on_up("b", false, false, 21),
            run_on_up("c", false, false, 31),
        ]
        .concat(),
        a_completed: with_code_version(
            with_id(
                completion_event(
                    "up",
                    1,
                    TaskOutcome::Succeeded,
                    Some(OutputVisibilityState::Pending),
                ),
                40,
            ),
            "code-a",
        ),
        a_verified: with_id(claimed_visibility("up", OutputVisibilityState::Visible), 60),
        b_failed: failed_terminally("b", 50),
        c_completed: unbound_success("c", 45, "code-c"),
    }
}

fn order_label(order: &[(&str, &OrchestrationEvent)]) -> String {
    order
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Review counterexample for mixed histories. In every fold order of A's
/// completion at 40, `b`'s failure at 50 and A's verification at 60
/// (verification first included, held until the completion folds), A owns the
/// latest materialization, with its version, code version and freshness, and
/// `b` owns the latest attempt. When `b`'s failure folds before A's facts it
/// records `p`'s version, so A's verification is ordered against `p`'s
/// materialization rather than against `b`'s failure.
#[test]
fn an_unbound_failure_keeps_the_version_of_the_materialization_it_follows() {
    use crate::orchestration::controllers::partition_status::{
        FreshnessPolicy, StalenessReason, compute_staleness,
    };

    let history = mixed_history();
    let policy = FreshnessPolicy {
        maximum_lag_minutes: u32::MAX,
    };
    let facts = [
        ("A40", &history.a_completed),
        ("B50", &history.b_failed),
        ("V60", &history.a_verified),
    ];
    let mut partitions = Vec::new();
    for order in permutations(&facts) {
        let label = order_label(&order);
        let state = fold_across_barrier(
            &history.legacy,
            history
                .setup
                .iter()
                .chain(order.iter().map(|(_, event)| *event)),
        );
        let partition = partition_of(&state, "up").clone();
        assert_eq!(
            partition.last_attempt_run_id.as_deref(),
            Some("b"),
            "{label}"
        );
        assert_eq!(
            partition.last_attempt_outcome,
            Some(TaskOutcome::Failed),
            "{label}"
        );
        assert_eq!(partition.row_version, history.b_failed.event_id, "{label}");
        assert_eq!(
            partition.last_materialization_run_id.as_deref(),
            Some(RUN),
            "{label}"
        );
        assert_eq!(
            partition.last_materialization_version.as_deref(),
            Some(history.a_completed.event_id.as_str()),
            "{label}"
        );
        assert_eq!(
            partition.last_materialization_code_version.as_deref(),
            Some("code-a"),
            "{label}"
        );
        assert_eq!(
            partition.last_materialization_at,
            Some(history.a_verified.timestamp),
            "{label}"
        );
        let now = history.a_verified.timestamp;
        assert!(
            !compute_staleness(&partition, &policy, Some("code-a"), now).is_stale,
            "{label}"
        );
        assert_eq!(
            compute_staleness(&partition, &policy, Some("code-p"), now).reason,
            Some(StalenessReason::CodeChanged),
            "{label}"
        );
        partitions.push(partition);
    }
    assert_eq!(partitions.len(), 6);
    assert!(partitions.windows(2).all(|pair| pair[0] == pair[1]));

    // Negative control: the same facts folded without the workspace flag, as
    // the fold before this fix treated every unbound fact, leave `p` as the
    // materialization when `b`'s failure folds first.
    let mut flagless = fold_all(&history.legacy);
    for event in
        history
            .setup
            .iter()
            .chain([&history.b_failed, &history.a_completed, &history.a_verified])
    {
        flagless.fold_event(event);
    }
    assert_eq!(materialized_by(&flagless, "up").as_deref(), Some("p"));
}

/// With `c`'s computation-only completion at 45 among the facts, every fold
/// order of the four ends with `c`'s materialization, the latest after A's at
/// 40, and `b`'s failure at 50 as the latest attempt.
#[test]
fn a_later_unbound_materialization_replaces_a_verified_one_in_any_fold_order() {
    use crate::orchestration::controllers::partition_status::{
        FreshnessPolicy, StalenessReason, compute_staleness,
    };

    let history = mixed_history();
    let policy = FreshnessPolicy {
        maximum_lag_minutes: u32::MAX,
    };
    let facts = [
        ("A40", &history.a_completed),
        ("C45", &history.c_completed),
        ("B50", &history.b_failed),
        ("V60", &history.a_verified),
    ];
    let mut partitions = Vec::new();
    for order in permutations(&facts) {
        let label = order_label(&order);
        let state = fold_across_barrier(
            &history.legacy,
            history
                .setup
                .iter()
                .chain(order.iter().map(|(_, event)| *event)),
        );
        let partition = partition_of(&state, "up").clone();
        assert_eq!(
            partition.last_attempt_run_id.as_deref(),
            Some("b"),
            "{label}"
        );
        assert_eq!(partition.row_version, history.b_failed.event_id, "{label}");
        assert_eq!(
            partition.last_materialization_run_id.as_deref(),
            Some("c"),
            "{label}"
        );
        assert_eq!(
            partition.last_materialization_version.as_deref(),
            Some(history.c_completed.event_id.as_str()),
            "{label}"
        );
        assert_eq!(
            partition.last_materialization_code_version.as_deref(),
            Some("code-c"),
            "{label}"
        );
        assert_eq!(
            partition.last_materialization_at,
            Some(history.c_completed.timestamp),
            "{label}"
        );
        let now = history.a_verified.timestamp;
        assert!(
            !compute_staleness(&partition, &policy, Some("code-c"), now).is_stale,
            "{label}"
        );
        assert_eq!(
            compute_staleness(&partition, &policy, Some("code-a"), now).reason,
            Some(StalenessReason::CodeChanged),
            "{label}"
        );
        partitions.push(partition);
    }
    assert_eq!(partitions.len(), 24);
    assert!(partitions.windows(2).all(|pair| pair[0] == pair[1]));

    // Negative control: without the workspace flag, as the fold before this
    // fix treated every unbound fact, `b`'s failure folded first hides `p`'s
    // version, so neither A's verified materialization nor `c`'s later one is
    // recorded.
    let mut flagless = fold_all(&history.legacy);
    for event in history.setup.iter().chain([
        &history.b_failed,
        &history.a_completed,
        &history.a_verified,
        &history.c_completed,
    ]) {
        flagless.fold_event(event);
    }
    assert_eq!(materialized_by(&flagless, "up").as_deref(), Some("p"));
}

/// Replaces `state`'s partition rows with their Parquet round trip, as the
/// next compaction reads them back from its projection.
fn reload_partitions(state: &mut FoldState) {
    use crate::orchestration::compactor::parquet_util::{
        read_partition_status, write_partition_status,
    };

    let rows: Vec<_> = state.partition_status.values().cloned().collect();
    state.partition_status = read_partition_status(&write_partition_status(&rows).unwrap())
        .unwrap()
        .into_iter()
        .map(|row| ((row.asset_key.clone(), row.partition_key.clone()), row))
        .collect();
}

/// `p`'s version, recorded by `b`'s failure, survives the Parquet projection:
/// A's facts folded after the reload are still ordered against it.
#[test]
fn a_recorded_materialization_version_survives_a_reload() {
    let history = mixed_history();
    let p_completed = history.legacy.last().unwrap();
    let mut state = fold_across_barrier(
        &history.legacy,
        history.setup.iter().chain([&history.b_failed]),
    );
    reload_partitions(&mut state);
    assert_eq!(state.partition_status.len(), 1);
    let partition = partition_of(&state, "up");
    assert_eq!(partition.last_materialization_run_id.as_deref(), Some("p"));
    assert_eq!(
        partition.last_materialization_version.as_deref(),
        Some(p_completed.event_id.as_str())
    );
    assert_eq!(partition.row_version, history.b_failed.event_id);

    for event in [&history.a_completed, &history.a_verified] {
        state.fold_event(event);
    }
    let partition = partition_of(&state, "up");
    assert_eq!(partition.last_materialization_run_id.as_deref(), Some(RUN));
    assert_eq!(
        partition.last_materialization_version.as_deref(),
        Some(history.a_completed.event_id.as_str())
    );
    assert_eq!(partition.last_attempt_run_id.as_deref(), Some("b"));
    assert_eq!(partition.row_version, history.b_failed.event_id);

    // Negative control: without the workspace flag, as the fold before this
    // fix treated every unbound fact, `b`'s failure records no version, the
    // reloaded row has none, and A's verification is then dropped.
    let mut flagless = fold_all(
        history
            .legacy
            .iter()
            .chain(&history.setup)
            .chain([&history.b_failed]),
    );
    reload_partitions(&mut flagless);
    assert_eq!(
        partition_of(&flagless, "up").last_materialization_version,
        None
    );
    for event in [&history.a_completed, &history.a_verified] {
        flagless.fold_event(event);
    }
    assert_eq!(materialized_by(&flagless, "up").as_deref(), Some("p"));
}

/// A workspace that never enabled the rule folds unbound history exactly as
/// before: `c`'s completion at 45, folded after `q`'s failure at 50, is
/// dropped and the row records no materialization version. Once the workspace
/// has enabled the rule, the same facts order materializations independently
/// and `c` replaces `p`.
#[test]
fn unbound_history_keeps_the_single_ordering_until_the_workspace_enables_the_rule() {
    let facts: Vec<_> = run_on_up("p", false, false, 1)
        .into_iter()
        .chain([unbound_success("p", 10, "code-p")])
        .chain(run_on_up("q", false, false, 21))
        .chain(run_on_up("c", false, false, 31))
        .chain([
            failed_terminally("q", 50),
            unbound_success("c", 45, "code-c"),
        ])
        .collect();

    let legacy = fold_all(&facts);
    let partition = partition_of(&legacy, "up");
    assert_eq!(partition.last_materialization_run_id.as_deref(), Some("p"));
    assert_eq!(partition.last_attempt_run_id.as_deref(), Some("q"));
    assert_eq!(partition.last_materialization_version, None);
    let json = serde_json::to_value(partition).unwrap();
    assert!(json.get("last_materialization_version").is_none(), "{json}");

    let enabled = fold_across_barrier(std::iter::empty(), &facts);
    let partition = partition_of(&enabled, "up");
    assert_eq!(partition.last_materialization_run_id.as_deref(), Some("c"));
    assert_eq!(
        partition.last_materialization_code_version.as_deref(),
        Some("code-c")
    );
    assert_eq!(partition.last_attempt_run_id.as_deref(), Some("q"));
    assert_eq!(
        partition.last_materialization_version.as_deref(),
        Some(facts.last().unwrap().event_id.as_str())
    );
}

/// History folded before the workspace enabled the rule can leave a row whose
/// materialization has no recorded version: `p` materialized at 10 and `q`
/// failed at 30 under the single ordering, which keeps only 30. No persisted
/// fact recovers 10. The row is ordered by 30, its version at its first
/// independent fact and an upper bound of `p`'s version, which is recorded
/// then: `d`'s materialization at 20 sorts below it and is dropped, as the
/// single ordering drops it, and A's verified materialization at 40 replaces
/// `p` whichever of A's completion and `b`'s failure folds first.
#[test]
fn a_legacy_row_without_its_materialization_version_is_ordered_by_its_row_version() {
    let history = mixed_history();
    let q_failed = failed_terminally("q", 30);
    let legacy: Vec<_> = history
        .legacy
        .iter()
        .cloned()
        .chain(run_on_up("q", false, false, 5))
        .chain([q_failed.clone()])
        .collect();
    let d_facts: Vec<_> = run_on_up("d", false, false, 15)
        .into_iter()
        .chain([unbound_success("d", 20, "code-d")])
        .collect();

    for (label, order) in [
        (
            "A40, B50, V60",
            [&history.a_completed, &history.b_failed, &history.a_verified],
        ),
        (
            "B50, A40, V60",
            [&history.b_failed, &history.a_completed, &history.a_verified],
        ),
    ] {
        let mut state = fold_across_barrier(&legacy, history.setup.iter().chain(&d_facts));
        let partition = partition_of(&state, "up");
        assert_eq!(
            partition.last_materialization_run_id.as_deref(),
            Some("p"),
            "{label}"
        );
        assert_eq!(partition.last_materialization_version, None, "{label}");
        assert_eq!(partition.row_version, q_failed.event_id, "{label}");

        state.fold_event(order[0]);
        assert_eq!(
            partition_of(&state, "up")
                .last_materialization_version
                .as_deref(),
            Some(q_failed.event_id.as_str()),
            "{label}: the first independent fact records the row's version"
        );
        for event in &order[1..] {
            state.fold_event(event);
        }
        let partition = partition_of(&state, "up");
        assert_eq!(
            partition.last_materialization_run_id.as_deref(),
            Some(RUN),
            "{label}"
        );
        assert_eq!(
            partition.last_materialization_version.as_deref(),
            Some(history.a_completed.event_id.as_str()),
            "{label}"
        );
        assert_eq!(
            partition.last_attempt_run_id.as_deref(),
            Some("b"),
            "{label}"
        );
    }
}
