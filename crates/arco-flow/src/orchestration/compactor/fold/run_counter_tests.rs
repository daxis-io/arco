//! Fold tests for run counters that are counted from the task rows.
//!
//! Every event that a unit test of this crate folds without the recount is also folded with it,
//! from the same state, and the two projections must be equal ([`recounted_twin`]). That covers
//! the fold tests that existed before. The tests here compare named and random histories, and
//! then damage a projection, where the two must differ.

use std::time::Instant;

use super::dependency_release_tests::{
    RUN, UP_DOWN, attempt_id, completion_event, event, for_run, plan_created, run_triggered,
    start_events, verification_event, with_id,
};
use super::*;

/// A task as `(key, upstreams, requires_visible_output)`.
type Task<'a> = (&'a str, &'a [&'a str], bool);

/// The task that no event of [`kinds`] names. Damage removes its row.
const SPARE: &str = "spare";
const UP_DOWN_SPARE: &[Task<'_>] = &[
    ("up", &[], true),
    ("down", &["up"], true),
    (SPARE, &[], false),
];
/// Two tasks that do not depend on each other. Only `one` has a required output.
const SIBLINGS: &[Task<'_>] = &[("one", &[], true), ("two", &[], false)];
/// Above this size a second fold would make other tests slow.
const TWIN_LIMIT: usize = 500;

/// Folds `event` with the recount from the state before it.
///
/// Returns `None` if the run was already damaged, because the results then differ on purpose.
///
/// The recount keeps the size of a plan that folds before its run, which the other fold does
/// not. The twin gets the size before the trigger, and its row is put back afterwards. A second
/// plan is not compared if the row of the first looks like one with a size, and neither is a plan
/// with a key of its own, which only the recount refuses.
pub(super) fn recounted_twin(
    state: &FoldState,
    event: &OrchestrationEvent,
    rivers_retry: bool,
) -> Option<FoldState> {
    if state.task_counts.is_some()
        || state.tasks.len() > TWIN_LIMIT
        || state.idempotency_keys.len() > TWIN_LIMIT
    {
        return None;
    }
    let mut twin = state.clone();
    let mut plan = None;
    if let Some(run_id) = event.data.run_id() {
        let counts = state.count_run_tasks(run_id);
        let run = state.runs.get(run_id);
        if run.is_some_and(|run| !counts.agree_with(run)) {
            return None;
        }
        let key = format!("plan:{run_id}");
        plan = state.idempotency_keys.get(&key).cloned();
        if matches!(event.data, OrchestrationEventData::PlanCreated { .. })
            && (event.idempotency_key != key
                || plan
                    .as_ref()
                    .is_some_and(|plan| plan.event_type.starts_with(PLAN_SIZE_PREFIX)))
        {
            return None;
        }
        if run.is_none() && counts.rows > 0 {
            let row = twin.idempotency_keys.get_mut(&key)?;
            row.event_type = format!("{PLAN_SIZE_PREFIX}{}", counts.rows);
        }
    }
    twin.begin_recount();
    // A test that counts metrics must see each event once.
    metrics::with_local_recorder(&metrics::NoopRecorder, || {
        twin.fold_event_with_rivers_retry(event, rivers_retry);
    });
    assert_counts_follow_rows(&twin, event);
    twin.end_recount();
    if let Some(plan) = plan {
        twin.idempotency_keys
            .insert(plan.idempotency_key.clone(), plan);
    } else if matches!(event.data, OrchestrationEventData::PlanCreated { .. })
        && let Some(row) = twin.idempotency_keys.get_mut(&event.idempotency_key)
    {
        row.event_type.clone_from(&event.event_type);
    }
    Some(twin)
}

/// The counts that the fold keeps current must be those of the rows.
fn assert_counts_follow_rows(state: &FoldState, event: &OrchestrationEvent) {
    assert_eq!(
        state.task_counts,
        Some(WorkspaceTaskCounts::of_rows(state.tasks.values())),
        "{} {}",
        event.event_type,
        event.event_id
    );
}

/// The projection as a fold without the recount leaves it.
fn without_plan_sizes(state: &FoldState) -> FoldState {
    let mut plain = state.clone();
    for row in plain.idempotency_keys.values_mut() {
        if row.event_type.starts_with(PLAN_SIZE_PREFIX) {
            row.event_type = "PlanCreated".into();
        }
    }
    plain
}

pub(super) fn assert_twin(twin: Option<&FoldState>, state: &FoldState, event: &OrchestrationEvent) {
    // A timer without a usable time in its ID takes the wall clock, so two folds differ.
    if let Some(twin) = twin
        && state.clock_timer().is_none()
    {
        assert!(
            twin == state,
            "the recount changed an undamaged projection at {} {}\nwith: {:#?}\nwithout: {:#?}",
            event.event_type,
            event.event_id,
            twin.runs,
            state.runs
        );
    }
}

/// Folds `events` with the recount and returns how often damage was reported.
fn fold_recounted(state: &mut FoldState, events: &[OrchestrationEvent]) -> u64 {
    fold_recounted_and_read(state, events, "arco_flow_run_counter_mismatch_total")
}

/// Folds `events` with the recount and returns the value of `metric`, which has no labels.
fn fold_recounted_and_read(
    state: &mut FoldState,
    events: &[OrchestrationEvent],
    metric: &str,
) -> u64 {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        state.begin_recount();
        for event in events {
            state.fold_event(event);
            assert_counts_follow_rows(state, event);
        }
        state.end_recount();
    });
    handle
        .render()
        .lines()
        .find_map(|line| line.strip_prefix(metric)?.strip_prefix(' '))
        .map_or(0, |value| value.parse().expect("metric value"))
}

fn fold_legacy(state: &mut FoldState, events: &[OrchestrationEvent]) {
    for event in events {
        state.fold_event(event);
    }
}

/// Gives the events increasing IDs, the first of them `first`.
fn numbered(first: u64, events: Vec<OrchestrationEvent>) -> Vec<OrchestrationEvent> {
    (first..)
        .zip(events)
        .map(|(seq, event)| with_id(event, seq))
        .collect()
}

fn succeeded(task_key: &str, attempt: u32) -> OrchestrationEvent {
    completion_event(task_key, attempt, TaskOutcome::Succeeded, None)
}

fn pending(task_key: &str) -> OrchestrationEvent {
    completion_event(
        task_key,
        1,
        TaskOutcome::Succeeded,
        Some(OutputVisibilityState::Pending),
    )
}

/// A failure that is not retried.
fn failed(task_key: &str) -> OrchestrationEvent {
    let mut failed = completion_event(task_key, 1, TaskOutcome::Failed, None);
    if let OrchestrationEventData::TaskCompletionRecorded {
        error: Some(error), ..
    } = &mut failed.data
    {
        error.retryable = Some(false);
    }
    failed
}

fn cancel() -> OrchestrationEvent {
    event(OrchestrationEventData::RunCancelRequested {
        run_id: RUN.into(),
        reason: None,
        requested_by: "operator".into(),
    })
}

/// Expires the attempt whose row has the version `observed`.
fn expiry(task_key: &str, attempt: u32, observed: &str) -> OrchestrationEvent {
    event(OrchestrationEventData::TaskLeaseExpired {
        run_id: RUN.into(),
        task_key: task_key.into(),
        attempt,
        attempt_id: attempt_id(task_key, attempt),
        observed_row_version: observed.into(),
        observed_last_heartbeat_at: None,
        heartbeat_timeout_sec: 300,
    })
}

fn heartbeat(task_key: &str) -> OrchestrationEvent {
    event(OrchestrationEventData::TaskHeartbeat {
        run_id: RUN.into(),
        task_key: task_key.into(),
        attempt: 1,
        attempt_id: attempt_id(task_key, 1),
        worker_id: "worker".into(),
        heartbeat_at: None,
        progress_pct: None,
        message: None,
    })
}

fn timer_requested(task_key: &str) -> OrchestrationEvent {
    event(OrchestrationEventData::TimerRequested {
        timer_id: format!("timer:retry:{RUN}:{task_key}:1:1700000000"),
        timer_type: EventTimerType::Retry,
        run_id: Some(RUN.into()),
        task_key: Some(task_key.into()),
        attempt: Some(1),
        fire_at: DateTime::from_timestamp(1_700_000_000, 0).expect("time"),
    })
}

/// A run and its plan, then `events`.
fn history(
    bound: bool,
    tasks: &[Task<'_>],
    events: impl IntoIterator<Item = OrchestrationEvent>,
) -> Vec<OrchestrationEvent> {
    let mut all = vec![run_triggered(bound, HashMap::new()), plan_created(tasks)];
    all.extend(events);
    numbered(1, all)
}

fn started(task_key: &str) -> [OrchestrationEvent; 2] {
    start_events(task_key, 1)
}

/// `two` of [`SIBLINGS`] fails, and the verdict on `one` arrives before `one` completes.
fn held_after_a_failure(verdict: OutputVisibilityState) -> Vec<OrchestrationEvent> {
    started("two")
        .into_iter()
        .chain([failed("two")])
        .chain(started("one"))
        .chain([verification_event("one", 1, verdict)])
        .collect()
}

fn summary(state: &FoldState) -> (RunState, u32, u32) {
    let run = &state.runs[RUN];
    (run.state, run.tasks_completed, run.tasks_total)
}

fn task_state(state: &FoldState, task_key: &str) -> TaskState {
    state.tasks[&(RUN.to_string(), task_key.to_string())].state
}

/// The catalog index copies the run row of each task that still has a row.
fn assert_catalog_follows(state: &FoldState, case: &str) {
    let run = &state.runs[RUN];
    let mut rows = 0;
    for row in state.catalog_run_index.values() {
        if row.run_id == RUN
            && state
                .tasks
                .contains_key(&(RUN.into(), row.task_key.clone()))
        {
            rows += 1;
            assert_eq!(row.run_status, run.state, "{case}: {}", row.task_key);
            assert!(row.row_version >= run.row_version, "{case}");
        }
    }
    assert!(rows > 0, "{case}");
}

/// A history, and the run it ends with.
struct Healthy {
    name: &'static str,
    events: Vec<OrchestrationEvent>,
    end: (RunState, u32, u32),
}

fn healthy(
    name: &'static str,
    events: Vec<OrchestrationEvent>,
    end: (RunState, u32, u32),
) -> Healthy {
    Healthy { name, events, end }
}

#[allow(clippy::too_many_lines)]
fn healthy_histories() -> Vec<Healthy> {
    let visible = OutputVisibilityState::Visible;
    let rejected = OutputVisibilityState::Failed;
    let chain: &[Task<'_>] = &[
        ("up", &[], false),
        ("down", &["up"], false),
        ("tail", &["down"], false),
    ];
    let pair: &[Task<'_>] = &[("up", &[], false), ("down", &["up"], false)];
    let leaf: &[Task<'_>] = &[("leaf", &[], true)];
    let siblings = SIBLINGS;
    let [dispatch, start] = started("up");
    let observed = with_id(start.clone(), 4).event_id;
    vec![
        healthy(
            "success",
            history(
                false,
                pair,
                started("up")
                    .into_iter()
                    .chain([succeeded("up", 1)])
                    .chain(started("down"))
                    .chain([succeeded("down", 1)]),
            ),
            (RunState::Succeeded, 2, 2),
        ),
        healthy(
            "failure that skips dependents",
            history(
                false,
                chain,
                started("up").into_iter().chain([failed("up")]),
            ),
            (RunState::Failed, 3, 3),
        ),
        healthy(
            "task cancelled by its worker",
            history(
                false,
                chain,
                started("up").into_iter().chain([completion_event(
                    "up",
                    1,
                    TaskOutcome::Cancelled,
                    None,
                )]),
            ),
            (RunState::Cancelled, 3, 3),
        ),
        healthy(
            "skipped task",
            history(
                false,
                chain,
                started("up").into_iter().chain([completion_event(
                    "up",
                    1,
                    TaskOutcome::Skipped,
                    None,
                )]),
            ),
            (RunState::Succeeded, 3, 3),
        ),
        healthy(
            "cancellation with a running task",
            history(false, pair, started("up").into_iter().chain([cancel()])),
            (RunState::Running, 1, 2),
        ),
        healthy(
            "completion after a cancellation",
            history(
                false,
                pair,
                started("up")
                    .into_iter()
                    .chain([cancel(), succeeded("up", 1)]),
            ),
            (RunState::Cancelled, 2, 2),
        ),
        healthy(
            "cancellation of a bound run",
            history(
                true,
                UP_DOWN,
                started("up").into_iter().chain([cancel(), pending("up")]),
            ),
            (RunState::Cancelled, 2, 2),
        ),
        healthy(
            "cancellation before any task starts",
            history(false, pair, [cancel()]),
            (RunState::Cancelled, 2, 2),
        ),
        healthy(
            "required output rejected",
            history(
                true,
                UP_DOWN,
                started("up")
                    .into_iter()
                    .chain([pending("up"), verification_event("up", 1, rejected)]),
            ),
            (RunState::Failed, 2, 2),
        ),
        healthy(
            "required output verified later",
            history(
                true,
                leaf,
                started("leaf")
                    .into_iter()
                    .chain([pending("leaf"), verification_event("leaf", 1, visible)]),
            ),
            (RunState::Succeeded, 1, 1),
        ),
        healthy(
            "verification held until the completion",
            history(
                true,
                leaf,
                started("leaf")
                    .into_iter()
                    .chain([verification_event("leaf", 1, visible), pending("leaf")]),
            ),
            (RunState::Succeeded, 1, 1),
        ),
        healthy(
            "rejection held until the completion",
            history(
                true,
                UP_DOWN,
                started("up")
                    .into_iter()
                    .chain([verification_event("up", 1, rejected), pending("up")]),
            ),
            (RunState::Failed, 2, 2),
        ),
        healthy(
            "rejection after the run failed",
            history(
                true,
                siblings,
                started("one")
                    .into_iter()
                    .chain([pending("one")])
                    .chain(started("two"))
                    .chain([failed("two"), verification_event("one", 1, rejected)]),
            ),
            (RunState::Failed, 2, 2),
        ),
        healthy(
            "verification held after another task failed",
            history(
                true,
                siblings,
                held_after_a_failure(visible)
                    .into_iter()
                    .chain([pending("one")]),
            ),
            (RunState::Failed, 2, 2),
        ),
        healthy(
            "rejection held after another task failed",
            history(
                true,
                siblings,
                held_after_a_failure(rejected)
                    .into_iter()
                    .chain([pending("one")]),
            ),
            (RunState::Failed, 2, 2),
        ),
        healthy(
            "retry after a failure",
            history(
                false,
                pair,
                started("up")
                    .into_iter()
                    .chain([completion_event("up", 1, TaskOutcome::Failed, None)])
                    .chain([timer_requested("up")])
                    .chain(start_events("up", 2))
                    .chain([succeeded("up", 2)]),
            ),
            (RunState::Running, 1, 2),
        ),
        healthy(
            "checked expiry",
            history(false, pair, [dispatch, start, expiry("up", 1, &observed)]),
            (RunState::Running, 0, 2),
        ),
        healthy(
            "run after its tasks",
            numbered(
                1,
                std::iter::once(plan_created(pair))
                    .chain(started("up"))
                    .chain([succeeded("up", 1)])
                    .chain(started("down"))
                    .chain([succeeded("down", 1), run_triggered(false, HashMap::new())])
                    .collect(),
            ),
            (RunState::Succeeded, 2, 2),
        ),
        healthy(
            "cancellation without a plan",
            numbered(1, vec![run_triggered(false, HashMap::new()), cancel()]),
            (RunState::Cancelled, 0, 0),
        ),
        healthy(
            "cancellation of an empty plan",
            history(false, &[], [cancel()]),
            (RunState::Cancelled, 0, 0),
        ),
        healthy(
            "cancellation of an empty bound plan",
            history(true, &[], [cancel()]),
            (RunState::Cancelled, 0, 0),
        ),
        healthy(
            "plan after a cancellation",
            numbered(
                1,
                vec![
                    run_triggered(false, HashMap::new()),
                    cancel(),
                    plan_created(pair),
                ],
            ),
            (RunState::Running, 0, 2),
        ),
    ]
}

#[test]
fn undamaged_histories_fold_to_the_same_projection() {
    for Healthy { name, events, end } in healthy_histories() {
        let mut legacy = FoldState::new();
        let mut recounted = FoldState::new();
        for event in &events {
            fold_legacy(&mut legacy, std::slice::from_ref(event));
            let reported = fold_recounted(&mut recounted, std::slice::from_ref(event));
            assert_eq!(reported, 0, "{name}: {}", event.event_type);
            assert_eq!(
                legacy,
                without_plan_sizes(&recounted),
                "{name}: {}",
                event.event_type
            );
        }
        assert_eq!(summary(&recounted), end, "{name}");
        assert_eq!(
            recounted.runs[RUN].completed_at.is_some(),
            // A plan that arrives after the cancellation leaves its time in the row.
            end.0.is_terminal() || name == "plan after a cancellation",
            "{name}"
        );
        if !recounted.tasks.is_empty() {
            assert_catalog_follows(&recounted, name);
        }
    }
}

/// An event of each kind, and the history before it. No event names [`SPARE`].
fn kinds() -> Vec<(&'static str, Vec<OrchestrationEvent>, OrchestrationEvent)> {
    let prefix = |bound, events: Vec<OrchestrationEvent>| history(bound, UP_DOWN_SPARE, events);
    let running = || started("up").to_vec();
    let and = |mut events: Vec<OrchestrationEvent>, event| {
        events.push(event);
        events
    };
    let [dispatch, start] = started("up");
    let observed = with_id(start.clone(), 4).event_id;
    vec![
        ("dispatch", prefix(false, vec![]), dispatch.clone()),
        ("start", prefix(false, vec![dispatch]), start),
        ("heartbeat", prefix(false, running()), heartbeat("up")),
        ("success", prefix(false, running()), succeeded("up", 1)),
        ("failure", prefix(false, running()), failed("up")),
        (
            "expiry",
            prefix(false, running()),
            expiry("up", 1, &observed),
        ),
        ("timer", prefix(false, running()), timer_requested("up")),
        ("cancellation", prefix(false, running()), cancel()),
        (
            "completion after a cancellation",
            prefix(false, and(running(), cancel())),
            succeeded("up", 1),
        ),
        (
            "rejection",
            prefix(true, and(running(), pending("up"))),
            verification_event("up", 1, OutputVisibilityState::Failed),
        ),
        (
            "verification",
            prefix(true, and(running(), pending("up"))),
            verification_event("up", 1, OutputVisibilityState::Visible),
        ),
    ]
}

#[derive(Debug, Clone, Copy)]
enum Damage {
    /// The counters say that one more task succeeded.
    RaisedCounter,
    /// A task has no row.
    MissingRow,
    /// A task was counted, and has no row.
    CountedMissingRow,
}

fn damage(state: &mut FoldState, damage: Damage, task_key: &str) {
    if matches!(damage, Damage::RaisedCounter | Damage::CountedMissingRow) {
        let run = state.runs.get_mut(RUN).expect("run");
        run.tasks_completed += 1;
        run.tasks_succeeded += 1;
    }
    if matches!(damage, Damage::MissingRow | Damage::CountedMissingRow) {
        assert!(state.tasks.remove(&(RUN.into(), task_key.into())).is_some());
    }
}

const DAMAGE: [Damage; 3] = [
    Damage::RaisedCounter,
    Damage::MissingRow,
    Damage::CountedMissingRow,
];

#[test]
fn each_kind_of_event_reports_earlier_damage_and_recounts_the_run() {
    for (name, prefix, last) in kinds() {
        let last = with_id(last, 100);
        let mut before = FoldState::new();
        fold_legacy(&mut before, &prefix);
        let mut undamaged = before.clone();
        let reported = fold_recounted(&mut undamaged, std::slice::from_ref(&last));
        assert_eq!(reported, 0, "{name}");
        assert_ne!(undamaged, before, "{name}: the event must apply");

        for kind in DAMAGE {
            let case = format!("{name}, {kind:?}");
            let mut state = before.clone();
            damage(&mut state, kind, SPARE);
            let rows = state.tasks.len();
            let reported = fold_recounted(&mut state, std::slice::from_ref(&last));
            assert_eq!(reported, 1, "{case}");

            // No task is invented, and the total is what the plan said.
            assert_eq!(state.tasks.len(), rows, "{case}");
            let run = &state.runs[RUN];
            let in_state = |wanted| {
                state
                    .tasks
                    .values()
                    .filter(|task| task.state == wanted)
                    .count()
            };
            let counted = [
                (run.tasks_succeeded, TaskState::Succeeded),
                (run.tasks_failed, TaskState::Failed),
                (run.tasks_skipped, TaskState::Skipped),
                (run.tasks_cancelled, TaskState::Cancelled),
            ];
            for (counter, wanted) in counted {
                assert_eq!(counter as usize, in_state(wanted), "{case}: {wanted:?}");
            }
            let finished = counted.iter().map(|(counter, _)| counter).sum::<u32>();
            assert_eq!(
                (run.tasks_completed, run.tasks_total),
                (finished, 3),
                "{case}"
            );
            assert_eq!(run.state.is_terminal(), finished == 3, "{case}");
            assert_eq!(run.completed_at.is_some(), finished == 3, "{case}");
            assert_catalog_follows(&state, &case);
        }
    }
}

#[test]
fn a_damaged_run_stays_open_when_it_is_cancelled() {
    for kind in DAMAGE {
        let mut before = FoldState::new();
        fold_legacy(
            &mut before,
            &history(
                false,
                &[("up", &[], false), (SPARE, &[], false)],
                started("up"),
            ),
        );
        damage(&mut before, kind, SPARE);

        let cancel = with_id(cancel(), 100);
        let mut legacy = before.clone();
        fold_legacy(&mut legacy, std::slice::from_ref(&cancel));
        let mut state = before.clone();
        assert_eq!(fold_recounted(&mut state, &[cancel]), 1, "{kind:?}");

        assert!(state.runs[RUN].cancel_requested, "{kind:?}");
        assert_eq!(state.runs[RUN].state, RunState::Running, "{kind:?}");
        assert_eq!(state.runs[RUN].completed_at, None, "{kind:?}");
        assert_eq!(state.tasks.len(), before.tasks.len(), "{kind:?}");
        assert_eq!(task_state(&state, "up"), TaskState::Running, "{kind:?}");
        // The separate counters end the run while `up` is running.
        let ends_early = matches!(kind, Damage::RaisedCounter);
        assert_eq!(
            legacy.runs[RUN].state == RunState::Cancelled,
            ends_early,
            "{kind:?}"
        );

        // The running task ends. Only a run that has all its rows is finished by that.
        let end = with_id(succeeded("up", 1), 101);
        fold_recounted(&mut state, &[end]);
        let expected = match kind {
            Damage::RaisedCounter => (RunState::Cancelled, 2, 2),
            Damage::MissingRow | Damage::CountedMissingRow => (RunState::Running, 1, 2),
        };
        assert_eq!(summary(&state), expected, "{kind:?}");
    }
}

#[test]
fn a_raised_counter_does_not_make_a_bound_run_refuse_its_cancellation() {
    let mut before = FoldState::new();
    let events = started("up").into_iter().chain([pending("up")]);
    fold_legacy(&mut before, &history(true, UP_DOWN, events));
    damage(&mut before, Damage::RaisedCounter, SPARE);
    // By its counters the run only waits for the verification, but `down` has not finished.
    assert!(before.run_awaits_publication(RUN));

    let cancel = with_id(cancel(), 100);
    let mut legacy = before.clone();
    fold_legacy(&mut legacy, std::slice::from_ref(&cancel));
    assert_eq!(task_state(&legacy, "down"), TaskState::Blocked);

    let mut state = before;
    assert_eq!(fold_recounted(&mut state, &[cancel]), 1);
    assert_eq!(task_state(&state, "down"), TaskState::Cancelled);
    assert_eq!(summary(&state), (RunState::Cancelled, 2, 2));
}

#[test]
fn a_held_rejection_is_counted_when_the_run_was_damaged_before_its_completion() {
    let events = held_after_a_failure(OutputVisibilityState::Failed);
    let events = history(true, SIBLINGS, events);
    let held = events.last().expect("the held rejection").event_id.clone();
    let mut undamaged = FoldState::new();
    fold_legacy(&mut undamaged, &events);
    assert_eq!(summary(&undamaged), (RunState::Running, 1, 2));
    let mut state = undamaged.clone();
    damage(&mut state, Damage::RaisedCounter, "one");

    let completion = with_id(pending("one"), 100);
    fold_legacy(&mut undamaged, std::slice::from_ref(&completion));
    assert_eq!(fold_recounted(&mut state, &[completion]), 1);

    let run = &state.runs[RUN];
    assert_eq!(summary(&state), (RunState::Failed, 2, 2));
    assert_eq!((run.tasks_succeeded, run.tasks_failed), (0, 2));
    assert_eq!(run.row_version, held);
    // Nothing is left of the damage: the projection is that of the undamaged history.
    assert_eq!(state, undamaged);
}

/// A plan of two tasks that folds before its run, and the success of one of them.
fn plan_before_its_run() -> Vec<OrchestrationEvent> {
    let tasks: &[Task<'_>] = &[("up", &[], false), (SPARE, &[], false)];
    let mut events = vec![plan_created(tasks)];
    events.extend(started("up"));
    events.push(succeeded("up", 1));
    numbered(1, events)
}

#[test]
fn a_late_trigger_does_not_finish_a_run_whose_plan_lost_a_task() {
    let trigger = with_id(run_triggered(false, HashMap::new()), 100);
    let key = (RUN.to_string(), SPARE.to_string());

    let mut legacy = FoldState::new();
    fold_legacy(&mut legacy, &plan_before_its_run());
    legacy.tasks.remove(&key).expect("the row to lose");
    fold_legacy(&mut legacy, std::slice::from_ref(&trigger));
    assert_eq!(summary(&legacy), (RunState::Succeeded, 1, 1));

    let mut state = FoldState::new();
    assert_eq!(fold_recounted(&mut state, &plan_before_its_run()), 0);
    state.tasks.remove(&key).expect("the row to lose");
    assert_eq!(fold_recounted(&mut state, &[trigger]), 1);
    assert_eq!(summary(&state), (RunState::Running, 1, 2));
    assert_eq!(state.runs[RUN].completed_at, None);
    assert_eq!(state.tasks.len(), 1);
    assert_catalog_follows(&state, "late trigger");

    // A cancellation does not finish it either.
    assert_eq!(fold_recounted(&mut state, &[with_id(cancel(), 101)]), 1);
    assert_eq!(summary(&state), (RunState::Running, 1, 2));
}

#[test]
fn a_late_trigger_finds_the_size_of_a_plan_that_lost_every_task() {
    let mut state = FoldState::new();
    fold_recounted(&mut state, &plan_before_its_run());
    state.tasks.clear();
    let trigger = with_id(run_triggered(false, HashMap::new()), 100);
    assert_eq!(fold_recounted(&mut state, &[trigger]), 1);
    assert_eq!(summary(&state), (RunState::Running, 0, 2));
}

#[test]
fn a_late_trigger_keeps_a_run_open_when_the_size_of_its_plan_is_not_known() {
    // The plan folded before the capability was recorded.
    let mut state = FoldState::new();
    fold_legacy(&mut state, &plan_before_its_run());
    fold_legacy(
        &mut state,
        &numbered(
            10,
            started(SPARE)
                .into_iter()
                .chain([succeeded(SPARE, 1)])
                .collect(),
        ),
    );
    let trigger = with_id(run_triggered(false, HashMap::new()), 100);
    assert_eq!(fold_recounted(&mut state, &[trigger]), 1);
    assert_eq!(summary(&state), (RunState::Running, 2, 3));
}

#[test]
fn a_plan_that_names_a_task_twice_still_lets_its_late_run_finish() {
    let twice: &[Task<'_>] = &[("up", &[], false), ("up", &[], false)];
    let mut events = vec![plan_created(twice)];
    events.extend(started("up"));
    events.extend([succeeded("up", 1), run_triggered(false, HashMap::new())]);
    let events = numbered(1, events);
    let (mut legacy, mut state) = (FoldState::new(), FoldState::new());
    fold_legacy(&mut legacy, &events);
    assert_eq!(fold_recounted(&mut state, &events), 0);
    assert_eq!(summary(&state), (RunState::Succeeded, 1, 1));
    // The trigger has removed the size of the plan, so nothing differs.
    assert_eq!(state, legacy);
}

#[test]
fn a_second_plan_does_not_replace_a_plan_that_lost_its_rows() {
    let same: &[Task<'_>] = &[("up", &[], false), ("down", &[], false)];
    let smaller = &same[..1];
    let mut before = FoldState::new();
    fold_legacy(&mut before, &history(false, same, []));
    before.tasks.clear();
    // The ordinary retention window has passed.
    before.idempotency_keys.remove(&format!("plan:{RUN}"));

    for (name, tasks) in [("same", same), ("smaller", smaller)] {
        let plan = with_id(plan_created(tasks), 100);
        let mut state = before.clone();
        assert_eq!(fold_recounted(&mut state, &[plan]), 1, "{name}");
        assert_eq!(state, before, "{name}: the plan must not apply");

        let [dispatch, start] = started("up");
        let work = numbered(101, vec![dispatch, start, succeeded("up", 1)]);
        fold_recounted(&mut state, &work);
        assert_eq!(summary(&state), (RunState::Running, 0, 2), "{name}");
        assert!(state.tasks.is_empty(), "{name}");
    }

    // Without the recount the smaller plan replaces the first, and its task ends the run.
    let [dispatch, start] = started("up");
    let replaced = vec![plan_created(smaller), dispatch, start, succeeded("up", 1)];
    let mut legacy = before;
    fold_legacy(&mut legacy, &numbered(100, replaced));
    assert_eq!(summary(&legacy), (RunState::Succeeded, 1, 1));
}

#[test]
fn a_second_plan_before_the_trigger_does_not_replace_the_kept_size() {
    let smaller: &[Task<'_>] = &[("up", &[], false)];
    let mut before = FoldState::new();
    fold_recounted(&mut before, &plan_before_its_run());
    before.tasks.clear();

    let plan = with_id(plan_created(smaller), 100);
    // The kept row stops the plan by its key. A plan with any other key is refused.
    let mut other_key = plan.clone();
    other_key.idempotency_key = "another key".into();
    for plan in [plan, other_key] {
        let mut state = before.clone();
        fold_recounted(&mut state, &[plan]);
        assert_eq!(state, before);
        let trigger = with_id(run_triggered(false, HashMap::new()), 101);
        fold_recounted(&mut state, &[trigger]);
        assert_eq!(summary(&state), (RunState::Running, 0, 2));
    }
}

/// The plan of two tasks from [`plan_before_its_run`], under a key of its own, and the work on it.
fn plan_with_its_own_key() -> Vec<OrchestrationEvent> {
    let mut events = plan_before_its_run();
    events[0].idempotency_key = "custom".into();
    events
}

#[test]
fn a_plan_with_its_own_key_is_refused_before_it_changes_anything() {
    let events = plan_with_its_own_key();
    let mut state = FoldState::new();
    let refused =
        fold_recounted_and_read(&mut state, &events[..1], "arco_flow_plan_key_refused_total");
    assert_eq!(refused, 1);
    assert_eq!(state, FoldState::new());

    // The work on its tasks finds no rows, so there are none to lose.
    fold_recounted(&mut state, &events[1..]);
    assert!(state.tasks.is_empty());
    let trigger = with_id(run_triggered(false, HashMap::new()), 100);
    assert_eq!(fold_recounted(&mut state, &[trigger]), 0);
    assert_eq!(summary(&state), (RunState::Triggered, 0, 0));

    // To cancel the run is to cancel one without a plan, and no task is given a result.
    let mut cancelled = state.clone();
    fold_recounted(&mut cancelled, &[with_id(cancel(), 101)]);
    assert_eq!(summary(&cancelled), (RunState::Cancelled, 0, 0));
    assert!(cancelled.tasks.is_empty());

    // A smaller plan is the first plan of the run. It replaces nothing.
    let single: &[Task<'_>] = &[("down", &[], false)];
    let [dispatch, start] = started("down");
    let replacement = vec![plan_created(single), dispatch, start, succeeded("down", 1)];
    assert_eq!(fold_recounted(&mut state, &numbered(101, replacement)), 0);
    assert_eq!(summary(&state), (RunState::Succeeded, 1, 1));
}

#[test]
fn a_canonical_plan_is_accepted_after_a_refusal_and_keeps_its_size() {
    let mut state = FoldState::new();
    fold_recounted(&mut state, &plan_with_its_own_key()[..1]);
    fold_recounted(&mut state, &numbered(10, plan_before_its_run()));
    assert_eq!(state.tasks.len(), 2);

    // Every row is lost. Neither a smaller plan nor a cancellation ends the run.
    state.tasks.clear();
    let mut smaller = plan_created(&[("up", &[], false)]);
    smaller.idempotency_key = "custom".into();
    let rest = vec![smaller, run_triggered(false, HashMap::new()), cancel()];
    fold_recounted(&mut state, &numbered(100, rest));
    assert!(state.runs[RUN].cancel_requested);
    assert_eq!(summary(&state), (RunState::Running, 0, 2));
}

#[test]
fn a_plan_with_its_own_key_is_accepted_without_the_recount() {
    let mut state = FoldState::new();
    fold_legacy(&mut state, &plan_with_its_own_key());
    assert!(state.idempotency_keys.contains_key("custom"));
    assert_eq!(state.tasks.len(), 2);
    let trigger = with_id(run_triggered(false, HashMap::new()), 100);
    fold_legacy(&mut state, &[trigger]);
    assert_eq!(summary(&state), (RunState::Running, 1, 2));
}

#[test]
fn a_stored_event_type_that_looks_like_a_size_means_nothing_without_the_recount() {
    let single: &[Task<'_>] = &[("up", &[], false)];
    let mut plan = plan_created(single);
    plan.event_type = "PlanCreated:5".into();
    let planned = numbered(1, vec![plan]);
    let key = format!("plan:{RUN}");
    let mut state = FoldState::new();
    fold_legacy(&mut state, &planned);
    assert_eq!(state.idempotency_keys[&key].event_type, "PlanCreated:5");

    // A second plan is accepted when the first has lost its rows.
    let mut replaced = state.clone();
    replaced.tasks.clear();
    let mut second = with_id(plan_created(UP_DOWN), 10);
    second.idempotency_key = "another key".into();
    fold_legacy(&mut replaced, &[second]);
    assert_eq!(replaced.tasks.len(), 2);

    // The trigger neither reads the number nor changes the row.
    let [dispatch, start] = started("up");
    let trigger = run_triggered(false, HashMap::new());
    let work = numbered(20, vec![dispatch, start, succeeded("up", 1), trigger]);
    fold_legacy(&mut state, &work);
    assert_eq!(summary(&state), (RunState::Succeeded, 1, 1));
    assert_eq!(state.idempotency_keys[&key].event_type, "PlanCreated:5");
}

#[test]
fn a_run_without_a_plan_accepts_its_first_plan() {
    let mut state = FoldState::new();
    let trigger = with_id(run_triggered(false, HashMap::new()), 1);
    assert_eq!(fold_recounted(&mut state, &[trigger]), 0);
    assert_eq!(summary(&state), (RunState::Triggered, 0, 0));
    let plan = with_id(plan_created(UP_DOWN), 2);
    assert_eq!(fold_recounted(&mut state, &[plan]), 0);
    assert_eq!(summary(&state), (RunState::Running, 0, 2));
}

#[test]
fn retention_drops_the_counts_of_the_runs_it_removes() {
    let mut state = FoldState::new();
    fold_legacy(&mut state, &history(false, UP_DOWN, [cancel()]));
    state.begin_recount();
    assert_eq!(state.count_run_tasks(RUN).rows, 2);
    state.tasks.clear();
    state.forget_task_counts(&BTreeSet::from([RUN.to_string()]));
    assert_eq!(state.task_counts, Some(WorkspaceTaskCounts::default()));
}

/// `extract` succeeded and was counted, and its row went back to `RUNNING`.
fn counted_and_lost() -> FoldState {
    let tasks: &[Task<'_>] = &[("extract", &[], false), ("publish", &["extract"], false)];
    let mut state = FoldState::new();
    fold_legacy(&mut state, &history(false, tasks, []));
    fold_legacy(&mut state, &numbered(10, started("extract").to_vec()));
    let key = (RUN.to_string(), "extract".to_string());
    let running = state.tasks[&key].clone();
    fold_legacy(&mut state, &[with_id(succeeded("extract", 1), 20)]);
    state.tasks.insert(key, running);
    assert_eq!(summary(&state), (RunState::Running, 1, 2));
    assert_eq!(task_state(&state, "publish"), TaskState::Ready);
    state
}

/// The expiry and the second attempt of `extract`, which succeeds.
fn retried(state: &FoldState) -> Vec<OrchestrationEvent> {
    let observed = &state.tasks[&(RUN.to_string(), "extract".to_string())].row_version;
    let [dispatch, start] = start_events("extract", 2);
    numbered(
        30,
        vec![
            expiry("extract", 1, observed),
            dispatch,
            start,
            succeeded("extract", 2),
        ],
    )
}

#[test]
fn a_retry_of_a_counted_task_does_not_end_the_run() {
    let before = counted_and_lost();
    let retry = retried(&before);

    let mut legacy = before.clone();
    fold_legacy(&mut legacy, &retry);
    assert_eq!(task_state(&legacy, "extract"), TaskState::Succeeded);
    assert_eq!(task_state(&legacy, "publish"), TaskState::Ready);
    assert_eq!(summary(&legacy), (RunState::Succeeded, 2, 2));

    let mut state = before;
    // Only the first event finds the damage. The recount repairs it.
    assert_eq!(fold_recounted(&mut state, &retry), 1);
    assert_eq!(state.tasks, legacy.tasks);
    assert_eq!(summary(&state), (RunState::Running, 1, 2));
    assert_eq!(state.runs[RUN].completed_at, None);
    assert_catalog_follows(&state, "retry");

    let [dispatch, start] = started("publish");
    let last = numbered(40, vec![dispatch, start, succeeded("publish", 1)]);
    assert_eq!(fold_recounted(&mut state, &last), 0);
    assert_eq!(summary(&state), (RunState::Succeeded, 2, 2));
    assert_catalog_follows(&state, "last task");
}

#[test]
fn a_run_that_ended_early_is_reported_and_left_as_it_is() {
    let mut state = counted_and_lost();
    let retry = retried(&state);
    fold_legacy(&mut state, &retry);
    let ended = state.runs[RUN].clone();
    assert_eq!(ended.state, RunState::Succeeded);

    let [dispatch, start] = started("publish");
    let last = numbered(40, vec![dispatch, start, succeeded("publish", 1)]);
    let mut legacy = state.clone();
    fold_legacy(&mut legacy, &last);
    assert_eq!(summary(&legacy), (RunState::Succeeded, 3, 2));

    assert_eq!(fold_recounted(&mut state, &last), 3);
    assert_eq!(task_state(&state, "publish"), TaskState::Succeeded);
    assert_eq!(state.runs[RUN], ended);
}

/// A partitioned chunk with one partition, whose run is [`RUN`] in the returned state.
fn chunk_of_one_run() -> (FoldState, String) {
    let chunk_key = "backfill:bf:chunk:0:v2";
    let mut state = FoldState::new();
    let planned = [
        OrchestrationEventData::BackfillCreated {
            backfill_id: "bf".into(),
            client_request_id: "request".into(),
            asset_selection: vec!["up".into()],
            code_version: None,
            partition_selector: PartitionSelector::Range {
                start: "2026-11-30".into(),
                end: "2026-11-30".into(),
            },
            total_partitions: 1,
            chunk_size: 1,
            max_concurrent_runs: 1,
            parent_backfill_id: None,
        },
        OrchestrationEventData::BackfillChunkPlanned {
            backfill_id: "bf".into(),
            chunk_id: "bf:0".into(),
            chunk_index: 0,
            partition_keys: vec!["2026-11-30".into()],
            run_key: chunk_key.into(),
            request_fingerprint: "fingerprint".into(),
        },
        OrchestrationEventData::RunRequested {
            run_key: format!("{chunk_key}:part:0"),
            request_fingerprint: "fingerprint".into(),
            asset_selection: vec!["up".into()],
            partition_selection: Some(vec!["2026-11-30".into()]),
            trigger_source_ref: SourceRef::Backfill {
                backfill_id: "bf".into(),
                chunk_id: "bf:0".into(),
            },
            labels: HashMap::new(),
            code_version: None,
        },
    ];
    fold_legacy(
        &mut state,
        &numbered(1, planned.into_iter().map(event).collect()),
    );
    let run_id = state.run_key_index[&format!("{chunk_key}:part:0")]
        .run_id
        .clone();
    (state, run_id)
}

#[test]
fn the_backfill_chunk_is_refreshed_from_the_settled_run() {
    let (mut before, run_id) = chunk_of_one_run();
    let mut trigger = run_triggered(false, HashMap::new());
    if let OrchestrationEventData::RunTriggered { run_key, .. } = &mut trigger.data {
        *run_key = Some("backfill:bf:chunk:0:v2:part:0".into());
    }
    let tasks: &[Task<'_>] = &[("up", &[], false), ("down", &["up"], false)];
    let [dispatch, start] = started("up");
    let first: Vec<_> = [trigger, plan_created(tasks), dispatch, start]
        .into_iter()
        .map(|event| for_run(event, &run_id))
        .collect();
    fold_legacy(&mut before, &numbered(10, first));
    assert_eq!(before.backfill_chunks["bf:0"].state, ChunkState::Running);

    let [dispatch, start] = started("down");
    let last: Vec<_> = [succeeded("up", 1), dispatch, start, succeeded("down", 1)]
        .into_iter()
        .map(|event| for_run(event, &run_id))
        .collect();
    let last = numbered(20, last);
    let (mut legacy, mut state) = (before.clone(), before.clone());
    fold_legacy(&mut legacy, &last);
    assert_eq!(fold_recounted(&mut state, &last), 0);
    assert_eq!(state.backfill_chunks["bf:0"].state, ChunkState::Succeeded);
    assert_eq!(legacy, state);

    // With a raised counter the chunk must not report success after the first task.
    let run = before.runs.get_mut(&run_id).expect("run");
    run.tasks_completed += 1;
    run.tasks_succeeded += 1;
    let (mut legacy, mut state) = (before.clone(), before);
    fold_legacy(&mut legacy, &last[..1]);
    assert_eq!(legacy.backfill_chunks["bf:0"].state, ChunkState::Succeeded);
    assert_eq!(fold_recounted(&mut state, &last[..1]), 1);
    assert_eq!(state.backfill_chunks["bf:0"].state, ChunkState::Running);
}

/// A small generator, so that a failing seed can be folded again.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % bound as u64).expect("below the bound")
    }

    fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())].clone()
    }
}

const RANDOM_TASKS: &[Task<'_>] = &[
    ("a", &[], true),
    ("b", &["a"], false),
    ("c", &["a"], true),
    ("d", &["b", "c"], false),
    ("e", &[], false),
];

fn random_event(random: &mut Random, state: &FoldState, bound: bool) -> OrchestrationEvent {
    let (task_key, ..) = random.pick(RANDOM_TASKS);
    let row = state.tasks.get(&(RUN.to_string(), task_key.to_string()));
    let attempt = row.map_or(1, |row| row.attempt.max(1));
    let visibility = random.pick(&[
        OutputVisibilityState::Pending,
        OutputVisibilityState::Visible,
        OutputVisibilityState::Failed,
    ]);
    match random.below(24) {
        0 => run_triggered(bound, HashMap::new()),
        1 => plan_created(RANDOM_TASKS),
        2 if random.below(4) == 0 => cancel(),
        3 => failed(task_key),
        4 => completion_event(task_key, attempt, TaskOutcome::Failed, None),
        5 => completion_event(task_key, attempt, TaskOutcome::Cancelled, None),
        6 => completion_event(task_key, attempt, TaskOutcome::Skipped, None),
        7 => expiry(
            task_key,
            attempt,
            row.map_or("none", |row| row.row_version.as_str()),
        ),
        8 => heartbeat(task_key),
        9 => timer_requested(task_key),
        10..=12 => verification_event(task_key, attempt, visibility),
        13..=15 => {
            let next = row.map_or(1, |row| row.attempt + 1);
            start_events(task_key, next)[0].clone()
        }
        16..=18 => start_events(task_key, attempt)[1].clone(),
        _ => completion_event(
            task_key,
            attempt,
            TaskOutcome::Succeeded,
            random.pick(&[None, Some(visibility)]),
        ),
    }
}

#[test]
fn random_undamaged_histories_fold_to_the_same_projection() {
    let mut ends = HashMap::<String, u32>::new();
    for seed in 1..=400_u64 {
        let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let bound = random.below(2) == 0;
        let mut legacy = FoldState::new();
        let mut recounted = FoldState::new();
        // Most histories start in order. In the others the run or the plan comes at any time.
        if random.below(4) > 0 {
            for event in history(bound, RANDOM_TASKS, []) {
                fold_legacy(&mut legacy, std::slice::from_ref(&event));
                fold_recounted(&mut recounted, &[event]);
            }
        }
        for step in 0..80_u64 {
            // IDs are unique, but not in the order of acceptance.
            let seq = 1_000 * (random.below(50) as u64 + 1) + step;
            let event = with_id(random_event(&mut random, &legacy, bound), seq);
            fold_legacy(&mut legacy, std::slice::from_ref(&event));
            let reported = fold_recounted(&mut recounted, std::slice::from_ref(&event));
            assert_eq!(reported, 0, "seed {seed}, step {step}: {event:?}");
            assert_eq!(
                legacy,
                without_plan_sizes(&recounted),
                "seed {seed}, step {step}: {event:?}"
            );
        }
        if let Some(run) = recounted.runs.get(RUN) {
            *ends.entry(format!("{:?}", run.state)).or_default() += 1;
        }
    }
    // The histories must reach every end, or the comparison says little.
    for state in ["Running", "Succeeded", "Failed", "Cancelled"] {
        assert!(ends.contains_key(state), "{state}: {ends:?}");
    }
}

/// Run with `--ignored --nocapture`. It prints the time per event without and with the recount,
/// for a run with 10,000 tasks that is alone in its workspace, and with five more such runs.
///
/// The recount counts all rows once per publication, which is printed separately.
#[test]
#[ignore = "a measurement, not a check"]
#[allow(clippy::print_stderr)]
fn measure_one_event_in_a_run_with_ten_thousand_tasks() {
    const TASKS: usize = 10_000;
    const ROUNDS: usize = 20;
    let keys: Vec<String> = (0..TASKS).map(|index| format!("task-{index:05}")).collect();
    let no_upstreams: &[&str] = &[];
    let tasks: Vec<Task<'_>> = keys
        .iter()
        .map(|key| (key.as_str(), no_upstreams, false))
        .collect();
    for other_runs in [0, 5] {
        let mut events = vec![run_triggered(false, HashMap::new()), plan_created(&tasks)];
        events.extend(keys[..ROUNDS].iter().flat_map(|key| started(key)));
        for other in 0..other_runs {
            let other = format!("other-{other}");
            events.push(for_run(run_triggered(false, HashMap::new()), &other));
            events.push(for_run(plan_created(&tasks), &other));
        }
        let mut before = FoldState::new();
        fold_legacy(&mut before, &numbered(1, events));

        let heartbeats: Vec<_> = keys[..ROUNDS].iter().map(|key| heartbeat(key)).collect();
        let completions: Vec<_> = keys[..ROUNDS].iter().map(|key| succeeded(key, 1)).collect();
        for (name, events) in [("heartbeat", heartbeats), ("completion", completions)] {
            let events = numbered(1_000, events);
            for recount in [false, true, false, true] {
                let mut state = before.clone();
                let begin = Instant::now();
                if recount {
                    state.begin_recount();
                }
                let begin = begin.elapsed();
                let start = Instant::now();
                fold_legacy(&mut state, &events);
                let each = start.elapsed() / u32::try_from(ROUNDS).expect("rounds");
                eprintln!(
                    "{name}, {other_runs} other runs, recount {recount}: \
                     {each:?} per event, {begin:?} per publication"
                );
            }
        }
    }
}
