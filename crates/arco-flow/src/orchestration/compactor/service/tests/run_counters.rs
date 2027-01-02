//! The run recount follows the capability that the folded publication records.
//!
//! No production build admits `completion_record.v1`. The tests here admit it for their thread.

use super::recorded_settings::{heartbeat, publish};
use super::selected_history::{assert_restores, at, event, expiry, finish};
use super::*;
use crate::orchestration::compactor::fold::RunState;
use crate::orchestration::compactor::manifest::next_manifest_id;
use crate::orchestration::fold_capabilities::{
    COMPLETION_RECORD_V1, DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1, test_admission,
};

/// Changes nothing in the fold of a run without the binding.
const CONTROL: &str = DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;

fn finished(task_key: &str, attempt: u32, ms: i64) -> OrchestrationEvent {
    let mut data = finish(task_key, &format!("attempt{attempt}"), ms).data;
    if let OrchestrationEventData::TaskFinished {
        attempt: number, ..
    } = &mut data
    {
        *number = attempt;
    }
    event(data, ms)
}

fn second_attempt() -> Vec<OrchestrationEvent> {
    let dispatch = make_dispatch_requested_event("run_01", "extract", 2, "attempt2").data;
    let mut start = make_task_started_event("attempt2").data;
    if let OrchestrationEventData::TaskStarted { attempt, .. } = &mut start {
        *attempt = 2;
    }
    vec![event(dispatch, 210), event(start, 220)]
}

fn run_of(state: &FoldState) -> (RunState, u32, u32) {
    let run = &state.runs["run_01"];
    (run.state, run.tasks_completed, run.tasks_total)
}

fn task_of(state: &FoldState, task_key: &str) -> TaskState {
    state.tasks[&("run_01".to_string(), task_key.to_string())].state
}

/// Publishes the success of `extract` with a lower ID than a heartbeat that is already visible.
/// The reload keeps the heartbeat's row and the counter of the success.
async fn counted_and_lost() -> Result<(MicroCompactor, OrchestrationEvent)> {
    let (compactor, _) = create_test_compactor().await?;
    let compactor = compactor.with_lease_expiry_fold_support(false);
    publish(
        &compactor,
        vec![
            event(make_run_triggered_event().data, 1),
            event(make_plan_created_event().data, 2),
            event(make_task_started_event("attempt1").data, 10),
        ],
    )
    .await?;
    let observed = heartbeat(30, None);
    publish(&compactor, vec![observed.clone()]).await?;
    publish(&compactor, vec![finished("extract", 1, 20)]).await?;
    let (_, state) = compactor.load_state().await?;
    assert_eq!(run_of(&state), (RunState::Running, 1, 2));
    assert_eq!(task_of(&state, "extract"), TaskState::Running);
    assert_eq!(task_of(&state, "transform"), TaskState::Ready);
    Ok((compactor, observed))
}

/// Records `capability`, then expires and retries `extract`.
async fn retried_under(capability: &str, consolidated: bool) -> Result<MicroCompactor> {
    let (compactor, mut observed) = counted_and_lost().await?;
    compactor
        .require_fold_capabilities(&BTreeSet::from([capability.to_owned()]))
        .await?;
    if consolidated {
        for ms in 40..60 {
            observed = heartbeat(ms, None);
            publish(&compactor, vec![observed.clone()]).await?;
            let (manifest, _) = compactor.load_state().await?;
            if manifest.base_snapshot.snapshot_id.is_some() {
                break;
            }
        }
        let (manifest, state) = compactor.load_state().await?;
        assert!(manifest.base_snapshot.snapshot_id.is_some());
        assert_eq!(task_of(&state, "extract"), TaskState::Running);
    }
    let compactor = compactor.with_lease_expiry_fold_support(true);
    publish(&compactor, vec![expiry(&observed, 200)]).await?;
    let (_, state) = compactor.load_state().await?;
    assert_eq!(task_of(&state, "extract"), TaskState::RetryWait);
    for event in second_attempt() {
        publish(&compactor, vec![event]).await?;
    }
    publish(&compactor, vec![finished("extract", 2, 230)]).await?;
    Ok(compactor)
}

#[tokio::test]
async fn the_recorded_capability_decides_how_a_counted_task_is_retried() -> Result<()> {
    let _admission = test_admission::admit_completion_record();
    for consolidated in [false, true] {
        for (capability, expected) in [
            (CONTROL, (RunState::Succeeded, 2, 2)),
            (COMPLETION_RECORD_V1, (RunState::Running, 1, 2)),
        ] {
            let case = format!("{capability}, consolidated {consolidated}");
            let live = retried_under(capability, consolidated).await?;
            let (manifest, state) = live.load_state().await?;
            assert!(manifest.fold_capabilities.contains(capability), "{case}");
            assert_eq!(task_of(&state, "extract"), TaskState::Succeeded, "{case}");
            assert_eq!(task_of(&state, "transform"), TaskState::Ready, "{case}");
            assert_eq!(run_of(&state), expected, "{case}");
            for row in state.catalog_run_index.values() {
                assert_eq!(row.run_status, expected.0, "{case}");
            }

            // The restore compares the digest of every publication with the recorded one. The
            // publications before the capability fold without the recount, those after it with it.
            let (exact, _) = create_test_compactor().await?;
            assert_restores(&live, &exact).await?;
        }
    }
    Ok(())
}

/// A plan of two tasks, and both of them finished, without the trigger of the run.
fn finished_plan() -> Vec<OrchestrationEvent> {
    let mut start = make_task_started_event("attempt1").data;
    if let OrchestrationEventData::TaskStarted { task_key, .. } = &mut start {
        *task_key = "transform".into();
    }
    vec![
        event(make_plan_created_event().data, 2),
        event(make_task_started_event("attempt1").data, 10),
        finished("extract", 1, 20),
        event(start, 30),
        finished("transform", 1, 40),
    ]
}

/// Publishes the selected projection again without the row of `task_key`.
async fn lose_task_row(compactor: &MicroCompactor, task_key: &str) -> Result<()> {
    let (previous, version, pointer, pointer_bytes) = compactor
        .read_manifest_with_version(ReadPointer::LegacyWrite)
        .await?;
    let (_, mut state) = compactor.load_state().await?;
    let key = ("run_01".to_string(), task_key.to_string());
    assert!(state.tasks.remove(&key).is_some());
    let snapshot_id = Ulid::new().to_string();
    let mut manifest = previous.clone();
    manifest.manifest_id = next_manifest_id(&previous.manifest_id).unwrap();
    manifest.revision_ulid = Ulid::new().to_string();
    manifest.base_snapshot.tables = compactor
        .write_base_snapshot_parquet(&snapshot_id, &state)
        .await?;
    manifest.base_snapshot.snapshot_id = Some(snapshot_id);
    manifest.l0_deltas.clear();
    manifest.l0_count = 0;
    let outcome = compactor
        .publish_manifest(
            &manifest,
            Some(&previous),
            &version,
            pointer.as_ref(),
            pointer_bytes.as_ref(),
            None,
            None,
            None,
        )
        .await?;
    assert!(matches!(outcome, PublishOutcome::Visible { .. }));
    Ok(())
}

#[tokio::test]
async fn a_late_trigger_knows_the_size_of_a_plan_from_an_earlier_publication() -> Result<()> {
    let _admission = test_admission::admit_completion_record();
    for lost in [false, true] {
        let (compactor, _) = create_test_compactor().await?;
        compactor
            .require_fold_capabilities(&BTreeSet::from([COMPLETION_RECORD_V1.to_owned()]))
            .await?;
        for accepted in finished_plan() {
            publish(&compactor, vec![accepted]).await?;
        }
        if lost {
            lose_task_row(&compactor, "transform").await?;
        }
        let (_, state) = compactor.load_state().await?;
        assert!(state.runs.is_empty());
        assert_eq!(state.tasks.len(), if lost { 1 } else { 2 });

        publish(&compactor, vec![event(make_run_triggered_event().data, 50)]).await?;
        let (_, state) = compactor.load_state().await?;
        let expected = if lost {
            (RunState::Running, 1, 2)
        } else {
            (RunState::Succeeded, 2, 2)
        };
        assert_eq!(run_of(&state), expected, "lost {lost}");
        assert_eq!(state.runs["run_01"].completed_at.is_none(), lost);
        if !lost {
            let (exact, _) = create_test_compactor().await?;
            assert_restores(&compactor, &exact).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn the_size_of_a_plan_outlives_the_retention_window_until_its_run_exists() -> Result<()> {
    const DAY: i64 = 86_400_000;
    let _admission = test_admission::admit_completion_record();
    let other_run = |name: &str, day: i64| {
        event(
            make_run_triggered_event_at(name, None, at(0), 1).data,
            day * DAY,
        )
    };
    let plan_type = |state: &FoldState| {
        state
            .idempotency_keys
            .get("plan:run_01")
            .map(|row| row.event_type.clone())
    };
    for (capability, kept) in [(CONTROL, false), (COMPLETION_RECORD_V1, true)] {
        let (compactor, _) = create_emitting_test_compactor().await?;
        compactor
            .require_fold_capabilities(&BTreeSet::from([capability.to_owned()]))
            .await?;
        for accepted in finished_plan() {
            publish(&compactor, vec![accepted]).await?;
        }

        // The window passes while the run has not been triggered.
        publish(&compactor, vec![other_run("other_1", 31)]).await?;
        let (_, state) = compactor.load_state().await?;
        assert!(
            !state
                .idempotency_keys
                .contains_key("finished:run_01:extract:1"),
            "{capability}: other rows expire as before"
        );
        assert_eq!(
            plan_type(&state),
            kept.then(|| "PlanCreated:2".to_string()),
            "{capability}"
        );
        assert_eq!(state.tasks.len(), 2, "{capability}");

        publish(
            &compactor,
            vec![event(make_run_triggered_event().data, 31 * DAY + 1_000)],
        )
        .await?;
        let (_, state) = compactor.load_state().await?;
        assert_eq!(run_of(&state), (RunState::Succeeded, 2, 2), "{capability}");
        assert_eq!(
            plan_type(&state),
            kept.then(|| "PlanCreated".to_string()),
            "{capability}"
        );

        // With the run in place, the row expires with the next step of the frontier.
        publish(&compactor, vec![other_run("other_2", 32)]).await?;
        let (_, state) = compactor.load_state().await?;
        assert_eq!(plan_type(&state), None, "{capability}");
        assert_eq!(run_of(&state), (RunState::Succeeded, 2, 2), "{capability}");

        let (exact, _) = create_emitting_test_compactor().await?;
        assert_restores(&compactor, &exact).await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_row_that_looks_like_a_plan_size_expires_without_the_recount() -> Result<()> {
    const DAY: i64 = 86_400_000;
    for capability in [None, Some(CONTROL)] {
        let (compactor, _) = create_emitting_test_compactor().await?;
        if let Some(capability) = capability {
            compactor
                .require_fold_capabilities(&BTreeSet::from([capability.to_owned()]))
                .await?;
        }
        // The ledger takes the serialized event type as it is.
        let mut plan = event(make_plan_created_event().data, 2);
        plan.event_type = "PlanCreated:2".into();
        publish(&compactor, vec![plan]).await?;
        let (_, state) = compactor.load_state().await?;
        assert_eq!(
            state.idempotency_keys["plan:run_01"].event_type, "PlanCreated:2",
            "{capability:?}"
        );

        let other = make_run_triggered_event_at("other", None, at(0), 1).data;
        publish(&compactor, vec![event(other, 31 * DAY)]).await?;
        let (_, state) = compactor.load_state().await?;
        assert!(
            !state.idempotency_keys.contains_key("plan:run_01"),
            "{capability:?}"
        );
        assert_eq!(state.tasks.len(), 2, "{capability:?}");
    }
    Ok(())
}

#[test]
fn only_a_waiting_plan_row_outlives_the_window_and_only_under_the_recount() {
    let mut before = FoldState::new();
    let mut plan = event(make_plan_created_event().data, 2);
    plan.event_type = "PlanCreated:2".into();
    before.fold_event(&plan);
    let mut unrelated = before.idempotency_keys["plan:run_01"].clone();
    unrelated.idempotency_key = "unrelated".into();
    before
        .idempotency_keys
        .insert("unrelated".into(), unrelated);
    let mut with_run = before.clone();
    with_run.fold_event(&event(make_run_triggered_event().data, 3));

    for (mut state, recount, kept) in [
        (before.clone(), false, false),
        (before, true, true),
        (with_run.clone(), false, false),
        (with_run, true, false),
    ] {
        if recount {
            state.begin_recount();
        }
        prune_idempotency_keys(&mut state, at(0) + chrono::Duration::days(31));
        assert_eq!(state.idempotency_keys.contains_key("plan:run_01"), kept);
        assert!(!state.idempotency_keys.contains_key("unrelated"));
    }
}

#[tokio::test]
async fn a_refused_plan_does_not_hold_up_its_publication_or_later_ones() -> Result<()> {
    let _admission = test_admission::admit_completion_record();
    let (compactor, _) = create_emitting_test_compactor().await?;
    compactor
        .require_fold_capabilities(&BTreeSet::from([COMPLETION_RECORD_V1.to_owned()]))
        .await?;
    let refused = |ms| {
        let mut plan = event(make_plan_created_event().data, ms);
        plan.idempotency_key = "custom".into();
        plan
    };
    // Alone it changes no row, but the watermark passes it.
    let alone = refused(1);
    publish(&compactor, vec![alone.clone()]).await?;
    let (manifest, state) = compactor.load_state().await?;
    assert!(state.tasks.is_empty() && state.idempotency_keys.is_empty());
    assert_eq!(
        manifest.watermarks.events_processed_through,
        Some(alone.event_id)
    );

    let trigger = event(make_run_triggered_event().data, 3);
    publish(&compactor, vec![refused(2), trigger]).await?;
    let (manifest, state) = compactor.load_state().await?;
    assert_eq!(run_of(&state), (RunState::Triggered, 0, 0));
    assert!(state.tasks.is_empty());
    assert!(!state.idempotency_keys.contains_key("custom"));
    // The publication covers the refused event as well.
    let witness = manifest.publication_witness.expect("witness");
    assert_eq!(witness.events.len(), 2);

    publish(&compactor, vec![event(make_plan_created_event().data, 4)]).await?;
    let (_, state) = compactor.load_state().await?;
    assert_eq!(run_of(&state), (RunState::Running, 0, 2));
    let (exact, _) = create_emitting_test_compactor().await?;
    assert_restores(&compactor, &exact).await
}

#[tokio::test]
async fn no_request_event_or_manifest_enables_the_recount_without_admission() -> Result<()> {
    let capability = BTreeSet::from([COMPLETION_RECORD_V1.to_owned()]);
    let (compactor, _) = create_test_compactor().await?;
    compactor
        .require_fold_capabilities(&capability)
        .await
        .expect_err("a request cannot record the capability");
    let mut trigger = event(make_run_triggered_event().data, 1);
    trigger.fold_capabilities.clone_from(&capability);
    publish(&compactor, vec![trigger])
        .await
        .expect_err("an event cannot record the capability");
    assert!(compactor.visible_manifest().await?.is_none());

    {
        let _admission = test_admission::admit_completion_record();
        compactor.require_fold_capabilities(&capability).await?;
        let (manifest, _) = compactor.load_state().await?;
        assert_eq!(manifest.fold_capabilities, capability);
    }
    compactor
        .load_state()
        .await
        .expect_err("a manifest with the capability cannot be read");
    publish(&compactor, vec![event(make_run_triggered_event().data, 1)])
        .await
        .expect_err("nor can it be folded");
    Ok(())
}
