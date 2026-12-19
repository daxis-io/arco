use super::{
    AcceptedIdentity, Decision, MAX_TASKS, OrchestrationManifest, Phase, PullError, PullResult,
    PullState, WorkerPull, validate_pull_plan,
};
use crate::orchestration::{
    accepted_plan::{accepted_delta_snapshot, load_accepted_run_plan},
    compactor::{FoldState, RunState, TaskRow, TaskState, fold::TimerState},
    events::OrchestrationEventData,
};

pub(super) const FIXTURE_HISTORY_TASKS: usize = 200;
pub(super) const HISTORY_FULL: &str = "fixture retained worker-pull task budget exhausted";
pub(super) const ACTIVE_FULL: &str = "fixture active worker-pull task budget exhausted";

impl WorkerPull {
    pub(super) async fn check_fixture_update<T>(
        &self,
        manifest: &OrchestrationManifest,
        fold: &FoldState,
        authority: &mut PullState,
        decision: &mut Decision<T>,
    ) -> PullResult<()> {
        if let Some(reference) = decision.fixture_terminal_cut.take() {
            self.apply_fixture_terminal_cut(manifest, fold, authority, reference)
                .await?;
        }
        if self.fixture_split_history {
            self.check_fixture_history_admission(fold, manifest.worker_pull.as_ref(), authority)
                .await?;
        }
        Ok(())
    }

    async fn check_fixture_history_admission(
        &self,
        fold: &FoldState,
        before: Option<&PullState>,
        after: &PullState,
    ) -> PullResult<()> {
        // Only fresh acceptance grows the selected reservation map.
        if after.accepted_runs.len() <= before.map_or(0, |state| state.accepted_runs.len()) {
            return Ok(());
        }
        let retained = retained_tasks(after);
        if retained > FIXTURE_HISTORY_TASKS {
            return Err(PullError::Conflict(HISTORY_FULL));
        }
        if retained > MAX_TASKS
            && retained - self.fixture_settled_tasks(fold, before).await > MAX_TASKS
        {
            return Err(PullError::Conflict(ACTIVE_FULL));
        }
        Ok(())
    }

    pub(super) async fn fixture_settled_tasks(
        &self,
        fold: &FoldState,
        state: Option<&PullState>,
    ) -> usize {
        let Some(state) = state else { return 0 };
        let mut settled = 0;
        for (run_id, identity) in &state.accepted_runs {
            if self
                .fixture_run_settled(fold, state, run_id, identity)
                .await
            {
                settled += identity.tasks;
            }
        }
        settled
    }

    pub(super) async fn fixture_run_settled(
        &self,
        fold: &FoldState,
        state: &PullState,
        run_id: &str,
        identity: &AcceptedIdentity,
    ) -> bool {
        let Some(run) = fold.runs.get(run_id) else {
            return false;
        };
        if run.run_id != run_id
            || !run.state.is_terminal()
            || run.completed_at.is_none()
            || state.accepted_identity(run).is_err()
            || run.tasks_total as usize != identity.tasks
            || run.tasks_completed != run.tasks_total
            || identity.snapshot_bound != Some(false)
            || identity.native_delta.is_some()
            || fold
                .dispatch_outbox
                .values()
                .any(|row| row.run_id == run_id)
            || fold.timers.values().any(|row| {
                row.state == TimerState::Scheduled
                    && row.run_id.as_deref().is_none_or(|id| id == run_id)
            })
            || state.receipts.values().any(|receipt| {
                receipt.dispatch.run_id == run_id
                    && (receipt.phase == Phase::Active
                        || state.permits.contains(&Some(receipt.generation))
                        || receipt.snapshot_deadline.is_some()
                        || receipt.native_delta_intent.is_some()
                        || receipt.native_publication.is_some())
            })
        {
            return false;
        }

        let Ok(plan) =
            load_accepted_run_plan(&self.storage, run_id, &identity.plan_id, &identity.sha256)
                .await
        else {
            return false;
        };
        let Ok(frozen) = validate_pull_plan(&plan) else {
            return false;
        };
        let [trigger, created] = plan.events.as_slice() else {
            return false;
        };
        let OrchestrationEventData::RunTriggered { run_key, .. } = &trigger.data else {
            return false;
        };
        let OrchestrationEventData::PlanCreated { tasks, .. } = &created.data else {
            return false;
        };
        if frozen.key != identity.key
            || run.run_key != *run_key
            || frozen.retry_policy != identity.retry_policy.as_deref()
            || run.labels.get(super::RETRY_POLICY_LABEL) != identity.retry_policy.as_ref()
            || run.fold_capabilities != trigger.fold_capabilities
            || plan.native_delta.is_some()
            || frozen.task_count != identity.tasks
            || plan
                .task_payloads
                .values()
                .any(|payload| !matches!(accepted_delta_snapshot(payload), Ok(None)))
        {
            return false;
        }

        let (mut succeeded, mut failed, mut skipped, mut cancelled) = (0, 0, 0, 0);
        for ((row_run, key), task) in &fold.tasks {
            if row_run != run_id && task.run_id != run_id {
                continue;
            }
            if row_run != run_id
                || task.run_id != run_id
                || task.task_key != *key
                || task.fold_capabilities != created.fold_capabilities
                || !tasks.iter().any(|def| def.key == *key)
                || !settled_computation(task)
            {
                return false;
            }
            match task.state {
                TaskState::Succeeded => succeeded += 1,
                TaskState::Failed => failed += 1,
                TaskState::Skipped => skipped += 1,
                TaskState::Cancelled => cancelled += 1,
                _ => return false,
            }
        }
        let expected_state = if cancelled > 0 {
            RunState::Cancelled
        } else if failed > 0 {
            RunState::Failed
        } else {
            RunState::Succeeded
        };
        succeeded + failed + skipped + cancelled == run.tasks_total
            && (succeeded, failed, skipped, cancelled)
                == (
                    run.tasks_succeeded,
                    run.tasks_failed,
                    run.tasks_skipped,
                    run.tasks_cancelled,
                )
            && run.state == expected_state
    }
}

pub(super) fn retained_tasks(state: &PullState) -> usize {
    state
        .accepted_runs
        .values()
        .map(|identity| identity.tasks)
        .sum()
}

fn settled_computation(task: &TaskRow) -> bool {
    task.completed_at.is_some()
        && task.retry_not_before.is_none()
        && !task.requires_visible_output
        && task.output_visibility_state.is_none()
        && task.held_output_visibility.is_empty()
        && task.materialization_event_id.is_none()
        && task.materialization_code_version.is_none()
        && task.materialization_id.is_none()
        && task.publication.is_none()
        && task.published_at.is_none()
        && task.publish_error.is_none()
        && task.delta_table.is_none()
        && task.delta_version.is_none()
        && task.delta_partition.is_none()
}
