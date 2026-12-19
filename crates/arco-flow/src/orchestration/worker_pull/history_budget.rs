use super::selected_terminal::settled_compute_trigger_millis;
use super::{
    Decision, MAX_TASKS, OrchestrationManifest, PullError, PullResult, PullState, WorkerPull,
};
use crate::orchestration::compactor::FoldState;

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
            if settled_compute_trigger_millis(&self.storage, fold, state, run_id, identity)
                .await
                .is_some()
            {
                settled += identity.tasks;
            }
        }
        settled
    }
}
pub(super) fn retained_tasks(state: &PullState) -> usize {
    state
        .accepted_runs
        .values()
        .map(|identity| identity.tasks)
        .sum()
}
