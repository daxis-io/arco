use super::{
    AcceptedIdentity, Phase, PullState, WorkerPull, publication_fold_capabilities,
    validate_pull_plan,
};
use crate::orchestration::{
    accepted_plan::{AcceptedRunPlan, accepted_delta_snapshot, load_accepted_run_plan},
    compactor::{
        DeltaDeletions, FoldState, OrchestrationManifest, RunState, TaskRow, TaskState,
        fold::TimerState,
    },
    events::OrchestrationEventData,
};
use arco_core::ScopedStorage;
use std::collections::BTreeSet;

impl WorkerPull {
    /// Enables capture and keyed replay of settled compute outcomes on projection expiry.
    #[doc(hidden)]
    #[must_use]
    pub fn with_selected_terminal_replay(mut self) -> Self {
        self.selected_terminal_replay = true;
        self
    }

    /// Reads a terminal summary from the same selected revision as the folded projection.
    /// The caller must authorize the exact keyed POST and verify its frozen plan first.
    #[doc(hidden)]
    #[must_use]
    pub fn selected_terminal_state(
        &self,
        manifest: &OrchestrationManifest,
        fold: &FoldState,
        plan: &AcceptedRunPlan,
        digest: &str,
    ) -> Option<RunState> {
        if !self.selected_terminal_replay {
            return None;
        }
        let frozen = validate_pull_plan(plan).ok()?;
        let authority = manifest.worker_pull.as_ref()?;
        let identity = authority.accepted_runs.get(frozen.run_id)?;
        if authority.config_id != self.config_id
            || identity.plan_id != frozen.plan_id
            || identity.sha256 != digest
            || identity.key != frozen.key
            || identity.tasks != frozen.task_count
            || identity.retry_policy.as_deref() != frozen.retry_policy
            || identity.snapshot_bound != Some(false)
            || identity.native_delta.is_some()
            || plan.native_delta.is_some()
            || plan
                .task_payloads
                .values()
                .any(|payload| !matches!(accepted_delta_snapshot(payload), Ok(None)))
            || fold.runs.contains_key(frozen.run_id)
            || fold.tasks.keys().any(|(id, _)| id == frozen.run_id)
        {
            return None;
        }
        identity.terminal.map(|terminal| match terminal {
            super::SelectedTerminal::Succeeded => RunState::Succeeded,
            super::SelectedTerminal::Failed => RunState::Failed,
            super::SelectedTerminal::Cancelled => RunState::Cancelled,
        })
    }
}

impl PullState {
    pub(crate) async fn capture_expiring_terminal(
        &mut self,
        storage: &ScopedStorage,
        before: &Self,
        fold: &FoldState,
        expired: &BTreeSet<String>,
    ) {
        for run_id in expired {
            let Some(run) = fold.runs.get(run_id).filter(|run| run.run_key.is_some()) else {
                continue;
            };
            let Some(identity) = before.accepted_runs.get(run_id) else {
                continue;
            };
            let Some(next) = self.accepted_runs.get(run_id) else {
                continue;
            };
            // This publication may also acknowledge the run's wake, which settles nothing else.
            let mut prior = identity.clone();
            prior.wake.clone_from(&next.wake);
            if prior != *next
                || next.terminal.is_some()
                || has_pending_work(fold, self, run_id)
                || settled_compute_trigger_millis(storage, fold, before, run_id, identity).await
                    != Some(run.triggered_at.timestamp_millis())
            {
                continue;
            }
            let terminal = match run.state {
                RunState::Succeeded => Some(super::SelectedTerminal::Succeeded),
                RunState::Failed => Some(super::SelectedTerminal::Failed),
                RunState::Cancelled => Some(super::SelectedTerminal::Cancelled),
                _ => None,
            };
            if let Some(next) = self.accepted_runs.get_mut(run_id) {
                next.terminal = terminal;
            }
        }
    }

    pub(crate) fn retain_expired_terminal(
        &mut self,
        before: &Self,
        deletions: Option<&DeltaDeletions>,
    ) {
        for (run_id, identity) in &mut self.accepted_runs {
            if identity.terminal.is_some()
                && before
                    .accepted_runs
                    .get(run_id)
                    .is_some_and(|old| old.terminal.is_none())
                && deletions.is_none_or(|deletions| {
                    !deletions.runs.contains(run_id)
                        || deletions
                            .tasks
                            .iter()
                            .filter(|(id, _)| id == run_id)
                            .count()
                            != identity.tasks
                })
            {
                identity.terminal = None;
            }
        }
    }
}

fn has_pending_work(fold: &FoldState, state: &PullState, run_id: &str) -> bool {
    fold.dispatch_outbox
        .values()
        .any(|row| row.run_id == run_id)
        || fold
            .timers
            .values()
            .any(|row| row.state == TimerState::Scheduled && row.run_id.as_deref() == Some(run_id))
        || state.receipts.values().any(|receipt| {
            receipt.dispatch.run_id == run_id
                && (receipt.phase == Phase::Active
                    || state.permits.contains(&Some(receipt.generation))
                    || receipt.snapshot_deadline.is_some()
                    || receipt.native_delta_intent.is_some()
                    || receipt.native_publication.is_some())
        })
}

pub(super) async fn settled_compute_trigger_millis(
    storage: &ScopedStorage,
    fold: &FoldState,
    state: &PullState,
    run_id: &str,
    identity: &AcceptedIdentity,
) -> Option<i64> {
    let run = fold.runs.get(run_id)?;
    if run.run_id != run_id
        || !run.state.is_terminal()
        || run.completed_at.is_none()
        || state.accepted_identity(run).is_err()
        || run.tasks_total as usize != identity.tasks
        || run.tasks_completed != run.tasks_total
        || identity.snapshot_bound != Some(false)
        || identity.native_delta.is_some()
        || has_pending_work(fold, state, run_id)
    {
        return None;
    }

    let plan = load_accepted_run_plan(storage, run_id, &identity.plan_id, &identity.sha256)
        .await
        .ok()?;
    let frozen = validate_pull_plan(&plan).ok()?;
    let [trigger, created] = plan.events.as_slice() else {
        return None;
    };
    let OrchestrationEventData::RunTriggered { run_key, .. } = &trigger.data else {
        return None;
    };
    let OrchestrationEventData::PlanCreated { tasks, .. } = &created.data else {
        return None;
    };
    // Exact sets: the folded rows carry the published capabilities, which may add the wake.
    let run_capabilities = publication_fold_capabilities(identity, &trigger.fold_capabilities);
    let task_capabilities = publication_fold_capabilities(identity, &created.fold_capabilities);
    if frozen.key != identity.key
        || run.run_key != *run_key
        || frozen.retry_policy != identity.retry_policy.as_deref()
        || run.labels.get(super::RETRY_POLICY_LABEL) != identity.retry_policy.as_ref()
        || run.fold_capabilities != run_capabilities
        || plan.native_delta.is_some()
        || frozen.task_count != identity.tasks
        || plan
            .task_payloads
            .values()
            .any(|payload| !matches!(accepted_delta_snapshot(payload), Ok(None)))
    {
        return None;
    }

    let (mut succeeded, mut failed, mut skipped, mut cancelled) = (0, 0, 0, 0);
    for ((row_run, key), task) in &fold.tasks {
        if row_run != run_id && task.run_id != run_id {
            continue;
        }
        if row_run != run_id
            || task.run_id != run_id
            || task.task_key != *key
            || task.fold_capabilities != task_capabilities
            || !tasks.iter().any(|def| def.key == *key)
            || !settled_computation(task)
        {
            return None;
        }
        match task.state {
            TaskState::Succeeded => succeeded += 1,
            TaskState::Failed => failed += 1,
            TaskState::Skipped => skipped += 1,
            TaskState::Cancelled => cancelled += 1,
            _ => return None,
        }
    }
    let expected_state = if cancelled > 0 {
        RunState::Cancelled
    } else if failed > 0 {
        RunState::Failed
    } else {
        RunState::Succeeded
    };
    (succeeded + failed + skipped + cancelled == run.tasks_total
        && (succeeded, failed, skipped, cancelled)
            == (
                run.tasks_succeeded,
                run.tasks_failed,
                run.tasks_skipped,
                run.tasks_cancelled,
            )
        && run.state == expected_state)
        .then_some(trigger.timestamp.timestamp_millis())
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
