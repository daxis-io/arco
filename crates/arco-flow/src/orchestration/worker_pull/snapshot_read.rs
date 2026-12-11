use arco_core::managed_delta_snapshot::{ManagedDeltaSnapshotBinding, ManagedDeltaSnapshotKey};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use tokio::time::Instant;

use super::callbacks::Callback;
use super::{
    Decision, FoldState, OrchestrationEventData, PullError, PullResult, PullState, WorkerPull,
    accepted_delta_snapshot, load_accepted_run_plan,
};
use crate::orchestration::events::{
    MANUAL_TRIGGER_FALLBACK_USER_ID, OrchestrationEvent, TriggerInfo,
};

/// One request for the exact managed input of a started worker-pull attempt.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SnapshotReadRequest {
    /// Attempt number from the dispatch envelope.
    pub attempt: u32,
    /// Attempt identifier from the dispatch envelope.
    pub attempt_id: String,
    /// Worker session ID that owns the claim.
    pub worker_id: String,
    /// Exact key from the accepted payload, used only as an equality check.
    pub snapshot_key: ManagedDeltaSnapshotKey,
}

/// Server-resolved input to the owner-mediated read.
pub struct ManagedSnapshotRead {
    /// Plan bound by the selected Flow run and authenticated reader hold.
    pub plan_id: String,
    /// Accepted submitter authorized for a current UC disclosure check.
    pub principal: String,
    /// Exact accepted snapshot and opaque retention reference.
    pub binding: ManagedDeltaSnapshotBinding,
}

#[derive(PartialEq, Eq)]
struct AcceptedRead {
    run_id: String,
    plan_id: String,
    sha256: String,
    task_key: String,
}

impl WorkerPull {
    /// Runs one buffered read through the catalog owner, rechecking the claim before disclosure.
    ///
    /// The owner must validate the live hold and current catalog permissions around the read and
    /// return the hold deadline with the response. This operation does not change the claim.
    ///
    /// # Errors
    /// Rejects an unstarted, obsolete or cancelling claim, a changed accepted plan, a mismatched
    /// snapshot key, expired authority, or any failure to obtain the bounded owner response.
    pub async fn read_managed_snapshot<T, E>(
        &self,
        task_id: &str,
        token: &str,
        request: &SnapshotReadRequest,
        read: impl AsyncFnOnce(ManagedSnapshotRead) -> Result<(T, DateTime<Utc>), E>,
    ) -> Result<T, E>
    where
        E: From<PullError>,
    {
        let deadline = Self::invocation_deadline();
        let callback = Callback {
            task_id,
            token: token.into(),
            session: &request.worker_id,
            attempt: request.attempt,
            attempt_id: &request.attempt_id,
        };
        let (accepted, claim_until) = self
            .transact(deadline, true, None, |fold, state, now, _| {
                self.snapshot_read_attempt(fold, state, &callback, now)
                    .map(Decision::unchanged)
            })
            .await?
            .value;
        let remaining = (claim_until - (self.clock)())
            .to_std()
            .map_err(|_| expired())?;
        let now = Instant::now();
        let deadline = now + remaining.min(deadline.saturating_duration_since(now));
        let input = Self::before(deadline, self.snapshot_read_input(&accepted, request)).await??;
        let (response, hold_until) = Self::before(deadline, read(input)).await??;
        let until = claim_until.min(hold_until);
        self.transact(deadline, true, None, |fold, state, now, _| {
            let (current, _) = self.snapshot_read_attempt(fold, state, &callback, now)?;
            if current != accepted {
                return Err(PullError::Conflict("managed snapshot read plan changed"));
            }
            if now >= until {
                return Err(expired());
            }
            Ok(Decision::unchanged(()))
        })
        .await?;
        if (self.clock)() >= until || Instant::now() >= deadline {
            return Err(expired().into());
        }
        Ok(response)
    }

    fn snapshot_read_attempt(
        &self,
        fold: &FoldState,
        state: &PullState,
        callback: &Callback<'_>,
        now: DateTime<Utc>,
    ) -> PullResult<(AcceptedRead, DateTime<Utc>)> {
        let (_, receipt) = self.authenticate(state, callback, now)?;
        let task = Self::current_task(fold, state, receipt, now)?;
        let run = fold.runs.get(&task.run_id).ok_or(PullError::RunNotFound)?;
        if run.cancel_requested || run.state.is_terminal() || receipt.started_at.is_none() {
            return Err(PullError::Conflict(
                "managed snapshot read requires a running claim",
            ));
        }
        let plan = state.accepted_identity(run)?;
        if plan.snapshot_bound == Some(false)
            || plan.native_delta.is_some()
            || task.requires_visible_output
        {
            return Err(PullError::Conflict(
                "claim has no read-only managed snapshot",
            ));
        }
        Ok((
            AcceptedRead {
                run_id: task.run_id.clone(),
                plan_id: plan.plan_id.clone(),
                sha256: plan.sha256.clone(),
                task_key: task.task_key.clone(),
            },
            receipt.deadline,
        ))
    }

    async fn snapshot_read_input(
        &self,
        accepted: &AcceptedRead,
        request: &SnapshotReadRequest,
    ) -> PullResult<ManagedSnapshotRead> {
        let plan = load_accepted_run_plan(
            &self.storage,
            &accepted.run_id,
            &accepted.plan_id,
            &accepted.sha256,
        )
        .await?;
        let Some(OrchestrationEvent {
            data:
                OrchestrationEventData::RunTriggered {
                    trigger: TriggerInfo::Manual { user_id },
                    ..
                },
            server_managed_snapshot_submitter,
            ..
        }) = plan.events.first()
        else {
            return Err(PullError::Conflict(
                "managed snapshot submitter is unavailable",
            ));
        };
        let principal = match server_managed_snapshot_submitter {
            Some(principal) if principal == user_id && !principal.trim().is_empty() => principal,
            // Older API admissions required SELECT as the request subject and only used the
            // audit fallback for an absent identity. That spelling alone carries no provenance.
            None if user_id != MANUAL_TRIGGER_FALLBACK_USER_ID && !user_id.trim().is_empty() => {
                user_id
            }
            _ => {
                return Err(PullError::Conflict(
                    "managed snapshot submitter is unavailable",
                ));
            }
        };
        let payload = plan
            .task_payloads
            .get(&accepted.task_key)
            .ok_or(PullError::Retryable(
                "accepted managed snapshot payload is missing",
            ))?;
        let binding = accepted_delta_snapshot(payload)?.ok_or(PullError::Conflict(
            "claim has no accepted managed snapshot",
        ))?;
        if binding.key != request.snapshot_key
            || !self
                .snapshot_hold
                .as_ref()
                .is_some_and(|(scope, _)| scope == &binding.key.workspace)
        {
            return Err(PullError::Conflict(
                "managed snapshot read key or workspace mismatch",
            ));
        }
        Ok(ManagedSnapshotRead {
            plan_id: accepted.plan_id.clone(),
            principal: principal.clone(),
            binding,
        })
    }
}

fn expired() -> PullError {
    PullError::Conflict("managed snapshot read authority expired")
}
