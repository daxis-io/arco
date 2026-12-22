//! Identity-fenced delivery of an accepted immediate wake.
//!
//! One selected revision carries the run's first dispatches and the acknowledgement, so
//! no durable state holds one without the other.

use super::{
    AcceptedIdentity, Decision, FoldState, ImmediateWake, PullError, PullResult, PullState,
    WakeAcknowledgement, WorkerPull,
};
use crate::orchestration::events::OrchestrationEventData;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// One accepted immediate wake, named by its scope, acceptance and generation.
///
/// A driver reads it from [`WorkerPull::pending_wakes`] and returns it unchanged to
/// [`WorkerPull::deliver_wake`] on every try.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AcceptedWake {
    /// Tenant that owns the workspace.
    pub tenant: String,
    /// Workspace that accepted the run.
    pub workspace: String,
    /// Accepted run.
    pub run_id: String,
    /// Accepted plan of that run.
    pub plan_id: String,
    /// Stable delivery ID, derived from the run and generation.
    pub delivery_id: String,
    /// Wake generation.
    pub generation: u64,
    /// Revision that first selected the acceptance.
    pub acceptance_revision: String,
}

/// The recorded result of one wake delivery. Every replay returns the same value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WakeDelivery {
    /// The acknowledged wake.
    pub wake: AcceptedWake,
    /// Dispatches this delivery selected. Empty when nothing was left to dispatch, for
    /// example after an earlier advance or a cancellation.
    pub dispatched: Vec<String>,
    /// Server time of the acknowledgement.
    pub acknowledged_at: DateTime<Utc>,
}

impl ImmediateWake {
    /// A wake is pending until it carries an acknowledgement of its own generation and
    /// acceptance.
    pub(super) fn acknowledgement_matches(&self) -> bool {
        self.acknowledgement.as_ref().map_or(self.pending, |ack| {
            !self.pending
                && ack.generation == self.generation
                && Some(&ack.acceptance_revision) == self.acceptance_revision.as_ref()
        })
    }
}

impl WorkerPull {
    /// Lists the pending immediate wakes in the selected revision.
    ///
    /// This applies the same validation as a transaction. It takes no lock or pointer
    /// claim and writes nothing.
    ///
    /// # Errors
    ///
    /// Returns a conflict for invalid wake evidence or a host without the wake draft, and
    /// an error when the selected state is unreadable.
    pub async fn pending_wakes(&self) -> PullResult<Vec<AcceptedWake>> {
        self.require_wake_draft()?;
        Self::before(
            Self::invocation_deadline(),
            Box::pin(async {
                let (manifest, fold) = self.compactor.load_state().await?;
                let Some(state) = &manifest.worker_pull else {
                    return Ok::<_, PullError>(Vec::new());
                };
                self.validate_authority(&fold, state)?;
                state
                    .validate_wakes(&self.storage, &manifest, self.config.claim_key.expose())
                    .await?;
                Ok(state
                    .accepted_runs
                    .iter()
                    .filter(|(_, identity)| identity.wake.as_ref().is_some_and(|wake| wake.pending))
                    .filter_map(|(run_id, identity)| self.accepted_wake(run_id, identity))
                    .collect())
            }),
        )
        .await?
    }

    /// Dispatches the accepted run's ready tasks and acknowledges its wake in one selected
    /// revision. A repeated delivery returns the recorded result and dispatches nothing.
    ///
    /// # Errors
    ///
    /// Rejects a delivery whose scope, run, plan, generation or acceptance differs from the
    /// selected wake. Returns a retryable error when the selected result is uncertain. The
    /// caller retries with the same delivery.
    pub async fn deliver_wake(&self, delivery: &AcceptedWake) -> PullResult<WakeDelivery> {
        self.require_wake_draft()?;
        let ((expected, fresh), selected, fold) = Box::pin(self.transact(
            Self::invocation_deadline(),
            true,
            None,
            |fold, state, now, _| self.prepare_wake_delivery(fold, state, now, delivery),
        ))
        .await?
        .into_projection()?;
        // Reply only from the selected manifest that the transaction read back.
        let recorded = selected
            .worker_pull
            .as_ref()
            .and_then(|state| state.accepted_runs.get(&delivery.run_id))
            .filter(|identity| {
                self.accepted_wake(&delivery.run_id, identity).as_ref() == Some(delivery)
            })
            .and_then(|identity| identity.wake.as_ref()?.acknowledgement.as_ref())
            .filter(|recorded| **recorded == expected)
            .ok_or(PullError::Retryable(
                "wake acknowledgement did not become visible",
            ))?;
        if fresh
            && !recorded
                .dispatched
                .iter()
                .all(|id| fold.dispatch_outbox.contains_key(id))
        {
            return Err(PullError::Retryable("wake dispatch did not become visible"));
        }
        Ok(WakeDelivery {
            wake: delivery.clone(),
            dispatched: recorded.dispatched.clone(),
            acknowledged_at: recorded.acknowledged_at,
        })
    }

    /// Returns the acknowledgement and whether this decision creates it.
    fn prepare_wake_delivery(
        &self,
        fold: &FoldState,
        state: &mut PullState,
        now: DateTime<Utc>,
        delivery: &AcceptedWake,
    ) -> PullResult<Decision<(WakeAcknowledgement, bool)>> {
        let run_id = delivery.run_id.as_str();
        let identity = state
            .accepted_runs
            .get(run_id)
            .ok_or(PullError::RunNotFound)?;
        if self.accepted_wake(run_id, identity).as_ref() != Some(delivery) {
            return Err(PullError::Conflict(
                "wake delivery does not match the selected acceptance",
            ));
        }
        let recorded = identity
            .wake
            .as_ref()
            .and_then(|wake| wake.acknowledgement.clone());
        if let Some(recorded) = recorded {
            return Ok(Decision::unchanged((recorded, false)));
        }
        if let Some(run) = fold.runs.get(run_id) {
            state.accepted_identity(run)?;
        }

        // The wake covers first attempts only. Retries keep their own deadline.
        let mut due: Vec<_> = Self::dispatch_due(fold, now)
            .filter_map(|(order, fact)| match &fact {
                OrchestrationEventData::DispatchRequested {
                    run_id: run,
                    attempt: 1,
                    dispatch_id,
                    ..
                } if run == run_id => Some((order, dispatch_id.clone(), fact)),
                _ => None,
            })
            .collect();
        due.sort_by_key(|(order, _, _)| *order);
        let (dispatched, events): (Vec<_>, Vec<_>) = due
            .into_iter()
            .map(|(_, dispatch_id, fact)| (dispatch_id, self.event(fact, now)))
            .unzip();

        let acknowledgement = WakeAcknowledgement {
            generation: delivery.generation,
            acceptance_revision: delivery.acceptance_revision.clone(),
            dispatched,
            acknowledged_at: now,
        };
        let wake = state
            .accepted_runs
            .get_mut(run_id)
            .and_then(|identity| identity.wake.as_mut())
            .ok_or(PullError::RunNotFound)?;
        wake.pending = false;
        wake.acknowledgement = Some(acknowledgement.clone());
        Ok(Decision::changed((acknowledgement, true), events, None))
    }

    fn require_wake_draft(&self) -> PullResult<()> {
        if self.durable_wake_draft {
            Ok(())
        } else {
            Err(PullError::Conflict("durable wake draft is not enabled"))
        }
    }

    fn accepted_wake(&self, run_id: &str, identity: &AcceptedIdentity) -> Option<AcceptedWake> {
        let wake = identity.wake.as_ref()?;
        Some(AcceptedWake {
            tenant: self.storage.tenant_id().into(),
            workspace: self.storage.workspace_id().into(),
            run_id: run_id.into(),
            plan_id: identity.plan_id.clone(),
            delivery_id: wake.delivery_id.clone(),
            generation: wake.generation,
            acceptance_revision: wake.acceptance_revision.clone()?,
        })
    }
}
