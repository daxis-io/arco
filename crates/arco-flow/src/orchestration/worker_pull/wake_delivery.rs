//! Identity-fenced delivery of an accepted immediate wake.
//!
//! One selected revision carries the run's first dispatches and the acknowledgement, so
//! no durable state holds one without the other. The manifest must already carry the
//! acknowledgement capability, which a separate activation publishes.

use super::{
    AcceptedIdentity, Decision, FoldState, ImmediateWake, PullError, PullResult, PullState,
    WakeAcknowledgement, WorkerPull,
};
use crate::orchestration::{
    compactor::{OrchestrationManifest, manifest_supports},
    events::OrchestrationEventData,
    fold_capabilities::WORKER_PULL_WAKE_ACKNOWLEDGEMENT_V1 as CAPABILITY,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

const INACTIVE: &str = "wake acknowledgement capability is not active";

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

/// The selected manifest that lets a ready host acknowledge wakes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WakeActivation {
    /// Fold capability that the manifest carries.
    pub capability: String,
    /// Revision read back from the visible orchestration pointer.
    pub observed_revision: String,
}

impl PullState {
    /// Refuses an acknowledgement, stored or proposed, on a manifest without its capability.
    pub(super) fn require_acknowledgement_capability(
        &self,
        manifest: &OrchestrationManifest,
    ) -> PullResult<()> {
        let acknowledged = self
            .accepted_runs
            .values()
            .filter_map(|identity| identity.wake.as_ref())
            .any(|wake| wake.acknowledgement.is_some());
        if acknowledged && !manifest_supports(manifest, CAPABILITY) {
            return Err(PullError::Conflict(INACTIVE));
        }
        Ok(())
    }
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
    /// Marks this host ready to activate and perform wake delivery. Off by default.
    ///
    /// Set it only after every reader and writer of the workspace supports wake
    /// acknowledgements. Flow cannot detect an older process. The setting is not part of the
    /// configuration identity, so an existing draft workspace can opt in.
    #[must_use]
    pub fn with_wake_delivery_ready(mut self) -> Self {
        self.compactor = self.compactor.with_wake_acknowledgement_ready();
        self
    }

    /// Publishes the acknowledgement capability alone, without a dispatch or an
    /// acknowledgement. Earlier builds refuse the workspace from this revision on. A repeated
    /// activation writes nothing.
    ///
    /// # Errors
    ///
    /// Returns a conflict on a host without the wake draft or readiness, and a retryable error
    /// when the selected manifest is uncertain.
    pub async fn activate_wake_delivery(&self) -> PullResult<WakeActivation> {
        self.require_wake_delivery_ready()?;
        let deadline = Self::invocation_deadline();
        let mut manifest =
            Self::before(deadline, self.compactor.load_current_manifest_only()).await??;
        if !manifest_supports(&manifest, CAPABILITY) {
            manifest = Box::pin(self.transact(deadline, true, None, |_, _, _, _| {
                Ok(Decision::changed((), Vec::new(), None).with_capability(CAPABILITY))
            }))
            .await?
            .manifest;
        }
        if !manifest_supports(&manifest, CAPABILITY) {
            return Err(PullError::Retryable(
                "wake acknowledgement capability did not become visible",
            ));
        }
        Ok(WakeActivation {
            capability: CAPABILITY.into(),
            observed_revision: manifest.revision_ulid,
        })
    }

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
                state.require_acknowledgement_capability(&manifest)?;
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
    /// selected wake. Refuses a host that is not ready and a manifest without the
    /// acknowledgement capability, before any write. Returns a retryable error when the selected result is uncertain. The
    /// caller retries with the same delivery.
    pub async fn deliver_wake(&self, delivery: &AcceptedWake) -> PullResult<WakeDelivery> {
        self.require_wake_delivery_ready()?;
        let deadline = Self::invocation_deadline();
        // A manifest never loses a capability, so this read is enough to refuse early. The
        // transaction checks again under the fence before it publishes.
        let manifest =
            Self::before(deadline, self.compactor.load_current_manifest_only()).await??;
        if !manifest_supports(&manifest, CAPABILITY) {
            return Err(PullError::Conflict(INACTIVE));
        }
        let ((expected, fresh), selected, fold) =
            Box::pin(self.transact(deadline, true, None, |fold, state, now, _| {
                self.prepare_wake_delivery(fold, state, now, delivery)
            }))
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

    fn require_wake_delivery_ready(&self) -> PullResult<()> {
        self.require_wake_draft()?;
        if self.compactor.wake_acknowledgement_ready() {
            Ok(())
        } else {
            Err(PullError::Conflict(
                "wake delivery is not ready on this host",
            ))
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
