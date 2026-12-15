//! Selected Flow authorization for an owner-managed Delta append.

use arco_worker_contract::{TaskOutput, TaskStartedRequest};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::callbacks::Callback;
use super::{
    Completion, Decision, FoldState, NativeDeltaTarget, Phase, PullError, PullResult, PullState,
    Receipt, TaskState, WorkerPull,
};
use crate::orchestration::events::{
    OrchestrationEventData, OutputVisibilityState, OutputVisibilityUpdate, TaskOutcome,
};

/// Identity of the single prepared data file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeDeltaStage {
    /// Exact storage version of the file.
    pub object_version: String,
    /// SHA-256 of the file bytes.
    pub sha256: String,
    /// Size of the file in bytes.
    pub byte_size: u64,
}

/// Verified identity of the Delta log object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaLogIdentity {
    /// Delta log version.
    pub version: i64,
    /// Scope-relative log key.
    pub path: String,
    /// Exact storage version of the log.
    pub object_version: String,
    /// Native `ETag`, where supplied by the provider.
    pub etag: Option<String>,
    /// SHA-256 of the exact Delta log entry.
    pub sha256: String,
}

/// The owner may only append the exact file selected by this intent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeDeltaIntent {
    /// Frozen table and submitting principal.
    pub target: NativeDeltaTarget,
    /// Bound file identity.
    pub stage: NativeDeltaStage,
    /// Stable Delta owner idempotency key.
    pub commit_key: String,
    /// Claim generation, also used to name the immutable data file.
    pub generation: u64,
    /// When Flow selected the intent.
    pub authorized_at: DateTime<Utc>,
}

/// The durable owner result for a completed Flow attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeDeltaReceipt {
    /// Run that authorized the write.
    pub run_id: String,
    /// Task that authorized the write.
    pub task_key: String,
    /// Attempt number that authorized the write.
    pub attempt: u32,
    /// Exact attempt identity.
    pub attempt_id: String,
    /// Claim generation that authorized the write.
    pub generation: u64,
    /// Registered table ID.
    pub table_id: String,
    /// Delta owner idempotency key.
    pub commit_key: String,
    /// Immutable data file identity.
    pub stage: NativeDeltaStage,
    /// Verified log identity.
    pub log: DeltaLogIdentity,
    /// When the receipt was selected by Flow.
    pub published_at: DateTime<Utc>,
}

/// Owner-approved destination returned to the API for a scoped worker operation.
pub struct NativeDeltaClaim {
    /// Configured table from the accepted run.
    pub target: NativeDeltaTarget,
    /// Authenticated claim generation.
    pub generation: u64,
    /// Intent selected previously for the same claim, including during replay.
    pub intent: Option<NativeDeltaIntent>,
    /// Receipt selected previously for the same claim.
    pub receipt: Option<NativeDeltaReceipt>,
}

impl PullState {
    pub(super) fn require_native_delta_admission(&self) -> PullResult<()> {
        if self.native_delta_admission_closed {
            return Err(PullError::Conflict(
                "native Delta publication admission is closed",
            ));
        }
        Ok(())
    }
}

impl WorkerPull {
    /// Closes admission for the pilot table and reports whether its selected writes have settled.
    /// Selected intents retain their authority until Flow records an owner receipt.
    ///
    /// # Errors
    /// Returns a retryable error when the closure cannot be confirmed in the selected manifest.
    pub async fn close_native_delta_admission(&self) -> PullResult<bool> {
        if self.native_delta_table.is_none() {
            return Err(PullError::Invalid("native Delta publication is disabled"));
        }
        let selected = self
            .transact(Self::invocation_deadline(), true, None, |_, state, _, _| {
                if state.native_delta_admission_closed {
                    return Ok(Decision::unchanged(()));
                }
                state.native_delta_admission_closed = true;
                Ok(Decision::changed((), Vec::new(), None))
            })
            .await?;
        let state = selected
            .manifest
            .worker_pull
            .as_ref()
            .filter(|state| state.native_delta_admission_closed)
            .ok_or(PullError::Retryable(
                "native Delta admission closure is not visible",
            ))?;
        Ok(!state
            .receipts
            .values()
            .any(Receipt::publishing_native_delta))
    }

    /// Resolves the native output for an authenticated claim.
    ///
    /// # Errors
    ///
    /// Rejects an obsolete claim and a run without native output.
    pub async fn native_delta_claim(
        &self,
        task_id: &str,
        token: &str,
        request: &TaskStartedRequest,
    ) -> PullResult<NativeDeltaClaim> {
        let callback = native_callback(task_id, token, request);
        Ok(self
            .transact(
                Self::invocation_deadline(),
                true,
                None,
                |fold, state, now, _| {
                    let (_, receipt) = self.authenticate(state, &callback, now)?;
                    let target = native_target(state, receipt)?;
                    if receipt.native_delta_intent.is_none() {
                        state.require_native_delta_admission()?;
                        require_current_native_claim(fold, state, receipt, now)?;
                    }
                    Ok(Decision::unchanged(NativeDeltaClaim {
                        target: target.clone(),
                        generation: receipt.generation,
                        intent: receipt.native_delta_intent.clone(),
                        receipt: receipt.native_publication.clone(),
                    }))
                },
            )
            .await?
            .value)
    }

    /// Selects one native append in the same Flow commit order as lease recovery.
    ///
    /// # Errors
    ///
    /// Rejects an obsolete or cancelled claim, a changed staged file, or uncertain selection.
    pub async fn authorize_native_delta(
        &self,
        task_id: &str,
        token: &str,
        request: &TaskStartedRequest,
        stage: &NativeDeltaStage,
        commit_key: &str,
    ) -> PullResult<NativeDeltaIntent> {
        let callback = native_callback(task_id, token, request);
        Ok(self
            .transact(
                Self::invocation_deadline(),
                true,
                None,
                |fold, state, now, _| {
                    let (id, receipt) = self.authenticate(state, &callback, now)?;
                    if let Some(intent) = &receipt.native_delta_intent {
                        if &intent.stage != stage {
                            return Err(PullError::Conflict(
                                "native Delta file differs from the selected intent",
                            ));
                        }
                        return Ok(Decision::unchanged(intent.clone()));
                    }
                    state.require_native_delta_admission()?;
                    require_current_native_claim(fold, state, receipt, now)?;
                    let intent = NativeDeltaIntent {
                        target: native_target(state, receipt)?.clone(),
                        stage: stage.clone(),
                        commit_key: commit_key.to_owned(),
                        generation: receipt.generation,
                        authorized_at: now,
                    };
                    let deadline = receipt.deadline;
                    state
                        .receipts
                        .get_mut(&id)
                        .ok_or(PullError::Retryable("native Delta claim disappeared"))?
                        .native_delta_intent = Some(intent.clone());
                    Ok(Decision::changed(intent, Vec::new(), Some(deadline))
                        .with_callback_receipt(id))
                },
            )
            .await?
            .value)
    }

    /// Reads one selected native append for independent owner recovery.
    ///
    /// # Errors
    ///
    /// Fails closed if the visible receipt and permit differ.
    pub async fn pending_native_delta(&self) -> PullResult<Option<NativeDeltaIntent>> {
        let manifest = Self::before(Self::invocation_deadline(), async {
            if self.pointer_claim_enabled {
                self.compactor.visible_manifest().await
            } else {
                self.compactor.selected_worker_pull_manifest().await
            }
        })
        .await??;
        let Some(state) = manifest.and_then(|manifest| manifest.worker_pull) else {
            return Ok(None);
        };
        if state.config_id != self.config_id {
            return Err(PullError::Conflict(
                "worker-pull authority configuration differs",
            ));
        }
        let Some(receipt) = state
            .receipts
            .values()
            .find(|receipt| receipt.publishing_native_delta())
        else {
            return Ok(None);
        };
        let intent = receipt
            .native_delta_intent
            .as_ref()
            .ok_or(PullError::Retryable("native Delta intent disappeared"))?;
        if receipt.phase != Phase::Active
            || receipt.started_at.is_none()
            || intent.generation != receipt.generation
            || state.permits.get(receipt.permit) != Some(&Some(intent.generation))
            || native_target(&state, receipt)? != &intent.target
        {
            return Err(PullError::Retryable(
                "native Delta intent diverged from its selected claim",
            ));
        }
        Ok(Some(intent.clone()))
    }

    /// Selects the owner-verified result and releases the permit together.
    ///
    /// # Errors
    ///
    /// Rejects a result for a different intent or exact log identity.
    pub async fn finish_native_delta(
        &self,
        intent: &NativeDeltaIntent,
        log: &DeltaLogIdentity,
    ) -> PullResult<NativeDeltaReceipt> {
        Ok(self
            .transact(
                Self::invocation_deadline(),
                true,
                None,
                |fold, state, now, _| {
                    let (id, receipt) = state
                        .receipts
                        .iter()
                        .find(|(_, receipt)| receipt.generation == intent.generation)
                        .ok_or(PullError::Conflict("native Delta claim is absent"))?;
                    if receipt.native_delta_intent.as_ref() != Some(intent) {
                        return Err(PullError::Conflict(
                            "native Delta publication intent differs",
                        ));
                    }
                    if let Some(result) = &receipt.native_publication {
                        if &result.log != log {
                            return Err(PullError::Conflict(
                                "native Delta publication receipt differs",
                            ));
                        }
                        return Ok(Decision::unchanged(result.clone()));
                    }
                    let task = receipt
                        .task(fold)
                        .filter(|task| {
                            receipt.phase == Phase::Active
                                && receipt.matches_task(task)
                                && task.state == TaskState::Running
                        })
                        .ok_or(PullError::Retryable(
                            "native Delta intent lost its running attempt",
                        ))?;
                    let result = NativeDeltaReceipt {
                        run_id: task.run_id.clone(),
                        task_key: task.task_key.clone(),
                        attempt: task.attempt,
                        attempt_id: receipt.dispatch.attempt_id.clone(),
                        generation: intent.generation,
                        table_id: intent.target.table_id.clone(),
                        commit_key: intent.commit_key.clone(),
                        stage: intent.stage.clone(),
                        log: log.clone(),
                        published_at: now,
                    };
                    let event =
                        self.event(native_completion_fact(fold, task, receipt, &result)?, now);
                    let id = id.clone();
                    let receipt = state
                        .receipts
                        .get_mut(&id)
                        .ok_or(PullError::Retryable("native Delta claim disappeared"))?;
                    receipt.native_publication = Some(result.clone());
                    receipt.completion = Some(Completion {
                        digest: log.sha256.clone(),
                        state: "SUCCEEDED".to_owned(),
                        accepted_at: now,
                    });
                    state.release(&id, Phase::Completed, now)?;
                    Ok(Decision::changed(result, vec![event], None).with_callback_receipt(id))
                },
            )
            .await?
            .value)
    }
}

fn native_callback<'a>(
    task_id: &'a str,
    token: &'a str,
    request: &'a TaskStartedRequest,
) -> Callback<'a> {
    Callback {
        task_id,
        token: token.into(),
        session: &request.worker_id,
        attempt: request.attempt,
        attempt_id: &request.attempt_id,
    }
}

fn native_target<'a>(state: &'a PullState, receipt: &Receipt) -> PullResult<&'a NativeDeltaTarget> {
    state
        .accepted_runs
        .get(&receipt.dispatch.run_id)
        .and_then(|run| run.native_delta.as_ref())
        .ok_or(PullError::Conflict(
            "task has no accepted native Delta output",
        ))
}

fn require_current_native_claim(
    fold: &FoldState,
    state: &PullState,
    receipt: &Receipt,
    now: DateTime<Utc>,
) -> PullResult<()> {
    let task = WorkerPull::current_task(fold, state, receipt, now)?;
    if receipt.started_at.is_none()
        || !task.requires_visible_output
        || fold
            .runs
            .get(&task.run_id)
            .is_none_or(|run| run.cancel_requested || run.state.is_terminal())
    {
        return Err(PullError::Conflict(
            "native Delta publication requires a current running attempt",
        ));
    }
    Ok(())
}

fn native_completion_fact(
    fold: &FoldState,
    task: &super::TaskRow,
    receipt: &Receipt,
    result: &NativeDeltaReceipt,
) -> PullResult<OrchestrationEventData> {
    let mut data = WorkerPull::finish_fact(fold, task, receipt, TaskOutcome::Succeeded, None)?;
    if let OrchestrationEventData::TaskCompletionRecorded {
        output,
        output_visibility,
        ..
    } = &mut data
    {
        *output = Some(TaskOutput {
            materialization_id: None,
            row_count: None,
            byte_size: Some(result.stage.byte_size),
            output_path: Some(result.log.path.clone()),
            delta_table: Some(result.table_id.clone()),
            delta_version: Some(result.log.version),
            delta_partition: None,
            output_visibility_state: None,
            published_at: None,
            publish_error: None,
            publication: None,
        });
        *output_visibility = Some(OutputVisibilityUpdate {
            visibility_state: OutputVisibilityState::Visible,
            published_at: Some(result.published_at),
            publish_error: None,
            publication: None,
        });
    }
    Ok(data)
}
