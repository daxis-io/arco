use super::{
    CALLBACK_TOKEN_TTL, Completion, Decision, FoldState, Phase, PullError, PullResult, PullState,
    Receipt, TaskRow, TaskState, WorkerPull, accepted_delta_snapshot, load_accepted_run_plan,
};
use crate::orchestration::events::{OrchestrationEventData, TaskOutcome};
use arco_core::Redacted;
use arco_worker_contract::{
    HeartbeatRequest, HeartbeatResponse, TaskCompletedRequest, TaskCompletedResponse,
    TaskStartedRequest, TaskStartedResponse, WorkerOutcome, callback_task_id,
};
use chrono::{DateTime, TimeDelta, Utc};
use hmac::Mac;
use sha2::{Digest, Sha256};
use tokio::time::Instant;

#[derive(Debug)]
pub(super) struct Callback<'a> {
    pub(super) task_id: &'a str,
    pub(super) session: &'a str,
    pub(super) attempt: u32,
    pub(super) attempt_id: &'a str,
    pub(super) token: Redacted<&'a str>,
}

struct SnapshotProbe {
    run_id: String,
    plan_id: String,
    sha256: String,
    task_key: String,
    bound: Option<bool>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CallbackKind {
    Started,
    Heartbeat,
    Completed,
}

enum HoldFence {
    Unbound,
    LiveUntil(DateTime<Utc>),
    Ended,
}

enum CallbackStep<T> {
    Reply(T),
    Check(SnapshotProbe),
    HoldEnded,
}

impl WorkerPull {
    async fn transact_callback<T>(
        &self,
        deadline: Instant,
        callback: &Callback<'_>,
        kind: CallbackKind,
        mut decide: impl FnMut(
            &FoldState,
            &mut PullState,
            DateTime<Utc>,
            String,
            Option<DateTime<Utc>>,
        ) -> PullResult<Decision<T>>,
    ) -> PullResult<T> {
        let completion_replay =
            |receipt: &Receipt| kind == CallbackKind::Completed && receipt.completion.is_some();
        let step = self
            .transact(deadline, true, None, |fold, state, now, _| {
                let (id, receipt) = self.authenticate(state, callback, now)?;
                if completion_replay(receipt) {
                    return decide(fold, state, now, id, None)
                        .map(|decision| decision.map_value(CallbackStep::Reply));
                }
                let run = fold
                    .runs
                    .get(&receipt.dispatch.run_id)
                    .ok_or(PullError::RunNotFound)?;
                let plan = state.accepted_identity(run)?;
                // Under this same fence the handlers reject start, return a
                // no-write cancellation heartbeat, or record only cancellation.
                if !run.cancel_requested && plan.snapshot_bound != Some(false) {
                    Self::current_task(fold, state, receipt, now)?;
                    if kind != CallbackKind::Started && receipt.started_at.is_none() {
                        return Err(PullError::Conflict("task has not started"));
                    }
                    return Ok(Decision::unchanged(CallbackStep::Check(SnapshotProbe {
                        run_id: receipt.dispatch.run_id.clone(),
                        plan_id: plan.plan_id.clone(),
                        sha256: plan.sha256.clone(),
                        task_key: receipt.dispatch.task_key.clone(),
                        bound: plan.snapshot_bound,
                    })));
                }
                decide(fold, state, now, id, None)
                    .map(|decision| decision.map_value(CallbackStep::Reply))
            })
            .await?
            .value;

        let probe = match step {
            CallbackStep::Reply(reply) => return Ok(reply),
            CallbackStep::Check(probe) => probe,
            CallbackStep::HoldEnded => return Err(ended_hold()),
        };
        // Read immutable evidence without holding Flow's mutation lock. The second
        // decision reauthenticates the same current attempt before using it.
        let hold = Self::before(deadline, self.verify_callback_hold(&probe))
            .await
            .and_then(std::convert::identity);
        let step = self
            .transact(deadline, true, None, |fold, state, now, _| {
                let (id, receipt) = self.authenticate(state, callback, now)?;
                // A concurrent terminal completion wins, even if retention ended
                // while we were reading evidence for a previously live attempt.
                if completion_replay(receipt) {
                    return decide(fold, state, now, id, None)
                        .map(|decision| decision.map_value(CallbackStep::Reply));
                }
                Self::current_task(fold, state, receipt, now)?;
                let run = fold
                    .runs
                    .get(&receipt.dispatch.run_id)
                    .ok_or(PullError::RunNotFound)?;
                let plan = state.accepted_identity(run)?;
                if plan.plan_id != probe.plan_id || plan.sha256 != probe.sha256 {
                    return Err(PullError::Retryable("accepted callback plan changed"));
                }
                if run.cancel_requested {
                    return decide(fold, state, now, id, None)
                        .map(|decision| decision.map_value(CallbackStep::Reply));
                }
                let cap = match &hold {
                    Ok(HoldFence::Unbound) => None,
                    Ok(HoldFence::LiveUntil(until)) if *until > now => Some(
                        receipt
                            .snapshot_deadline
                            .map_or(*until, |prior| prior.min(*until)),
                    ),
                    Err(_) => {
                        return Err(PullError::Retryable(
                            "snapshot hold verification unavailable",
                        ));
                    }
                    Ok(HoldFence::Ended | HoldFence::LiveUntil(_)) => {
                        let (phase, facts) = self.ended_snapshot_facts(fold, receipt, now)?;
                        state.release(&id, phase, now)?;
                        return Ok(Decision::changed(CallbackStep::HoldEnded, facts, None)
                            .with_callback_receipt(id));
                    }
                };
                let decision = decide(fold, state, now, id, cap)?;
                if decision.changed
                    && probe.bound.is_none()
                    && let Some(plan) = state.accepted_runs.get_mut(&probe.run_id)
                {
                    // Backfill only with a selected callback and exact accepted bytes.
                    plan.snapshot_bound = Some(cap.is_some());
                }
                Ok(decision.map_value(CallbackStep::Reply))
            })
            .await?
            .value;
        match step {
            CallbackStep::Reply(reply) => Ok(reply),
            CallbackStep::HoldEnded => Err(ended_hold()),
            CallbackStep::Check(_) => {
                Err(PullError::Retryable("callback hold check did not settle"))
            }
        }
    }

    async fn verify_callback_hold(&self, probe: &SnapshotProbe) -> PullResult<HoldFence> {
        let plan =
            load_accepted_run_plan(&self.storage, &probe.run_id, &probe.plan_id, &probe.sha256)
                .await?;
        let payload = plan
            .task_payloads
            .get(&probe.task_key)
            .ok_or(PullError::Retryable(
                "accepted callback task payload is missing",
            ))?;
        match accepted_delta_snapshot(payload)? {
            Some(snapshot) => self
                .snapshot_hold_deadline(&probe.plan_id, &snapshot)
                .await
                .map(|until| until.map_or(HoldFence::Ended, HoldFence::LiveUntil)),
            None if probe.bound != Some(true) => Ok(HoldFence::Unbound),
            None => Err(PullError::Retryable(
                "accepted managed Delta reader binding is missing",
            )),
        }
    }

    pub(super) async fn started(
        &self,
        task_id: &str,
        token: &str,
        request: &TaskStartedRequest,
    ) -> PullResult<TaskStartedResponse> {
        let deadline = Self::invocation_deadline();
        let callback = Callback {
            task_id,
            token: token.into(),
            session: &request.worker_id,
            attempt: request.attempt,
            attempt_id: &request.attempt_id,
        };
        let kind = CallbackKind::Started;
        let server_time = self
            .transact_callback(deadline, &callback, kind, |fold, state, now, id, cap| {
                let receipt = state.receipts.get(&id).ok_or(PullError::Retryable(
                    "authenticated claim receipt is missing",
                ))?;
                let task = Self::current_task(fold, state, receipt, now)?;
                if fold
                    .runs
                    .get(&task.run_id)
                    .is_some_and(|run| run.cancel_requested)
                {
                    return Err(PullError::Conflict("run cancellation precedes task start"));
                }
                if let Some(server_time) = receipt.started_at {
                    return Ok(Decision::unchanged(server_time));
                }
                let deadline = receipt.deadline;
                let running_deadline = Self::renewed_deadline(receipt, task, now);
                let running_deadline =
                    cap.map_or(running_deadline, |until| running_deadline.min(until));
                let event = self.event(
                    OrchestrationEventData::TaskStarted {
                        run_id: task.run_id.clone(),
                        task_key: task.task_key.clone(),
                        attempt: task.attempt,
                        attempt_id: receipt.dispatch.attempt_id.clone(),
                        worker_id: receipt.session.clone(),
                    },
                    now,
                );
                let receipt = state.receipts.get_mut(&id).ok_or(PullError::Retryable(
                    "authenticated claim receipt is missing",
                ))?;
                receipt.started_at = Some(now);
                receipt.deadline = running_deadline;
                receipt.snapshot_deadline = cap;
                Ok(
                    Decision::changed(now, vec![event], Some(deadline.min(running_deadline)))
                        .with_callback_receipt(id),
                )
            })
            .await?;
        Ok(TaskStartedResponse {
            acknowledged: true,
            server_time,
        })
    }

    pub(super) async fn heartbeat(
        &self,
        task_id: &str,
        token: &str,
        request: &HeartbeatRequest,
    ) -> PullResult<HeartbeatResponse> {
        let deadline = Self::invocation_deadline();
        if request.progress_pct.is_some_and(|progress| progress > 100) {
            return Err(PullError::Invalid("progress percentage exceeds 100"));
        }
        let callback = Callback {
            task_id,
            token: token.into(),
            session: &request.worker_id,
            attempt: request.attempt,
            attempt_id: &request.attempt_id,
        };
        let kind = CallbackKind::Heartbeat;
        let reply = self
            .transact_callback(deadline, &callback, kind, |fold, state, now, id, cap| {
                let receipt = state.receipts.get(&id).ok_or(PullError::Retryable(
                    "authenticated claim receipt is missing",
                ))?;
                let task = Self::current_task(fold, state, receipt, now)?;
                if receipt.started_at.is_none() {
                    return Err(PullError::Conflict("task has not started"));
                }
                let cancelled = fold
                    .runs
                    .get(&task.run_id)
                    .is_some_and(|run| run.cancel_requested);
                let reply = HeartbeatResponse {
                    acknowledged: true,
                    should_cancel: cancelled,
                    cancel_reason: cancelled.then(|| "run cancellation requested".to_string()),
                    server_time: now,
                };
                if cancelled {
                    return Ok(Decision::unchanged(reply));
                }
                let old_deadline = receipt.deadline;
                let renewed = old_deadline.max(Self::renewed_deadline(receipt, task, now));
                let renewed = cap.map_or(renewed, |until| renewed.min(until));
                let event = self.event(
                    OrchestrationEventData::TaskHeartbeat {
                        run_id: task.run_id.clone(),
                        task_key: task.task_key.clone(),
                        attempt: task.attempt,
                        attempt_id: receipt.dispatch.attempt_id.clone(),
                        worker_id: receipt.session.clone(),
                        heartbeat_at: Some(now),
                        progress_pct: request.progress_pct,
                        message: request.message.clone(),
                    },
                    now,
                );
                if task
                    .last_heartbeat_at
                    .is_some_and(|previous| previous.timestamp_millis() >= now.timestamp_millis())
                {
                    return Ok(Decision::unchanged(reply));
                }
                let receipt = state.receipts.get_mut(&id).ok_or(PullError::Retryable(
                    "authenticated claim receipt is missing",
                ))?;
                receipt.deadline = renewed;
                receipt.snapshot_deadline = cap;
                let valid_before = cap.map_or(old_deadline, |until| old_deadline.min(until));
                Ok(Decision::changed(reply, vec![event], Some(valid_before))
                    .with_callback_receipt(id))
            })
            .await?;
        Ok(reply)
    }

    pub(super) async fn completed(
        &self,
        task_id: &str,
        token: &str,
        request: &TaskCompletedRequest,
    ) -> PullResult<TaskCompletedResponse> {
        let deadline = Self::invocation_deadline();
        if request
            .output
            .as_ref()
            .is_some_and(|output| output.publication.is_some())
        {
            return Err(PullError::Invalid(
                "local worker pull cannot verify native publication",
            ));
        }
        let bytes = arco_core::canonical_json::to_canonical_bytes(request)
            .map_err(|error| crate::error::Error::serialization(error.to_string()))?;
        let digest = hex::encode(Sha256::digest(bytes));
        let callback = Callback {
            task_id,
            token: token.into(),
            session: &request.worker_id,
            attempt: request.attempt,
            attempt_id: &request.attempt_id,
        };
        let kind = CallbackKind::Completed;
        let completion = self
            .transact_callback(deadline, &callback, kind, |fold, state, now, id, cap| {
                let receipt = state.receipts.get(&id).ok_or(PullError::Retryable(
                    "authenticated claim receipt is missing",
                ))?;
                if let Some(completion) = &receipt.completion {
                    let native_replay = receipt.native_publication.is_some()
                        && request.outcome == WorkerOutcome::Succeeded
                        && request.output.is_none();
                    if completion.digest != digest && !native_replay {
                        return Err(PullError::Conflict(
                            "completion differs from the accepted callback",
                        ));
                    }
                    return Ok(Decision::unchanged(completion.clone()));
                }
                let task = Self::current_task(fold, state, receipt, now)?;
                if receipt.started_at.is_none() {
                    return Err(PullError::Conflict("task has not started"));
                }
                if receipt.publishing_native_delta() {
                    return Err(PullError::Conflict("native Delta publication is pending"));
                }
                let outcome = if fold
                    .runs
                    .get(&task.run_id)
                    .is_some_and(|run| run.cancel_requested)
                {
                    TaskOutcome::Cancelled
                } else {
                    match request.outcome {
                        WorkerOutcome::Succeeded => TaskOutcome::Succeeded,
                        WorkerOutcome::Failed => TaskOutcome::Failed,
                        WorkerOutcome::Cancelled => TaskOutcome::Cancelled,
                    }
                };
                if task.requires_visible_output && outcome == TaskOutcome::Succeeded {
                    return Err(PullError::Conflict("task requires an owner Delta receipt"));
                }
                let deadline = cap.map_or(receipt.deadline, |until| receipt.deadline.min(until));
                let event = self.event(
                    Self::finish_fact(fold, task, receipt, outcome, Some(request))?,
                    now,
                );
                let state_name = match outcome {
                    TaskOutcome::Succeeded => "SUCCEEDED",
                    TaskOutcome::Failed => "FAILED",
                    TaskOutcome::Cancelled => "CANCELLED",
                    TaskOutcome::Skipped => "SKIPPED",
                };
                let completion = Completion {
                    digest: digest.clone(),
                    state: state_name.into(),
                    accepted_at: now,
                };
                state.release(&id, Phase::Completed, now)?;
                state
                    .receipts
                    .get_mut(&id)
                    .ok_or(PullError::Retryable(
                        "authenticated claim receipt is missing",
                    ))?
                    .completion = Some(completion.clone());
                Ok(Decision::changed(completion, vec![event], Some(deadline))
                    .with_callback_receipt(id))
            })
            .await?;
        Ok(TaskCompletedResponse {
            acknowledged: true,
            final_state: completion.state,
            task_state: None,
            output_visibility_state: None,
            server_time: completion.accepted_at,
        })
    }

    pub(super) fn authenticate<'a>(
        &self,
        state: &'a PullState,
        callback: &Callback<'_>,
        now: DateTime<Utc>,
    ) -> PullResult<(String, &'a Receipt)> {
        let (generation, signature) = callback
            .token
            .expose()
            .split_once('.')
            .ok_or(PullError::Unauthorized)?;
        let generation = generation
            .parse::<u64>()
            .map_err(|_| PullError::Unauthorized)?;
        let mut bytes = [0; 32];
        hex::decode_to_slice(signature, &mut bytes).map_err(|_| PullError::Unauthorized)?;
        let (request, receipt) = state
            .receipts
            .iter()
            .find(|(_, receipt)| receipt.generation == generation)
            .ok_or(PullError::Unauthorized)?;
        self.capability_mac(receipt)
            .verify_slice(&bytes)
            .map_err(|_| PullError::Unauthorized)?;
        let row = &receipt.dispatch;
        if callback.task_id != callback_task_id(&row.run_id, &row.task_key)
            || callback.session != receipt.session
            || callback.attempt != row.attempt
            || callback.attempt_id != row.attempt_id
        {
            return Err(PullError::Unauthorized);
        }
        if receipt.granted_at + CALLBACK_TOKEN_TTL <= now {
            return Err(PullError::Conflict("claim capability expired"));
        }
        Ok((request.clone(), receipt))
    }

    pub(super) fn current_task<'a>(
        fold: &'a FoldState,
        state: &PullState,
        receipt: &Receipt,
        now: DateTime<Utc>,
    ) -> PullResult<&'a TaskRow> {
        if receipt.phase != Phase::Active
            || receipt.deadline <= now
            || state.permits.get(receipt.permit) != Some(&Some(receipt.generation))
        {
            return Err(PullError::Conflict(
                "claim no longer owns its execution permit",
            ));
        }
        let expected_state = if receipt.started_at.is_some() {
            TaskState::Running
        } else {
            TaskState::Dispatched
        };
        receipt
            .task(fold)
            .filter(|task| receipt.matches_task(task) && task.state == expected_state)
            .ok_or(PullError::Conflict(
                "claim no longer owns the current attempt",
            ))
    }

    fn renewed_deadline(receipt: &Receipt, task: &TaskRow, now: DateTime<Utc>) -> DateTime<Utc> {
        (now + TimeDelta::seconds(i64::from(task.heartbeat_timeout_sec)))
            .min(receipt.granted_at + CALLBACK_TOKEN_TTL)
    }

    pub(super) fn finish_fact(
        fold: &FoldState,
        task: &TaskRow,
        receipt: &Receipt,
        outcome: TaskOutcome,
        request: Option<&TaskCompletedRequest>,
    ) -> PullResult<OrchestrationEventData> {
        let mut output = request
            .and_then(|r| r.output.clone())
            .filter(|_| outcome == TaskOutcome::Succeeded);
        if let Some(output) = &mut output {
            output.output_visibility_state = None;
            output.published_at = None;
            output.publish_error = None;
        }
        let error = request.and_then(|r| r.error.clone()).map(|mut error| {
            error.retryable = Some(error.effective_retryable());
            error
        });
        let partial_progress_json = request
            .and_then(|r| r.partial_progress.as_ref())
            .map(serde_json::to_string)
            .transpose()
            .map_err(|error| crate::error::Error::serialization(error.to_string()))?;
        Ok(OrchestrationEventData::TaskCompletionRecorded {
            run_id: task.run_id.clone(),
            task_key: task.task_key.clone(),
            attempt: task.attempt,
            attempt_id: receipt.dispatch.attempt_id.clone(),
            worker_id: receipt.session.clone(),
            outcome,
            materialization_id: output
                .as_ref()
                .and_then(|output| output.materialization_id.clone()),
            error_message: error
                .as_ref()
                .map(|error| error.message.clone())
                .or_else(|| {
                    (request.is_none() && outcome != TaskOutcome::Succeeded)
                        .then(|| "execution lease expired".to_string())
                }),
            output,
            error,
            metrics: request.and_then(|r| r.metrics.clone()),
            cancelled_during_phase: request.and_then(|r| r.cancelled_during_phase.clone()),
            partial_progress_json,
            asset_key: task.asset_key.clone(),
            partition_key: task.partition_key.clone(),
            code_version: fold
                .runs
                .get(&task.run_id)
                .and_then(|run| run.code_version.clone()),
            output_visibility: None,
        })
    }
}

fn ended_hold() -> PullError {
    PullError::Conflict("managed Delta reader hold ended")
}
