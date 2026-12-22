use super::{Fault, FaultBackend, ManualClock, config, grant, plan};
use crate::orchestration::{
    accepted_plan::{AcceptedRunPlan, load_accepted_run_plan, plan_path},
    compactor::pointer::{ReadPointer, read},
    run_key::{
        FingerprintPolicy, ReservationResult, RunKeyReservation, get_reservation, reservation_path,
        reserve_run_key,
    },
    worker_pull::{
        CancelRunRequest, Decision, Error, MAX_TASKS, OPERATION_TIMEOUT, OrchestrationEventData,
        PULL_RECHECK, PullError, PullResult, PullState, WorkerPull, validate_pull_plan,
    },
};
use arco_core::{
    DistributedLock, ScopedStorage, WritePrecondition, WriteResult, storage::MemoryBackend,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{sync::Arc, time::Duration};

const FULL: &str = "local workspace task budget exhausted";
const DIFFERENT: &str = "run key has a different pending plan";
const ABANDONED: &str = "fixture run key was abandoned";
const RETAINED_FULL: &str = "fixture abandonment record allowance exhausted";
const MAX_ABANDONED: usize = 2;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(in crate::orchestration::worker_pull) struct PendingAdmission {
    tasks: usize,
    plan: Value,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    abandoned: bool,
}

fn frozen(plan: &AcceptedRunPlan) -> PullResult<Value> {
    serde_json::to_value(plan).map_err(|error| Error::serialization(error.to_string()).into())
}

impl PullState {
    pub(in crate::orchestration::worker_pull) fn promote_pending_admission(
        &mut self,
        key: &str,
        plan: &AcceptedRunPlan,
    ) -> PullResult<usize> {
        if let Some(pending) = self.fixture_pending_admissions.get(key) {
            if pending.abandoned {
                return Err(PullError::Conflict(ABANDONED));
            }
            if pending.plan != frozen(plan)? {
                return Err(PullError::Conflict(DIFFERENT));
            }
            self.fixture_pending_admissions.remove(key);
        }
        Ok(self.pending_tasks())
    }

    fn pending_tasks(&self) -> usize {
        self.fixture_pending_admissions
            .values()
            .filter(|entry| !entry.abandoned)
            .map(|entry| entry.tasks)
            .sum()
    }

    fn abandoned_count(&self) -> usize {
        self.fixture_pending_admissions
            .values()
            .filter(|entry| entry.abandoned)
            .count()
    }
}

async fn charge(host: &WorkerPull, plan: &AcceptedRunPlan) -> PullResult<()> {
    let candidate = validate_pull_plan(plan)?;
    let frozen = frozen(plan)?;
    host.transact(
        WorkerPull::invocation_deadline(),
        false,
        None,
        |fold, state, _, _| {
            if let Some(pending) = state.fixture_pending_admissions.get(candidate.key) {
                if pending.abandoned {
                    return Err(PullError::Conflict(ABANDONED));
                }
                return if pending.plan == frozen {
                    Ok(Decision::unchanged(()))
                } else {
                    Err(PullError::Conflict(DIFFERENT))
                };
            }
            if state
                .accepted_runs
                .values()
                .any(|run| run.key == candidate.key)
                || fold.idempotency_keys.contains_key(candidate.key)
            {
                return Err(PullError::Conflict("run key already selected"));
            }
            if state.abandoned_count() >= MAX_ABANDONED {
                return Err(PullError::Conflict(RETAINED_FULL));
            }
            let charged = state
                .accepted_runs
                .values()
                .map(|run| run.tasks)
                .sum::<usize>()
                + state.pending_tasks();
            if charged + candidate.task_count > MAX_TASKS {
                return Err(PullError::Conflict(FULL));
            }
            state.fixture_pending_admissions.insert(
                candidate.key.to_owned(),
                PendingAdmission {
                    tasks: candidate.task_count,
                    plan: frozen.clone(),
                    abandoned: false,
                },
            );
            Ok(Decision::changed((), Vec::new(), None))
        },
    )
    .await?;
    Ok(())
}

async fn stage(storage: &ScopedStorage, plan: &AcceptedRunPlan) -> RunKeyReservation {
    let candidate = validate_pull_plan(plan).unwrap();
    let [run, planned] = plan.events.as_slice() else {
        panic!("expected run and plan events");
    };
    let OrchestrationEventData::RunTriggered {
        run_key: Some(key), ..
    } = &run.data
    else {
        panic!("expected keyed trigger");
    };
    let sha256 = plan
        .persist(storage, candidate.run_id, candidate.plan_id)
        .await
        .unwrap();
    let reservation = RunKeyReservation {
        run_key: key.clone(),
        run_id: candidate.run_id.to_owned(),
        plan_id: candidate.plan_id.to_owned(),
        event_id: run.event_id.clone(),
        plan_event_id: Some(planned.event_id.clone()),
        request_fingerprint: Some("fixture-intent".to_owned()),
        accepted_plan_sha256: Some(sha256),
        created_at: run.timestamp,
    };
    let result = reserve_run_key(storage, &reservation, FingerprintPolicy::lenient())
        .await
        .unwrap();
    match result {
        ReservationResult::Reserved => {}
        ReservationResult::AlreadyExists(existing) => {
            assert_eq!(
                serde_json::to_value(existing).unwrap(),
                serde_json::to_value(&reservation).unwrap()
            );
        }
        ReservationResult::FingerprintMismatch { .. } => panic!("unexpected reservation conflict"),
    }
    reservation
}

async fn replay_reservation(
    host: &WorkerPull,
    reservation: &RunKeyReservation,
) -> PullResult<String> {
    let plan = load_accepted_run_plan(
        &host.storage,
        &reservation.run_id,
        &reservation.plan_id,
        reservation.accepted_plan_sha256.as_deref().unwrap(),
    )
    .await?;
    assert_eq!(plan.events[0].event_id, reservation.event_id);
    assert_eq!(
        Some(&plan.events[1].event_id),
        reservation.plan_event_id.as_ref()
    );
    assert!(
        plan.events
            .iter()
            .all(|event| event.timestamp == reservation.created_at)
    );
    host.accept_plan(&plan).await
}

async fn promote(host: &WorkerPull, key: &str) -> PullResult<String> {
    let (manifest, _) = host.compactor.load_state().await?;
    let state = manifest.worker_pull.unwrap();
    let event_key = format!("run:{key}");
    let reservation = if let Some(pending) = state.fixture_pending_admissions.get(&event_key) {
        if pending.abandoned {
            return Err(PullError::Conflict(ABANDONED));
        }
        let plan = serde_json::from_value(pending.plan.clone()).unwrap();
        stage(&host.storage, &plan).await
    } else {
        let reservation = get_reservation(&host.storage, key).await?.unwrap();
        let selected = &state.accepted_runs[&reservation.run_id];
        assert_eq!(selected.plan_id, reservation.plan_id);
        assert_eq!(selected.key, event_key);
        reservation
    };
    replay_reservation(host, &reservation).await
}

fn keyed_plan(key: &str, tasks: usize) -> AcceptedRunPlan {
    let mut plan = plan(key, tasks);
    plan.events[1].timestamp = plan.events[0].timestamp;
    plan.with_rivers_retry_policy().unwrap()
}

async fn submit(host: &WorkerPull, key: &str) -> PullResult<String> {
    charge(host, &keyed_plan(key, 1)).await?;
    promote(host, key).await
}

async fn assert_inventory(storage: &ScopedStorage, keys: &[&str]) {
    let mut paths = Vec::new();
    for prefix in ["accepted_plans/", "run_keys/"] {
        paths.extend(
            storage
                .list_meta(prefix)
                .await
                .unwrap()
                .into_iter()
                .map(|entry| entry.path.as_str().to_owned()),
        );
    }
    paths.sort_unstable();
    let mut expected: Vec<_> = keys
        .iter()
        .flat_map(|key| {
            [
                format!("accepted_plans/plan-{key}.json"),
                reservation_path(key),
            ]
        })
        .collect();
    expected.sort_unstable();
    assert_eq!(paths, expected);
}

async fn pointer_version(storage: &ScopedStorage) -> String {
    storage
        .head_raw(crate::paths::orchestration_manifest_pointer_path())
        .await
        .unwrap()
        .unwrap()
        .version
}

#[derive(Debug, PartialEq, Eq)]
enum Recovery {
    Accepted,
    Abandoned,
}

// Candidate fixture policy. The caller supplies the fence of the exact promoter
// deliberately revoked by the test. There is no production abandonment authority here.
async fn reconcile(
    host: &WorkerPull,
    plan: &AcceptedRunPlan,
    reservation: Option<&RunKeyReservation>,
    revoked_fence: Option<u64>,
) -> PullResult<Recovery> {
    let candidate = validate_pull_plan(plan)?;
    if let Some(reservation) = reservation {
        assert_eq!(candidate.run_id, reservation.run_id);
        assert_eq!(candidate.plan_id, reservation.plan_id);
        assert_eq!(plan.events[0].event_id, reservation.event_id);
        assert_eq!(
            Some(&plan.events[1].event_id),
            reservation.plan_event_id.as_ref()
        );
    }
    let frozen = frozen(plan)?;
    let selected = host
        .transact(
            WorkerPull::invocation_deadline(),
            false,
            None,
            |fold, state, _, fence| {
                if let Some(accepted) = state.accepted_runs.get(candidate.run_id)
                    && accepted.key == candidate.key
                    && accepted.plan_id == candidate.plan_id
                    && Some(accepted.sha256.as_str())
                        == reservation.and_then(|record| record.accepted_plan_sha256.as_deref())
                {
                    return Ok(Decision::unchanged(Recovery::Accepted));
                }
                if state.accepted_runs.contains_key(candidate.run_id)
                    || state
                        .accepted_runs
                        .values()
                        .any(|run| run.key == candidate.key)
                    || fold.runs.contains_key(candidate.run_id)
                    || plan
                        .events
                        .iter()
                        .any(|event| fold.idempotency_keys.contains_key(&event.idempotency_key))
                {
                    return Err(PullError::Conflict(
                        "fixture found conflicting selected acceptance",
                    ));
                }
                let retained = state.abandoned_count();
                let pending = state
                    .fixture_pending_admissions
                    .get_mut(candidate.key)
                    .filter(|pending| pending.plan == frozen)
                    .ok_or(PullError::Conflict(DIFFERENT))?;
                if pending.abandoned {
                    return Ok(Decision::unchanged(Recovery::Abandoned));
                }
                if !host.pointer_claim_enabled || revoked_fence.is_none_or(|old| old >= fence) {
                    return Err(PullError::Retryable("fixture promoter has not been fenced"));
                }
                if retained >= MAX_ABANDONED {
                    return Err(PullError::Conflict(RETAINED_FULL));
                }
                pending.abandoned = true;
                Ok(Decision::changed(Recovery::Abandoned, Vec::new(), None))
            },
        )
        .await?;
    Ok(selected.value)
}

async fn seed_to_last_slot(host: &WorkerPull) {
    let seed = stage(&host.storage, &keyed_plan("legacy-seed", MAX_TASKS - 1)).await;
    let seed = get_reservation(&host.storage, &seed.run_key)
        .await
        .unwrap()
        .unwrap();
    replay_reservation(host, &seed).await.unwrap();
    host.cancel_run(CancelRunRequest {
        run_id: seed.run_id,
        reason: None,
        requested_by: "operator".into(),
    })
    .await
    .unwrap();
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn pending_admission_last_slot_recovers_across_selection_faults() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let clock = ManualClock::new();
    let reopen = || clock.attach(WorkerPull::new(backend.scope(), config()).unwrap());
    let host = reopen();
    Box::pin(seed_to_last_slot(&host)).await;

    backend.arm(Fault::Before);
    let winner = keyed_plan("winner", 1);
    assert!(charge(&host, &winner).await.is_err());
    let (manifest, _) = host.compactor.load_state().await.unwrap();
    assert!(
        manifest
            .worker_pull
            .unwrap()
            .fixture_pending_admissions
            .is_empty()
    );
    assert_inventory(&host.storage, &["legacy-seed"]).await;

    Box::pin(assert_last_slot_race(&backend, &host, &reopen(), &winner)).await;

    backend.arm(Fault::Before);
    assert!(promote(&host, "winner").await.is_err());
    let original = get_reservation(&host.storage, "winner")
        .await
        .unwrap()
        .unwrap();
    assert_inventory(&host.storage, &["legacy-seed", "winner"]).await;
    drop(host);

    let host = reopen();
    let charged_revision = Box::pin(assert_legacy_reservation_refused(&host, &winner)).await;
    assert!(matches!(
        submit(&host, "loser").await,
        Err(PullError::Conflict(FULL))
    ));
    let mut changed = winner.clone();
    changed
        .task_payloads
        .insert("task-000".into(), serde_json::json!({"work": "changed"}));
    assert!(matches!(
        charge(&host, &changed).await,
        Err(PullError::Conflict(DIFFERENT))
    ));

    backend.arm(Fault::After);
    assert!(promote(&host, "winner").await.is_err());
    drop(host);
    let host = reopen();
    let (selected, selected_fold) = host.compactor.load_state().await.unwrap();
    assert_ne!(selected.revision_ulid, charged_revision);
    let acceptance = &selected.worker_pull.as_ref().unwrap().accepted_runs[&original.run_id];
    assert_eq!(acceptance.plan_id, original.plan_id);
    assert_eq!(
        Some(acceptance.sha256.as_str()),
        original.accepted_plan_sha256.as_deref()
    );
    assert_eq!(
        selected_fold.runs[&original.run_id].plan_id,
        original.plan_id
    );
    assert_eq!(
        selected_fold.idempotency_keys[&winner.events[0].idempotency_key].event_id,
        original.event_id
    );
    assert_eq!(
        Some(&selected_fold.idempotency_keys[&winner.events[1].idempotency_key].event_id),
        original.plan_event_id.as_ref()
    );
    let selected_version = pointer_version(&host.storage).await;
    assert_eq!(
        Box::pin(reconcile(&host, &winner, Some(&original), None))
            .await
            .unwrap(),
        Recovery::Accepted
    );
    assert_eq!(pointer_version(&host.storage).await, selected_version);
    assert_eq!(
        promote(&host, "winner").await.unwrap(),
        selected.revision_ulid
    );
    let claimed = grant(host.claim("left", "winner-claim").await.unwrap());
    assert_eq!(claimed.envelope.run_id, original.run_id);
    let (before, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(fold.runs["winner"].plan_id, original.plan_id);
    let state = before.worker_pull.unwrap();
    assert_eq!(&state.accepted_runs[&original.run_id], acceptance);
    assert!(state.fixture_pending_admissions.is_empty());
    assert_eq!(
        state
            .accepted_runs
            .values()
            .map(|run| run.tasks)
            .sum::<usize>(),
        MAX_TASKS
    );

    for key in ["loser", "next-loser", "another-loser"] {
        assert!(matches!(
            submit(&host, key).await,
            Err(PullError::Conflict(FULL))
        ));
        assert_eq!(
            promote(&host, "winner").await.unwrap(),
            before.revision_ulid
        );
    }
    let replay = grant(host.claim("left", "winner-claim").await.unwrap());
    assert_eq!(
        serde_json::to_value(replay).unwrap(),
        serde_json::to_value(&claimed).unwrap()
    );
    let (after, after_fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(after.revision_ulid, before.revision_ulid);
    assert_eq!(after.worker_pull.unwrap().receipts, state.receipts);
    assert_eq!(after_fold.dispatch_outbox, fold.dispatch_outbox);
    let winner_dispatches: Vec<_> = after_fold
        .dispatch_outbox
        .values()
        .filter(|row| row.run_id == original.run_id)
        .collect();
    assert_eq!(winner_dispatches.len(), 1);
    assert_eq!(
        winner_dispatches[0].dispatch_id,
        claimed.envelope.dispatch_id
    );
    assert_eq!(
        serde_json::to_value(
            get_reservation(&host.storage, "winner")
                .await
                .unwrap()
                .unwrap()
        )
        .unwrap(),
        serde_json::to_value(original).unwrap()
    );
    assert_inventory(&host.storage, &["legacy-seed", "legacy-refused", "winner"]).await;
}

async fn assert_legacy_reservation_refused(host: &WorkerPull, winner: &AcceptedRunPlan) -> String {
    let pointer = pointer_version(&host.storage).await;
    let (before, fold) = host.compactor.load_state().await.unwrap();
    assert!(!fold.runs.contains_key("winner"));
    let state = before.worker_pull.unwrap();
    assert_eq!(state.fixture_pending_admissions.len(), 1);
    assert_eq!(
        state.fixture_pending_admissions["run:winner"].plan,
        frozen(winner).unwrap()
    );
    assert_eq!(state.pending_tasks(), 1);

    let uncharged = keyed_plan("legacy-refused", 1);
    let accepted: usize = state.accepted_runs.values().map(|run| run.tasks).sum();
    assert_eq!(
        accepted + validate_pull_plan(&uncharged).unwrap().task_count,
        MAX_TASKS
    );
    // The legacy route stages both objects before the real acceptance budget check.
    let reservation = stage(&host.storage, &uncharged).await;
    assert!(matches!(
        replay_reservation(host, &reservation).await,
        Err(PullError::Conflict(FULL))
    ));
    assert_eq!(pointer_version(&host.storage).await, pointer);
    let (after, after_fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(after.revision_ulid, before.revision_ulid);
    assert!(!after_fold.runs.contains_key("legacy-refused"));
    assert_eq!(after_fold.dispatch_outbox, fold.dispatch_outbox);
    let after = after.worker_pull.unwrap();
    assert_eq!(after.fixture_pending_admissions.len(), 1);
    assert_eq!(
        after.fixture_pending_admissions["run:winner"].plan,
        frozen(winner).unwrap()
    );
    assert_eq!(after.pending_tasks(), 1);
    assert_eq!(after.permits, state.permits);
    assert_eq!(after.receipts, state.receipts);
    assert_inventory(&host.storage, &["legacy-seed", "legacy-refused", "winner"]).await;
    before.revision_ulid
}

#[tokio::test]
async fn pending_admission_replays_after_lost_charge_acknowledgement() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let clock = ManualClock::new();
    let reopen = || clock.attach(WorkerPull::new(backend.scope(), config()).unwrap());
    let host = reopen();
    let winner = keyed_plan("winner", 1);
    let before = pointer_version(&host.storage).await;
    backend.arm(Fault::After);
    assert!(charge(&host, &winner).await.is_err());
    drop(host);

    let host = reopen();
    let selected = pointer_version(&host.storage).await;
    assert_ne!(selected, before);
    assert_inventory(&host.storage, &[]).await;
    charge(&host, &winner).await.unwrap();
    assert_eq!(pointer_version(&host.storage).await, selected);
    let (manifest, fold) = host.compactor.load_state().await.unwrap();
    let state = manifest.worker_pull.unwrap();
    assert_eq!(state.fixture_pending_admissions.len(), 1);
    assert_eq!(
        state.fixture_pending_admissions["run:winner"].plan,
        frozen(&winner).unwrap()
    );
    assert_eq!(state.pending_tasks(), 1);
    assert!(state.accepted_runs.is_empty());
    assert!(state.receipts.is_empty());
    assert_eq!(state.permits, [None]);
    assert!(fold.runs.is_empty());
    assert!(fold.dispatch_outbox.is_empty());
    assert_inventory(&host.storage, &[]).await;
}

async fn assert_last_slot_race(
    backend: &FaultBackend,
    host: &WorkerPull,
    contender: &WorkerPull,
    winner: &AcceptedRunPlan,
) {
    // Hold the Flow lock while the distinct contender starts acquiring it.
    backend.arm(Fault::Pause);
    let race = async {
        tokio::time::timeout(Duration::from_secs(5), backend.arrived.notified())
            .await
            .unwrap();
        let competing = submit(contender, "loser");
        tokio::pin!(competing);
        assert!(futures::poll!(competing.as_mut()).is_pending());
        assert_inventory(&host.storage, &["legacy-seed"]).await;
        backend.resume.notify_one();
        competing.await
    };
    let (winner_result, loser_result) = tokio::join!(charge(host, winner), race);
    winner_result.unwrap();
    assert!(matches!(loser_result, Err(PullError::Conflict(FULL))));
    assert_inventory(&host.storage, &["legacy-seed"]).await;
}

fn claimed_host(backend: &Arc<FaultBackend>, clock: &ManualClock) -> WorkerPull {
    clock.attach(
        WorkerPull::new(backend.scope(), config())
            .unwrap()
            .with_pointer_takeover_fence(),
    )
}

async fn assert_accounting(
    host: &WorkerPull,
    accepted: usize,
    pending: usize,
    retained: usize,
) -> String {
    let (manifest, _) = host.compactor.load_state().await.unwrap();
    let state = manifest.worker_pull.unwrap();
    assert_eq!(
        state
            .accepted_runs
            .values()
            .map(|run| run.tasks)
            .sum::<usize>(),
        accepted
    );
    assert_eq!(state.pending_tasks(), pending);
    assert_eq!(state.abandoned_count(), retained);
    manifest.revision_ulid
}

fn assert_read_failed(result: PullResult<Recovery>) {
    assert!(matches!(
        result,
        Err(PullError::Authority(Error::Core(arco_core::Error::Storage { message, .. })))
            if message == "fixture: selected pointer read failed"
    ));
}

// A fresh host reopens the same in-process store. Only the old promoter's final CAS
// is delayed. The fixture explicitly revokes its lease and lets that CAS still arrive.
#[tokio::test]
async fn abandoned_admission_releases_one_slot_and_fences_the_late_promoter() {
    let backend =
        Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())).with_bound_pointer_reads());
    let clock = ManualClock::new();
    let host = claimed_host(&backend, &clock);
    Box::pin(seed_to_last_slot(&host)).await;
    let pending = keyed_plan("abandoned", 1);
    charge(&host, &pending).await.unwrap();
    let charged_revision = assert_accounting(&host, MAX_TASKS - 1, 1, 0).await;
    let reservation = stage(&host.storage, &pending).await;
    assert_inventory(&host.storage, &["legacy-seed", "abandoned"]).await;
    assert!(matches!(
        reconcile(&host, &pending, Some(&reservation), None).await,
        Err(PullError::Retryable("fixture promoter has not been fenced"))
    ));

    backend.arm(Fault::ArmPausePublication);
    let (late, (stale_version, replacement_version, replacement_revision)) = tokio::join!(
        replay_reservation(&host, &reservation),
        Box::pin(recover_and_replace(
            &backend,
            &clock,
            &pending,
            &reservation,
            &charged_revision
        ))
    );
    assert!(matches!(
        late,
        Err(PullError::Authority(Error::Core(arco_core::Error::PreconditionFailed { message })))
            if message == PULL_RECHECK
    ));
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().last().unwrap(),
        (WritePrecondition::MatchesVersion(expected), WriteResult::PreconditionFailed { current_version })
            if expected == &stale_version && current_version == &replacement_version
    ));
    drop(host);

    let host = claimed_host(&backend, &clock);
    assert_eq!(
        assert_accounting(&host, MAX_TASKS, 0, 1).await,
        replacement_revision
    );
    assert!(matches!(
        replay_reservation(&host, &reservation).await,
        Err(PullError::Conflict(ABANDONED))
    ));
    let dispatch = grant(host.claim("left", "replacement-claim").await.unwrap());
    assert_eq!(dispatch.envelope.run_id, "replacement");
    let (manifest, fold) = host.compactor.load_state().await.unwrap();
    assert!(
        !manifest
            .worker_pull
            .unwrap()
            .accepted_runs
            .contains_key("abandoned")
    );
    assert!(!fold.runs.contains_key("abandoned"));
    assert_eq!(fold.dispatch_outbox.len(), 1);
    assert_eq!(
        fold.dispatch_outbox[&dispatch.envelope.dispatch_id].run_id,
        "replacement"
    );
    assert_inventory(&host.storage, &["legacy-seed", "abandoned", "replacement"]).await;
}

async fn recover_and_replace(
    backend: &Arc<FaultBackend>,
    clock: &ManualClock,
    pending: &AcceptedRunPlan,
    reservation: &RunKeyReservation,
    charged_revision: &str,
) -> (String, String, String) {
    tokio::time::timeout(OPERATION_TIMEOUT, backend.arrived.notified())
        .await
        .unwrap();
    let host = claimed_host(backend, clock);
    let old = read(&host.storage, ReadPointer::Claim).await.unwrap();
    let stale_version = old.physical_version.unwrap();
    let revoked_fence = Some(old.decoded.claim().unwrap().0.get());
    let (_, _, condition) = backend.delayed_put.lock().unwrap().take().unwrap();
    assert!(
        matches!(condition, WritePrecondition::MatchesVersion(version) if version == stale_version)
    );
    DistributedLock::new(
        host.storage.backend().clone(),
        crate::paths::orchestration_compaction_lock_path(),
    )
    .with_acquisition_identity()
    .force_break()
    .await
    .unwrap();

    backend.arm(Fault::Read);
    assert_read_failed(reconcile(&host, pending, Some(reservation), revoked_fence).await);
    assert_eq!(pointer_version(&host.storage).await, stale_version);
    assert_eq!(
        assert_accounting(&host, MAX_TASKS - 1, 1, 0).await,
        charged_revision
    );
    assert!(matches!(
        submit(&host, "replacement").await,
        Err(PullError::Conflict(FULL))
    ));
    assert_inventory(&host.storage, &["legacy-seed", "abandoned"]).await;

    backend.arm(Fault::ArmPublicationReadBack);
    assert_read_failed(reconcile(&host, pending, Some(reservation), revoked_fence).await);
    drop(host);
    let host = claimed_host(backend, clock);
    let released_revision = assert_accounting(&host, MAX_TASKS - 1, 0, 1).await;
    assert_ne!(released_revision, charged_revision);
    assert_eq!(
        reconcile(&host, pending, Some(reservation), revoked_fence)
            .await
            .unwrap(),
        Recovery::Abandoned
    );
    assert_eq!(
        assert_accounting(&host, MAX_TASKS - 1, 0, 1).await,
        released_revision
    );
    assert!(matches!(
        charge(&host, pending).await,
        Err(PullError::Conflict(ABANDONED))
    ));
    assert!(matches!(
        replay_reservation(&host, reservation).await,
        Err(PullError::Conflict(ABANDONED))
    ));

    let replacement_revision = submit(&host, "replacement").await.unwrap();
    assert!(matches!(
        submit(&host, "extra").await,
        Err(PullError::Conflict(FULL))
    ));
    let replacement_version = pointer_version(&host.storage).await;
    assert_eq!(
        assert_accounting(&host, MAX_TASKS, 0, 1).await,
        replacement_revision
    );
    backend.resume.notify_one();
    (stale_version, replacement_version, replacement_revision)
}

// Model a promoter that gives up its lease without publishing a proposal.
async fn retired_promoter_fence(host: &WorkerPull) -> u64 {
    host.transact(
        WorkerPull::invocation_deadline(),
        false,
        None,
        |_, _, _, fence| Ok(Decision::unchanged(fence)),
    )
    .await
    .unwrap()
    .value
}

async fn assert_unstaged(storage: &ScopedStorage, plan_id: &str, key: &str) {
    for path in [plan_path(plan_id).unwrap(), reservation_path(key)] {
        assert!(storage.head_raw(&path).await.unwrap().is_none(), "{path}");
    }
}

#[tokio::test]
async fn promoter_observing_abandonment_does_not_stage() {
    let backend =
        Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())).with_bound_pointer_reads());
    let clock = ManualClock::new();
    let host = claimed_host(&backend, &clock);
    Box::pin(seed_to_last_slot(&host)).await;
    let key = "unstaged";
    let pending = keyed_plan(key, 1);
    let plan_id = validate_pull_plan(&pending).unwrap().plan_id;
    charge(&host, &pending).await.unwrap();
    let charged_revision = assert_accounting(&host, MAX_TASKS - 1, 1, 0).await;
    assert_unstaged(&host.storage, plan_id, key).await;
    let retired_fence = retired_promoter_fence(&host).await;

    let equal_fence = retired_fence + 1;
    assert!(matches!(
        reconcile(&host, &pending, None, Some(equal_fence)).await,
        Err(PullError::Retryable("fixture promoter has not been fenced"))
    ));
    let observed = read(&host.storage, ReadPointer::Claim).await.unwrap();
    assert_eq!(observed.decoded.claim().unwrap().0.get(), equal_fence);
    assert_eq!(
        assert_accounting(&host, MAX_TASKS - 1, 1, 0).await,
        charged_revision
    );
    assert_eq!(
        reconcile(&host, &pending, None, Some(retired_fence))
            .await
            .unwrap(),
        Recovery::Abandoned
    );
    drop(host);

    let host = claimed_host(&backend, &clock);
    assert_accounting(&host, MAX_TASKS - 1, 0, 1).await;
    submit(&host, "replacement").await.unwrap();
    let dispatch = grant(host.claim("left", "replacement-claim").await.unwrap());
    assert_eq!(dispatch.envelope.run_id, "replacement");
    let before_revision = assert_accounting(&host, MAX_TASKS, 0, 1).await;
    let before_version = pointer_version(&host.storage).await;
    let (_, before_fold) = host.compactor.load_state().await.unwrap();
    // The acceptance fence alone would still reject, after stage created both objects.
    assert_unstaged(&host.storage, plan_id, key).await;

    assert!(matches!(
        promote(&host, key).await,
        Err(PullError::Conflict(ABANDONED))
    ));
    assert_unstaged(&host.storage, plan_id, key).await;
    assert_eq!(pointer_version(&host.storage).await, before_version);
    let (after, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(after.revision_ulid, before_revision);
    assert_eq!(fold.dispatch_outbox, before_fold.dispatch_outbox);
}

#[tokio::test]
async fn abandonment_allowance_exhaustion_keeps_fences_and_allows_settlement() {
    let backend =
        Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())).with_bound_pointer_reads());
    let clock = ManualClock::new();
    let host = claimed_host(&backend, &clock);
    submit(&host, "accepted").await.unwrap();
    let mut promoters = Vec::new();
    for key in ["retired-a", "retired-b", "still-pending"] {
        let plan = keyed_plan(key, 1);
        charge(&host, &plan).await.unwrap();
        let reservation = stage(&host.storage, &plan).await;
        promoters.push((plan, reservation, retired_promoter_fence(&host).await));
    }
    let (pending, reservation, fence) = promoters.pop().unwrap();
    assert_eq!(promoters.len(), MAX_ABANDONED);
    for (plan, reservation, fence) in &promoters {
        assert_eq!(
            reconcile(&host, plan, Some(reservation), Some(*fence))
                .await
                .unwrap(),
            Recovery::Abandoned
        );
    }
    drop(host);

    let host = claimed_host(&backend, &clock);
    let exhausted = assert_accounting(&host, 1, 1, MAX_ABANDONED).await;
    assert!(matches!(
        submit(&host, "new").await,
        Err(PullError::Conflict(RETAINED_FULL))
    ));
    assert!(matches!(
        reconcile(&host, &pending, Some(&reservation), Some(fence)).await,
        Err(PullError::Conflict(RETAINED_FULL))
    ));
    for (plan, reservation, fence) in &promoters {
        assert_eq!(
            reconcile(&host, plan, Some(reservation), Some(*fence))
                .await
                .unwrap(),
            Recovery::Abandoned
        );
        assert!(matches!(
            replay_reservation(&host, reservation).await,
            Err(PullError::Conflict(ABANDONED))
        ));
    }
    assert_eq!(promote(&host, "accepted").await.unwrap(), exhausted);
    replay_reservation(&host, &reservation).await.unwrap();
    host.cancel_run(CancelRunRequest {
        run_id: "accepted".into(),
        reason: None,
        requested_by: "operator".into(),
    })
    .await
    .unwrap();
    let settled = assert_accounting(&host, 2, 0, MAX_ABANDONED).await;
    assert_eq!(promote(&host, "accepted").await.unwrap(), settled);
    assert_inventory(
        &host.storage,
        &["accepted", "retired-a", "retired-b", "still-pending"],
    )
    .await;
}
