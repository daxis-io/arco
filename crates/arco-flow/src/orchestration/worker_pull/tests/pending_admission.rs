use super::{Fault, FaultBackend, ManualClock, config, grant, plan};
use crate::orchestration::{
    accepted_plan::{AcceptedRunPlan, load_accepted_run_plan},
    run_key::{
        FingerprintPolicy, ReservationResult, RunKeyReservation, get_reservation, reservation_path,
        reserve_run_key,
    },
    worker_pull::{
        CancelRunRequest, Decision, Error, MAX_TASKS, OrchestrationEventData, PullError,
        PullResult, PullState, WorkerPull, validate_pull_plan,
    },
};
use arco_core::{ScopedStorage, storage::MemoryBackend};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{sync::Arc, time::Duration};

const FULL: &str = "local workspace task budget exhausted";
const DIFFERENT: &str = "run key has a different pending plan";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(in crate::orchestration::worker_pull) struct PendingAdmission {
    tasks: usize,
    plan: Value,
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
            .map(|entry| entry.tasks)
            .sum()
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

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn pending_admission_last_slot_recovers_across_selection_faults() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let clock = ManualClock::new();
    let reopen = || clock.attach(WorkerPull::new(backend.scope(), config()).unwrap());
    // Seed the legacy layout with current writers before opening the coordinator.
    let seed = stage(&backend.scope(), &keyed_plan("legacy-seed", MAX_TASKS - 1)).await;
    let seed = get_reservation(&backend.scope(), &seed.run_key)
        .await
        .unwrap()
        .unwrap();
    let host = reopen();
    replay_reservation(&host, &seed).await.unwrap();
    host.cancel_run(CancelRunRequest {
        run_id: seed.run_id,
        reason: None,
        requested_by: "operator".into(),
    })
    .await
    .unwrap();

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
    let (selected, _) = host.compactor.load_state().await.unwrap();
    assert_ne!(selected.revision_ulid, charged_revision);
    assert_eq!(
        promote(&host, "winner").await.unwrap(),
        selected.revision_ulid
    );
    let claimed = grant(host.claim("left", "winner-claim").await.unwrap());
    assert_eq!(claimed.envelope.run_id, original.run_id);
    let (before, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(fold.runs["winner"].plan_id, original.plan_id);
    let state = before.worker_pull.unwrap();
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
