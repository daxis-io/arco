use super::*;
use crate::orchestration::{
    accepted_plan::plan_path,
    compactor::{
        DeltaDeletions, RetentionLimits, RunState,
        fold::{TimerRow, TimerState, TimerType},
    },
};
use crate::paths::orchestration_manifest_pointer_path;

fn host(clock: &ManualClock, storage: &ScopedStorage) -> WorkerPull {
    let mut host = clock.attach(WorkerPull::new(storage.clone(), config()).unwrap());
    host.compactor = host.compactor.with_retention_limits(RetentionLimits {
        terminal_run_days: 1,
    });
    host.with_selected_terminal_replay()
}

async fn finish(
    host: &WorkerPull,
    mut accepted: AcceptedRunPlan,
    outcome: WorkerOutcome,
) -> (AcceptedRunPlan, Box<ClaimGrant>) {
    let OrchestrationEventData::PlanCreated { tasks, .. } = &mut accepted.events[1].data else {
        panic!("expected plan");
    };
    tasks[0].max_attempts = 1;
    let run_id = validate_pull_plan(&accepted).unwrap().run_id;
    host.accept_plan(&accepted).await.unwrap();
    let claim = grant(host.claim("left", run_id).await.unwrap());
    assert_eq!(claim.envelope.run_id, run_id);
    assert_eq!(
        callback(host, &claim, "started", &started_request(&claim, "left"))
            .await
            .0,
        StatusCode::OK
    );
    let mut request = completed_request(&claim, "left");
    request.outcome = outcome;
    assert_eq!(
        callback(host, &claim, "completed", &request).await.0,
        StatusCode::OK
    );
    (accepted, claim)
}

async fn advance_once(host: &WorkerPull) -> PullResult<()> {
    let lock = DistributedLock::new(
        host.storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );
    let guard = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
    let result = Box::pin(host.transact_locked(
        true,
        guard.fencing_token().sequence(),
        None,
        None,
        &mut |fold, state, now, _| host.prepare_advance(fold, state, now),
    ))
    .await;
    guard.release().await.unwrap();
    result.map(|_| ())
}

async fn version(storage: &ScopedStorage, path: &str) -> String {
    storage.head_raw(path).await.unwrap().unwrap().version
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn selected_terminal_states_follow_real_expiry_and_survive_later_compaction() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let clock = ManualClock::new();
    clock.jump(60);
    let opted_in = host(&clock, &storage);
    let mut cases = Vec::new();
    for (id, outcome, expected) in [
        ("succeeded", WorkerOutcome::Succeeded, RunState::Succeeded),
        ("failed", WorkerOutcome::Failed, RunState::Failed),
        ("cancelled", WorkerOutcome::Cancelled, RunState::Cancelled),
    ] {
        let (plan, claim) = Box::pin(finish(&opted_in, plan(id, 1), outcome)).await;
        let path = plan_path(&format!("plan-{id}")).unwrap();
        let frozen_version = version(&storage, &path).await;
        cases.push((id, plan, path, frozen_version, expected, claim));
    }
    let (lost, _) = Box::pin(finish(
        &opted_in,
        plan("lost-plan", 1),
        WorkerOutcome::Succeeded,
    ))
    .await;
    let lost_path = plan_path("plan-lost-plan").unwrap();
    let original = storage.get_raw(&lost_path).await.unwrap();
    storage.delete(&lost_path).await.unwrap();

    // An unrelated ready task moves the real retention frontier in a fenced transaction.
    opted_in.accept_plan(&plan("frontier", 1)).await.unwrap();
    let (before, fold) = opted_in.compactor.load_state().await.unwrap();
    let before_state = before.worker_pull.as_ref().unwrap();
    assert_eq!(before_state.receipts.len(), 4);
    for (id, _, _, _, expected, _) in &cases {
        assert_eq!(fold.runs[*id].state, *expected);
        assert!(before_state.accepted_runs[*id].terminal.is_none());
    }

    clock.jump(TimeDelta::days(1).num_seconds() + 1);
    let pointer = orchestration_manifest_pointer_path();
    let pointer_bytes = storage.get_raw(pointer).await.unwrap();
    let predecessor_version = version(&storage, pointer).await;
    backend.pointer_writes.lock().unwrap().clear();
    backend.arm(Fault::BumpPointerBeforeCas);
    assert!(matches!(
        advance_once(&opted_in).await,
        Err(PullError::Authority(Error::Core(arco_core::Error::PreconditionFailed { message })))
        if message == PULL_RECHECK
    ));
    assert_eq!(storage.get_raw(pointer).await.unwrap(), pointer_bytes);
    let bumped_version = version(&storage, pointer).await;
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().as_slice(),
        [(WritePrecondition::MatchesVersion(expected), WriteResult::PreconditionFailed { current_version })]
            if expected == &predecessor_version && current_version == &bumped_version
    ));
    let (still_selected, still_visible) = opted_in.compactor.load_state().await.unwrap();
    assert_eq!(still_selected.manifest_id, before.manifest_id);
    assert_eq!(still_visible.runs.len(), fold.runs.len());
    assert!(
        still_selected
            .worker_pull
            .unwrap()
            .accepted_runs
            .values()
            .all(|id| id.terminal.is_none())
    );

    advance_once(&opted_in).await.unwrap();
    drop(opted_in);
    let reopened = host(&clock, &storage);
    let (selected, fold) = reopened.compactor.load_state().await.unwrap();
    let del = selected
        .l0_deltas
        .last()
        .unwrap()
        .deletions
        .as_ref()
        .unwrap();
    let deletions: DeltaDeletions =
        serde_json::from_slice(&storage.get_raw(del.path()).await.unwrap()).unwrap();
    let authority = selected.worker_pull.as_ref().unwrap();
    assert!(authority.receipts.is_empty());
    assert_eq!(authority.permits, [None]);
    assert_eq!(authority.last_generation, before_state.last_generation);
    assert_eq!(
        authority.accepted_runs.len(),
        before_state.accepted_runs.len()
    );
    assert_eq!(fold.dispatch_outbox.len(), 1);
    assert!(!fold.runs.contains_key("lost-plan"));
    assert!(authority.accepted_runs["lost-plan"].terminal.is_none());
    storage
        .put_raw(&lost_path, original, WritePrecondition::DoesNotExist)
        .await
        .unwrap();

    let selected_version = version(&storage, pointer).await;
    for (id, plan, path, frozen_version, expected, claim) in &cases {
        assert!(deletions.runs.iter().any(|deleted| deleted == id));
        assert!(
            deletions
                .tasks
                .contains(&(id.to_string(), "task-000".into()))
        );
        let identity = &authority.accepted_runs[*id];
        let verified = load_accepted_run_plan(&storage, id, &identity.plan_id, &identity.sha256)
            .await
            .unwrap();
        assert_eq!(verified.events[0].event_id, plan.events[0].event_id);
        assert_eq!(
            reopened.selected_terminal_state(&selected, &fold, &verified, &identity.sha256),
            Some(*expected)
        );
        assert_eq!(
            reopened.accept_plan(&verified).await.unwrap(),
            selected.revision_ulid
        );
        assert_eq!(&version(&storage, path).await, frozen_version);
        assert_eq!(
            callback(
                &reopened,
                claim,
                "completed",
                &completed_request(claim, "left")
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
    }
    assert_eq!(version(&storage, pointer).await, selected_version);

    reopened.accept_plan(&plan("later", 1)).await.unwrap();
    let (later, fold) = reopened.compactor.load_state().await.unwrap();
    assert_ne!(later.revision_ulid, selected.revision_ulid);
    for (id, plan, _, _, expected, _) in &cases {
        let digest = &authority.accepted_runs[*id].sha256;
        assert_eq!(
            reopened.selected_terminal_state(&later, &fold, plan, digest),
            Some(*expected)
        );
        assert_eq!(
            reopened.selected_terminal_state(&later, &fold, plan, "wrong"),
            None
        );
    }
    let digest = &authority.accepted_runs["lost-plan"].sha256;
    assert_eq!(
        reopened.selected_terminal_state(&later, &fold, &lost, digest),
        None
    );
}

async fn fill_l0_before_rollover(host: &WorkerPull) {
    let (before, _) = host.compactor.load_state().await.unwrap();
    for slot in before.l0_count + 1..before.l0_limits.max_count {
        host.accept_plan(&plan(&format!("before-rollover-{slot}"), 1))
            .await
            .unwrap();
    }
}

#[allow(clippy::too_many_lines)]
async fn assert_expiry_refuses_pending_receipt_or_missing_frozen_plan(direct_base: bool) {
    let clock = ManualClock::new();
    clock.jump(60);
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let host = host(&clock, &storage);
    for id in ["control", "pending", "missing"] {
        Box::pin(finish(&host, plan(id, 1), WorkerOutcome::Succeeded)).await;
    }
    if direct_base {
        fill_l0_before_rollover(&host).await;
    }
    let (settled, fold) = host.compactor.load_state().await.unwrap();
    let settled = settled.worker_pull.unwrap();
    assert_eq!(host.fixture_settled_tasks(&fold, Some(&settled)).await, 3);

    // Seed stale publication evidence on the compute receipt without changing its plan binding.
    let target = native_plan("fixture-target", "fixture-table")
        .native_delta
        .unwrap();
    Box::pin(host.transact(
        WorkerPull::invocation_deadline(),
        false,
        None,
        |_, authority, now, _| {
            let receipt = authority.receipts.get_mut("pending").unwrap();
            assert_eq!(receipt.phase, Phase::Completed);
            receipt.native_delta_intent = Some(NativeDeltaIntent {
                target: target.clone(),
                stage: NativeDeltaStage {
                    object_version: "fixture-stage".into(),
                    sha256: "a".repeat(64),
                    byte_size: 50,
                },
                commit_key: "fixture-owner-key".into(),
                generation: receipt.generation,
                authorized_at: now,
            });
            Ok(Decision::changed((), Vec::new(), None))
        },
    ))
    .await
    .unwrap();
    storage
        .delete(&plan_path("plan-missing").unwrap())
        .await
        .unwrap();

    let (before, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(
        before.l0_count + 1 == before.l0_limits.max_count,
        direct_base
    );
    let authority = before.worker_pull.as_ref().unwrap();
    assert_eq!(authority.accepted_runs, settled.accepted_runs);
    assert_eq!(host.fixture_settled_tasks(&fold, Some(authority)).await, 1);
    let pending_receipt = &authority.receipts["pending"];
    assert_eq!(pending_receipt.dispatch.run_id, "pending");
    assert!(pending_receipt.publishing_native_delta());

    // Advance the event frontier while the claim receipt is still within its dedup window.
    let mut frontier = plan("expiry-frontier", 1);
    let timestamp = (host.clock)() + TimeDelta::days(1) + TimeDelta::seconds(1);
    let millis = u64::try_from(timestamp.timestamp_millis()).unwrap();
    for (sequence, event) in (0_u128..).zip(&mut frontier.events) {
        event.event_id = Ulid::from_parts(millis, sequence).to_string();
        event.timestamp = timestamp;
    }
    let pointer = orchestration_manifest_pointer_path();
    let predecessor = version(&storage, pointer).await;
    backend.pointer_writes.lock().unwrap().clear();
    let revision = host.accept_plan(&frontier).await.unwrap();
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().as_slice(),
        [(WritePrecondition::MatchesVersion(expected), WriteResult::Success { .. })]
            if expected == &predecessor
    ));

    let (selected, expired) = host.compactor.load_state().await.unwrap();
    assert_eq!(selected.revision_ulid, revision);
    if direct_base {
        assert_eq!(selected.l0_count, 0);
        assert!(selected.l0_deltas.is_empty());
        assert!(selected.base_snapshot.snapshot_id.is_some());
        assert_ne!(
            selected.base_snapshot.snapshot_id,
            before.base_snapshot.snapshot_id
        );
    } else {
        assert_eq!(selected.l0_count, before.l0_count + 1);
        assert_eq!(
            selected.base_snapshot.snapshot_id,
            before.base_snapshot.snapshot_id
        );
        assert!(selected.l0_deltas.last().unwrap().deletions.is_some());
    }
    let selected = selected.worker_pull.unwrap();
    for (id, summary) in [
        ("control", Some(SelectedTerminal::Succeeded)),
        ("pending", None),
        ("missing", None),
    ] {
        assert_eq!(fold.runs[id].state, RunState::Succeeded);
        assert!(fold.tasks.keys().any(|(run, _)| run == id));
        assert!(authority.accepted_runs[id].terminal.is_none());
        assert!(!expired.runs.contains_key(id));
        assert!(expired.tasks.keys().all(|(run, _)| run != id));
        assert_eq!(selected.accepted_runs[id].terminal, summary, "{id}");
    }
    assert_eq!(&selected.receipts["pending"], pending_receipt);
}

#[tokio::test]
async fn direct_base_expiry_refuses_pending_receipt_or_missing_frozen_plan() {
    Box::pin(assert_expiry_refuses_pending_receipt_or_missing_frozen_plan(true)).await;
}

#[tokio::test]
async fn incremental_expiry_refuses_pending_receipt_or_missing_frozen_plan() {
    Box::pin(assert_expiry_refuses_pending_receipt_or_missing_frozen_plan(false)).await;
}

#[tokio::test]
async fn direct_base_expiry_preserves_unrelated_live_native_publication() {
    let clock = ManualClock::new();
    clock.jump(60);
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let table = "9122e377-55dd-4a31-9e54-3e37bb2e5a0b";
    let host = host(&clock, &storage).with_native_delta_table(table.into());
    Box::pin(finish(&host, plan("settled", 1), WorkerOutcome::Succeeded)).await;
    let (_, intent) = Box::pin(select_replacement_native_intent(&host, &clock, table)).await;

    fill_l0_before_rollover(&host).await;
    let (before, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(before.l0_count + 1, before.l0_limits.max_count);
    assert_eq!(fold.runs["settled"].state, RunState::Succeeded);
    assert!(!fold.runs["native"].state.is_terminal());
    assert_eq!(
        host.pending_native_delta().await.unwrap(),
        Some(intent.clone())
    );

    clock.jump(TimeDelta::days(1).num_seconds() + 1);
    let predecessor = version(&storage, orchestration_manifest_pointer_path()).await;
    backend.pointer_writes.lock().unwrap().clear();
    advance_once(&host).await.unwrap();
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().as_slice(),
        [(WritePrecondition::MatchesVersion(expected), WriteResult::Success { .. })]
            if expected == &predecessor
    ));
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert!(selected.l0_deltas.is_empty());
    assert!(selected.base_snapshot.snapshot_id.is_some());
    assert_ne!(
        selected.base_snapshot.snapshot_id,
        before.base_snapshot.snapshot_id
    );
    assert!(!fold.runs.contains_key("settled"));
    assert!(!fold.runs["native"].state.is_terminal());
    let authority = selected.worker_pull.unwrap();
    assert_eq!(
        authority.accepted_runs["settled"].terminal,
        Some(SelectedTerminal::Succeeded)
    );
    assert!(authority.accepted_runs["native"].terminal.is_none());
    assert_eq!(host.pending_native_delta().await.unwrap(), Some(intent));
}

#[tokio::test]
async fn selected_terminal_capture_refuses_incomplete_or_pending_evidence() {
    let clock = ManualClock::new();
    clock.jump(60);
    let storage = storage();
    let host = host(&clock, &storage);
    Box::pin(finish(&host, plan("settled", 1), WorkerOutcome::Succeeded)).await;
    host.accept_plan(&plan("queued", 1)).await.unwrap();
    host.advance().await.unwrap();
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    let before = selected.worker_pull.unwrap();
    let expired = BTreeSet::from(["settled".to_string()]);
    for bad_fold in [
        {
            let mut missing = fold.clone();
            missing.tasks.remove(&("settled".into(), "task-000".into()));
            missing
        },
        {
            let mut disagreeing = fold.clone();
            disagreeing.runs.get_mut("settled").unwrap().tasks_succeeded = 0;
            disagreeing
        },
        {
            let mut pending = fold.clone();
            let dispatch = pending.dispatch_outbox.values_mut().next().unwrap();
            dispatch.run_id = "settled".into();
            pending
        },
        {
            let mut active = fold.clone();
            active
                .tasks
                .get_mut(&("settled".into(), "task-000".into()))
                .unwrap()
                .state = TaskState::Running;
            active
        },
    ] {
        let mut next = before.clone();
        next.capture_expiring_terminal(&storage, &before, &bad_fold, &expired)
            .await;
        assert!(next.accepted_runs["settled"].terminal.is_none());
    }
    let mut active = before.clone();
    active.receipts.get_mut("settled").unwrap().phase = Phase::Active;
    active
        .capture_expiring_terminal(&storage, &before, &fold, &expired)
        .await;
    assert!(active.accepted_runs["settled"].terminal.is_none());

    let mut permitted = before.clone();
    permitted.permits[0] = Some(before.receipts["settled"].generation);
    permitted
        .capture_expiring_terminal(&storage, &before, &fold, &expired)
        .await;
    assert!(permitted.accepted_runs["settled"].terminal.is_none());

    for snapshot_bound in [None, Some(true)] {
        let mut ineligible = before.clone();
        ineligible
            .accepted_runs
            .get_mut("settled")
            .unwrap()
            .snapshot_bound = snapshot_bound;
        let mut next = ineligible.clone();
        next.capture_expiring_terminal(&storage, &ineligible, &fold, &expired)
            .await;
        assert!(next.accepted_runs["settled"].terminal.is_none());
    }
}

#[tokio::test]
async fn selected_terminal_capture_only_checks_timers_for_the_expiring_run() {
    let clock = ManualClock::new();
    clock.jump(60);
    let storage = storage();
    let host = host(&clock, &storage);
    Box::pin(finish(&host, plan("settled", 1), WorkerOutcome::Succeeded)).await;
    let (manifest, mut fold) = host.compactor.load_state().await.unwrap();
    let before = manifest.worker_pull.unwrap();
    let expired = BTreeSet::from(["settled".to_string()]);

    for (run_id, timer_type) in [
        (None, TimerType::Cron),
        (Some("unrelated"), TimerType::Retry),
        (Some("settled"), TimerType::Retry),
    ] {
        let timer = TimerRow {
            timer_id: "fixture-timer".into(),
            cloud_task_id: None,
            timer_type,
            run_id: run_id.map(str::to_owned),
            task_key: run_id.map(|_| "task-000".into()),
            attempt: run_id.map(|_| 1),
            fire_at: (host.clock)(),
            state: TimerState::Scheduled,
            payload: None,
            row_version: fold.runs["settled"].row_version.clone(),
        };
        fold.timers.insert(timer.timer_id.clone(), timer);
        let mut next = before.clone();
        next.capture_expiring_terminal(&storage, &before, &fold, &expired)
            .await;
        assert_eq!(
            next.accepted_runs["settled"].terminal,
            (run_id != Some("settled")).then_some(SelectedTerminal::Succeeded)
        );
    }
}

#[tokio::test]
async fn fixture_budget_credits_settlement_without_selected_capture_binding() {
    let clock = ManualClock::new();
    clock.jump(60);
    let storage = storage();
    let host = host(&clock, &storage);
    let mut unkeyed = plan("unkeyed", 1);
    let trigger = &mut unkeyed.events[0];
    let OrchestrationEventData::RunTriggered { run_key, .. } = &mut trigger.data else {
        panic!("expected trigger");
    };
    *run_key = None;
    trigger.idempotency_key = trigger.data.idempotency_key();
    Box::pin(finish(&host, unkeyed, WorkerOutcome::Succeeded)).await;
    Box::pin(finish(&host, plan("keyed", 1), WorkerOutcome::Succeeded)).await;

    let (selected, mut fold) = host.compactor.load_state().await.unwrap();
    let before = selected.worker_pull.unwrap();
    let expired = BTreeSet::from(["keyed".to_string(), "unkeyed".to_string()]);
    let mut next = before.clone();
    next.capture_expiring_terminal(&storage, &before, &fold, &expired)
        .await;
    assert_eq!(
        next.accepted_runs["keyed"].terminal,
        Some(SelectedTerminal::Succeeded)
    );
    assert!(next.accepted_runs["unkeyed"].terminal.is_none());

    fold.runs.get_mut("keyed").unwrap().triggered_at += TimeDelta::milliseconds(1);
    assert_eq!(host.fixture_settled_tasks(&fold, Some(&before)).await, 2);
    let mut next = before.clone();
    next.capture_expiring_terminal(&storage, &before, &fold, &expired)
        .await;
    assert!(
        next.accepted_runs
            .values()
            .all(|identity| identity.terminal.is_none())
    );
}

#[tokio::test]
async fn selected_terminal_capture_survives_a_wake_acknowledgement_in_the_same_update() {
    let clock = ManualClock::new();
    let storage = storage();
    let host = host(&clock, &storage);
    Box::pin(finish(&host, plan("settled", 1), WorkerOutcome::Succeeded)).await;
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    let mut before = selected.worker_pull.unwrap();
    before.accepted_runs.get_mut("settled").unwrap().wake = Some(ImmediateWake {
        generation: 1,
        delivery_id: wake_delivery_id("settled", 1),
        acceptance_event_id: "event".into(),
        acceptance_revision: Some("revision".into()),
        binding_mac: None,
        pending: true,
        acknowledgement: None,
    });
    let mut next = before.clone();
    let identity = next.accepted_runs.get_mut("settled").unwrap();
    let wake = identity.wake.as_mut().unwrap();
    wake.pending = false;
    wake.acknowledgement = Some(WakeAcknowledgement {
        generation: 1,
        acceptance_revision: "revision".into(),
        dispatched: Vec::new(),
        acknowledged_at: (host.clock)(),
    });
    let expired = BTreeSet::from(["settled".to_string()]);
    next.capture_expiring_terminal(&storage, &before, &fold, &expired)
        .await;
    assert_eq!(
        next.accepted_runs["settled"].terminal,
        Some(SelectedTerminal::Succeeded)
    );
}
