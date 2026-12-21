use super::*;
use crate::{
    orchestration::{
        compactor::RunState,
        worker_pull::terminal_replay::{INVALID_WAVE, TerminalRef},
    },
    paths::{orchestration_manifest_pointer_path, orchestration_manifest_snapshot_path},
};

fn terminal_host(clock: &ManualClock, storage: &ScopedStorage) -> WorkerPull {
    let mut host = fixture_host(clock, storage);
    host.fixture_terminal_replay = true;
    host.compactor = host.compactor.with_retention_limits(RetentionLimits {
        terminal_run_days: 1,
    });
    host
}

async fn cut_once(host: &WorkerPull, reference: &TerminalRef) -> PullResult<OrchestrationManifest> {
    let lock = DistributedLock::new(
        host.storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );
    let guard = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
    // Expose the outcome of one real pointer CAS before the caller can try again.
    let result = Box::pin(host.transact_locked(
        true,
        guard.fencing_token().sequence(),
        None,
        None,
        &mut |fold, state, now, _| {
            if let Some(selected) = &state.fixture_terminal_wave {
                if selected == reference {
                    return Ok(Decision::unchanged(0));
                }
                return Err(PullError::Conflict("fixture terminal cut already selected"));
            }
            let mut decision = host.prepare_advance(fold, state, now)?;
            assert_eq!(decision.events.len(), MAX_ADVANCE_ITEMS);
            assert!(decision.events.iter().all(|event| matches!(
                event.data,
                OrchestrationEventData::DispatchRequested { .. }
            )));
            decision.fixture_terminal_cut = Some(reference.clone());
            Ok(decision)
        },
    ))
    .await;
    guard.release().await.unwrap();
    result.map(|selected| selected.manifest)
}

async fn pointer_version(storage: &ScopedStorage) -> String {
    storage
        .head_raw(orchestration_manifest_pointer_path())
        .await
        .unwrap()
        .unwrap()
        .version
}

async fn assert_candidate_full(host: &WorkerPull, candidate: &AcceptedRunPlan) {
    let version = pointer_version(&host.storage).await;
    assert!(matches!(
        host.accept_plan(candidate).await,
        Err(PullError::Conflict(HISTORY_FULL))
    ));
    assert_eq!(pointer_version(&host.storage).await, version);
}

async fn frozen_bytes(storage: &ScopedStorage, range: std::ops::RangeInclusive<usize>) -> usize {
    let mut bytes = 0;
    for index in range {
        bytes += storage
            .get_raw(&plan_path(&format!("plan-run-{index}")).unwrap())
            .await
            .unwrap()
            .len();
    }
    bytes
}

async fn inventory(
    label: &str,
    host: &WorkerPull,
    runs: usize,
    terminal_bytes: usize,
    staged_bytes: usize,
    frozen_bytes: usize,
) {
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    let authority = selected.worker_pull.as_ref().unwrap();
    assert_eq!(fold.runs.len(), runs);
    assert_eq!(fold.tasks.len(), runs);
    assert_eq!(retained_tasks(authority), runs);
    assert_eq!(
        authority
            .fixture_terminal_wave
            .as_ref()
            .map_or(0, |reference| reference.bytes),
        terminal_bytes
    );
    let projection_bytes: u64 = std::iter::once(&selected.base_snapshot.tables)
        .chain(selected.l0_deltas.iter().map(|delta| &delta.tables))
        .flat_map(|tables| tables.artifacts().into_values())
        .chain(
            selected
                .l0_deltas
                .iter()
                .filter_map(|delta| delta.deletions.as_ref()),
        )
        .map(|artifact| artifact.byte_size().unwrap())
        .sum();
    let manifest_bytes = host
        .storage
        .get_raw(&orchestration_manifest_snapshot_path(&selected.manifest_id))
        .await
        .unwrap()
        .len();
    eprintln!(
        "{}",
        serde_json::json!({
            "stage": label, "runs": runs, "tasks": fold.tasks.len(),
            "selected_execution_bindings": authority.accepted_runs.len(),
            "selected_receipts": authority.receipts.len(),
            "selected_manifest_bytes": manifest_bytes, "selected_projection_bytes": projection_bytes,
            "selected_terminal_bytes": terminal_bytes, "staged_unselected_bytes": staged_bytes,
            "frozen_plan_bytes": frozen_bytes,
        })
    );
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn fixture_terminal_cut_selects_replay_and_admits_exact_plan_201() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let clock = ManualClock::new();
    // Keep the first wave's sequenced facts at one tick, ahead of the frozen plan ULIDs.
    clock.jump(TimeDelta::hours(1).num_seconds());
    let host = terminal_host(&clock, &storage);
    for index in 1..100 {
        let claim = Box::pin(start_pressure_task(&host, &format!("run-{index}"))).await;
        complete_task(&host, &claim).await;
    }
    let old = plan("run-100", 1);
    host.accept_plan(&old).await.unwrap();
    let claim = Box::pin(start_admitted_task(&host, "run-100")).await;
    complete_task(&host, &claim).await;
    assert_pressure_inventory(&host, 100, 100).await;
    assert_budget(&host, 0, 100).await;

    clock.jump(TimeDelta::days(1).num_seconds() - 3);
    for index in 101..=200 {
        host.accept_plan(&plan(&format!("run-{index}"), 1))
            .await
            .unwrap();
    }
    let candidate = plan("run-201", 1);
    let candidate_path = plan_path("plan-run-201").unwrap();
    assert!(storage.head_raw(&candidate_path).await.unwrap().is_none());
    assert_candidate_full(&host, &candidate).await;
    let candidate_bytes = storage.get_raw(&candidate_path).await.unwrap();
    assert_eq!(
        candidate_bytes.as_ref(),
        arco_core::canonical_json::to_canonical_bytes(&candidate)
            .unwrap()
            .as_slice()
    );
    let accepted_bytes = frozen_bytes(&storage, 1..=200).await;
    inventory("full", &host, 200, 0, candidate_bytes.len(), accepted_bytes).await;

    let live = Box::pin(start_admitted_task(&host, "live-wave-two")).await;
    assert_budget(&host, 100, 200).await;
    let (before, fold) = host.compactor.load_state().await.unwrap();
    let before_state = before.worker_pull.as_ref().unwrap();
    let older_ids: BTreeSet<_> = (1..=100).map(|index| format!("run-{index}")).collect();
    let live_id = &live.envelope.run_id;
    assert!(!older_ids.contains(live_id));
    assert_eq!(fold.runs[live_id].state, RunState::Running);
    assert!(matches!(
        host.capture_fixture_terminal_wave(&before, &fold, before_state, [live_id])
            .await,
        Err(PullError::Conflict("fixture run is not settled"))
    ));
    let mut wave = host
        .capture_fixture_terminal_wave(&before, &fold, before_state, &older_ids)
        .await
        .unwrap();
    assert_eq!(wave.runs.len(), 100);
    assert_eq!(
        wave.runs["run-100"].identity,
        before_state.accepted_runs["run-100"]
    );
    assert_eq!(wave.runs["run-100"].state, RunState::Succeeded);
    let reference = host.stage_fixture_terminal_wave(&wave).await.unwrap();
    let record = storage.get_raw(&reference.path()).await.unwrap();
    assert_eq!(record.len(), reference.bytes);
    assert_eq!(
        host.stage_fixture_terminal_wave(&wave).await.unwrap(),
        reference
    );
    let version = pointer_version(&storage).await;
    assert_candidate_full(&host, &candidate).await;
    assert!(matches!(cut_once(&host, &reference).await,
        Err(PullError::Authority(Error::Configuration { message })) if message == "fixture terminal cut differs from the retention fold"));
    assert_eq!(pointer_version(&storage).await, version);

    wave.runs.get_mut("run-100").unwrap().state = RunState::Failed;
    let changed = host.stage_fixture_terminal_wave(&wave).await.unwrap();
    assert!(matches!(
        cut_once(&host, &changed).await,
        Err(PullError::Conflict(INVALID_WAVE))
    ));
    assert_eq!(pointer_version(&storage).await, version);
    clock.jump(4);
    backend.pointer_writes.lock().unwrap().clear();
    backend.arm(Fault::BumpPointerBeforeCas);
    assert!(matches!(cut_once(&host, &reference).await,
        Err(PullError::Authority(Error::Core(arco_core::Error::PreconditionFailed { message }))) if message == PULL_RECHECK));
    let bumped = pointer_version(&storage).await;
    assert_ne!(version, bumped);
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().as_slice(),
        [(WritePrecondition::MatchesVersion(expected), WriteResult::PreconditionFailed { current_version })]
            if expected == &version && current_version == &bumped
    ));
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        before.revision_ulid
    );
    assert_candidate_full(&host, &candidate).await;
    assert_budget(&host, 100, 200).await;

    backend.pointer_writes.lock().unwrap().clear();
    backend.arm(Fault::ReadBack);
    assert!(matches!(cut_once(&host, &reference).await,
        Err(PullError::Authority(Error::Core(arco_core::Error::Storage { message, .. })))
            if message == "fixture: selected pointer read failed"));
    let selected_version = pointer_version(&storage).await;
    assert_ne!(selected_version, bumped);
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().as_slice(),
        [(WritePrecondition::MatchesVersion(expected), WriteResult::Success { version })]
            if expected == &bumped && version == &selected_version
    ));
    drop(host);
    let host = terminal_host(&clock, &storage);
    let (readback, fold) = host.compactor.load_state().await.unwrap();
    assert_ne!(readback.revision_ulid, before.revision_ulid);
    assert_eq!(
        readback.previous_manifest_path,
        Some(orchestration_manifest_snapshot_path(&before.manifest_id))
    );
    let frontier = readback
        .watermarks
        .last_committed_event_id
        .as_ref()
        .unwrap();
    assert!(frontier > before.watermarks.last_committed_event_id.as_ref().unwrap());
    assert_eq!(
        frontier.parse::<Ulid>().unwrap().timestamp_ms(),
        u64::try_from((host.clock)().timestamp_millis()).unwrap()
    );
    let state = readback.worker_pull.as_ref().unwrap();
    assert_eq!(state.fixture_terminal_wave.as_ref(), Some(&reference));
    assert_eq!(storage.get_raw(&reference.path()).await.unwrap(), record);
    assert_eq!(state.receipts, before_state.receipts);
    assert_eq!(state.permits, [Some(live.generation)]);
    assert_eq!(fold.runs[live_id].state, RunState::Running);
    assert_eq!(
        fold.runs.keys().cloned().collect::<BTreeSet<_>>(),
        (101..=200).map(|index| format!("run-{index}")).collect()
    );
    assert!(fold.tasks.keys().all(|(id, _)| !older_ids.contains(id)));
    assert_budget(&host, 100, 100).await;
    let retry = cut_once(&host, &reference).await.unwrap();
    assert_eq!(retry.manifest_id, readback.manifest_id);
    assert_eq!(retry.revision_ulid, readback.revision_ulid);
    assert!(matches!(
        cut_once(&host, &changed).await,
        Err(PullError::Conflict("fixture terminal cut already selected"))
    ));
    assert_eq!(pointer_version(&storage).await, selected_version);
    assert_eq!(backend.pointer_writes.lock().unwrap().len(), 1);
    assert_budget(&host, 100, 100).await;
    assert_eq!(frozen_bytes(&storage, 1..=200).await, accepted_bytes);
    inventory(
        "cut",
        &host,
        100,
        reference.bytes,
        changed.bytes + candidate_bytes.len(),
        accepted_bytes,
    )
    .await;

    let rebinding_bytes = Box::pin(assert_terminal_replay(
        &host, &old, &candidate, &reference, &changed, record, &readback,
    ))
    .await;
    host.accept_plan(&candidate).await.unwrap();
    assert_budget(&host, 101, 101).await;
    assert_eq!(
        storage.get_raw(&candidate_path).await.unwrap(),
        candidate_bytes
    );
    complete_task(&host, &live).await;
    let mut completed = BTreeSet::from([live_id.clone()]);
    for index in 102..=201 {
        let claim = Box::pin(start_admitted_task(&host, &format!("post-cut-{index}"))).await;
        assert!(completed.insert(claim.envelope.run_id.clone()));
        if claim.envelope.run_id == "run-201" {
            let reply = complete_task(&host, &claim).await;
            let version = pointer_version(&storage).await;
            assert_eq!(complete_task(&host, &claim).await, reply);
            assert_eq!(pointer_version(&storage).await, version);
        } else {
            complete_task(&host, &claim).await;
        }
    }
    assert_eq!(
        completed,
        (101..=201).map(|index| format!("run-{index}")).collect()
    );
    assert_budget(&host, 0, 101).await;
    assert!(matches!(
        host.claim("left", "after-completion").await.unwrap(),
        ClaimReply::Empty
    ));
    let (_, fold) = host.compactor.load_state().await.unwrap();
    let latest = &fold.runs["run-201"];
    assert_eq!(latest.state, RunState::Succeeded);
    assert_eq!(latest.tasks_completed, 1);
    assert_eq!(latest.tasks_succeeded, 1);
    assert_eq!(
        frozen_bytes(&storage, 1..=201).await,
        accepted_bytes + candidate_bytes.len()
    );
    inventory(
        "201",
        &host,
        101,
        reference.bytes,
        changed.bytes + rebinding_bytes,
        accepted_bytes + candidate_bytes.len(),
    )
    .await;
}

async fn assert_terminal_replay(
    host: &WorkerPull,
    old: &AcceptedRunPlan,
    candidate: &AcceptedRunPlan,
    reference: &TerminalRef,
    shorter: &TerminalRef,
    record: Bytes,
    selected: &OrchestrationManifest,
) -> usize {
    let storage = &host.storage;
    let version = pointer_version(storage).await;
    assert_eq!(host.accept_plan(old).await.unwrap(), selected.revision_ulid);
    assert_eq!(pointer_version(storage).await, version);
    let mut changed = old.clone();
    changed
        .task_payloads
        .insert("task-000".into(), serde_json::json!({"work": "other"}));
    assert!(host.accept_plan(&changed).await.is_err());
    let mut rebinding = old.clone();
    for event in &mut rebinding.events {
        match &mut event.data {
            OrchestrationEventData::RunTriggered { plan_id, .. }
            | OrchestrationEventData::PlanCreated { plan_id, .. } => {
                *plan_id = "different-plan".into();
            }
            _ => unreachable!(),
        }
    }
    assert!(matches!(
        host.accept_plan(&rebinding).await,
        Err(PullError::Conflict("run has a different accepted plan"))
    ));
    Box::pin(assert_corrupt_terminal_wave(
        host, old, candidate, reference, shorter, record,
    ))
    .await;
    assert_eq!(host.accept_plan(old).await.unwrap(), selected.revision_ulid);
    assert_eq!(pointer_version(storage).await, version);
    storage
        .get_raw(&plan_path("different-plan").unwrap())
        .await
        .unwrap()
        .len()
}

async fn assert_corrupt_terminal_wave(
    host: &WorkerPull,
    old: &AcceptedRunPlan,
    candidate: &AcceptedRunPlan,
    reference: &TerminalRef,
    shorter: &TerminalRef,
    record: Bytes,
) {
    let storage = &host.storage;
    let version = pointer_version(storage).await;
    let mut altered = host.read_fixture_terminal_wave(reference).await.unwrap();
    altered.runs.get_mut("run-100").unwrap().state = RunState::Cancelled;
    let same_length: Bytes = arco_core::canonical_json::to_canonical_bytes(&altered)
        .unwrap()
        .into();
    assert_eq!(same_length.len(), record.len());
    assert_ne!(same_length, record);

    let shorter_bytes = storage.get_raw(&shorter.path()).await.unwrap();
    assert!(shorter_bytes.len() < record.len());
    assert_eq!(
        host.read_fixture_terminal_wave(shorter).await.unwrap().runs["run-100"].state,
        RunState::Failed
    );
    // Keep the shorter wave's exact digest and change only the expected length.
    let mut wrong_length = shorter.clone();
    wrong_length.bytes = reference.bytes;
    assert!(matches!(
        host.read_fixture_terminal_wave(&wrong_length).await,
        Err(PullError::Retryable(INVALID_WAVE))
    ));

    for corrupt in [None, Some(same_length), Some(shorter_bytes)] {
        storage.delete(&reference.path()).await.unwrap();
        if let Some(bytes) = corrupt {
            assert!(matches!(
                storage
                    .put_raw(&reference.path(), bytes, WritePrecondition::DoesNotExist)
                    .await
                    .unwrap(),
                WriteResult::Success { .. }
            ));
        }
        for plan in [old, candidate] {
            assert!(matches!(
                host.accept_plan(plan).await,
                Err(PullError::Retryable(INVALID_WAVE))
            ));
        }
        assert!(matches!(
            host.claim("right", "corrupt-terminal").await,
            Err(PullError::Retryable(INVALID_WAVE))
        ));
        assert_eq!(pointer_version(storage).await, version);
    }
    assert!(matches!(
        storage
            .put_raw(&reference.path(), record.clone(), WritePrecondition::None)
            .await
            .unwrap(),
        WriteResult::Success { .. }
    ));
    assert_eq!(storage.get_raw(&reference.path()).await.unwrap(), record);
}

#[tokio::test]
async fn fixture_terminal_capture_refuses_pending_native_publication() {
    let clock = ManualClock::new();
    let table = "9122e377-55dd-4a31-9e54-3e37bb2e5a0b";
    let host = terminal_host(&clock, &storage()).with_native_delta_table(table.into());
    let (_, intent) = Box::pin(select_replacement_native_intent(&host, &clock, table)).await;
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    let authority = selected.worker_pull.as_ref().unwrap();
    let version = pointer_version(&host.storage).await;
    assert!(matches!(
        host.capture_fixture_terminal_wave(
            &selected,
            &fold,
            authority,
            authority.accepted_runs.keys()
        )
        .await,
        Err(PullError::Conflict("fixture run is not settled"))
    ));
    assert_eq!(host.pending_native_delta().await.unwrap(), Some(intent));
    assert_eq!(pointer_version(&host.storage).await, version);
}
