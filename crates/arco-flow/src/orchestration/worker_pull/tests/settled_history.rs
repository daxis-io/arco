use super::*;

mod terminal_cut;
use crate::orchestration::{
    accepted_plan::plan_path,
    compactor::{OrchestrationManifestPointer, RetentionLimits},
    events::OutputVisibilityState,
    state::{RunListQuery, RunStateView, list_runs_from_state},
    worker_pull::history_budget::{
        ACTIVE_FULL, FIXTURE_HISTORY_TASKS, HISTORY_FULL, retained_tasks,
    },
};

fn fixture_host(clock: &ManualClock, storage: &ScopedStorage) -> WorkerPull {
    let mut host = clock.attach(WorkerPull::new(storage.clone(), config()).unwrap());
    host.fixture_split_history = true;
    host
}

async fn start_admitted_task(host: &WorkerPull, request_id: &str) -> Box<ClaimGrant> {
    let claimed = grant(host.claim("left", request_id).await.unwrap());
    assert_eq!(claimed.permit, 0);
    let started = started_request(&claimed, "left");
    assert_eq!(
        callback(host, &claimed, "started", &started).await.0,
        StatusCode::OK
    );
    claimed
}

async fn complete_task(host: &WorkerPull, claimed: &ClaimGrant) -> (StatusCode, Value) {
    let reply = callback(
        host,
        claimed,
        "completed",
        &completed_request(claimed, "left"),
    )
    .await;
    assert_eq!(reply.0, StatusCode::OK, "{}", reply.1);
    reply
}

async fn assert_budget(host: &WorkerPull, active: usize, retained: usize) {
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    let authority = selected.worker_pull.as_ref().unwrap();
    assert_eq!(retained_tasks(authority), retained);
    assert_eq!(
        retained - host.fixture_settled_tasks(&fold, Some(authority)).await,
        active
    );
}

async fn assert_refused(host: &WorkerPull, run_id: &str, reason: &str) -> usize {
    let candidate = plan(run_id, 1);
    let path = plan_path(&format!("plan-{run_id}")).unwrap();
    let pointer = crate::paths::orchestration_manifest_pointer_path();
    let before = host
        .storage
        .head_raw(pointer)
        .await
        .unwrap()
        .unwrap()
        .version;
    assert!(host.storage.head_raw(&path).await.unwrap().is_none());
    assert!(
        matches!(host.accept_plan(&candidate).await, Err(PullError::Conflict(message)) if message == reason)
    );
    assert_eq!(
        host.storage
            .head_raw(pointer)
            .await
            .unwrap()
            .unwrap()
            .version,
        before
    );
    let bytes = host.storage.get_raw(&path).await.unwrap();
    assert_eq!(
        bytes.as_ref(),
        arco_core::canonical_json::to_canonical_bytes(&candidate)
            .unwrap()
            .as_slice()
    );
    bytes.len()
}

#[tokio::test]
async fn fixture_admits_two_worker_pull_waves_and_finishes_at_full_history() {
    let storage = storage();
    let clock = ManualClock::new();
    let host = fixture_host(&clock, &storage);
    for index in 1..100 {
        let claimed = Box::pin(start_pressure_task(&host, &format!("run-{index}"))).await;
        complete_task(&host, &claimed).await;
    }
    let old = plan("run-100", 1);
    host.accept_plan(&old).await.unwrap();
    let claimed = Box::pin(start_admitted_task(&host, "run-100")).await;
    let original_reply = complete_task(&host, &claimed).await;
    let (_, first_wave) = host.compactor.load_state().await.unwrap();
    let original_run = run_detail_from_state(&first_wave, "run-100").unwrap();
    assert_eq!(original_run.state, RunStateView::Succeeded);
    assert_pressure_inventory(&host, 100, 100).await;
    assert_budget(&host, 0, 100).await;

    for index in 101..=200 {
        host.accept_plan(&plan(&format!("run-{index}"), 1))
            .await
            .unwrap();
    }
    assert_pressure_inventory(&host, 200, 100).await;
    assert_budget(&host, 100, FIXTURE_HISTORY_TASKS).await;
    let staged_bytes = assert_refused(&host, "run-201", HISTORY_FULL).await;
    assert!(host.advance().await.unwrap().advanced > 0);
    let in_flight = Box::pin(start_admitted_task(&host, "claim-101")).await;
    drop(host);

    clock.jump(1);
    let host = fixture_host(&clock, &storage);
    let (selected, _) = host.compactor.load_state().await.unwrap();
    assert_eq!(
        selected.worker_pull.as_ref().unwrap().permits,
        [Some(in_flight.generation)]
    );
    assert_eq!(
        host.accept_plan(&old).await.unwrap(),
        selected.revision_ulid
    );
    assert_eq!(complete_task(&host, &claimed).await, original_reply);
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        selected.revision_ulid
    );
    assert_budget(&host, 100, 200).await;

    let recovered = grant(host.claim("left", "claim-101").await.unwrap());
    assert_eq!(recovered.generation, in_flight.generation);
    assert_eq!(recovered.envelope, in_flight.envelope);
    assert!(matches!(
        host.claim("right", "busy").await.unwrap(),
        ClaimReply::Busy
    ));
    complete_task(&host, &recovered).await;
    let mut second_wave_runs = BTreeSet::from([recovered.envelope.run_id.clone()]);
    for index in 102..=200 {
        let claimed = Box::pin(start_admitted_task(&host, &format!("claim-{index}"))).await;
        assert!(second_wave_runs.insert(claimed.envelope.run_id.clone()));
        complete_task(&host, &claimed).await;
    }
    assert_eq!(
        second_wave_runs,
        (101..=200).map(|index| format!("run-{index}")).collect()
    );
    assert_pressure_inventory(&host, 200, 200).await;
    assert_budget(&host, 0, 200).await;

    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(
        run_detail_from_state(&fold, "run-100").unwrap(),
        original_run
    );
    assert_eq!(
        list_runs_from_state(
            &fold,
            &RunListQuery {
                limit: 200,
                state: Some(RunStateView::Succeeded),
                ..RunListQuery::default()
            }
        )
        .runs
        .len(),
        200
    );
    assert_eq!(fold.runs.len(), 200);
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
    let authority = selected.worker_pull.unwrap();
    let pointer: OrchestrationManifestPointer = serde_json::from_slice(
        &storage
            .get_raw(crate::paths::orchestration_manifest_pointer_path())
            .await
            .unwrap(),
    )
    .unwrap();
    let manifest_bytes = storage.get_raw(&pointer.manifest_path).await.unwrap().len();
    let mut frozen_bytes = 0;
    for identity in authority.accepted_runs.values() {
        frozen_bytes += storage
            .get_raw(&plan_path(&identity.plan_id).unwrap())
            .await
            .unwrap()
            .len();
    }
    assert!(fold.run_key_index.is_empty());
    eprintln!(
        "fixture selected manifest bytes={manifest_bytes}, selected projection bytes={projection_bytes}, frozen accepted plan bytes={frozen_bytes}, staged refused plan bytes={staged_bytes}, selected key bindings={}, run key index rows={}",
        authority.accepted_runs.len(),
        fold.run_key_index.len()
    );
}

#[tokio::test]
async fn fixture_active_refusal_keeps_pending_native_publication_charged() {
    let clock = ManualClock::new();
    let table = "9122e377-55dd-4a31-9e54-3e37bb2e5a0b";
    let host = fixture_host(&clock, &storage()).with_native_delta_table(table.into());
    let (_, intent) = Box::pin(select_replacement_native_intent(&host, &clock, table)).await;
    host.accept_plan(&plan("queued", MAX_TASKS - 1))
        .await
        .unwrap();
    assert_budget(&host, MAX_TASKS, MAX_TASKS).await;
    assert_refused(&host, "active-full", ACTIVE_FULL).await;
    assert_eq!(host.pending_native_delta().await.unwrap(), Some(intent));
    assert!(matches!(
        host.accept_plan(&plan("oversized", MAX_TASKS + 1)).await,
        Err(PullError::Invalid(_))
    ));
}

#[tokio::test]
async fn fixture_credits_neither_pending_output_nor_expired_projection() {
    let clock = ManualClock::new();
    let mut host = fixture_host(&clock, &storage());
    host.compactor = host.compactor.with_retention_limits(RetentionLimits {
        terminal_run_days: 1,
    });
    let claimed = Box::pin(start_pressure_task(&host, "victim")).await;
    complete_task(&host, &claimed).await;
    assert_budget(&host, 0, 1).await;

    // Exercise ambiguous output on the same terminal projection in memory.
    let (selected, mut fold) = host.compactor.load_state().await.unwrap();
    let task = fold.tasks.values_mut().next().unwrap();
    task.output_visibility_state = Some(OutputVisibilityState::Pending);
    assert_eq!(
        host.fixture_settled_tasks(&fold, selected.worker_pull.as_ref())
            .await,
        0
    );

    host.accept_plan(&plan("queued", MAX_TASKS - 1))
        .await
        .unwrap();
    clock.jump(TimeDelta::days(2).num_seconds());
    assert!(host.advance().await.unwrap().advanced > 0);
    let (_, fold) = host.compactor.load_state().await.unwrap();
    assert!(run_detail_from_state(&fold, "victim").is_none());
    assert!(fold.tasks.values().all(|task| task.run_id != "victim"));
    assert_budget(&host, MAX_TASKS, MAX_TASKS).await;
    assert_refused(&host, "projection-expired", ACTIVE_FULL).await;
}
