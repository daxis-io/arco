//! Permit and claim-receipt ceilings. The task-history ceiling is covered by
//! `completed_task_history_caps_second_worker_pull_wave_with_a_free_permit`.

use super::*;

const RECEIPTS_FULL: &str = "worker-pull request history is full";
/// Stated independently of the production constant, so a changed horizon fails here.
const RETENTION_SECONDS: i64 = 24 * 60 * 60;

fn full_width_host(storage: &ScopedStorage, clock: &ManualClock) -> WorkerPull {
    let config = WorkerPullConfig {
        permits: MAX_PERMITS,
        ..config()
    };
    clock.attach(WorkerPull::new(storage.clone(), config).unwrap())
}

async fn authority(host: &WorkerPull) -> (String, PullState) {
    let (selected, _) = host.compactor.load_state().await.unwrap();
    (selected.revision_ulid, selected.worker_pull.unwrap())
}

async fn claim_every_permit(host: &WorkerPull, prefix: &str) -> Vec<ClaimGrant> {
    let mut grants = Vec::new();
    for permit in 0..MAX_PERMITS {
        let claimed = grant(
            host.claim("left", &format!("{prefix}-{permit}"))
                .await
                .unwrap(),
        );
        assert_eq!(claimed.permit, permit);
        grants.push(*claimed);
    }
    grants
}

#[tokio::test]
async fn eight_permits_bound_active_grants_and_only_settlement_frees_one() {
    let clock = ManualClock::new();
    let storage = storage();
    assert!(matches!(
        WorkerPull::new(
            storage.clone(),
            WorkerPullConfig {
                permits: 9,
                ..config()
            }
        ),
        Err(PullError::Invalid(_))
    ));
    let host = full_width_host(&storage, &clock);
    host.accept_plan(&plan("run", 10)).await.unwrap();
    let grants = claim_every_permit(&host, "claim").await;
    assert_eq!(grants.len(), 8);
    let tasks: BTreeSet<_> = grants.iter().map(|g| &g.envelope.task_id).collect();
    assert_eq!(tasks.len(), 8);
    let active: Vec<_> = grants.iter().map(|g| Some(g.generation)).collect();
    let (revision, state) = authority(&host).await;
    assert_eq!(state.permits, active);

    // Two dispatched tasks still wait, so the refusal comes from the permits alone.
    assert!(matches!(
        host.claim("right", "ninth").await.unwrap(),
        ClaimReply::Busy
    ));
    clock.jump(1);
    let replay = grant(host.claim("left", "claim-3").await.unwrap());
    assert_eq!(
        (replay.permit, replay.generation),
        (3, grants[3].generation)
    );
    assert_eq!(replay.envelope, grants[3].envelope);
    // A later replay does not extend the start window or the lease.
    assert_eq!(replay.start_before, grants[3].start_before);
    assert_eq!(replay.lease_expires_at, grants[3].lease_expires_at);
    let (unchanged, state) = authority(&host).await;
    assert_eq!(unchanged, revision);
    assert_eq!(state.permits, active);
    assert_eq!(state.receipts.len(), 8);

    let started = started_request(&grants[3], "left");
    let reply = callback(&host, &grants[3], "started", &started).await;
    assert_eq!(reply.0, StatusCode::OK, "{}", reply.1);
    let completed = completed_request(&grants[3], "left");
    let reply = callback(&host, &grants[3], "completed", &completed).await;
    assert_eq!(reply.0, StatusCode::OK, "{}", reply.1);

    // The busy observation bound nothing, so the same request ID can now win.
    let ninth = grant(host.claim("right", "ninth").await.unwrap());
    assert_eq!(ninth.permit, 3);
    assert!(ninth.generation > grants[7].generation);
    assert!(!tasks.contains(&ninth.envelope.task_id));
    assert!(matches!(
        host.claim("right", "tenth").await.unwrap(),
        ClaimReply::Busy
    ));
    let (_, state) = authority(&host).await;
    assert_eq!(state.permits.iter().flatten().count(), 8);
    assert_eq!(state.receipts.len(), 9);
}

/// Copies one settled receipt under fresh request IDs, settled at the current time.
async fn seed_settled_receipts(host: &WorkerPull, source: &str, total: usize) {
    host.transact(
        WorkerPull::invocation_deadline(),
        false,
        None,
        |_, state, now, _| {
            let mut settled = state.receipts[source].clone();
            assert_eq!(settled.phase, Phase::Expired);
            settled.ended_at = Some(now);
            for index in state.receipts.len()..total {
                state
                    .receipts
                    .insert(format!("seeded-{index:04}"), settled.clone());
            }
            Ok(Decision::changed((), Vec::new(), None))
        },
    )
    .await
    .unwrap();
}

async fn assert_receipts_full(host: &WorkerPull, request: &str) {
    assert!(matches!(
        host.claim("left", request).await,
        Err(PullError::Retryable(RECEIPTS_FULL))
    ));
    let (_, state) = authority(host).await;
    assert_eq!(state.receipts.len(), 1024);
    assert_eq!(state.permits, vec![None; 8]);
}

/// Checks the last claims up to 1,024 receipts, the refusal there, and the first
/// pruning. Eight claims that expired before their start and the last eight before
/// the ceiling are public claims. The 1,008 between them are inserted directly as
/// copies of an expired receipt, so this does not show a workload reaching the
/// ceiling by itself.
#[tokio::test]
async fn receipt_ceiling_blocks_free_permits_until_the_retention_horizon() {
    let clock = ManualClock::new();
    let storage = storage();
    let host = full_width_host(&storage, &clock);
    host.accept_plan(&plan("run", 8)).await.unwrap();
    claim_every_permit(&host, "early").await;
    clock.jump(16);
    // All eight early receipts settle here, one hour before the seeded ones.
    assert_eq!(host.advance().await.unwrap().advanced, 8);
    clock.jump(3_600);
    seed_settled_receipts(&host, "early-0", MAX_RECEIPTS - MAX_PERMITS).await;
    claim_every_permit(&host, "late").await;
    assert_eq!(authority(&host).await.1.receipts.len(), 1024);
    clock.jump(16);
    assert_eq!(host.advance().await.unwrap().advanced, 8);

    // Eight free permits and eight dispatched tasks do not help a new request.
    assert_receipts_full(&host, "refused").await;
    assert!(matches!(
        host.claim("left", "early-0").await.unwrap(),
        ClaimReply::Superseded
    ));
    // Task admission has its own budget and still has room.
    host.accept_plan(&plan("second", 1)).await.unwrap();
    assert_eq!(host.advance().await.unwrap().advanced, 1);
    drop(host);

    let since_early_settlement = 3_600 + 16;
    clock.jump(RETENTION_SECONDS - since_early_settlement - 1);
    let host = full_width_host(&storage, &clock);
    assert_receipts_full(&host, "refused").await;
    let (_, before) = authority(&host).await;

    // Exactly 24 hours after the early receipts settled.
    clock.jump(1);
    let admitted = grant(host.claim("left", "refused").await.unwrap());
    let (_, after) = authority(&host).await;
    let pruned: Vec<_> = before
        .receipts
        .keys()
        .filter(|request| !after.receipts.contains_key(*request))
        .cloned()
        .collect();
    let early: Vec<_> = (0..8).map(|index| format!("early-{index}")).collect();
    assert_eq!(pruned, early);
    assert_eq!(after.receipts.len(), 1024 - 8 + 1);
    assert_eq!(after.receipts["refused"].generation, admitted.generation);
    // Pruning receipts returns no task history.
    assert_eq!(
        serde_json::to_value(&after.accepted_runs).unwrap(),
        serde_json::to_value(&before.accepted_runs).unwrap()
    );
    let tasks: usize = after.accepted_runs.values().map(|run| run.tasks).sum();
    assert_eq!(tasks, 9);
}
