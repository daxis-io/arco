use super::*;
use crate::orchestration::controllers::ReadyDispatchController;
use crate::orchestration::events::BackfillState;

const CLOCK: i64 = 1_800_000_000_000;

pub(super) fn at(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(CLOCK + ms).unwrap()
}

pub(super) fn event(data: OrchestrationEventData, ms: i64) -> OrchestrationEvent {
    let mut event = OrchestrationEvent::new_with_event_id(
        "tenant",
        "workspace",
        data,
        ulid_event_id_at(at(ms), 1),
    );
    event.timestamp = at(ms);
    event
}

fn setup(start_time: i64) -> Vec<OrchestrationEvent> {
    vec![
        event(make_run_triggered_event().data, 1),
        event(make_plan_created_event().data, 2),
        event(make_task_started_event("attempt1").data, start_time),
    ]
}

pub(super) fn expiry(start: &OrchestrationEvent, ms: i64) -> OrchestrationEvent {
    event(
        OrchestrationEventData::TaskLeaseExpired {
            run_id: "run_01".into(),
            task_key: "extract".into(),
            attempt: 1,
            attempt_id: "attempt1".into(),
            observed_row_version: start.event_id.clone(),
            observed_last_heartbeat_at: None,
            heartbeat_timeout_sec: 300,
        },
        ms,
    )
}

pub(super) fn finish(key: &str, attempt: &str, ms: i64) -> OrchestrationEvent {
    let mut data = make_completed_run_events("run_01", at(ms), 0)
        .pop()
        .unwrap()
        .data;
    if let OrchestrationEventData::TaskFinished {
        task_key,
        attempt_id,
        ..
    } = &mut data
    {
        *task_key = key.to_owned();
        *attempt_id = attempt.to_owned();
    }
    event(data, ms)
}

async fn copies(
    events: &[OrchestrationEvent],
) -> Result<(MicroCompactor, MicroCompactor, MicroCompactor)> {
    async fn compactor() -> Result<MicroCompactor> {
        let (compactor, _) = create_test_compactor().await?;
        Ok(compactor
            .with_delta_tombstones(DeltaTombstoneMode::Emit)
            .with_lease_expiry_fold_support(true)
            .with_retention_limits(RetentionLimits {
                terminal_run_days: 1,
            }))
    }
    let (live, exact, salvage) = (compactor().await?, compactor().await?, compactor().await?);
    for e in events {
        live.compact_events(write_events(&live.storage, vec![e.clone()]).await?)
            .await?;
    }
    assert_restores(&live, &exact).await?;
    salvage
        .salvage_from_ledger_manifest(LedgerRebuildManifest {
            event_paths: write_events(&salvage.storage, events.to_vec()).await?,
        })
        .await?;
    Ok((live, exact, salvage))
}

#[tokio::test]
async fn start_then_lower_id_expiry() -> Result<()> {
    let mut history = setup(30);
    history.push(expiry(history.last().unwrap(), 20));
    let (live, _, salvage) = copies(&history).await?;
    let (_, selected) = live.load_state().await?;
    let (_, sorted) = salvage.load_state().await?;
    let key = ("run_01".into(), "extract".into());
    assert_eq!(selected.tasks[&key].state, TaskState::RetryWait);
    assert_eq!(sorted.tasks[&key].state, TaskState::Running);
    let witness = &history.last().unwrap().idempotency_key;
    assert!(selected.idempotency_keys.contains_key(witness));
    assert!(!sorted.idempotency_keys.contains_key(witness));
    Ok(())
}

#[tokio::test]
async fn expiry_then_lower_id_completion() -> Result<()> {
    let mut history = setup(10);
    history.push(expiry(history.last().unwrap(), 30));
    history.push(finish("extract", "attempt1", 20));
    let (live, _, salvage) = copies(&history).await?;
    let key = ("run_01".into(), "extract".into());
    assert_eq!(
        live.load_state().await?.1.tasks[&key].state,
        TaskState::RetryWait
    );
    assert_eq!(
        salvage.load_state().await?.1.tasks[&key].state,
        TaskState::Succeeded
    );
    Ok(())
}

#[tokio::test]
async fn reverse_v2_heartbeats_preserve_catalog_and_task_versions() -> Result<()> {
    let mut history = setup(10);
    for ms in [30, 20] {
        let mut heartbeat = event(
            OrchestrationEventData::TaskHeartbeat {
                run_id: "run_01".into(),
                task_key: "extract".into(),
                attempt_id: "attempt1".into(),
                attempt: 1,
                worker_id: "worker-01".into(),
                heartbeat_at: Some(at(ms)),
                progress_pct: None,
                message: None,
            },
            ms,
        );
        heartbeat.server_heartbeat_version = Some(2);
        heartbeat.idempotency_key = format!("heartbeat:attempt1:{ms}");
        history.push(heartbeat);
    }
    let (live, _, salvage) = copies(&history).await?;
    let (_, selected) = live.load_state().await?;
    let (_, sorted) = salvage.load_state().await?;
    let key = ("run_01".into(), "extract".into());
    assert_eq!(selected.tasks[&key].last_heartbeat_at, Some(at(30)));
    assert_eq!(
        selected.tasks[&key].row_version,
        history.last().unwrap().event_id
    );
    assert_ne!(
        selected.tasks[&key].row_version,
        sorted.tasks[&key].row_version
    );
    assert_ne!(selected.catalog_run_index, sorted.catalog_run_index);
    Ok(())
}

#[tokio::test]
async fn terminal_completions_cross_retention_boundary() -> Result<()> {
    let mut history = setup(10);
    if let OrchestrationEventData::PlanCreated { tasks, .. } = &mut history[1].data {
        tasks[1].depends_on.clear();
    }
    history.push(event(
        OrchestrationEventData::TaskStarted {
            run_id: "run_01".into(),
            task_key: "transform".into(),
            attempt: 1,
            attempt_id: "attempt2".into(),
            worker_id: "worker-02".into(),
        },
        11,
    ));
    history.push(finish("extract", "attempt1", 21));
    history.push(finish("transform", "attempt2", 20));
    let (_, keyed) = make_completed_keyed_run_events("reuse", at(20), 128);
    history.extend(keyed);
    history.extend(
        make_completed_run_events("ready", at(8), 256)
            .into_iter()
            .take(2),
    );
    let (live, exact, salvage) = copies(&history).await?;
    let controller = ReadyDispatchController::with_defaults();
    for offset in [-1i64, 0, 1] {
        let ms = 86_400_000 + 20 + offset;
        let tick = make_run_triggered_event_at(&format!("tick_{offset}"), None, at(ms), 10);
        let before = live.load_state().await?.1;
        let before_exact = exact.load_state().await?.1;
        for compactor in [&live, &exact, &salvage] {
            compactor
                .compact_events(write_events(&compactor.storage, vec![tick.clone()]).await?)
                .await?;
        }
        let (manifest, selected) = live.load_state().await?;
        let (restored, recovered) = exact.load_state().await?;
        assert_fold_states_equivalent(&selected, &recovered);
        assert_eq!(
            deletions_from_states(&before, &selected),
            deletions_from_states(&before_exact, &recovered)
        );
        assert!(!controller.reconcile(&manifest, &selected).is_empty());
        assert_eq!(
            controller.reconcile(&manifest, &selected),
            controller.reconcile(&restored, &recovered)
        );
        assert_eq!(selected.runs.contains_key("run_01"), offset <= 0);
        assert!(salvage.load_state().await?.1.runs.contains_key("run_01"));
    }
    let reuse = make_run_requested_event("reuse", "new-request", at(86_400_022), 1);
    for compactor in [&live, &exact] {
        compactor
            .compact_events(write_events(&compactor.storage, vec![reuse.clone()]).await?)
            .await?;
    }
    let state = exact.load_state().await?.1;
    assert_eq!(state.run_key_index["reuse"].row_version, reuse.event_id);
    assert_fold_states_equivalent(&live.load_state().await?.1, &state);
    Ok(())
}

#[tokio::test]
async fn restore_replays_pruning_and_a_nondefault_base_merge_after_aged_repair() -> Result<()> {
    use crate::orchestration::compactor::OrchestrationReconciler;

    let (live, storage) = create_test_compactor().await?;
    let live = live
        .with_delta_tombstones(DeltaTombstoneMode::Understand)
        .with_durability_mode(DurabilityMode::Visible)
        .with_lease_expiry_fold_support(false);
    // L0 limits live on the manifest. Seed a witnessed empty genesis with a
    // two-delta limit; replay on an empty destination starts with the default ten.
    let mut genesis = OrchestrationManifest::new(Ulid::new().to_string());
    genesis.l0_limits.max_count = 2;
    genesis.publication_witness = Some(OrchestrationPublicationWitness { events: vec![] });
    genesis.replay =
        Some(live.publication_replay(PublicationMode::Live(&BTreeSet::new()), true, false));
    live.publish_manifest(
        &genesis,
        None,
        &live
            .read_manifest_with_version(ReadPointer::Versioned)
            .await?
            .1,
        None,
        None,
        None,
        None,
        None,
    )
    .await?;
    live.compact_events(
        write_events(&storage, make_completed_run_events("expired", at(0), 10)).await?,
    )
    .await?;
    let (first, state) = live.load_state().await?;
    assert!(state.runs.contains_key("expired"));
    assert_eq!(first.l0_count, 1);
    assert!(first.watermarks.last_visible_event_id.is_some());

    let live = live
        .with_retention_limits(RetentionLimits {
            terminal_run_days: 1,
        })
        .with_delta_tombstones(DeltaTombstoneMode::Emit)
        .with_durability_mode(DurabilityMode::Persisted);
    let tick = make_run_triggered_event_at("survivor", None, at(2 * 86_400_000), 1);
    live.compact_events(write_events(&storage, vec![tick.clone()]).await?)
        .await?;
    let (head, expected) = live.load_state().await?;
    assert!(!expected.runs.contains_key("expired"));
    assert!(expected.runs.contains_key("survivor"));
    assert!(head.base_snapshot.snapshot_id.is_some());
    assert_eq!(head.l0_count, 0);
    assert_eq!(
        head.watermarks.last_committed_event_id.as_ref(),
        Some(&tick.event_id)
    );
    assert_eq!(
        head.watermarks.last_visible_event_id,
        first.watermarks.last_visible_event_id
    );

    let orphan = orchestration_manifest_snapshot_path("00000000000000000099");
    storage
        .put_raw(
            &orphan,
            Bytes::from_static(b"abandoned"),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    let reconciler = OrchestrationReconciler::new(storage.clone());
    let mut report = reconciler.check().await?;
    assert_eq!(report.orphan_manifest_snapshots, vec![orphan]);
    assert!(report.orphan_l0_dirs.is_empty());
    report.checked_at -= chrono::Duration::days(1);
    let repaired = reconciler.repair(&report).await?;
    assert_eq!((repaired.deferred_paths, repaired.deleted_objects), (1, 0));

    let (exact, target) = create_test_compactor().await?;
    let exact = exact
        .with_delta_tombstones(DeltaTombstoneMode::Understand)
        .with_retention_limits(RetentionLimits {
            terminal_run_days: 90,
        })
        .with_durability_mode(DurabilityMode::Visible);
    let path = orchestration_compaction_lock_path();
    let guard = DistributedLock::new(target.backend().clone(), path)
        .acquire(Duration::from_secs(30), 1)
        .await?;
    let result = exact
        .restore_selected_cut(
            &live.export_selected_cut().await?,
            None,
            guard.fencing_token().sequence(),
            path,
        )
        .await?;
    guard.release().await?;
    assert_eq!(result.visibility_status, CompactionVisibility::Visible);
    let (restored, actual) = exact.load_state().await?;
    assert_eq!(result.manifest_id, head.manifest_id);
    assert_eq!(
        restored.watermarks.last_visible_event_id,
        first.watermarks.last_visible_event_id
    );
    assert_ne!(
        restored.watermarks.last_committed_event_id,
        restored.watermarks.last_visible_event_id
    );
    assert_fold_states_equivalent(&expected, &actual);
    Ok(())
}

#[tokio::test]
async fn backfill_pause_then_lower_id_cancel() -> Result<()> {
    let created = event(
        OrchestrationEventData::BackfillCreated {
            backfill_id: "bf".into(),
            client_request_id: "request".into(),
            asset_selection: vec!["asset".into()],
            code_version: None,
            partition_selector: PartitionSelector::Range {
                start: "2026-01-01".into(),
                end: "2026-01-02".into(),
            },
            total_partitions: 2,
            chunk_size: 2,
            max_concurrent_runs: 1,
            parent_backfill_id: None,
        },
        1,
    );
    let change = |to_state, ms| {
        event(
            OrchestrationEventData::BackfillStateChanged {
                backfill_id: "bf".into(),
                from_state: BackfillState::Running,
                to_state,
                state_version: 2,
                changed_by: None,
            },
            ms,
        )
    };
    let history = [
        created,
        change(BackfillState::Paused, 30),
        change(BackfillState::Cancelled, 20),
    ];
    let (live, _, salvage) = copies(&history).await?;
    let (_, selected) = live.load_state().await?;
    let (_, sorted) = salvage.load_state().await?;
    assert_eq!(selected.backfills["bf"].state_version, 3);
    assert_eq!(sorted.backfills["bf"].state_version, 2);
    assert!(
        sorted
            .idempotency_keys
            .contains_key(&format!("backfill_state_rejected:{}", history[1].event_id))
    );
    Ok(())
}

pub(super) async fn assert_restores(live: &MicroCompactor, exact: &MicroCompactor) -> Result<()> {
    let cut = live.export_selected_cut().await?;
    let path = orchestration_compaction_lock_path();
    let lock = DistributedLock::new(exact.storage.backend().clone(), path);
    let guard = lock.acquire(Duration::from_secs(30), 1).await?;
    exact
        .restore_selected_cut(&cut, None, guard.fencing_token().sequence(), path)
        .await?;
    guard.release().await?;
    let (source, live_state) = live.load_state().await?;
    let (restored, exact_state) = exact.load_state().await?;
    assert_eq!(source.revision_ulid, restored.revision_ulid);
    assert_fold_states_equivalent(&live_state, &exact_state);
    Ok(())
}

#[tokio::test]
async fn restore_resolves_rotated_key_for_each_selected_batch() -> Result<()> {
    let (_, storage) = create_test_compactor().await?;
    let old = MicroCompactor::with_tenant_secret(storage.clone(), vec![1; 32]);
    let new = MicroCompactor::with_tenant_secret(storage.clone(), vec![2; 32]);
    for (compactor, ms) in [(&old, 1), (&new, 2)] {
        let request = make_run_requested_event(&format!("request-{ms}"), "fp", at(ms), 1);
        compactor
            .compact_events(write_events(&storage, vec![request]).await?)
            .await?;
    }
    let (_, target) = create_test_compactor().await?;
    let missing = MicroCompactor::with_tenant_secret(target.clone(), vec![2; 32]);
    let cut = new.export_selected_cut().await?;
    let path = orchestration_compaction_lock_path();
    let guard = DistributedLock::new(target.backend().clone(), path)
        .acquire(Duration::from_secs(30), 1)
        .await?;
    let error = missing
        .restore_selected_cut(&cut, None, guard.fencing_token().sequence(), path)
        .await
        .expect_err("historical key is required");
    assert!(
        error.to_string().contains("unavailable tenant key version"),
        "{error}"
    );
    assert!(missing.visible_manifest().await?.is_none());
    guard.release().await?;
    let exact = missing.with_historical_replay_key(vec![1; 32]);
    assert_restores(&new, &exact).await
}

#[tokio::test]
async fn repeated_identical_path_has_one_witness_and_one_fold() -> Result<()> {
    let (live, storage) = create_test_compactor().await?;
    let event = make_run_triggered_event();
    let paths = write_events(&storage, vec![event.clone()]).await?;
    let path = paths.into_iter().next().unwrap();
    let result = live.compact_events(vec![path.clone(), path]).await?;
    assert_eq!(result.events_processed, 1);
    let (head, _) = live.load_state().await?;
    assert_eq!(
        head.publication_witness,
        Some(OrchestrationPublicationWitness::for_events(&[event]).unwrap())
    );
    let (exact, _) = create_test_compactor().await?;
    assert_restores(&live, &exact).await
}

#[tokio::test]
async fn rejects_ambiguous_event_id_in_one_batch() -> Result<()> {
    let (live, storage) = create_test_compactor().await?;
    // Legacy envelope IDs can occupy different date partitions.
    let first = make_run_triggered_event();
    let mut second = make_plan_created_event();
    second.event_id.clone_from(&first.event_id);
    second.timestamp = first.timestamp + chrono::Duration::days(1);
    let paths = write_events(&storage, vec![first, second]).await?;
    assert_ne!(paths[0], paths[1]);
    let error = live
        .compact_events(paths)
        .await
        .expect_err("ambiguous batch");
    assert!(error.to_string().contains("duplicate event ID"));
    assert!(live.visible_manifest().await?.is_none());
    Ok(())
}
