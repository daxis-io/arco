//! Replay folds each publication with the settings that publication recorded,
//! whatever the replaying process is configured with.
//!
//! The histories are frozen in `tests/fixtures/recorded_settings`, written by the
//! compactor of 947a88a0. They stand for workspaces that already exist, so a
//! changed fold must not regenerate them.

use super::super::replay::projection_digest;
use super::selected_history::{at, event};
use super::*;
use crate::orchestration::fold_capabilities::{
    DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1, LEASE_EXPIRY_V1, WORKER_PULL_WAKE_ACKNOWLEDGEMENT_V1,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::path::PathBuf;

const LEASE_ENV: &str = "ARCO_FLOW_LEASE_EXPIRY_FOLD_READY";
const PARTITION_ENV: &str = "ARCO_FLOW_PARTITION_MATERIALIZATION_ORDER_READY";
const WORKER_PULL: &str = "schema_3_worker_pull";

/// One push history and what its head must show.
///
/// Each one starts two tasks, folds a heartbeat and then an earlier heartbeat of
/// `extract`, and closes the silent `transform`.
struct History {
    name: &'static str,
    schema: u32,
    base_schema: Option<u32>,
    capabilities: &'static [&'static str],
    /// The acceptance-order flag of each delta.
    ordered: &'static [bool],
    /// The heartbeat of `extract` that a reader of the head sees.
    heartbeat_ms: i64,
}

const HISTORIES: [History; 4] = [
    // The reload rule without the flag compares event IDs, so the later ID stays.
    History {
        name: "schema_1_failed_expiry",
        schema: 1,
        base_schema: None,
        capabilities: &[],
        ordered: &[false; 4],
        heartbeat_ms: 30,
    },
    // The checked expiry has a lower event ID than the start it closes. Its
    // delta has no flag, so only the exception for checked expiry keeps it.
    History {
        name: "schema_2_checked_expiry",
        schema: 2,
        base_schema: None,
        capabilities: &[],
        ordered: &[false; 6],
        heartbeat_ms: 30,
    },
    // Ordered deltas after one without the flag. Version 2 keeps the maximum.
    History {
        name: "schema_4_mixed_checked_expiry",
        schema: 4,
        base_schema: Some(1),
        capabilities: &[LEASE_EXPIRY_V1],
        ordered: &[false, true, true, true],
        heartbeat_ms: 30,
    },
    // Ordered deltas without lease expiry. An unversioned heartbeat overwrites.
    History {
        name: "schema_4_failed_expiry",
        schema: 4,
        base_schema: Some(2),
        capabilities: &[DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1],
        ordered: &[true; 4],
        heartbeat_ms: 20,
    },
];

fn started(task_key: &str, attempt_id: &str, ms: i64) -> OrchestrationEvent {
    event(
        OrchestrationEventData::TaskStarted {
            run_id: "run_01".into(),
            task_key: task_key.into(),
            attempt: 1,
            attempt_id: attempt_id.into(),
            worker_id: "worker-01".into(),
        },
        ms,
    )
}

fn two_started_tasks() -> Vec<OrchestrationEvent> {
    let mut plan = make_plan_created_event().data;
    if let OrchestrationEventData::PlanCreated { tasks, .. } = &mut plan {
        tasks[1].depends_on.clear();
    }
    vec![
        event(make_run_triggered_event().data, 1),
        event(plan, 2),
        started("extract", "attempt1", 10),
        started("transform", "attempt2", 11),
    ]
}

pub(super) fn heartbeat(ms: i64, server_version: Option<u32>) -> OrchestrationEvent {
    let mut heartbeat = event(
        OrchestrationEventData::TaskHeartbeat {
            run_id: "run_01".into(),
            task_key: "extract".into(),
            attempt: 1,
            attempt_id: "attempt1".into(),
            worker_id: "worker-01".into(),
            heartbeat_at: Some(at(ms)),
            progress_pct: None,
            message: None,
        },
        ms,
    );
    heartbeat.server_heartbeat_version = server_version;
    heartbeat
}

/// The event an expiry left before checked expiry existed.
fn failed_expiry(ms: i64) -> OrchestrationEvent {
    event(
        OrchestrationEventData::TaskFinished {
            run_id: "run_01".into(),
            task_key: "transform".into(),
            attempt: 1,
            attempt_id: "attempt2".into(),
            worker_id: "anti-entropy".into(),
            outcome: TaskOutcome::Failed,
            materialization_id: None,
            error_message: Some("heartbeat_timeout".into()),
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: None,
            partition_key: None,
            code_version: None,
        },
        ms,
    )
}

fn checked_expiry(ms: i64) -> OrchestrationEvent {
    event(
        OrchestrationEventData::TaskLeaseExpired {
            run_id: "run_01".into(),
            task_key: "transform".into(),
            attempt: 1,
            attempt_id: "attempt2".into(),
            observed_row_version: started("transform", "attempt2", 11).event_id,
            observed_last_heartbeat_at: None,
            heartbeat_timeout_sec: 300,
        },
        ms,
    )
}

/// Publishes one history live and returns its compactor.
async fn record(name: &str) -> Result<MicroCompactor> {
    let (compactor, _) = create_test_compactor().await?;
    let legacy = compactor
        .with_durability_mode(DurabilityMode::Visible)
        .with_retention_limits(RetentionLimits::default())
        .with_delta_tombstones(DeltaTombstoneMode::Understand)
        .with_lease_expiry_fold_support(false)
        .with_partition_materialization_order_ready(false);
    let emitting = legacy
        .clone()
        .with_delta_tombstones(DeltaTombstoneMode::Emit);
    let checked = legacy.clone().with_lease_expiry_fold_support(true);
    let (writer, batches) = match name {
        "schema_1_failed_expiry" => (
            legacy,
            vec![
                two_started_tasks(),
                vec![heartbeat(30, None)],
                vec![heartbeat(20, None)],
                vec![failed_expiry(40)],
            ],
        ),
        "schema_2_checked_expiry" => (
            emitting.with_retention_limits(RetentionLimits {
                terminal_run_days: 1,
            }),
            vec![
                make_completed_run_events("aged", at(0), 10),
                two_started_tasks(),
                vec![heartbeat(30, None)],
                vec![heartbeat(20, None)],
                vec![checked_expiry(5)],
                // Two days later the recorded one-day window removes `aged`.
                vec![event(
                    make_run_triggered_event_at("survivor", None, at(0), 1).data,
                    2 * 86_400_000,
                )],
            ],
        ),
        "schema_4_mixed_checked_expiry" => {
            publish(&legacy, two_started_tasks()).await?;
            (
                checked,
                vec![
                    vec![heartbeat(30, Some(2))],
                    vec![heartbeat(20, Some(2))],
                    vec![checked_expiry(5)],
                ],
            )
        }
        "schema_4_failed_expiry" => {
            let barrier = BTreeSet::from([DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_owned()]);
            emitting.require_fold_capabilities(&barrier).await?;
            (
                emitting,
                vec![
                    two_started_tasks(),
                    vec![heartbeat(30, None)],
                    vec![heartbeat(20, None)],
                    vec![failed_expiry(40)],
                ],
            )
        }
        other => panic!("unknown history {other}"),
    };
    for batch in batches {
        publish(&writer, batch).await?;
    }
    Ok(writer)
}

pub(super) async fn publish(
    compactor: &MicroCompactor,
    events: Vec<OrchestrationEvent>,
) -> Result<()> {
    let paths = write_events(&compactor.storage, events).await?;
    compactor.compact_events(paths).await?;
    Ok(())
}

fn assert_head(history: &History, manifest: &OrchestrationManifest, state: &FoldState) {
    let name = history.name;
    assert_eq!(manifest.schema_version, history.schema, "{name}");
    assert_eq!(
        manifest.fold_capability_base_schema_version, history.base_schema,
        "{name}"
    );
    assert!(
        manifest
            .fold_capabilities
            .iter()
            .eq(history.capabilities.iter()),
        "{name}: {:?}",
        manifest.fold_capabilities
    );
    let ordered: Vec<_> = manifest
        .l0_deltas
        .iter()
        .map(|delta| delta.task_acceptance_ordered)
        .collect();
    assert_eq!(ordered, history.ordered, "{name}");
    let extract = &state.tasks[&("run_01".into(), "extract".into())];
    assert_eq!(extract.state, TaskState::Running, "{name}");
    assert_eq!(
        extract.last_heartbeat_at,
        Some(at(history.heartbeat_ms)),
        "{name}"
    );
    let transform = &state.tasks[&("run_01".into(), "transform".into())];
    assert_eq!(transform.state, TaskState::RetryWait, "{name}");
    assert!(!state.runs.contains_key("aged"), "{name}");
}

async fn restore(destination: &MicroCompactor, cut: &[u8]) -> Result<CompactionResult> {
    let path = orchestration_compaction_lock_path();
    let guard = DistributedLock::new(destination.storage.backend().clone(), path)
        .acquire(Duration::from_secs(30), 1)
        .await?;
    let result = destination
        .restore_selected_cut(cut, None, guard.fencing_token().sequence(), path)
        .await;
    guard.release().await?;
    result
}

/// Replays `cut` in an empty workspace and checks its sealed digest and head.
///
/// The restore itself compares the digest of every replayed publication.
async fn assert_replays(
    history: &History,
    cut: &[u8],
    configure: impl Fn(MicroCompactor) -> MicroCompactor,
) -> Result<()> {
    let (destination, _) = create_test_compactor().await?;
    let destination = configure(destination);
    restore(&destination, cut)
        .await
        .unwrap_or_else(|error| panic!("{}: {error}", history.name));
    let (manifest, state) = destination.load_state().await?;
    assert_head(history, &manifest, &state);
    let sealed: Value = serde_json::from_slice(cut).unwrap();
    assert_eq!(
        sealed["projection_sha256"],
        json!(projection_digest(&state, &manifest)?),
        "{}",
        history.name
    );
    Ok(())
}

fn everything_on(compactor: MicroCompactor) -> MicroCompactor {
    compactor
        .with_durability_mode(DurabilityMode::Persisted)
        .with_retention_limits(RetentionLimits {
            terminal_run_days: 1,
        })
        .with_delta_tombstones(DeltaTombstoneMode::Emit)
        .with_lease_expiry_fold_support(true)
        .with_partition_materialization_order_ready(true)
        .with_wake_acknowledgement_ready()
}

fn everything_off(compactor: MicroCompactor) -> MicroCompactor {
    compactor
        .with_durability_mode(DurabilityMode::Visible)
        .with_retention_limits(RetentionLimits {
            terminal_run_days: 0,
        })
        .with_delta_tombstones(DeltaTombstoneMode::Understand)
        .with_lease_expiry_fold_support(false)
        .with_partition_materialization_order_ready(false)
}

#[tokio::test]
async fn new_histories_replay_under_opposite_live_settings() -> Result<()> {
    for history in &HISTORIES {
        let live = record(history.name).await?;
        let (manifest, state) = live.load_state().await?;
        assert_head(history, &manifest, &state);
        let cut = live.export_selected_cut().await?;
        assert_replays(history, &cut, everything_on).await?;
        assert_replays(history, &cut, everything_off).await?;
    }
    Ok(())
}

#[tokio::test]
async fn replay_follows_the_recorded_retention_window() -> Result<()> {
    // Control for the tests above: a changed record does change the replay.
    let live = record("schema_2_checked_expiry").await?;
    let head = live.load_current_manifest_only().await?;
    let path = orchestration_manifest_snapshot_path(&head.manifest_id);
    let mut manifest: Value = serde_json::from_slice(&live.storage.get_raw(&path).await?).unwrap();
    assert_eq!(manifest["replay"]["terminal_run_days"], json!(1));
    manifest["replay"]["terminal_run_days"] = json!(3650);
    let mut cut: Value = serde_json::from_slice(&live.export_selected_cut().await?).unwrap();
    cut["objects"][path.as_str()] = json!(STANDARD.encode(serde_json::to_vec(&manifest).unwrap()));

    let (destination, _) = create_test_compactor().await?;
    let error = restore(
        &destination.with_retention_limits(RetentionLimits {
            terminal_run_days: 1,
        }),
        &serde_json::to_vec(&cut).unwrap(),
    )
    .await
    .expect_err("the recorded window no longer explains the projection");
    assert!(error.to_string().contains("replay diverged"), "{error}");
    Ok(())
}

#[tokio::test]
async fn replay_enables_a_recorded_capability_without_making_the_destination_ready() -> Result<()> {
    // No service publishes this marker in a push workspace. It is the only
    // capability whose readiness replay used to take from the live compactor.
    let (source, _) = create_test_compactor().await?;
    let source = everything_off(source).with_wake_acknowledgement_ready();
    let marker = BTreeSet::from([WORKER_PULL_WAKE_ACKNOWLEDGEMENT_V1.to_owned()]);
    source.require_fold_capabilities(&marker).await?;
    let cut = source.export_selected_cut().await?;

    let (destination, _) = create_test_compactor().await?;
    let destination = everything_off(destination);
    assert!(!destination.wake_acknowledgement_ready());
    restore(&destination, &cut).await?;
    let restored = destination.load_current_manifest_only().await?;
    assert_eq!(restored.fold_capabilities, marker);

    // The next live publication keeps the marker and grants no readiness.
    publish(&destination, two_started_tasks()).await?;
    let published = destination.load_current_manifest_only().await?;
    assert_ne!(published.manifest_id, restored.manifest_id);
    assert_eq!(published.fold_capabilities, marker);
    assert!(!destination.wake_acknowledgement_ready());
    Ok(())
}

/// The ingest service accepts this ID. Its epoch has no `DateTime`.
const CLOCK_TIMER: &str = "timer:cron:schedule:9223372036854775807";

fn timer_enqueued(ms: i64) -> OrchestrationEvent {
    event(
        OrchestrationEventData::TimerEnqueued {
            timer_id: CLOCK_TIMER.into(),
            run_id: None,
            task_key: None,
            attempt: None,
            cloud_task_id: "cloud-task".into(),
        },
        ms,
    )
}

fn timer_fired(ms: i64) -> OrchestrationEvent {
    event(
        OrchestrationEventData::TimerFired {
            timer_id: CLOCK_TIMER.into(),
            timer_type: TimerType::Cron,
            run_id: None,
            task_key: None,
            attempt: None,
        },
        ms,
    )
}

fn timer_requested(ms: i64) -> OrchestrationEvent {
    event(
        OrchestrationEventData::TimerRequested {
            timer_id: CLOCK_TIMER.into(),
            timer_type: TimerType::Cron,
            run_id: None,
            task_key: None,
            attempt: None,
            fire_at: at(60_000),
        },
        ms,
    )
}

#[tokio::test]
async fn replay_refuses_a_timer_that_took_its_time_from_the_live_clock() -> Result<()> {
    for early in [timer_enqueued(10), timer_fired(10)] {
        let name = early.event_type.clone();
        let (live, _) = create_test_compactor().await?;
        let before = Utc::now().timestamp_millis();
        publish(&live, vec![early.clone()]).await?;
        let after = Utc::now().timestamp_millis();

        // Live folding stores the time of the fold, which is not the event's.
        let (_, state) = live.load_state().await?;
        let stored = state.timers[CLOCK_TIMER].fire_at;
        assert!(
            (before..=after).contains(&stored.timestamp_millis()),
            "{name}: {stored}"
        );
        assert_ne!(stored, early.timestamp, "{name}");

        let cut = live.export_selected_cut().await?;
        let (destination, storage) = create_test_compactor().await?;
        let pointer = orchestration_manifest_pointer_path();
        let untouched = storage.get_raw(pointer).await?;
        let error = restore(&destination, &cut)
            .await
            .expect_err("the stored time cannot be computed again")
            .to_string();
        assert!(
            error.contains("unsupported history") && error.contains(CLOCK_TIMER),
            "{name}: {error}"
        );
        assert_eq!(storage.get_raw(pointer).await?, untouched, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn replay_accepts_a_timer_whose_request_supplied_the_time() -> Result<()> {
    // The request replaces the clock value in the same publication, or comes
    // first so that no clock is read.
    for batches in [
        vec![vec![timer_enqueued(10), timer_requested(20)]],
        vec![vec![timer_fired(10), timer_requested(20)]],
        vec![vec![timer_requested(10)], vec![timer_enqueued(20)]],
        vec![vec![timer_requested(10)], vec![timer_fired(20)]],
    ] {
        let (live, _) = create_test_compactor().await?;
        for batch in batches {
            publish(&live, batch).await?;
        }
        let (_, state) = live.load_state().await?;
        assert_eq!(state.timers[CLOCK_TIMER].fire_at, at(60_000));
        let (destination, _) = create_test_compactor().await?;
        restore(&destination, &live.export_selected_cut().await?).await?;
        assert_eq!(destination.load_state().await?.1.timers, state.timers);
    }
    Ok(())
}

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/recorded_settings")
        .join(format!("{name}.json"))
}

fn read_fixture(name: &str) -> Vec<u8> {
    let path = fixture(name);
    std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// Environments for the replaying process. Unset variables stay unset.
const ENVIRONMENTS: [&[(&str, &str)]; 3] = [
    &[],
    &[
        (LEASE_ENV, "true"),
        (PARTITION_ENV, "true"),
        (DELTA_TOMBSTONES_ENV, "1"),
        (TERMINAL_RUN_RETENTION_DAYS_ENV, "1"),
    ],
    &[
        (LEASE_ENV, "false"),
        (PARTITION_ENV, "false"),
        (DELTA_TOMBSTONES_ENV, "0"),
        (TERMINAL_RUN_RETENTION_DAYS_ENV, "3650"),
    ],
];

#[tokio::test]
async fn frozen_histories_replay_the_same_in_every_environment() -> Result<()> {
    const CHILD: &str = "ARCO_TEST_RECORDED_SETTINGS_ENVIRONMENT";
    if let Ok(index) = std::env::var(CHILD) {
        let environment = ENVIRONMENTS[index.parse::<usize>().unwrap()];
        return assert_frozen_histories(environment).await;
    }
    // The settings are read from the process environment, so each one needs a process.
    let test = format!(
        "{}::frozen_histories_replay_the_same_in_every_environment",
        module_path!().trim_start_matches("arco_flow::")
    );
    for (index, environment) in ENVIRONMENTS.iter().enumerate() {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        for name in [
            LEASE_ENV,
            PARTITION_ENV,
            DELTA_TOMBSTONES_ENV,
            TERMINAL_RUN_RETENTION_DAYS_ENV,
        ] {
            command.env_remove(name);
        }
        let output = command
            .args(["--exact", &test])
            .env(CHILD, index.to_string())
            .envs(environment.iter().copied())
            .output()
            .expect("run isolated replay");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{environment:?}: {stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

async fn assert_frozen_histories(environment: &[(&str, &str)]) -> Result<()> {
    let setting = |name| {
        environment
            .iter()
            .find_map(|(key, value)| (*key == name).then_some(*value))
    };
    let (live, _) = create_test_compactor().await?;
    // The environment did reach the live compactor.
    assert_eq!(
        live.lease_expiry_fold_supported,
        setting(LEASE_ENV) == Some("true")
    );
    assert_eq!(
        live.partition_materialization_order_ready,
        setting(PARTITION_ENV) == Some("true")
    );
    assert_eq!(
        live.tombstone_mode.emits(),
        setting(DELTA_TOMBSTONES_ENV) == Some("1")
    );
    assert_eq!(
        live.retention_limits.terminal_run_days,
        setting(TERMINAL_RUN_RETENTION_DAYS_ENV).map_or(90, |days| days.parse().unwrap())
    );
    for history in &HISTORIES {
        assert_replays(history, &read_fixture(history.name), |compactor| compactor).await?;
    }
    assert_frozen_worker_pull().await
}

/// Worker-pull history has no push replay. Its head must read the same, and the
/// push export must still refuse it.
async fn assert_frozen_worker_pull() -> Result<()> {
    let frozen: Value = serde_json::from_slice(&read_fixture(WORKER_PULL)).unwrap();
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
    for (path, encoded) in frozen["objects"].as_object().unwrap() {
        let data = STANDARD.decode(encoded.as_str().unwrap()).unwrap();
        storage
            .put_raw(path, Bytes::from(data), WritePrecondition::DoesNotExist)
            .await?;
    }
    let reader = MicroCompactor::new(storage);
    let (manifest, state) = reader.load_state().await?;
    assert_worker_pull_head(&manifest, &state);
    assert_eq!(
        frozen["projection_sha256"],
        json!(projection_digest(&state, &manifest)?)
    );
    let error = reader
        .export_selected_cut()
        .await
        .expect_err("worker pull is not a push history");
    assert!(
        error
            .to_string()
            .contains("worker pull owns this workspace"),
        "{error}"
    );
    Ok(())
}

fn assert_worker_pull_head(manifest: &OrchestrationManifest, state: &FoldState) {
    assert_eq!(manifest.schema_version, 3);
    assert!(manifest.uses_worker_pull());
    assert!(manifest.fold_capabilities.is_empty());
    let task = &state.tasks[&("pulled".into(), "task".into())];
    assert_eq!(task.state, TaskState::Running);
    assert!(task.last_heartbeat_at.is_some());
}

/// Accepts, claims, starts and renews one worker-pull task.
#[allow(clippy::too_many_lines)]
async fn record_worker_pull() -> Result<Value> {
    use crate::orchestration::accepted_plan::AcceptedRunPlan;
    use crate::orchestration::worker_pull::{ClaimReply, WorkerPull, WorkerPullConfig};
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let (_, storage) = create_test_compactor().await?;
    let host = WorkerPull::new(
        storage.clone(),
        WorkerPullConfig {
            permits: 1,
            callback_base_url: "http://127.0.0.1:8090".into(),
            claim_key: [42; 32].into(),
            control_token: "fixture-control-credential-0123456789".into(),
            sessions: BTreeMap::from([(
                "worker".into(),
                "fixture-session-credential-0123456789".into(),
            )]),
        },
    )
    .unwrap();
    let new_event = |data| OrchestrationEvent::new("tenant", "workspace", data);
    host.accept_plan(&AcceptedRunPlan {
        version: 1,
        manifest: None,
        native_delta: None,
        task_payloads: BTreeMap::from([("task".into(), json!({}))]),
        events: vec![
            new_event(OrchestrationEventData::RunTriggered {
                run_id: "pulled".into(),
                plan_id: "pulled-plan".into(),
                trigger: TriggerInfo::Manual {
                    user_id: "operator".into(),
                },
                root_assets: vec![],
                run_key: Some("pulled".into()),
                labels: HashMap::new(),
                code_version: None,
            }),
            new_event(OrchestrationEventData::PlanCreated {
                run_id: "pulled".into(),
                plan_id: "pulled-plan".into(),
                tasks: vec![TaskDef {
                    key: "task".into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 2,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: false,
                }],
            }),
        ],
    })
    .await
    .unwrap();
    let ClaimReply::Granted { grant } = host.claim("worker", "first").await.unwrap() else {
        panic!("the only task is claimable");
    };
    for callback in ["started", "heartbeat"] {
        // A renewal must be later than the start in whole milliseconds.
        tokio::time::sleep(Duration::from_millis(5)).await;
        let request = Request::post(format!(
            "/api/v1/tasks/{}/{callback}",
            grant.envelope.task_id
        ))
        .header("content-type", "application/json")
        .header(
            "authorization",
            format!("Bearer {}", grant.envelope.task_token),
        )
        .body(Body::from(
            json!({
                "attempt": grant.envelope.attempt,
                "attemptId": grant.envelope.attempt_id,
                "workerId": "worker",
            })
            .to_string(),
        ))
        .unwrap();
        let status = host.router().oneshot(request).await.unwrap().status();
        assert!(status.is_success(), "{callback}: {status}");
    }

    let (manifest, state) = MicroCompactor::new(storage.clone()).load_state().await?;
    assert_worker_pull_head(&manifest, &state);
    let mut objects = BTreeMap::new();
    for path in storage.list("state/orchestration/").await? {
        let data = storage.get_raw(path.as_str()).await?;
        objects.insert(path.to_string(), STANDARD.encode(data));
    }
    Ok(json!({
        "objects": objects,
        "projection_sha256": projection_digest(&state, &manifest)?,
    }))
}

#[tokio::test]
#[ignore = "writes missing fixtures; run it only to add a history, with no ARCO_ variable set"]
async fn freeze_missing_histories() -> Result<()> {
    std::fs::create_dir_all(fixture(WORKER_PULL).parent().unwrap()).unwrap();
    for history in &HISTORIES {
        if !fixture(history.name).exists() {
            let cut = record(history.name).await?.export_selected_cut().await?;
            std::fs::write(fixture(history.name), cut).unwrap();
        }
    }
    if !fixture(WORKER_PULL).exists() {
        let frozen = serde_json::to_vec(&record_worker_pull().await?).unwrap();
        std::fs::write(fixture(WORKER_PULL), frozen).unwrap();
    }
    Ok(())
}
