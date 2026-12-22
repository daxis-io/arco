use super::*;
use arco_flow::orchestration::{
    accepted_plan::{AcceptedRunPlan, load_accepted_run_plan},
    compactor::{DeltaDeletions, MicroCompactor, OrchestrationManifest, RetentionLimits, RunState},
    events::OrchestrationEventData,
    run_key::get_reservation,
};
use chrono::{DateTime, TimeDelta};
use ulid::Ulid;

#[allow(clippy::significant_drop_tightening)]
#[path = "../../../arco-flow/examples/operator_owned_dispatcher/persistent_flow_backend.rs"]
pub(super) mod persistent_flow_backend;

const INTENT: &str = "proof/alpha";
const KEY: &str = "keyed-terminal-replay";
const FRONTIER: &str = "terminal-expiry-frontier";

fn frontier_plan(mut plan: AcceptedRunPlan, terminal_version: &str) -> AcceptedRunPlan {
    let terminal = terminal_version.parse::<Ulid>().unwrap();
    let days = RetentionLimits::from_env_or_default().terminal_run_days;
    assert!(days > 0);
    let millis = terminal.timestamp_ms()
        + u64::try_from(TimeDelta::days(i64::from(days)).num_milliseconds()).unwrap()
        + 1;

    for (sequence, event) in (0_u128..).zip(&mut plan.events) {
        match &mut event.data {
            OrchestrationEventData::RunTriggered {
                run_id,
                plan_id,
                run_key,
                ..
            } => {
                *run_id = FRONTIER.into();
                *plan_id = FRONTIER.into();
                *run_key = Some(FRONTIER.into());
            }
            OrchestrationEventData::PlanCreated {
                run_id, plan_id, ..
            } => {
                *run_id = FRONTIER.into();
                *plan_id = FRONTIER.into();
            }
            _ => panic!("expected exact trigger and plan"),
        }
        event.timestamp = DateTime::from_timestamp_millis(i64::try_from(millis).unwrap()).unwrap();
        event.event_id = Ulid::from_parts(millis, sequence).to_string();
        event.idempotency_key = event.data.idempotency_key();
        event.correlation_id = Some(FRONTIER.into());
    }
    plan
}

async fn keyed_post(router: &Router, user: &str, intent: Value) -> (StatusCode, Value) {
    call(router, Method::POST, RUNS, user, Some(KEY), intent).await
}

async fn complete_keyed_run(router: &Router, user: &str) -> (Value, Value, (StatusCode, Value)) {
    let intent = json!({"selection": [INTENT]});
    assert_eq!(
        call(router, Method::POST, MANIFESTS, user, None, manifest())
            .await
            .0,
        StatusCode::CREATED
    );
    let (status, created) = keyed_post(router, user, intent.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["created"], true);
    assert!(created.get("stateUnavailable").is_none());
    let id = created["runId"].as_str().unwrap();
    assert!(created["createdAt"].is_string());

    let grant = claim(router, "claim-before-expiry").await;
    assert_eq!(grant["grant"]["envelope"]["runId"], id);
    assert_eq!(callback(router, &grant, "started").await.0, StatusCode::OK);
    let completed = callback(router, &grant, "completed").await;
    assert_eq!(completed.0, StatusCode::OK);
    assert_eq!(completed.1["finalState"], "SUCCEEDED");
    let mut expected = created;
    expected["created"] = json!(false);
    expected["state"] = json!("SUCCEEDED");
    assert_eq!(
        keyed_post(router, user, intent).await,
        (StatusCode::OK, expected.clone())
    );

    (expected, grant, completed)
}

async fn fill_before_base_rewrite(router: &Router, user: &str, before: &OrchestrationManifest) {
    // Leave one L0 slot for expiry to trigger the rollover.
    for slot in before.l0_count + 1..before.l0_limits.max_count {
        submit(router, user, &format!("before-rollover-{slot}"), &[INTENT]).await;
    }
}

#[allow(clippy::too_many_lines)]
async fn assert_keyed_terminal_expiry(retain_summary: bool, direct_base: bool) {
    let fixture = Fixture::new();
    let user = jwt(WORKSPACE);
    let server = fixture.server(true);
    let router = server.test_router();
    let intent = json!({"selection": [INTENT]});
    let (expected, grant, completed) = complete_keyed_run(&router, &user).await;
    let id = expected["runId"].as_str().unwrap();
    let plan_id = expected["planId"].as_str().unwrap();
    let url = format!("{RUNS}/{id}");

    let storage = fixture.storage();
    let reservation = get_reservation(&storage, KEY).await.unwrap().unwrap();
    let digest = reservation.accepted_plan_sha256.as_deref().unwrap();
    let plan = load_accepted_run_plan(&storage, id, plan_id, digest)
        .await
        .unwrap();
    let compactor = MicroCompactor::new(storage.clone());
    let (mut before, projection) = compactor.load_state().await.unwrap();
    assert_eq!(projection.runs[id].state, RunState::Succeeded);
    let later = frontier_plan(plan, &projection.runs[id].row_version);
    if direct_base {
        fill_before_base_rewrite(&router, &user, &before).await;
        before = compactor.load_state().await.unwrap().0;
        assert_eq!(before.l0_count + 1, before.l0_limits.max_count);
    }
    let before_identity =
        selected_manifest(&fixture).await["worker_pull"]["accepted_runs"][id].clone();
    let (_, pilot) = crate::worker_pull_pilot::WorkerPullPilot::load(
        fixture.file.path(),
        fixture.backend.clone(),
        server.config(),
    )
    .unwrap();
    let cut = pilot.host.accept_plan(&later).await.unwrap();
    drop(router);

    let (selected, projection) = compactor.load_state().await.unwrap();
    assert_eq!(selected.revision_ulid, cut);
    if direct_base {
        assert_eq!(selected.l0_count, 0);
        assert!(selected.l0_deltas.is_empty());
        assert!(selected.base_snapshot.snapshot_id.is_some());
        assert_ne!(
            selected.base_snapshot.snapshot_id,
            before.base_snapshot.snapshot_id
        );
    } else {
        let deletions = selected
            .l0_deltas
            .last()
            .unwrap()
            .deletions
            .as_ref()
            .unwrap();
        let deletions: DeltaDeletions =
            serde_json::from_slice(&storage.get_raw(deletions.path()).await.unwrap()).unwrap();
        assert_eq!(deletions.runs, [id]);
        assert_eq!(deletions.tasks.len(), 1);
        assert_eq!(deletions.tasks[0].0, id);
    }
    assert!(!projection.runs.contains_key(id));
    assert!(projection.tasks.keys().all(|(run_id, _)| run_id != id));
    let mut manifest = selected_manifest(&fixture).await;
    let identity = &mut manifest["worker_pull"]["accepted_runs"][id];
    assert_eq!(identity["sha256"], digest);
    assert_eq!(
        identity.as_object_mut().unwrap().remove("terminal"),
        Some(json!(1))
    );
    assert_eq!(*identity, before_identity);
    if !retain_summary {
        // Model an older writer preserving the accepted identity but dropping the summary.
        let path = selected_manifest_path(&storage).await;
        storage
            .put_raw(
                &path,
                serde_json::to_vec(&manifest).unwrap().into(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
    }
    let authority = selected_manifest(&fixture).await["worker_pull"].clone();
    assert_eq!(authority["permits"], json!([null, null]));
    assert_eq!(authority["receipts"].as_object().unwrap().len(), 1);
    assert!(projection.dispatch_outbox.is_empty());

    let state_writes = fixture.backend.state_writes.load(Ordering::SeqCst);
    let pointer = orchestration_manifest_pointer_path();
    let frozen = format!("accepted_plans/{plan_id}.json");
    let pointer_version = storage.head_raw(pointer).await.unwrap().unwrap().version;
    let frozen_version = storage.head_raw(&frozen).await.unwrap().unwrap().version;
    let key_path = reservation_path(KEY);
    let key_version = storage.head_raw(&key_path).await.unwrap().unwrap().version;
    let reopened = fixture.router(true);
    let mut unavailable = expected.clone();
    unavailable["state"] = json!("PENDING");
    unavailable["stateUnavailable"] = json!(true);
    assert_eq!(
        keyed_post(&reopened, &user, intent.clone()).await,
        (
            StatusCode::OK,
            if retain_summary {
                expected.clone()
            } else {
                unavailable.clone()
            }
        )
    );

    if retain_summary {
        let (status, body) = call(
            &reopened,
            Method::POST,
            &format!("{url}/rerun"),
            &user,
            None,
            json!({"mode": "subset", "selection": [INTENT], "runKey": KEY}),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "CONFLICT");
        assert_eq!(
            body["message"],
            "legacy orchestration writes are disabled for the worker-pull pilot"
        );
    }
    assert_eq!(callback(&reopened, &grant, "completed").await, completed);
    let (status, body) = keyed_post(
        &reopened,
        &user,
        json!({"selection": ["proof/alpha"], "labels": {"changed": "intent"}}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["details"]["conflictType"],
        "RUN_KEY_FINGERPRINT_MISMATCH"
    );
    assert_eq!(body["details"]["existingRunId"], id);
    assert_eq!(
        keyed_post(&reopened, &jwt_for_other_workspace(), intent.clone())
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(&reopened, Method::GET, &url, &user, None, Value::Null)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    let (status, body) = call(&reopened, Method::GET, RUNS, &user, None, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let runs = body["runs"].as_array().unwrap();
    assert_eq!(runs.len(), projection.runs.len());
    assert!(runs.iter().any(|run| run["runId"] == FRONTIER));
    assert!(runs.iter().all(|run| run["runId"] != id));
    assert_eq!(
        fixture.backend.state_writes.load(Ordering::SeqCst),
        state_writes
    );
    assert_eq!(
        storage.head_raw(pointer).await.unwrap().unwrap().version,
        pointer_version
    );
    assert_eq!(
        storage.head_raw(&frozen).await.unwrap().unwrap().version,
        frozen_version
    );
    assert_eq!(
        storage.head_raw(&key_path).await.unwrap().unwrap().version,
        key_version
    );
    let (_, replayed) = compactor.load_state().await.unwrap();
    assert!(replayed.dispatch_outbox.is_empty());
    assert_eq!(selected_manifest(&fixture).await["worker_pull"], authority);
    if !retain_summary && !direct_base {
        // Simulate a winner appearing after the preflight reservation read.
        let miss = &fixture.backend.miss_next_reservation_read;
        miss.store(true, Ordering::SeqCst);
        assert_eq!(
            keyed_post(&reopened, &user, intent.clone()).await,
            (StatusCode::OK, unavailable.clone())
        );
        assert!(!miss.load(Ordering::SeqCst));
        assert_eq!(
            storage.head_raw(pointer).await.unwrap().unwrap().version,
            pointer_version
        );
    }
    if retain_summary {
        assert_selected_evidence_rejected(&storage, &reopened, &user, id, &unavailable).await;
    }
    storage.delete(&frozen).await.unwrap();
    assert_eq!(
        keyed_post(&reopened, &user, intent).await.0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        storage.head_raw(pointer).await.unwrap().unwrap().version,
        pointer_version
    );
}

async fn selected_manifest_path(storage: &arco_core::ScopedStorage) -> String {
    let pointer: Value = serde_json::from_slice(
        &storage
            .get_raw(orchestration_manifest_pointer_path())
            .await
            .unwrap(),
    )
    .unwrap();
    pointer["manifest_path"].as_str().unwrap().to_owned()
}

async fn assert_selected_evidence_rejected(
    storage: &arco_core::ScopedStorage,
    router: &Router,
    user: &str,
    run_id: &str,
    unavailable: &Value,
) {
    let path = selected_manifest_path(storage).await;
    let original = storage.get_raw(&path).await.unwrap();
    for (field, value, expected) in [
        ("key", json!("different-key"), StatusCode::CONFLICT),
        ("plan_id", json!("different-plan"), StatusCode::CONFLICT),
        ("sha256", json!("a".repeat(64)), StatusCode::CONFLICT),
        ("terminal", json!(255), StatusCode::SERVICE_UNAVAILABLE),
        ("tasks", json!(2), StatusCode::OK),
    ] {
        let mut invalid: Value = serde_json::from_slice(&original).unwrap();
        invalid["worker_pull"]["accepted_runs"][run_id][field] = value;
        storage
            .put_raw(
                &path,
                serde_json::to_vec(&invalid).unwrap().into(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let before = state_versions(storage.backend().as_ref()).await;
        let (status, body) = keyed_post(router, user, json!({"selection": [INTENT]})).await;
        assert_eq!(status, expected, "{body}");
        if status == StatusCode::OK {
            // Acceptance still matches; this summary's task count does not bind to its plan.
            assert_eq!(&body, unavailable);
        } else {
            assert!(body.get("stateUnavailable").is_none());
        }
        assert_eq!(state_versions(storage.backend().as_ref()).await, before);
    }
    storage
        .put_raw(&path, original, WritePrecondition::None)
        .await
        .unwrap();
}

#[tokio::test]
async fn keyed_post_marks_projection_read_failure_only_after_acceptance() {
    let fixture = Fixture::new();
    let backend = &fixture.backend;
    let router = fixture.router(true);
    let user = jwt(WORKSPACE);
    let intent = json!({"selection": ["proof/alpha"]});
    assert_eq!(
        call(&router, Method::POST, MANIFESTS, &user, None, manifest())
            .await
            .0,
        StatusCode::CREATED
    );
    let (status, mut expected) = keyed_post(&router, &user, intent.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{expected}");
    assert_eq!(expected["state"], "PENDING");
    assert!(expected.get("stateUnavailable").is_none());
    let state_writes = backend.state_writes.load(Ordering::SeqCst);

    backend.fail_next_pointer_read.store(true, Ordering::SeqCst);
    let (status, body) = keyed_post(&router, &user, intent.clone()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.get("stateUnavailable").is_none());
    assert!(!backend.fail_next_pointer_read.load(Ordering::SeqCst));

    backend
        .fail_next_replay_status_read
        .store(true, Ordering::SeqCst);
    expected["created"] = json!(false);
    expected["stateUnavailable"] = json!(true);
    assert_eq!(
        keyed_post(&router, &user, intent.clone()).await,
        (StatusCode::OK, expected.clone())
    );
    assert!(!backend.fail_next_replay_status_read.load(Ordering::SeqCst));

    expected.as_object_mut().unwrap().remove("stateUnavailable");
    expected["state"] = json!("RUNNING");
    assert_eq!(
        keyed_post(&router, &user, intent).await,
        (StatusCode::OK, expected)
    );
    assert_eq!(backend.state_writes.load(Ordering::SeqCst), state_writes);
}

#[tokio::test]
async fn opted_in_keyed_post_reopens_selected_terminal_summary() {
    Box::pin(assert_keyed_terminal_expiry(true, false)).await;
}

#[tokio::test]
async fn opted_in_keyed_post_preserves_legacy_missing_summary_fallback() {
    Box::pin(assert_keyed_terminal_expiry(false, false)).await;
}

#[tokio::test]
async fn opted_in_keyed_post_reopens_direct_base_terminal_summary() {
    Box::pin(assert_keyed_terminal_expiry(true, true)).await;
}

#[tokio::test]
async fn opted_in_keyed_post_preserves_direct_base_missing_summary_fallback() {
    Box::pin(assert_keyed_terminal_expiry(false, true)).await;
}

#[tokio::test]
async fn durable_wake_keyed_terminal_replay_survives_projection_expiry() {
    let fixture = Fixture::new();
    fixture.enable_durable_wake_draft();
    fixture
        .backend
        .bind_pointer_reads
        .store(true, Ordering::SeqCst);
    let user = jwt(WORKSPACE);
    let server = fixture.server(true);
    let router = server.test_router();
    let intent = json!({"selection": [INTENT]});
    let (expected, _, _) = complete_keyed_run(&router, &user).await;
    let id = expected["runId"].as_str().unwrap();
    let plan_id = expected["planId"].as_str().unwrap();

    let storage = fixture.storage();
    let reservation = get_reservation(&storage, KEY).await.unwrap().unwrap();
    let digest = reservation.accepted_plan_sha256.as_deref().unwrap();
    let plan = load_accepted_run_plan(&storage, id, plan_id, digest)
        .await
        .unwrap();
    let compactor = MicroCompactor::new(storage.clone());
    let (_, projection) = compactor.load_state().await.unwrap();
    // The publication carries the wake, and the frozen plan does not.
    let run_capabilities = &projection.runs[id].fold_capabilities;
    assert!(run_capabilities.contains(WORKER_PULL_IMMEDIATE_WAKE_V1));
    let frozen_capabilities = &plan.events[0].fold_capabilities;
    assert!(!frozen_capabilities.contains(WORKER_PULL_IMMEDIATE_WAKE_V1));
    let manifest = selected_manifest(&fixture).await;
    assert_eq!(
        manifest["worker_pull"]["accepted_runs"][id]["wake_marked"],
        true
    );

    let later = frontier_plan(plan, &projection.runs[id].row_version);
    let (_, pilot) = crate::worker_pull_pilot::WorkerPullPilot::load(
        fixture.file.path(),
        fixture.backend.clone(),
        server.config(),
    )
    .unwrap();
    let cut = pilot.host.accept_plan(&later).await.unwrap();
    drop(router);

    let (selected, projection) = compactor.load_state().await.unwrap();
    assert_eq!(selected.revision_ulid, cut);
    assert!(!projection.runs.contains_key(id));
    // Capture keeps the settled outcome on the selected authority after the projection expires.
    let manifest = selected_manifest(&fixture).await;
    assert_eq!(
        manifest["worker_pull"]["accepted_runs"][id]["terminal"],
        json!(1)
    );

    let reopened = fixture.router(true);
    assert_eq!(
        keyed_post(&reopened, &user, intent).await,
        (StatusCode::OK, expected)
    );
}

const ACTOR_DIR: &str = "ARCO_TERMINAL_REPLAY_ACTOR_DIR";
const ACTOR_PHASE: &str = "ARCO_TERMINAL_REPLAY_ACTOR_PHASE";
const ACTOR_DIRECT_BASE: &str = "ARCO_TERMINAL_REPLAY_ACTOR_DIRECT_BASE";

#[tokio::test]
async fn keyed_terminal_replay_survives_process_restart() {
    assert_terminal_replay_survives_process_restart(false).await;
}

#[tokio::test]
async fn keyed_terminal_replay_survives_direct_base_process_restart() {
    assert_terminal_replay_survives_process_restart(true).await;
}

async fn assert_terminal_replay_survives_process_restart(direct_base: bool) {
    let dir = tempfile::tempdir().unwrap();
    let module = module_path!().split_once("::").unwrap().1;
    let actor = format!("{module}::terminal_replay_actor");
    for phase in ["expire", "replay"] {
        let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
        let output = tokio::time::timeout(
            Duration::from_mins(1),
            command
                .args(["--ignored", "--exact", &actor])
                .env(ACTOR_DIR, dir.path())
                .env(ACTOR_PHASE, phase)
                .env(ACTOR_DIRECT_BASE, if direct_base { "1" } else { "0" })
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("terminal replay actor must exit")
        .unwrap();
        assert!(
            output.status.success(),
            "{phase}: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            dir.path().join(phase).is_file(),
            "{phase} actor did not run"
        );
    }
}

#[tokio::test]
#[ignore = "child actor for keyed_terminal_replay_survives_process_restart"]
async fn terminal_replay_actor() {
    let dir = std::path::PathBuf::from(std::env::var_os(ACTOR_DIR).unwrap());
    let phase = std::env::var(ACTOR_PHASE).unwrap();
    let backend = Arc::new(
        persistent_flow_backend::PersistentFlowBackend::open(&dir.join("flow.json")).unwrap(),
    );
    let storage = arco_core::ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)
        .unwrap()
        .with_storage_prefix(PREFIX)
        .unwrap();
    let file = pilot_config_file();
    let server = pilot_server(Some(file.path()), backend.clone());
    let router = server.test_router();
    let user = jwt(WORKSPACE);
    let compactor = MicroCompactor::new(storage.clone());
    let receipt = match phase.as_str() {
        "expire" => {
            MicroCompactor::provision_workspace(&storage).await.unwrap();
            let (expected, _, _) = complete_keyed_run(&router, &user).await;
            let id = expected["runId"].as_str().unwrap();
            let reservation = get_reservation(&storage, KEY).await.unwrap().unwrap();
            let plan = load_accepted_run_plan(
                &storage,
                id,
                &reservation.plan_id,
                reservation.accepted_plan_sha256.as_deref().unwrap(),
            )
            .await
            .unwrap();
            let (mut before, projection) = compactor.load_state().await.unwrap();
            let direct_base = std::env::var(ACTOR_DIRECT_BASE).unwrap() == "1";
            if direct_base {
                fill_before_base_rewrite(&router, &user, &before).await;
                before = compactor.load_state().await.unwrap().0;
                assert_eq!(before.l0_count + 1, before.l0_limits.max_count);
            }
            let frontier = frontier_plan(plan, &projection.runs[id].row_version);
            let (_, pilot) = crate::worker_pull_pilot::WorkerPullPilot::load(
                file.path(),
                backend,
                server.config(),
            )
            .unwrap();
            pilot.host.accept_plan(&frontier).await.unwrap();
            let (selected, projection) = compactor.load_state().await.unwrap();
            if direct_base {
                assert_eq!(selected.l0_count, 0);
                assert!(selected.base_snapshot.snapshot_id.is_some());
                assert_ne!(
                    selected.base_snapshot.snapshot_id,
                    before.base_snapshot.snapshot_id
                );
            } else {
                assert!(selected.l0_deltas.last().unwrap().deletions.is_some());
            }
            assert!(!projection.runs.contains_key(id));
            json!({"pid": std::process::id(), "response": expected})
        }
        "replay" => {
            let expired: Value =
                serde_json::from_slice(&std::fs::read(dir.join("expire")).unwrap()).unwrap();
            assert_ne!(expired["pid"], json!(std::process::id()));
            let before = state_versions(backend.as_ref()).await;
            assert_eq!(
                keyed_post(&router, &user, json!({"selection": [INTENT]})).await,
                (StatusCode::OK, expired["response"].clone())
            );
            assert_eq!(state_versions(backend.as_ref()).await, before);
            json!({"pid": std::process::id(), "response": expired["response"]})
        }
        _ => panic!("unknown actor phase"),
    };
    std::fs::write(dir.join(phase), receipt.to_string()).unwrap();
}

#[cfg(feature = "aws")]
#[tokio::test]
#[ignore = "fixture actor for the packaged worker-pull terminal restart CI step"]
async fn packaged_terminal_fixture_actor() {
    assert_eq!(
        std::env::var("AWS_ENDPOINT").as_deref(),
        Ok("http://127.0.0.1:9000")
    );
    let backend = arco_storage::from_bucket("s3://arco-conformance").unwrap();
    let config_path =
        std::path::PathBuf::from(std::env::var_os("ARCO_FLOW_WORKER_PULL_PILOT_PATH").unwrap());
    let pilot_file: Value = serde_json::from_slice(&std::fs::read(&config_path).unwrap()).unwrap();
    let storage = arco_core::ScopedStorage::new(
        backend.clone(),
        pilot_file["tenant"].as_str().unwrap(),
        pilot_file["workspace"].as_str().unwrap(),
    )
    .unwrap()
    .with_storage_prefix(pilot_file["storagePrefix"].as_str().unwrap())
    .unwrap();
    let Ok(id) = std::env::var("ARCO_TERMINAL_FIXTURE_RUN_ID") else {
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        return;
    };

    let compactor = MicroCompactor::new(storage.clone());
    let (before, projection) = compactor.load_state().await.unwrap();
    if let Ok(revision) = std::env::var("ARCO_TERMINAL_FIXTURE_CHECK_REVISION") {
        assert_eq!(before.revision_ulid, revision);
        assert!(!projection.runs.contains_key(&id));
        assert!(projection.tasks.keys().all(|(run_id, _)| run_id != &id));
        assert!(
            projection
                .dispatch_outbox
                .values()
                .all(|row| row.run_id != id)
        );
        return;
    }
    assert_eq!(projection.runs[&id].state, RunState::Succeeded);
    let reservation = get_reservation(&storage, KEY).await.unwrap().unwrap();
    assert_eq!(reservation.run_id, id);
    let digest = reservation.accepted_plan_sha256.as_deref().unwrap();
    let plan = load_accepted_run_plan(&storage, &id, &reservation.plan_id, digest)
        .await
        .unwrap();
    // Advance the fixture frontier through normal worker-pull admission.
    let frontier = frontier_plan(plan, &projection.runs[&id].row_version);
    let config = Config::from_env().unwrap();
    let (_, pilot) =
        crate::worker_pull_pilot::WorkerPullPilot::load(&config_path, backend, &config).unwrap();
    let revision = pilot.host.accept_plan(&frontier).await.unwrap();

    let (selected, projection) = compactor.load_state().await.unwrap();
    assert_ne!(before.revision_ulid, revision);
    assert_eq!(selected.revision_ulid, revision);
    if std::env::var("ARCO_TERMINAL_FIXTURE_DIRECT_BASE").as_deref() == Ok("1") {
        assert_eq!(before.l0_count + 1, before.l0_limits.max_count);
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
        let deletions = selected
            .l0_deltas
            .last()
            .unwrap()
            .deletions
            .as_ref()
            .unwrap();
        let deletions: DeltaDeletions =
            serde_json::from_slice(&storage.get_raw(deletions.path()).await.unwrap()).unwrap();
        assert_eq!(deletions.runs, [id.as_str()]);
        assert_eq!(deletions.tasks.len(), 1);
        assert_eq!(deletions.tasks[0].0, id);
    }
    assert!(!projection.runs.contains_key(&id));
    assert!(projection.tasks.keys().all(|(run_id, _)| run_id != &id));
    assert!(projection.dispatch_outbox.is_empty());
    let selected = serde_json::to_value(selected).unwrap();
    let identity = &selected["worker_pull"]["accepted_runs"][id.as_str()];
    assert_eq!(identity["plan_id"], reservation.plan_id);
    assert_eq!(identity["sha256"], digest);
    assert_eq!(identity["terminal"], 1);
}

async fn state_versions(backend: &dyn StorageBackend) -> Vec<(String, String)> {
    // Replay may acquire and release the scoped lock. Compare the durable state objects.
    backend
        .list("")
        .await
        .unwrap()
        .into_iter()
        .filter(|object| !object.path.ends_with(orchestration_compaction_lock_path()))
        .map(|object| (object.path, object.version))
        .collect()
}
