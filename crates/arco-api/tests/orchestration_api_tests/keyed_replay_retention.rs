use std::sync::Arc;

use anyhow::{Context, Result};
use arco_api::{config::Config, server::Server};
use arco_core::{ScopedStorage, WritePrecondition};
use arco_flow::orchestration::{
    accepted_plan::{AcceptedRunPlan, load_accepted_run_plan},
    compactor::{MicroCompactor, RetentionLimits, RunState},
    events::OrchestrationEventData,
    run_key::get_reservation,
    worker_pull::WorkerPull,
};
use arco_flow::{orchestration_compaction_lock_path, orchestration_manifest_pointer_path};
use arco_test_utils::{StorageOp, TracingMemoryBackend};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode},
};
use chrono::{DateTime, TimeDelta, Utc};
use jsonwebtoken::{EncodingKey, Header, encode};
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use tower::ServiceExt;
use ulid::Ulid;

const TENANT: &str = "retention-tenant";
const WORKSPACE: &str = "retention-workspace";
const RUNS: &str = "/api/v1/workspaces/retention-workspace/runs";
const KEY: &str = "terminal-retry";
const SESSION: &str = "retention-fixture-worker-session-token";
const JWT_KEY: &str = "retention-fixture-user-signing-secret";
const LATER_RUN: &str = "retention-frontier";

async fn request(
    router: &Router,
    method: Method,
    path: &str,
    token: &str,
    key: Option<&str>,
    body: &Value,
    expected: StatusCode,
) -> Result<Value> {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json");
    if let Some(key) = key {
        builder = builder.header("idempotency-key", key);
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::from(body.to_string()))?)
        .await?;
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await?;
    assert_eq!(
        status,
        expected,
        "{path}: {}",
        String::from_utf8_lossy(&bytes)
    );
    Ok(serde_json::from_slice(&bytes)?)
}

async fn submit(
    router: &Router,
    token: &str,
    intent: &Value,
    expected: StatusCode,
) -> Result<Value> {
    request(
        router,
        Method::POST,
        RUNS,
        token,
        Some(KEY),
        intent,
        expected,
    )
    .await
}

async fn get(router: &Router, path: &str, token: &str, expected: StatusCode) -> Result<Value> {
    request(
        router,
        Method::GET,
        path,
        token,
        None,
        &Value::Null,
        expected,
    )
    .await
}

async fn complete(router: &Router, run_id: &str) -> Result<()> {
    let claim = request(
        router,
        Method::POST,
        "/worker-pull/api/v1/tasks/claim",
        SESSION,
        None,
        &json!({"requestId": "complete-original"}),
        StatusCode::OK,
    )
    .await?;
    assert_eq!(
        claim.get("status").and_then(Value::as_str),
        Some("granted"),
        "{claim}"
    );
    let envelope = claim.pointer("/grant/envelope").context("claim envelope")?;
    assert_eq!(envelope.get("runId").and_then(Value::as_str), Some(run_id));
    let task_id = envelope
        .get("taskId")
        .and_then(Value::as_str)
        .context("task ID")?;
    let token = envelope
        .get("taskToken")
        .and_then(Value::as_str)
        .context("callback token")?;
    let mut body = json!({
        "attempt": envelope.get("attempt").context("claim attempt")?,
        "attemptId": envelope.get("attemptId").context("claim attempt ID")?,
        "workerId": "first",
    });
    for action in ["started", "completed"] {
        if action == "completed" {
            body.as_object_mut()
                .context("callback request object")?
                .insert("outcome".into(), json!("SUCCEEDED"));
        }
        let result = request(
            router,
            Method::POST,
            &format!("/worker-pull/api/v1/tasks/{task_id}/{action}"),
            token,
            None,
            &body,
            StatusCode::OK,
        )
        .await?;
        if action == "completed" {
            assert_eq!(
                result.get("finalState").and_then(Value::as_str),
                Some("SUCCEEDED")
            );
        }
    }
    Ok(())
}

fn later_plan(mut plan: AcceptedRunPlan, terminal_version: &str) -> Result<AcceptedRunPlan> {
    let limits = RetentionLimits::from_env_or_default();
    assert!(
        limits.terminal_run_days > 0,
        "fixture requires enabled terminal retention"
    );
    let terminal = terminal_version.parse::<Ulid>()?;
    let time = DateTime::<Utc>::from_timestamp_millis(i64::try_from(terminal.timestamp_ms())?)
        .context("terminal row version timestamp")?
        .checked_add_signed(
            TimeDelta::days(i64::from(limits.terminal_run_days)) + TimeDelta::milliseconds(1),
        )
        .context("fixture retention frontier timestamp")?;
    let [trigger, planned] = plan.events.as_mut_slice() else {
        anyhow::bail!("expected the frozen trigger and plan");
    };
    let OrchestrationEventData::RunTriggered {
        run_id,
        plan_id,
        run_key,
        ..
    } = &mut trigger.data
    else {
        anyhow::bail!("expected a frozen trigger");
    };
    *run_id = LATER_RUN.into();
    *plan_id = LATER_RUN.into();
    *run_key = Some(LATER_RUN.into());
    let OrchestrationEventData::PlanCreated {
        run_id, plan_id, ..
    } = &mut planned.data
    else {
        anyhow::bail!("expected frozen task definitions");
    };
    *run_id = LATER_RUN.into();
    *plan_id = LATER_RUN.into();
    // Retention follows selected event IDs. Give the fixture's later plan its own event time.
    let millis = u64::try_from(time.timestamp_millis())?;
    for (event, sequence) in [(trigger, 0), (planned, 1)] {
        event.event_id = Ulid::from_parts(millis, sequence).to_string();
        event.timestamp = time;
        event.idempotency_key = event.data.idempotency_key();
        event.correlation_id = Some(LATER_RUN.into());
    }
    Ok(plan)
}

fn writes(backend: &TracingMemoryBackend) -> Vec<StorageOp> {
    backend
        .operations()
        .into_iter()
        .filter(|op| matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. }))
        .collect()
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn keyed_retry_after_selected_terminal_retention() -> Result<()> {
    let backend = Arc::new(TracingMemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)?;
    MicroCompactor::provision_workspace(&storage).await?;
    let host_config = json!({
        "permits": 1,
        "callbackBaseUrl": "http://127.0.0.1:8011/worker-pull",
        "claimKey": vec![10_u8; 32],
        "controlToken": "retention-fixture-controller-token",
        "sessions": {"first": SESSION},
    });
    let pilot = NamedTempFile::new()?;
    serde_json::to_writer(
        pilot.as_file(),
        &json!({
            "tenant": TENANT, "workspace": WORKSPACE, "host": host_config,
        }),
    )?;
    let mut config = Config {
        debug: false,
        worker_pull_pilot_path: Some(pilot.path().to_owned()),
        ..Config::default()
    };
    config.jwt.hs256_secret = Some(JWT_KEY.into());
    config.task_token.hs256_secret = "retention-fixture-task-signing-secret".into();
    config.storage.bucket = Some("s3://retention-test".into());
    let server = || Server::with_storage_backend(config.clone(), backend.clone()).test_router();
    let router = server();
    let token = encode(
        &Header::default(),
        &json!({
            "tenant": TENANT, "workspace": WORKSPACE, "sub": "retention-fixture",
            "exp": Utc::now().timestamp() + 600,
        }),
        &EncodingKey::from_secret(JWT_KEY.as_bytes()),
    )?;

    let manifest = request(
        &router,
        Method::POST,
        "/api/v1/workspaces/retention-workspace/manifests",
        &token,
        None,
        &json!({
            "manifestVersion": "1.0",
            "codeVersionId": "retention-fixture-v1",
            "assets": [{
                "key": {"namespace": "proof", "name": "alpha"},
                "id": "00000000-0000-4000-8000-000000000001",
                "publishesOutput": false,
                "execution": {"maxAttempts": 1, "heartbeatTimeoutSec": 60}
            }]
        }),
        StatusCode::CREATED,
    )
    .await?;
    let intent = json!({"selection": ["proof/alpha"]});
    let created = submit(&router, &token, &intent, StatusCode::CREATED).await?;
    assert_eq!(created["created"], true);
    let run_id = created["runId"].as_str().context("created run ID")?;
    let plan_id = created["planId"].as_str().context("created plan ID")?;
    let run_url = format!("{RUNS}/{run_id}");
    complete(&router, run_id).await?;
    let terminal = get(&router, &run_url, &token, StatusCode::OK).await?;
    assert_eq!(terminal["workspaceId"], WORKSPACE);
    assert_eq!(terminal["state"], "SUCCEEDED");
    let [task] = terminal["tasks"]
        .as_array()
        .context("terminal task list")?
        .as_slice()
    else {
        anyhow::bail!("expected one completed task: {terminal}");
    };
    assert_eq!(task["state"], "SUCCEEDED");
    assert_eq!(task["requiresVisibleOutput"], false);

    let reservation = get_reservation(&storage, KEY)
        .await?
        .context("key reservation")?;
    assert_eq!(reservation.run_id, run_id);
    assert_eq!(reservation.plan_id, plan_id);
    let sha = reservation
        .accepted_plan_sha256
        .as_deref()
        .context("frozen plan digest")?;
    let plan = load_accepted_run_plan(&storage, run_id, plan_id, sha).await?;
    let manifest_ref = plan.manifest.as_ref().context("frozen manifest")?;
    assert_eq!(
        Some(manifest_ref.manifest_id.as_str()),
        manifest["manifestId"].as_str()
    );
    assert_eq!(plan.events[0].event_id, reservation.event_id);
    assert_eq!(
        Some(&plan.events[1].event_id),
        reservation.plan_event_id.as_ref()
    );
    assert!(plan.native_delta.is_none());

    let scope = storage.scope().prefix();
    let pointer = format!("{scope}/{}", orchestration_manifest_pointer_path());
    let frozen = format!("{scope}/accepted_plans/{plan_id}.json");
    let lock = orchestration_compaction_lock_path();
    let frozen_version = backend.version(&frozen).context("frozen plan version")?;
    let terminal_pointer = backend
        .version(&pointer)
        .context("terminal pointer version")?;
    let mut expected = created.clone();
    expected["created"] = json!(false);
    expected["state"] = json!("SUCCEEDED");
    assert_eq!(
        submit(&router, &token, &intent, StatusCode::OK).await?,
        expected
    );
    assert_eq!(
        backend.version(&pointer).as_deref(),
        Some(terminal_pointer.as_str())
    );

    let compactor = MicroCompactor::new(storage.clone());
    let (_, before) = compactor.load_state().await?;
    assert_eq!(before.runs[run_id].state, RunState::Succeeded);
    let later = later_plan(plan, &before.runs[run_id].row_version)?;
    let later_revision = WorkerPull::new(storage, serde_json::from_value(host_config)?)?
        .accept_plan(&later)
        .await?;
    drop(router);
    // Reopen the HTTP server state over the same in-process backend.
    let reopened = server();
    let expired_pointer = backend
        .version(&pointer)
        .context("retention pointer version")?;
    assert_ne!(expired_pointer, terminal_pointer);
    let (selected, after) = compactor.load_state().await?;
    assert_eq!(selected.revision_ulid, later_revision);
    assert_eq!(
        selected.watermarks.last_visible_event_id.as_ref(),
        Some(&later.events[1].event_id)
    );
    assert!(
        selected
            .l0_deltas
            .last()
            .is_some_and(|delta| delta.deletion_count >= 2 && delta.deletions.is_some())
    );
    assert!(!after.runs.contains_key(run_id));
    assert!(!after.tasks.keys().any(|(run, _)| run == run_id));
    assert!(
        after
            .dispatch_outbox
            .values()
            .all(|dispatch| dispatch.run_id != run_id)
    );
    let authority = serde_json::to_value(&selected)?;
    assert_eq!(
        authority["worker_pull"]["accepted_runs"][run_id]["sha256"],
        sha
    );
    assert_eq!(authority["worker_pull"]["permits"], json!([null]));

    let lock_version = backend.version(lock).context("compaction lock version")?;
    backend.clear_operations();
    expected["state"] = json!("PENDING");
    assert_eq!(
        submit(&reopened, &token, &intent, StatusCode::OK).await?,
        expected
    );
    assert_ne!(
        backend.version(lock).as_deref(),
        Some(lock_version.as_str())
    );
    let replay_writes = writes(&backend);
    assert!(
        replay_writes
            .iter()
            .any(|op| matches!(op, StorageOp::Put { path, .. } if path == lock))
    );
    let plan_attempts = replay_writes
        .iter()
        .filter(|op| {
            matches!(
                op, StorageOp::Put { path, precondition: WritePrecondition::DoesNotExist, .. }
                    if path == &frozen
            )
        })
        .count();
    assert_eq!(plan_attempts, 1, "{replay_writes:?}");
    assert!(
        replay_writes.iter().all(|op| matches!(
            op, StorageOp::Put { path, .. } if path == lock || path == &frozen
        )),
        "{replay_writes:?}"
    );

    backend.clear_operations();
    let mut changed = intent;
    changed["labels"] = json!({"intent": "different"});
    let conflict = submit(&reopened, &token, &changed, StatusCode::CONFLICT).await?;
    assert_eq!(
        conflict["details"]["conflictType"],
        "RUN_KEY_FINGERPRINT_MISMATCH"
    );
    assert_eq!(conflict["details"]["existingRunId"], run_id);
    assert!(writes(&backend).is_empty(), "{:?}", writes(&backend));
    assert_eq!(
        backend.version(&pointer).as_deref(),
        Some(expired_pointer.as_str())
    );
    assert_eq!(
        backend.version(&frozen).as_deref(),
        Some(frozen_version.as_str())
    );

    get(&reopened, &run_url, &token, StatusCode::NOT_FOUND).await?;
    let list = get(&reopened, RUNS, &token, StatusCode::OK).await?;
    let [survivor] = list["runs"]
        .as_array()
        .context("remaining runs")?
        .as_slice()
    else {
        anyhow::bail!("expected only the later fixture run: {list}");
    };
    assert_eq!(survivor["runId"], LATER_RUN);
    Ok(())
}
