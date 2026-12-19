use super::*;
use arco_flow::orchestration::{
    accepted_plan::{AcceptedRunPlan, load_accepted_run_plan},
    compactor::{DeltaDeletions, MicroCompactor, RetentionLimits, RunState},
    events::OrchestrationEventData,
    run_key::get_reservation,
};
use chrono::{DateTime, TimeDelta};
use ulid::Ulid;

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

#[allow(clippy::too_many_lines)]
async fn assert_keyed_terminal_expiry(capture: bool) {
    let fixture = Fixture::new();
    let user = jwt(WORKSPACE);
    let server = fixture.server(true);
    let router = server.test_router();
    let intent = json!({"selection": ["proof/alpha"]});
    assert_eq!(
        call(&router, Method::POST, MANIFESTS, &user, None, manifest())
            .await
            .0,
        StatusCode::CREATED
    );
    let (status, created) = keyed_post(&router, &user, intent.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["created"], true);
    let id = created["runId"].as_str().unwrap();
    let plan_id = created["planId"].as_str().unwrap();
    let url = format!("{RUNS}/{id}");

    let grant = claim(&router, "claim-before-expiry").await;
    assert_eq!(grant["grant"]["envelope"]["runId"], id);
    assert_eq!(callback(&router, &grant, "started").await.0, StatusCode::OK);
    let completed = callback(&router, &grant, "completed").await;
    assert_eq!(completed.0, StatusCode::OK);
    assert_eq!(completed.1["finalState"], "SUCCEEDED");
    let mut expected = created.clone();
    expected["created"] = json!(false);
    expected["state"] = json!("SUCCEEDED");
    assert_eq!(
        keyed_post(&router, &user, intent.clone()).await,
        (StatusCode::OK, expected.clone())
    );

    let storage = fixture.storage();
    let reservation = get_reservation(&storage, KEY).await.unwrap().unwrap();
    let digest = reservation.accepted_plan_sha256.as_deref().unwrap();
    let plan = load_accepted_run_plan(&storage, id, plan_id, digest)
        .await
        .unwrap();
    let compactor = MicroCompactor::new(storage.clone());
    let (_, before) = compactor.load_state().await.unwrap();
    assert_eq!(before.runs[id].state, RunState::Succeeded);
    let later = frontier_plan(plan, &before.runs[id].row_version);
    let (_, pilot) = crate::worker_pull_pilot::WorkerPullPilot::load(
        fixture.file.path(),
        fixture.backend.clone(),
        server.config(),
    )
    .unwrap();
    let host = pilot.host;
    let host = if capture {
        host.with_fixture_selected_terminal_replay()
    } else {
        host
    };
    let cut = host.accept_plan(&later).await.unwrap();
    drop(router);

    let (selected, projection) = compactor.load_state().await.unwrap();
    assert_eq!(selected.revision_ulid, cut);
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
    assert!(!projection.runs.contains_key(id));
    assert!(projection.tasks.keys().all(|(run_id, _)| run_id != id));
    let authority = selected_manifest(&fixture).await["worker_pull"].clone();
    assert_eq!(authority["accepted_runs"][id]["sha256"], digest);
    assert_eq!(
        authority["accepted_runs"][id].get("terminal"),
        capture.then_some(&json!(1))
    );
    assert_eq!(authority["permits"], json!([null, null]));
    assert_eq!(authority["receipts"].as_object().unwrap().len(), 1);
    assert!(projection.dispatch_outbox.is_empty());

    let pointer = orchestration_manifest_pointer_path();
    let frozen = format!("accepted_plans/{plan_id}.json");
    let pointer_version = storage.head_raw(pointer).await.unwrap().unwrap().version;
    let frozen_version = storage.head_raw(&frozen).await.unwrap().unwrap().version;
    let reopened = fixture
        .server(true)
        .test_router_with_selected_terminal_replay();
    if !capture {
        expected["state"] = json!("PENDING");
    }
    assert_eq!(
        keyed_post(&reopened, &user, intent.clone()).await,
        (StatusCode::OK, expected.clone())
    );

    expected["state"] = json!("PENDING");
    assert_eq!(
        keyed_post(&fixture.router(true), &user, intent.clone()).await,
        (StatusCode::OK, expected)
    );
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
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["runId"], FRONTIER);
    assert_eq!(
        storage.head_raw(pointer).await.unwrap().unwrap().version,
        pointer_version
    );
    assert_eq!(
        storage.head_raw(&frozen).await.unwrap().unwrap().version,
        frozen_version
    );
    assert_eq!(selected_manifest(&fixture).await["worker_pull"], authority);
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

#[tokio::test]
async fn opted_in_keyed_post_reopens_selected_terminal_summary() {
    Box::pin(assert_keyed_terminal_expiry(true)).await;
}

#[tokio::test]
async fn opted_in_keyed_post_preserves_legacy_missing_summary_fallback() {
    Box::pin(assert_keyed_terminal_expiry(false)).await;
}
