//! Schedule E2E tests from manifest deploy through tick history.

// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::too_many_lines)]

use std::sync::Arc;

use anyhow::{Context, Result};
use axum::body::Body;
use axum::http::{Method, StatusCode, header};
use serde::de::DeserializeOwned;
use tower::ServiceExt;

use arco_api::server::ServerBuilder;
use arco_core::ScopedStorage;
use arco_core::storage::{MemoryBackend, StorageBackend};
use arco_flow::orchestration::callbacks::TaskOutput as CallbackTaskOutput;
use arco_flow::orchestration::compactor::MicroCompactor;
use arco_flow::orchestration::controllers::ScheduleController;
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, TaskDef, TaskOutcome, TickStatus, TriggerInfo,
};
use arco_flow::orchestration::ledger::LedgerWriter;
use chrono::{TimeZone, Utc};

#[path = "support/flow_workspace.rs"]
mod flow_workspace;

fn test_router(backend: Arc<dyn StorageBackend>) -> axum::Router {
    flow_workspace::provision(backend.clone());
    ServerBuilder::new()
        .debug(true)
        .storage_backend(backend)
        .build()
        .test_router()
}

mod helpers {
    use super::*;

    pub fn make_request_with_headers(
        method: Method,
        uri: &str,
        body: Option<serde_json::Value>,
        headers: &[(&str, &str)],
    ) -> Result<axum::http::Request<Body>> {
        let mut builder = axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header("X-Tenant-Id", "test-tenant")
            .header("X-Workspace-Id", "test-workspace")
            .header(header::CONTENT_TYPE, "application/json");

        for (key, value) in headers {
            builder = builder.header(*key, *value);
        }

        let body = match body {
            Some(v) => Body::from(serde_json::to_vec(&v).context("serialize request body")?),
            None => Body::empty(),
        };

        builder.body(body).context("build request")
    }

    async fn send(
        router: axum::Router,
        request: axum::http::Request<Body>,
    ) -> Result<axum::response::Response> {
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        Ok(response)
    }

    async fn response_body(
        response: axum::response::Response,
    ) -> Result<(StatusCode, axum::body::Bytes)> {
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 128 * 1024)
            .await
            .context("read response body")?;
        Ok((status, body))
    }

    pub async fn post_json_with_headers<T: DeserializeOwned>(
        router: axum::Router,
        uri: &str,
        body: serde_json::Value,
        headers: &[(&str, &str)],
    ) -> Result<(StatusCode, T)> {
        let request = make_request_with_headers(Method::POST, uri, Some(body), headers)?;
        let response = send(router, request).await?;
        let (status, body) = response_body(response).await?;
        let json = serde_json::from_slice(&body).with_context(|| {
            format!(
                "parse JSON response (status={status}): {}",
                String::from_utf8_lossy(&body)
            )
        })?;
        Ok((status, json))
    }

    pub async fn put_json_with_headers<T: DeserializeOwned>(
        router: axum::Router,
        uri: &str,
        body: serde_json::Value,
        headers: &[(&str, &str)],
    ) -> Result<(StatusCode, T)> {
        let request = make_request_with_headers(Method::PUT, uri, Some(body), headers)?;
        let response = send(router, request).await?;
        let (status, body) = response_body(response).await?;
        let json = serde_json::from_slice(&body).with_context(|| {
            format!(
                "parse JSON response (status={status}): {}",
                String::from_utf8_lossy(&body)
            )
        })?;
        Ok((status, json))
    }

    pub async fn get_json<T: DeserializeOwned>(
        router: axum::Router,
        uri: &str,
    ) -> Result<(StatusCode, T)> {
        let request = make_request_with_headers(Method::GET, uri, None, &[])?;
        let response = send(router, request).await?;
        let (status, body) = response_body(response).await?;
        let json = serde_json::from_slice(&body).with_context(|| {
            format!(
                "parse JSON response (status={status}): {}",
                String::from_utf8_lossy(&body)
            )
        })?;
        Ok((status, json))
    }
}

#[tokio::test]
async fn schedule_definitions_flow_from_manifest_to_tick_history() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let router = test_router(backend.clone());

    let manifest = serde_json::json!({
        "manifestVersion": "1.0",
        "codeVersionId": "abc123",
        "assets": [{
            "key": {"namespace": "analytics", "name": "users"},
            "id": "01HQXYZ123",
            "description": "User analytics asset"
        }],
        "schedules": [{
            "id": "daily-users",
            "cron": "0 0 * * *",
            "assets": ["analytics/users"],
            "timezone": "UTC"
        }]
    });

    let (status, _deploy): (_, serde_json::Value) = helpers::post_json_with_headers(
        router.clone(),
        "/api/v1/workspaces/test-workspace/manifests",
        manifest,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);

    let storage = ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
    let ledger = LedgerWriter::new(storage.clone());
    let compactor = MicroCompactor::new(storage.clone());

    let (_, fold_state) = compactor.load_state().await?;
    let definition = fold_state
        .schedule_definitions
        .get("daily-users")
        .context("expected schedule definition")?
        .clone();
    assert_eq!(definition.cron_expression, "0 0 * * *");
    assert_eq!(definition.timezone, "UTC");
    assert_eq!(
        definition.asset_selection,
        vec!["analytics/users".to_string()]
    );

    let now = Utc.with_ymd_and_hms(2025, 1, 15, 0, 0, 0).unwrap();
    let controller = ScheduleController::new();
    let events = controller.reconcile(&[definition], &[], now);
    assert!(
        events
            .iter()
            .any(|e| matches!(e.data, OrchestrationEventData::ScheduleTicked { .. })),
        "expected ScheduleTicked event"
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e.data, OrchestrationEventData::RunRequested { .. })),
        "expected RunRequested event"
    );

    let event_paths: Vec<String> = events.iter().map(LedgerWriter::event_path).collect();
    ledger.append_all(events).await?;
    compactor.compact_events(event_paths).await?;

    let expected_tick_id = format!("daily-users:{}", now.timestamp());

    let (status, schedules): (_, serde_json::Value) = helpers::get_json(
        router.clone(),
        "/api/v1/workspaces/test-workspace/schedules",
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    let schedules = schedules
        .get("schedules")
        .and_then(|v| v.as_array())
        .context("expected schedules array")?;
    assert!(
        schedules
            .iter()
            .any(|s| s.get("scheduleId")
                == Some(&serde_json::Value::String("daily-users".to_string()))),
        "expected schedule to appear in schedule_state"
    );

    let ticks_path = "/api/v1/workspaces/test-workspace/schedules/daily-users/ticks";
    let (status, ticks): (_, serde_json::Value) = helpers::get_json(router, ticks_path).await?;
    assert_eq!(status, StatusCode::OK);

    let ticks = ticks
        .get("ticks")
        .and_then(|v| v.as_array())
        .context("expected ticks array")?;
    let tick = ticks
        .iter()
        .find(|t| t.get("tickId") == Some(&serde_json::Value::String(expected_tick_id.clone())))
        .context("expected tick row")?;
    assert_eq!(
        tick.get("tickId"),
        Some(&serde_json::Value::String(expected_tick_id))
    );
    assert!(tick.get("runId").is_some());

    Ok(())
}

#[tokio::test]
async fn deploy_manifest_idempotency_does_not_duplicate_schedule_events() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let router = test_router(backend.clone());

    let manifest = serde_json::json!({
        "manifestVersion": "1.0",
        "codeVersionId": "abc123",
        "assets": [{
            "key": {"namespace": "analytics", "name": "users"},
            "id": "01HQXYZ123",
            "description": "User analytics asset"
        }],
        "schedules": [{
            "id": "daily-users",
            "cron": "0 0 * * *",
            "assets": ["analytics/users"],
            "timezone": "UTC"
        }]
    });

    let prefix = "tenant=test-tenant/workspace=test-workspace/ledger/orchestration/";
    let before = backend.list(prefix).await?;

    let (status, _deploy): (_, serde_json::Value) = helpers::post_json_with_headers(
        router.clone(),
        "/api/v1/workspaces/test-workspace/manifests",
        manifest.clone(),
        &[("Idempotency-Key", "idem-arco-schedules-001")],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);

    let after_first = backend.list(prefix).await?;
    assert!(
        after_first.len() > before.len(),
        "expected schedule events to be appended"
    );

    let (status, _deploy2): (_, serde_json::Value) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/manifests",
        manifest,
        &[("Idempotency-Key", "idem-arco-schedules-001")],
    )
    .await?;
    assert_eq!(status, StatusCode::OK);

    let after_second = backend.list(prefix).await?;
    assert_eq!(
        after_second.len(),
        after_first.len(),
        "expected idempotent manifest deploy to avoid schedule event bloat"
    );

    Ok(())
}

#[tokio::test]
async fn manifest_redeploy_does_not_override_operator_disabled_schedules() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let router = test_router(backend.clone());

    let manifest = serde_json::json!({
        "manifestVersion": "1.0",
        "codeVersionId": "abc123",
        "assets": [{
            "key": {"namespace": "analytics", "name": "users"},
            "id": "01HQXYZ123",
            "description": "User analytics asset"
        }],
        "schedules": [{
            "id": "daily-users",
            "cron": "0 0 * * *",
            "assets": ["analytics/users"],
            "timezone": "UTC"
        }]
    });

    let (status, _deploy): (_, serde_json::Value) = helpers::post_json_with_headers(
        router.clone(),
        "/api/v1/workspaces/test-workspace/manifests",
        manifest.clone(),
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);

    let (status, disabled): (_, serde_json::Value) = helpers::post_json_with_headers(
        router.clone(),
        "/api/v1/workspaces/test-workspace/schedules/daily-users/disable",
        serde_json::json!({}),
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        disabled.get("enabled"),
        Some(&serde_json::Value::Bool(false))
    );

    let (status, _deploy2): (_, serde_json::Value) = helpers::post_json_with_headers(
        router.clone(),
        "/api/v1/workspaces/test-workspace/manifests",
        manifest,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);

    let (status, schedule): (_, serde_json::Value) = helpers::get_json(
        router,
        "/api/v1/workspaces/test-workspace/schedules/daily-users",
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        schedule.get("enabled"),
        Some(&serde_json::Value::Bool(false))
    );

    Ok(())
}

#[tokio::test]
async fn schedule_crud_enable_disable_roundtrips_and_appears_in_list() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let router = test_router(backend.clone());

    let schedule_id = "daily-users";

    let create_body = serde_json::json!({
        "cronExpression": "0 0 * * *",
        "timezone": "UTC",
        "catchupWindowMinutes": 60,
        "maxCatchupTicks": 3,
        "assetSelection": ["analytics/users"],
        "enabled": true
    });

    let (status, created): (_, serde_json::Value) = helpers::put_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}"),
        create_body.clone(),
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(
        created.get("scheduleId"),
        Some(&serde_json::Value::String(schedule_id.to_string()))
    );
    assert_eq!(created.get("enabled"), Some(&serde_json::Value::Bool(true)));

    let created_version = created
        .get("definitionVersion")
        .and_then(|v| v.as_str())
        .context("expected definitionVersion")?
        .to_string();

    let (status, created_again): (_, serde_json::Value) = helpers::put_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}"),
        create_body,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        created_again.get("definitionVersion"),
        Some(&serde_json::Value::String(created_version.clone()))
    );

    let (status, schedule): (_, serde_json::Value) = helpers::get_json(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        schedule.get("cronExpression"),
        Some(&serde_json::Value::String("0 0 * * *".to_string()))
    );

    let (status, disabled): (_, serde_json::Value) = helpers::post_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}/disable"),
        serde_json::json!({}),
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        disabled.get("enabled"),
        Some(&serde_json::Value::Bool(false))
    );

    let disabled_version = disabled
        .get("definitionVersion")
        .and_then(|v| v.as_str())
        .context("expected definitionVersion")?
        .to_string();
    assert_ne!(disabled_version, created_version);

    let (status, disabled_again): (_, serde_json::Value) = helpers::post_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}/disable"),
        serde_json::json!({}),
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        disabled_again.get("definitionVersion"),
        Some(&serde_json::Value::String(disabled_version.clone()))
    );

    let (status, enabled): (_, serde_json::Value) = helpers::post_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}/enable"),
        serde_json::json!({}),
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(enabled.get("enabled"), Some(&serde_json::Value::Bool(true)));

    let enabled_version = enabled
        .get("definitionVersion")
        .and_then(|v| v.as_str())
        .context("expected definitionVersion")?
        .to_string();
    assert_ne!(enabled_version, disabled_version);

    let (status, enabled_again): (_, serde_json::Value) = helpers::post_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}/enable"),
        serde_json::json!({}),
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        enabled_again.get("definitionVersion"),
        Some(&serde_json::Value::String(enabled_version.clone()))
    );

    let update_body = serde_json::json!({
        "cronExpression": "0 1 * * *",
        "timezone": "UTC",
        "catchupWindowMinutes": 60,
        "maxCatchupTicks": 3,
        "assetSelection": ["analytics/users"],
        "enabled": true
    });

    let (status, updated): (_, serde_json::Value) = helpers::put_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}"),
        update_body,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        updated.get("cronExpression"),
        Some(&serde_json::Value::String("0 1 * * *".to_string()))
    );

    let updated_version = updated
        .get("definitionVersion")
        .and_then(|v| v.as_str())
        .context("expected definitionVersion")?
        .to_string();
    assert_ne!(updated_version, enabled_version);

    let (status, schedules): (_, serde_json::Value) =
        helpers::get_json(router, "/api/v1/workspaces/test-workspace/schedules").await?;
    assert_eq!(status, StatusCode::OK);

    let schedules = schedules
        .get("schedules")
        .and_then(|v| v.as_array())
        .context("expected schedules array")?;

    assert!(
        schedules.iter().any(|s| {
            s.get("scheduleId") == Some(&serde_json::Value::String(schedule_id.to_string()))
                && s.get("cronExpression")
                    == Some(&serde_json::Value::String("0 1 * * *".to_string()))
        }),
        "expected updated schedule to appear in list"
    );

    Ok(())
}

#[tokio::test]
async fn schedule_upsert_rejects_same_idempotency_key_with_different_payload() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let router = test_router(backend.clone());

    let schedule_id = "daily-users";
    let path = format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}");
    let idempotency_key = "idem-schedule-upsert-conflict-001";

    let create_body = serde_json::json!({
        "cronExpression": "0 0 * * *",
        "timezone": "UTC",
        "catchupWindowMinutes": 60,
        "maxCatchupTicks": 3,
        "assetSelection": ["analytics/users"],
        "enabled": true
    });

    let (status, created): (_, serde_json::Value) = helpers::put_json_with_headers(
        router.clone(),
        &path,
        create_body,
        &[("Idempotency-Key", idempotency_key)],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(
        created.get("cronExpression"),
        Some(&serde_json::Value::String("0 0 * * *".to_string()))
    );

    let conflicting_body = serde_json::json!({
        "cronExpression": "0 1 * * *",
        "timezone": "UTC",
        "catchupWindowMinutes": 60,
        "maxCatchupTicks": 3,
        "assetSelection": ["analytics/users"],
        "enabled": true
    });

    let (status, conflict): (_, serde_json::Value) = helpers::put_json_with_headers(
        router.clone(),
        &path,
        conflicting_body,
        &[("Idempotency-Key", idempotency_key)],
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(
        conflict
            .get("message")
            .and_then(|value| value.as_str())
            .is_some_and(|message| message.contains("different schedule mutation")),
        "expected schedule idempotency conflict message, got {conflict:?}"
    );

    let (status, schedule): (_, serde_json::Value) = helpers::get_json(router, &path).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        schedule.get("cronExpression"),
        Some(&serde_json::Value::String("0 0 * * *".to_string()))
    );

    Ok(())
}

#[tokio::test]
async fn schedule_tick_detail_exposes_run_key_and_run_id_linkage() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let router = test_router(backend.clone());

    let schedule_id = "daily-users";

    let create_body = serde_json::json!({
        "cronExpression": "0 0 * * *",
        "timezone": "UTC",
        "catchupWindowMinutes": 60,
        "maxCatchupTicks": 3,
        "assetSelection": ["analytics/users"],
        "enabled": true
    });

    let (status, _created): (_, serde_json::Value) = helpers::put_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}"),
        create_body,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);

    let storage = ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
    let ledger = LedgerWriter::new(storage.clone());
    let compactor = MicroCompactor::new(storage.clone());

    let (_, fold_state) = compactor.load_state().await?;
    let definition = fold_state
        .schedule_definitions
        .get(schedule_id)
        .context("expected schedule definition")?
        .clone();

    let now = Utc.with_ymd_and_hms(2025, 1, 15, 0, 0, 0).unwrap();
    let controller = ScheduleController::new();
    let events = controller.reconcile(&[definition], &[], now);

    let event_paths: Vec<String> = events.iter().map(LedgerWriter::event_path).collect();
    ledger.append_all(events).await?;
    compactor.compact_events(event_paths).await?;

    let expected_tick_id = format!("{schedule_id}:{}", now.timestamp());

    let tick_detail_path = format!(
        "/api/v1/workspaces/test-workspace/schedules/{schedule_id}/ticks/{expected_tick_id}"
    );
    let (status, tick): (_, serde_json::Value) =
        helpers::get_json(router.clone(), &tick_detail_path).await?;
    assert_eq!(status, StatusCode::OK);

    assert_eq!(
        tick.get("tickId"),
        Some(&serde_json::Value::String(expected_tick_id.clone()))
    );
    assert_eq!(
        tick.get("scheduleId"),
        Some(&serde_json::Value::String(schedule_id.to_string()))
    );
    assert!(tick.get("runKey").is_some());
    assert!(tick.get("runId").is_some());

    let ticks_path = format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}/ticks");
    let (status, ticks): (_, serde_json::Value) = helpers::get_json(router, &ticks_path).await?;
    assert_eq!(status, StatusCode::OK);

    let ticks = ticks
        .get("ticks")
        .and_then(|v| v.as_array())
        .context("expected ticks array")?;
    assert!(
        ticks
            .iter()
            .any(|t| t.get("tickId").and_then(|v| v.as_str()) == Some(expected_tick_id.as_str())),
        "expected tick to appear in history listing"
    );

    Ok(())
}

#[tokio::test]
async fn schedule_tick_detail_surfaces_skip_reason_and_error_message() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let router = test_router(backend.clone());

    let schedule_id = "daily-users";

    let create_body = serde_json::json!({
        "cronExpression": "0 0 * * *",
        "timezone": "UTC",
        "catchupWindowMinutes": 60,
        "maxCatchupTicks": 3,
        "assetSelection": ["analytics/users"],
        "enabled": false
    });

    let (status, _created): (_, serde_json::Value) = helpers::put_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}"),
        create_body,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);

    let storage = ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
    let ledger = LedgerWriter::new(storage.clone());
    let compactor = MicroCompactor::new(storage.clone());

    let (_, fold_state) = compactor.load_state().await?;
    let definition = fold_state
        .schedule_definitions
        .get(schedule_id)
        .context("expected schedule definition")?
        .clone();

    let now = Utc.with_ymd_and_hms(2025, 1, 15, 0, 0, 0).unwrap();
    let controller = ScheduleController::new();
    let events = controller.reconcile(&[definition], &[], now);

    let event_paths: Vec<String> = events.iter().map(LedgerWriter::event_path).collect();
    ledger.append_all(events).await?;
    compactor.compact_events(event_paths).await?;

    let skipped_tick_id = format!("{schedule_id}:{}", now.timestamp());

    let (status, skipped_tick): (_, serde_json::Value) = helpers::get_json(
        router.clone(),
        &format!(
            "/api/v1/workspaces/test-workspace/schedules/{schedule_id}/ticks/{skipped_tick_id}"
        ),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        skipped_tick.get("status"),
        Some(&serde_json::Value::String("SKIPPED".to_string()))
    );
    assert_eq!(
        skipped_tick.get("skipReason"),
        Some(&serde_json::Value::String("paused".to_string()))
    );
    assert!(skipped_tick.get("errorMessage").is_none());

    let failed_scheduled_for = Utc.with_ymd_and_hms(2025, 1, 15, 0, 1, 0).unwrap();
    let failed_tick_id = format!("{schedule_id}:{}", failed_scheduled_for.timestamp());

    let mut failed_tick_event = OrchestrationEvent::new_with_timestamp(
        "test-tenant",
        "test-workspace",
        OrchestrationEventData::ScheduleTicked {
            schedule_id: schedule_id.to_string(),
            scheduled_for: failed_scheduled_for,
            tick_id: failed_tick_id.clone(),
            definition_version: "def_v1".to_string(),
            asset_selection: vec!["analytics/users".to_string()],
            partition_selection: None,
            status: TickStatus::Failed {
                error: "boom".to_string(),
            },
            run_key: None,
            request_fingerprint: None,
        },
        failed_scheduled_for,
    );
    failed_tick_event.event_id = "evt_failed_tick_01".to_string();

    let failed_path = LedgerWriter::event_path(&failed_tick_event);
    ledger.append(failed_tick_event).await?;
    compactor.compact_events(vec![failed_path]).await?;

    let (status, failed_tick): (_, serde_json::Value) = helpers::get_json(
        router,
        &format!(
            "/api/v1/workspaces/test-workspace/schedules/{schedule_id}/ticks/{failed_tick_id}"
        ),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        failed_tick.get("status"),
        Some(&serde_json::Value::String("FAILED".to_string()))
    );
    assert_eq!(
        failed_tick.get("errorMessage"),
        Some(&serde_json::Value::String("boom".to_string()))
    );
    assert!(failed_tick.get("skipReason").is_none());

    Ok(())
}

#[tokio::test]
async fn list_schedule_ticks_missing_schedule_returns_empty_list() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let router = test_router(backend);

    let (status, body): (_, serde_json::Value) = helpers::get_json(
        router,
        "/api/v1/workspaces/test-workspace/schedules/does-not-exist/ticks",
    )
    .await?;

    assert_eq!(status, StatusCode::OK);

    let ticks = body
        .get("ticks")
        .and_then(|v| v.as_array())
        .context("expected ticks array")?;
    assert!(ticks.is_empty());
    assert!(
        body.get("nextCursor").is_none()
            || body.get("nextCursor") == Some(&serde_json::Value::Null)
    );

    Ok(())
}

#[tokio::test]
async fn lineage_metadata_flows_from_task_output_to_catalog_and_run_read_surfaces() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let router = test_router(backend.clone());

    let storage = ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
    let ledger = LedgerWriter::new(storage.clone());
    let compactor = MicroCompactor::new(storage.clone());

    let run_id = "run_lineage_api_q3";
    let plan_id = "plan_lineage_api_q3";
    let task_key = "analytics.users";
    let partition_key = "date=2025-01-15";

    let events = vec![
        OrchestrationEvent::new(
            "test-tenant",
            "test-workspace",
            OrchestrationEventData::RunTriggered {
                run_id: run_id.to_string(),
                plan_id: plan_id.to_string(),
                trigger: TriggerInfo::Manual {
                    user_id: "operator@example.com".to_string(),
                },
                root_assets: vec![task_key.to_string()],
                run_key: None,
                labels: std::collections::HashMap::new(),
                code_version: Some("code_v1".to_string()),
            },
        ),
        OrchestrationEvent::new(
            "test-tenant",
            "test-workspace",
            OrchestrationEventData::PlanCreated {
                run_id: run_id.to_string(),
                plan_id: plan_id.to_string(),
                tasks: vec![TaskDef {
                    key: task_key.to_string(),
                    depends_on: vec![],
                    asset_key: Some(task_key.to_string()),
                    partition_key: Some(partition_key.to_string()),
                    max_attempts: 1,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: true,
                }],
            },
        ),
        OrchestrationEvent::new(
            "test-tenant",
            "test-workspace",
            OrchestrationEventData::TaskStarted {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt: 1,
                attempt_id: "att_lineage_api_q3".to_string(),
                worker_id: "worker-1".to_string(),
            },
        ),
        OrchestrationEvent::new(
            "test-tenant",
            "test-workspace",
            OrchestrationEventData::TaskFinished {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt: 1,
                attempt_id: "att_lineage_api_q3".to_string(),
                worker_id: "worker-1".to_string(),
                outcome: TaskOutcome::Succeeded,
                materialization_id: Some("mat_lineage_api_q3".to_string()),
                error_message: None,
                output: Some(CallbackTaskOutput {
                    materialization_id: Some("mat_lineage_api_q3".to_string()),
                    row_count: None,
                    byte_size: None,
                    output_path: None,
                    delta_table: Some(task_key.to_string()),
                    delta_version: Some(17),
                    delta_partition: Some(partition_key.to_string()),
                    output_visibility_state: None,
                    published_at: None,
                    publish_error: None,
                    publication: None,
                }),
                error: None,
                metrics: None,
                cancelled_during_phase: None,
                partial_progress_json: None,
                asset_key: Some(task_key.to_string()),
                partition_key: Some(partition_key.to_string()),
                code_version: Some("code_v1".to_string()),
            },
        ),
    ];

    let event_paths: Vec<String> = events.iter().map(LedgerWriter::event_path).collect();
    ledger.append_all(events).await?;
    compactor.compact_events(event_paths).await?;

    let (status, run): (_, serde_json::Value) = helpers::get_json(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/runs/{run_id}"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);

    let run_task = run
        .get("tasks")
        .and_then(|v| v.as_array())
        .and_then(|tasks| {
            tasks
                .iter()
                .find(|task| task.get("taskKey").and_then(|v| v.as_str()) == Some(task_key))
        })
        .context("expected run task row")?;

    assert_eq!(
        run_task
            .get("deltaVersion")
            .and_then(serde_json::Value::as_i64),
        Some(17)
    );
    assert_eq!(
        run_task.get("deltaPartition").and_then(|v| v.as_str()),
        Some(partition_key)
    );
    let run_lineage_ref = run_task
        .get("executionLineageRef")
        .and_then(|v| v.as_str())
        .context("expected execution lineage ref on run task")?
        .to_string();

    let (status, partitions): (_, serde_json::Value) = helpers::get_json(
        router,
        &format!("/api/v1/workspaces/test-workspace/partitions?assetKey={task_key}"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);

    let partition = partitions
        .get("partitions")
        .and_then(|v| v.as_array())
        .and_then(|rows| {
            rows.iter()
                .find(|row| row.get("partitionKey").and_then(|v| v.as_str()) == Some(partition_key))
        })
        .context("expected partition status row")?;

    assert_eq!(
        partition
            .get("deltaVersion")
            .and_then(serde_json::Value::as_i64),
        Some(17)
    );
    assert_eq!(
        partition.get("deltaPartition").and_then(|v| v.as_str()),
        Some(partition_key)
    );
    assert_eq!(
        partition
            .get("executionLineageRef")
            .and_then(|v| v.as_str())
            .context("expected execution lineage ref on partition row")?,
        run_lineage_ref
    );

    Ok(())
}

#[tokio::test]
async fn schedule_upsert_validates_cron_timezone_and_assets() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let router = test_router(backend);

    let schedule_id = "daily-users";

    let body = serde_json::json!({
        "cronExpression": "0 0 * * *",
        "timezone": "UTC",
        "catchupWindowMinutes": 60,
        "maxCatchupTicks": 3,
        "assetSelection": [],
        "enabled": true
    });

    let (status, _resp): (_, serde_json::Value) = helpers::put_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}"),
        body,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let body = serde_json::json!({
        "cronExpression": "0 0 * *",
        "timezone": "UTC",
        "catchupWindowMinutes": 60,
        "maxCatchupTicks": 3,
        "assetSelection": ["analytics/users"],
        "enabled": true
    });

    let (status, _resp): (_, serde_json::Value) = helpers::put_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}"),
        body,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let body = serde_json::json!({
        "cronExpression": "0 0 * * *",
        "timezone": "Not/AZone",
        "catchupWindowMinutes": 60,
        "maxCatchupTicks": 3,
        "assetSelection": ["analytics/users"],
        "enabled": true
    });

    let (status, _resp): (_, serde_json::Value) = helpers::put_json_with_headers(
        router,
        &format!("/api/v1/workspaces/test-workspace/schedules/{schedule_id}"),
        body,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    Ok(())
}

mod deploy_replay {
    //! Same-key deploy retries against the latest-manifest index.

    use super::*;

    use std::ops::Range;
    use std::sync::Mutex;
    use std::time::Duration;

    use arco_core::lock::DistributedLock;
    use arco_core::storage::{ListPage, ObjectMeta, WritePrecondition, WriteResult};
    use arco_core::{ApiPaths, Error as CoreError};
    use arco_flow::orchestration::controllers::{ReadyDispatchAction, ReadyDispatchController};
    use bytes::Bytes;
    use serde_json::{Value, json};
    use tokio::sync::Notify;

    const MANIFESTS: &str = "/api/v1/workspaces/test-workspace/manifests";
    const INDEX: &str = "manifests/_index.json";
    const RECORDS: &str = "manifests/idempotency/";
    const LOCK: &str = "locks/orchestration.compaction.lock.json";
    const LEDGER: &str = "ledger/orchestration/";
    const POINTER: &str = "state/orchestration/manifest.pointer.json";
    const CRON_A: &str = "0 0 * * *";
    const CRON_B: &str = "0 6 * * *";
    const CRON_C: &str = "0 12 * * *";
    const NO_SCHEDULE: &str = "";

    /// A path fragment, and how many matching calls to let through first.
    type Fault = Mutex<Option<(&'static str, usize)>>;

    /// Memory storage that can fail one read, or fail or hold back one write,
    /// whose path contains an armed fragment.
    #[derive(Default)]
    struct FaultBackend {
        inner: MemoryBackend,
        fail_read: Fault,
        fail_next: Fault,
        hold_next: Fault,
        held: Notify,
        resume: Notify,
    }

    impl FaultBackend {
        fn take(slot: &Fault, path: &str) -> bool {
            slot.lock().is_ok_and(|mut armed| {
                armed
                    .take_if(|(part, skip)| {
                        let due = path.contains(*part) && *skip == 0;
                        if path.contains(*part) {
                            *skip = skip.saturating_sub(1);
                        }
                        due
                    })
                    .is_some()
            })
        }

        fn arm(slot: &Fault, part: &'static str) {
            Self::arm_after(slot, part, 0);
        }

        fn arm_after(slot: &Fault, part: &'static str, skip: usize) {
            if let Ok(mut armed) = slot.lock() {
                *armed = Some((part, skip));
            }
        }

        fn read_fault(&self, path: &str) -> arco_core::Result<()> {
            if Self::take(&self.fail_read, path) {
                return Err(CoreError::storage(format!("injected read failure: {path}")));
            }
            Ok(())
        }

        /// Fails one step of taking a lock that an earlier holder released.
        fn fail_lock(&self, step: LockStep) {
            match step {
                LockStep::Write => Self::arm(&self.fail_next, LOCK),
                LockStep::Head => Self::arm(&self.fail_read, LOCK),
                LockStep::Read => Self::arm_after(&self.fail_read, LOCK, 1),
            }
        }

        async fn wait_until_held(&self) -> Result<()> {
            tokio::time::timeout(Duration::from_secs(20), self.held.notified())
                .await
                .context("the deploy never attempted the held write")
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum LockStep {
        Write,
        Head,
        Read,
    }

    const LOCK_STEPS: [LockStep; 3] = [LockStep::Write, LockStep::Head, LockStep::Read];

    #[async_trait::async_trait]
    impl StorageBackend for FaultBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.read_fault(path)?;
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            if Self::take(&self.fail_next, path) {
                return Err(CoreError::storage(format!(
                    "injected write failure: {path}"
                )));
            }
            if Self::take(&self.hold_next, path) {
                self.held.notify_one();
                self.resume.notified().await;
            }
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn list_page(
            &self,
            prefix: &str,
            start_after: Option<&str>,
            limit: usize,
        ) -> arco_core::Result<ListPage> {
            self.inner.list_page(prefix, start_after, limit).await
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            self.read_fault(path)?;
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    /// A dispatched task whose worker has not reported yet.
    struct DispatchedTask {
        task_key: String,
        attempt: u32,
        attempt_id: String,
    }

    struct Workspace {
        backend: Arc<FaultBackend>,
        router: axum::Router,
        storage: ScopedStorage,
    }

    impl Workspace {
        fn new() -> Result<Self> {
            let backend = Arc::new(FaultBackend::default());
            Ok(Self {
                router: test_router(backend.clone()),
                storage: ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?,
                backend,
            })
        }

        async fn deploy(
            &self,
            code: &str,
            cron: &str,
            key: Option<&str>,
        ) -> Result<(StatusCode, Value)> {
            deploy(self.router.clone(), code, cron, key).await
        }

        /// Deploys and returns the ID of a manifest that must be accepted.
        async fn deployed(&self, code: &str, cron: &str, key: Option<&str>) -> Result<String> {
            let (status, body) = self.deploy(code, cron, key).await?;
            assert_eq!(status, StatusCode::CREATED, "{body}");
            manifest_id(&body)
        }

        /// Ends the held deploy's lease, as its expiry would.
        async fn expire_lease(&self) -> Result<()> {
            let backend: Arc<dyn StorageBackend> = self.backend.clone();
            DistributedLock::new(backend, LOCK).force_break().await?;
            Ok(())
        }

        async fn live_manifest(&self) -> Result<String> {
            let index: Value = serde_json::from_slice(&self.storage.get_raw(INDEX).await?)?;
            Ok(index
                .get("latestManifestId")
                .and_then(Value::as_str)
                .context("latestManifestId")?
                .to_string())
        }

        async fn live_cron(&self) -> Result<String> {
            let (_, fold) = MicroCompactor::new(self.storage.clone())
                .load_state()
                .await?;
            Ok(fold
                .schedule_definitions
                .get("daily-users")
                .context("schedule definition")?
                .cron_expression
                .clone())
        }

        async fn versions(&self) -> Result<Vec<(String, String)>> {
            let mut versions: Vec<_> = self
                .backend
                .list("")
                .await?
                .into_iter()
                .map(|meta| (meta.path, meta.version))
                .collect();
            versions.sort();
            Ok(versions)
        }

        /// Every stored object but the compaction lock, which a deploy takes
        /// even if it then refuses.
        async fn versions_except_lock(&self) -> Result<Vec<(String, String)>> {
            let mut versions = self.versions().await?;
            versions.retain(|(path, _)| path != LOCK);
            Ok(versions)
        }

        /// The code version that a run submitted now is planned from.
        async fn next_run_code_version(&self) -> Result<Option<String>> {
            let (status, body): (_, Value) = helpers::post_json_with_headers(
                self.router.clone(),
                "/api/v1/workspaces/test-workspace/runs",
                json!({"selection": ["analytics.users"], "runKey": "after-retry"}),
                &[],
            )
            .await?;
            assert_eq!(status, StatusCode::CREATED, "{body}");
            let run_id = body.get("runId").and_then(Value::as_str).context("runId")?;
            let (_, fold) = MicroCompactor::new(self.storage.clone())
                .load_state()
                .await?;
            Ok(fold.runs.get(run_id).context("run")?.code_version.clone())
        }

        /// Rewrites a key's record as one from before the starting index was
        /// recorded.
        async fn forget_starting_index(&self, key: &str) -> Result<()> {
            let path = ApiPaths::manifest_idempotency_path(key);
            let mut record: Value = serde_json::from_slice(&self.storage.get_raw(&path).await?)?;
            record
                .as_object_mut()
                .context("record object")?
                .remove("startingIndex")
                .context("startingIndex")?;
            self.storage
                .put_raw(
                    &path,
                    Bytes::from(serde_json::to_vec(&record)?),
                    WritePrecondition::None,
                )
                .await?;
            Ok(())
        }

        /// Submits a run and dispatches its task.
        async fn dispatch_task(&self) -> Result<DispatchedTask> {
            self.next_run_code_version().await?;
            let compactor = MicroCompactor::new(self.storage.clone());
            let (manifest, fold) = compactor.load_state().await?;
            let events: Vec<_> = ReadyDispatchController::with_defaults()
                .reconcile(&manifest, &fold)
                .into_iter()
                .filter_map(ReadyDispatchAction::into_event_data)
                .map(|data| OrchestrationEvent::new("test-tenant", "test-workspace", data))
                .collect();
            let task = events
                .iter()
                .find_map(|event| match &event.data {
                    OrchestrationEventData::DispatchRequested {
                        task_key,
                        attempt,
                        attempt_id,
                        ..
                    } => Some(DispatchedTask {
                        task_key: task_key.clone(),
                        attempt: *attempt,
                        attempt_id: attempt_id.clone(),
                    }),
                    _ => None,
                })
                .context("dispatch request")?;
            let paths = events.iter().map(LedgerWriter::event_path).collect();
            LedgerWriter::new(self.storage.clone())
                .append_all(events)
                .await?;
            compactor.compact_events(paths).await?;
            Ok(task)
        }

        /// Sends the worker callback that reports the task as started.
        async fn report_started(&self, task: &DispatchedTask) -> Result<(StatusCode, Value)> {
            helpers::post_json_with_headers(
                self.router.clone(),
                &format!("/api/v1/tasks/{}/started", task.task_key),
                json!({
                    "attempt": task.attempt,
                    "attemptId": task.attempt_id,
                    "workerId": "worker-1",
                    "startedAt": Utc::now().to_rfc3339()
                }),
                &[("Authorization", "Bearer test-token")],
            )
            .await
        }
    }

    async fn deploy(
        router: axum::Router,
        code: &str,
        cron: &str,
        key: Option<&str>,
    ) -> Result<(StatusCode, Value)> {
        let schedules = if cron == NO_SCHEDULE {
            json!([])
        } else {
            json!([{
                "id": "daily-users",
                "cron": cron,
                "assets": ["analytics/users"],
                "timezone": "UTC"
            }])
        };
        let manifest = json!({
            "manifestVersion": "1.0",
            "codeVersionId": code,
            "assets": [{
                "key": {"namespace": "analytics", "name": "users"},
                "id": "01HQXYZ123"
            }],
            "schedules": schedules
        });
        let headers: Vec<_> = key
            .map(|key| ("Idempotency-Key", key))
            .into_iter()
            .collect();
        helpers::post_json_with_headers(router, MANIFESTS, manifest, &headers).await
    }

    fn manifest_id(body: &Value) -> Result<String> {
        Ok(body
            .get("manifestId")
            .and_then(Value::as_str)
            .with_context(|| format!("manifestId in {body}"))?
            .to_string())
    }

    fn assert_superseded(status: StatusCode, body: &Value) {
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body.get("code").and_then(Value::as_str), Some("CONFLICT"));
        assert!(
            body.get("message")
                .and_then(Value::as_str)
                .is_some_and(|message| message.contains("is not live")),
            "{body}"
        );
    }

    #[tokio::test]
    async fn retry_finishes_a_deploy_whose_index_write_failed() -> Result<()> {
        // With and without an earlier deploy, so both the replacing and the
        // creating index write are repaired.
        for first in [false, true] {
            let ws = Workspace::new()?;
            if !first {
                ws.deployed("v1", CRON_A, None).await?;
            }
            FaultBackend::arm(&ws.backend.fail_next, INDEX);
            let (status, body) = ws.deploy("v2", CRON_B, Some("k2")).await?;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");

            let (status, body) = ws.deploy("v2", CRON_B, Some("k2")).await?;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(ws.live_manifest().await?, manifest_id(&body)?);
            assert_eq!(ws.live_cron().await?, CRON_B);
            assert_eq!(ws.next_run_code_version().await?.as_deref(), Some("v2"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn retry_applies_schedules_that_failed_after_the_index_write() -> Result<()> {
        // The schedule event cannot be stored, or it is stored but the
        // compaction that publishes it fails. The first pointer write is the
        // fence's.
        for (part, skip) in [(LEDGER, 0), (POINTER, 1)] {
            let ws = Workspace::new()?;
            let v1 = ws.deployed("v1", CRON_A, None).await?;
            FaultBackend::arm_after(&ws.backend.fail_next, part, skip);
            let (status, body) = ws.deploy("v2", CRON_B, Some("k2")).await?;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{part}: {body}");

            // Until a retry, runs use the new manifest and the old schedule
            // stays. Another publication does not apply the new one.
            let v2 = ws.live_manifest().await?;
            assert_ne!(v2, v1, "{part}");
            assert_eq!(ws.live_cron().await?, CRON_A, "{part}");
            assert_eq!(
                ws.next_run_code_version().await?.as_deref(),
                Some("v2"),
                "{part}"
            );
            assert_eq!(ws.live_cron().await?, CRON_A, "{part}");

            let (status, body) = ws.deploy("v2", CRON_B, Some("k2")).await?;
            assert_eq!(status, StatusCode::OK, "{part}: {body}");
            assert_eq!(manifest_id(&body)?, v2, "{part}");
            assert_eq!(ws.live_manifest().await?, v2, "{part}");
            assert_eq!(ws.live_cron().await?, CRON_B, "{part}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn retry_finishes_an_index_write_that_landed_after_the_lease() -> Result<()> {
        // Only a worker callback takes the lock in between, so the paused index
        // write still matches.
        for cron in [CRON_B, NO_SCHEDULE] {
            let ws = Workspace::new()?;
            let v1 = ws.deployed("v1", CRON_A, None).await?;
            let task = ws.dispatch_task().await?;
            FaultBackend::arm(&ws.backend.hold_next, INDEX);
            let paused = tokio::spawn(deploy(ws.router.clone(), "v2", cron, Some("k2")));
            ws.backend.wait_until_held().await?;
            ws.expire_lease().await?;
            let (status, body) = ws.report_started(&task).await?;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(ws.live_manifest().await?, v1);
            ws.backend.resume.notify_one();

            let (status, body) = paused.await??;
            let v2 = ws.live_manifest().await?;
            assert_ne!(v2, v1, "{body}");
            assert_eq!(ws.live_cron().await?, CRON_A);
            if cron == NO_SCHEDULE {
                assert_eq!(status, StatusCode::CREATED, "{body}");
                assert_eq!(manifest_id(&body)?, v2);
            } else {
                assert_eq!(status, StatusCode::CONFLICT, "{body}");
                assert!(
                    body.get("message")
                        .and_then(Value::as_str)
                        .is_some_and(|message| !message.contains("is not live")),
                    "{body}"
                );
            }

            let (status, body) = ws.deploy("v2", cron, Some("k2")).await?;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(manifest_id(&body)?, v2);
            assert_eq!(ws.live_manifest().await?, v2);
            let expected = if cron == NO_SCHEDULE { CRON_A } else { cron };
            assert_eq!(ws.live_cron().await?, expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn deploy_reports_a_lock_storage_failure_as_an_internal_error() -> Result<()> {
        for step in LOCK_STEPS {
            let ws = Workspace::new()?;
            let v1 = ws.deployed("v1", CRON_A, None).await?;
            ws.backend.fail_lock(step);
            let (status, body) = ws.deploy("v2", NO_SCHEDULE, Some("k2")).await?;
            assert_eq!(
                status,
                StatusCode::INTERNAL_SERVER_ERROR,
                "{step:?}: {body}"
            );
            assert_eq!(ws.live_manifest().await?, v1, "{step:?}");

            let (status, body) = ws.deploy("v2", NO_SCHEDULE, Some("k2")).await?;
            assert_eq!(status, StatusCode::OK, "{step:?}: {body}");
            assert_eq!(ws.live_manifest().await?, manifest_id(&body)?, "{step:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn worker_callback_stays_retryable_when_the_lock_storage_fails() -> Result<()> {
        let ws = Workspace::new()?;
        ws.deployed("v1", CRON_A, None).await?;
        let task = ws.dispatch_task().await?;
        for step in LOCK_STEPS {
            ws.backend.fail_lock(step);
            let (status, body) = ws.report_started(&task).await?;
            assert_eq!(
                status,
                StatusCode::INTERNAL_SERVER_ERROR,
                "{step:?}: {body}"
            );
        }
        let (status, body) = ws.report_started(&task).await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        Ok(())
    }

    #[tokio::test]
    async fn late_retry_of_a_superseded_deploy_changes_nothing() -> Result<()> {
        // M2 keeps M1's schedule, so its first attempt records no schedule
        // event and a replayed one would not be dropped as a duplicate.
        for index_write_fails in [false, true] {
            let ws = Workspace::new()?;
            ws.deployed("v1", CRON_A, None).await?;
            if index_write_fails {
                FaultBackend::arm(&ws.backend.fail_next, INDEX);
            }
            let (status, body) = ws.deploy("v2", CRON_A, Some("k2")).await?;
            assert_eq!(
                status,
                if index_write_fails {
                    StatusCode::INTERNAL_SERVER_ERROR
                } else {
                    StatusCode::CREATED
                },
                "{body}"
            );
            let m3 = ws.deployed("v3", CRON_B, Some("k3")).await?;
            let before = ws.versions().await?;

            let (status, body) = ws.deploy("v2", CRON_A, Some("k2")).await?;
            assert_superseded(status, &body);
            assert_eq!(ws.versions().await?, before);
            assert_eq!(ws.live_manifest().await?, m3);
            assert_eq!(ws.live_cron().await?, CRON_B);
        }
        Ok(())
    }

    #[tokio::test]
    async fn retry_never_recreates_an_index_that_was_lost() -> Result<()> {
        // The lost index named v3. `retry_finishes_a_deploy_whose_index_write_failed`
        // covers a first deploy, which must still create the index.
        for old_record in [false, true] {
            let ws = Workspace::new()?;
            ws.deployed("v1", CRON_A, None).await?;
            FaultBackend::arm(&ws.backend.fail_next, INDEX);
            let (status, body) = ws.deploy("v2", CRON_C, Some("k2")).await?;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
            if old_record {
                ws.forget_starting_index("k2").await?;
            }
            ws.deployed("v3", CRON_B, Some("k3")).await?;
            ws.storage.delete(INDEX).await?;
            let before = ws.versions().await?;

            let (status, body) = ws.deploy("v2", CRON_C, Some("k2")).await?;
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert!(
                body.get("message")
                    .and_then(Value::as_str)
                    .is_some_and(|message| message.contains("index is missing")
                        && message.contains("new idempotency key")),
                "{body}"
            );
            assert_eq!(ws.versions().await?, before);
            assert_eq!(ws.live_cron().await?, CRON_B);

            // The way out that the message names.
            let v2 = ws.deployed("v2", CRON_C, Some("k2-again")).await?;
            assert_eq!(ws.live_manifest().await?, v2);
            assert_eq!(ws.live_cron().await?, CRON_C);
        }
        Ok(())
    }

    #[tokio::test]
    async fn retry_refused_under_the_lease_publishes_nothing() -> Result<()> {
        // The index is lost, or names another manifest, after the retry's first
        // check and before it holds the lock.
        for index_lost in [true, false] {
            let ws = Workspace::new()?;
            ws.deployed("v1", CRON_A, None).await?;
            FaultBackend::arm(&ws.backend.fail_next, INDEX);
            let (status, body) = ws.deploy("v2", CRON_B, Some("k2")).await?;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");

            FaultBackend::arm(&ws.backend.hold_next, LOCK);
            let retry = tokio::spawn(deploy(ws.router.clone(), "v2", CRON_B, Some("k2")));
            ws.backend.wait_until_held().await?;
            if index_lost {
                ws.storage.delete(INDEX).await?;
            } else {
                ws.deployed("v3", CRON_A, None).await?;
            }
            let before = ws.versions_except_lock().await?;
            ws.backend.resume.notify_one();

            let (status, body) = retry.await??;
            if index_lost {
                assert_eq!(status, StatusCode::CONFLICT, "{body}");
                assert!(
                    body.get("message")
                        .and_then(Value::as_str)
                        .is_some_and(|message| message.contains("index is missing")),
                    "{body}"
                );
            } else {
                assert_superseded(status, &body);
            }
            // This covers the manifest pointer and every snapshot.
            assert_eq!(ws.versions_except_lock().await?, before);
        }
        Ok(())
    }

    #[tokio::test]
    async fn immediate_retry_and_key_reuse_change_nothing() -> Result<()> {
        let ws = Workspace::new()?;
        ws.deployed("v1", CRON_A, None).await?;
        let (status, original) = ws.deploy("v2", CRON_B, Some("k2")).await?;
        assert_eq!(status, StatusCode::CREATED);
        let before = ws.versions().await?;

        let (status, replay) = ws.deploy("v2", CRON_B, Some("k2")).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(replay, original);
        assert_eq!(ws.versions().await?, before);

        let (status, body) = ws.deploy("other", CRON_C, Some("k2")).await?;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body["message"],
            "idempotency key already used for a different manifest"
        );
        assert_eq!(ws.versions().await?, before);
        Ok(())
    }

    #[tokio::test]
    async fn deploy_landing_during_a_replay_is_not_overwritten() -> Result<()> {
        let ws = Workspace::new()?;
        ws.deployed("v1", CRON_A, None).await?;
        FaultBackend::arm(&ws.backend.fail_next, INDEX);
        let (status, _) = ws.deploy("v2", CRON_C, Some("k2")).await?;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

        FaultBackend::arm(&ws.backend.hold_next, INDEX);
        let replay = tokio::spawn(deploy(ws.router.clone(), "v2", CRON_C, Some("k2")));
        ws.backend.wait_until_held().await?;
        ws.expire_lease().await?;
        let m3 = ws.deployed("v3", CRON_B, None).await?;
        ws.backend.resume.notify_one();

        let (status, body) = replay.await??;
        assert_superseded(status, &body);
        assert_eq!(ws.live_manifest().await?, m3);
        assert_eq!(ws.live_cron().await?, CRON_B);
        Ok(())
    }

    #[tokio::test]
    async fn stalled_first_attempt_does_not_undo_later_deploys() -> Result<()> {
        let ws = Workspace::new()?;
        ws.deployed("v1", CRON_A, None).await?;
        FaultBackend::arm(&ws.backend.hold_next, INDEX);
        let stalled = tokio::spawn(deploy(ws.router.clone(), "v2", CRON_C, Some("k2")));
        ws.backend.wait_until_held().await?;
        ws.expire_lease().await?;
        let (status, body) = ws.deploy("v2", CRON_C, Some("k2")).await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        let m3 = ws.deployed("v3", CRON_B, Some("k3")).await?;
        ws.backend.resume.notify_one();

        let (status, body) = stalled.await??;
        assert_superseded(status, &body);
        assert_eq!(ws.live_manifest().await?, m3);
        assert_eq!(ws.live_cron().await?, CRON_B);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_attempts_with_one_key_settle_on_one_manifest() -> Result<()> {
        let ws = Workspace::new()?;
        FaultBackend::arm(&ws.backend.hold_next, RECORDS);
        let loser = tokio::spawn(deploy(ws.router.clone(), "v1", CRON_A, Some("k1")));
        ws.backend.wait_until_held().await?;
        let winner = ws.deployed("v1", CRON_A, Some("k1")).await?;
        ws.backend.resume.notify_one();

        let (status, body) = loser.await??;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(manifest_id(&body)?, winner);
        assert_eq!(ws.live_manifest().await?, winner);
        let (status, body) = ws.deploy("v1", CRON_A, Some("k1")).await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        Ok(())
    }

    #[tokio::test]
    async fn records_without_an_index_baseline_never_replace_the_index() -> Result<()> {
        let ws = Workspace::new()?;
        ws.deployed("v1", CRON_A, None).await?;
        ws.deployed("v2", CRON_A, Some("k2")).await?;
        ws.forget_starting_index("k2").await?;

        let (status, body) = ws.deploy("v2", CRON_A, Some("k2")).await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        let m3 = ws.deployed("v3", CRON_B, None).await?;
        let (status, body) = ws.deploy("v2", CRON_A, Some("k2")).await?;
        assert_superseded(status, &body);
        assert_eq!(ws.live_manifest().await?, m3);
        assert_eq!(ws.live_cron().await?, CRON_B);
        Ok(())
    }

    /// Pauses deploy A at `hold`, lets deploy B finish without a schedule
    /// change, then resumes A.
    async fn overtake_paused_deploy(
        replay: bool,
        hold: (&'static str, usize),
        lease_expires: bool,
        overtaking_cron: &'static str,
    ) -> Result<()> {
        let case = format!("replay={replay} hold={hold:?} overtaking={overtaking_cron:?}");
        let ws = Workspace::new()?;
        ws.deployed("v1", CRON_A, None).await?;
        if replay {
            FaultBackend::arm(&ws.backend.fail_next, INDEX);
            let (status, _) = ws.deploy("a", CRON_B, Some("ka")).await?;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{case}");
        }

        FaultBackend::arm_after(&ws.backend.hold_next, hold.0, hold.1);
        let paused = tokio::spawn(deploy(ws.router.clone(), "a", CRON_B, Some("ka")));
        ws.backend
            .wait_until_held()
            .await
            .with_context(|| case.clone())?;
        if lease_expires {
            ws.expire_lease().await?;
        }
        let b = ws.deployed("b", overtaking_cron, None).await?;
        ws.backend.resume.notify_one();

        let (status, body) = paused.await??;
        assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
        assert_eq!(ws.live_manifest().await?, b, "{case}");
        assert_eq!(ws.live_cron().await?, CRON_A, "{case}");

        let (status, body) = ws.deploy("a", CRON_B, Some("ka")).await?;
        assert_superseded(status, &body);
        assert_eq!(ws.live_manifest().await?, b, "{case}");
        assert_eq!(ws.live_cron().await?, CRON_A, "{case}");
        Ok(())
    }

    #[tokio::test]
    async fn deploy_paused_before_the_lease_cannot_publish_schedules_later() -> Result<()> {
        for replay in [true, false] {
            for cron in [CRON_A, NO_SCHEDULE] {
                overtake_paused_deploy(replay, (LOCK, 0), false, cron).await?;
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn deploy_paused_at_schedule_publication_cannot_finish_after_its_lease() -> Result<()> {
        // The pointer write after the fence is the last step of publishing the
        // schedule, past every check of the lease.
        for replay in [true, false] {
            for hold in [(LEDGER, 0), (POINTER, 1)] {
                for cron in [CRON_A, NO_SCHEDULE] {
                    overtake_paused_deploy(replay, hold, true, cron).await?;
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn unkeyed_deploy_that_loses_its_lease_starts_over() -> Result<()> {
        let ws = Workspace::new()?;
        ws.deployed("v1", CRON_A, None).await?;
        FaultBackend::arm(&ws.backend.hold_next, INDEX);
        let paused = tokio::spawn(deploy(ws.router.clone(), "v2", CRON_C, None));
        ws.backend.wait_until_held().await?;
        ws.expire_lease().await?;
        ws.deployed("v3", CRON_B, None).await?;
        ws.backend.resume.notify_one();

        // Without a key the last deploy to publish wins, index and schedule
        // together.
        let (status, body) = paused.await??;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        assert_eq!(ws.live_manifest().await?, manifest_id(&body)?);
        assert_eq!(ws.live_cron().await?, CRON_C);
        Ok(())
    }

    #[tokio::test]
    async fn deploy_never_recreates_a_pointer_lost_during_its_fence() -> Result<()> {
        // The pointer disappears after the fence read it and before the fence
        // replaces it.
        for cron in [CRON_B, NO_SCHEDULE] {
            let ws = Workspace::new()?;
            let v1 = ws.deployed("v1", CRON_A, None).await?;
            FaultBackend::arm(&ws.backend.hold_next, POINTER);
            let paused = tokio::spawn(deploy(ws.router.clone(), "v2", cron, None));
            ws.backend.wait_until_held().await?;
            ws.storage.delete(POINTER).await?;
            ws.backend.resume.notify_one();

            let (status, body) = paused.await??;
            assert!(ws.storage.head_raw(POINTER).await?.is_none(), "{body}");
            if cron == NO_SCHEDULE {
                assert_eq!(status, StatusCode::CREATED, "{body}");
                assert_eq!(ws.live_manifest().await?, manifest_id(&body)?);
            } else {
                assert_eq!(status, StatusCode::CONFLICT, "{body}");
                assert!(
                    body.get("message")
                        .and_then(Value::as_str)
                        .is_some_and(|message| message.contains("bootstrap refused")),
                    "{body}"
                );
                assert_eq!(ws.live_manifest().await?, v1);
            }
        }
        Ok(())
    }
}
