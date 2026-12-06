//! Worker dispatch envelope contract tests.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use arco_flow::orchestration::worker_contract::WorkerDispatchEnvelope;
use arco_worker_contract::callback_task_id;
use chrono::{TimeZone, Utc};
use serde_json::json;

fn sample_envelope() -> WorkerDispatchEnvelope {
    WorkerDispatchEnvelope {
        tenant_id: "tenant-a".to_string(),
        workspace_id: "workspace-b".to_string(),
        task_id: callback_task_id("run-123", "analytics.daily_sales"),
        run_id: "run-123".to_string(),
        task_key: "analytics.daily_sales".to_string(),
        attempt: 2,
        attempt_id: "01HQ123ATT".to_string(),
        dispatch_id: "dispatch:run-123:analytics.daily_sales:2".to_string(),
        execution_location_id: Some("local-dev".to_string()),
        partition_key: Some("date=d:2026-01-01".to_string()),
        heartbeat_timeout_sec: Some(300),
        requires_visible_output: Some(true),
        inputs: None,
        worker_queue: "default-queue".to_string(),
        callback_base_url: "https://api.arco.dev".to_string(),
        task_token: "jwt-token".to_string(),
        token_expires_at: Utc
            .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
            .single()
            .expect("timestamp"),
        traceparent: Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_string()),
        payload: json!({
            "asset": "analytics.daily_sales",
            "partition": "date=2026-01-01"
        }),
    }
}

#[test]
fn worker_dispatch_envelope_round_trips_json() {
    let envelope = sample_envelope();

    let json = serde_json::to_string(&envelope).expect("serialize envelope");
    let parsed: WorkerDispatchEnvelope = serde_json::from_str(&json).expect("deserialize");

    assert_eq!(parsed.tenant_id, "tenant-a");
    assert_eq!(parsed.workspace_id, "workspace-b");
    assert_eq!(
        parsed.task_id,
        "ct1_cnVuLTEyMwBhbmFseXRpY3MuZGFpbHlfc2FsZXM"
    );
    assert_eq!(parsed.run_id, "run-123");
    assert_eq!(parsed.task_key, "analytics.daily_sales");
    assert_eq!(parsed.attempt, 2);
    assert_eq!(parsed.attempt_id, "01HQ123ATT");
    assert_eq!(
        parsed.dispatch_id,
        "dispatch:run-123:analytics.daily_sales:2"
    );
    assert_eq!(parsed.execution_location_id.as_deref(), Some("local-dev"));
    assert_eq!(parsed.partition_key.as_deref(), Some("date=d:2026-01-01"));
    assert_eq!(parsed.heartbeat_timeout_sec, Some(300));
    assert_eq!(parsed.requires_visible_output, Some(true));
    assert_eq!(parsed.worker_queue, "default-queue");
    assert_eq!(parsed.callback_base_url, "https://api.arco.dev");
    assert_eq!(parsed.task_token, "jwt-token");
    assert_eq!(
        parsed.traceparent.as_deref().expect("traceparent present"),
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    );
    assert_eq!(parsed.payload["asset"], "analytics.daily_sales");
}

#[test]
fn worker_dispatch_envelope_writes_canonical_camel_case_json() {
    let envelope = sample_envelope();

    let value = serde_json::to_value(&envelope).expect("serialize envelope");

    assert_eq!(
        value["taskId"],
        "ct1_cnVuLTEyMwBhbmFseXRpY3MuZGFpbHlfc2FsZXM"
    );
    assert_eq!(value["taskKey"], "analytics.daily_sales");
    assert_eq!(value["callbackBaseUrl"], "https://api.arco.dev");
    assert_eq!(value["executionLocationId"], "local-dev");
    assert_eq!(value["partitionKey"], "date=d:2026-01-01");
    assert_eq!(value["heartbeatTimeoutSec"], 300);
    assert_eq!(value["requiresVisibleOutput"], true);
    assert!(value.get("callbackTaskId").is_none());
    assert!(value.get("task_id").is_none());
    assert!(value.get("callback_base_url").is_none());
    assert!(value.get("partition_key").is_none());
}

#[test]
fn worker_dispatch_envelope_accepts_legacy_json_without_execution_location() {
    let legacy = json!({
        "tenant_id": "tenant-a",
        "workspace_id": "workspace-b",
        "run_id": "run-123",
        "task_key": "analytics.daily_sales",
        "attempt": 2,
        "attempt_id": "01HQ123ATT",
        "dispatch_id": "dispatch:run-123:analytics.daily_sales:2",
        "worker_queue": "default-queue",
        "callback_base_url": "https://api.arco.dev",
        "task_token": "jwt-token",
        "token_expires_at": "2026-01-01T00:00:00Z",
        "payload": {
            "asset": "analytics.daily_sales"
        }
    });

    let parsed: WorkerDispatchEnvelope =
        serde_json::from_value(legacy).expect("legacy envelope must deserialize");

    assert_eq!(parsed.task_id, "analytics.daily_sales");
    assert_eq!(parsed.task_key, "analytics.daily_sales");
    assert_eq!(parsed.execution_location_id, None);
    assert_eq!(parsed.worker_queue, "default-queue");
    assert_eq!(parsed.callback_base_url, "https://api.arco.dev");
    assert_eq!(parsed.task_token, "jwt-token");
}

#[test]
fn worker_dispatch_envelope_accepts_legacy_json_without_partition_scope() {
    let legacy = json!({
        "tenant_id": "tenant-a",
        "workspace_id": "workspace-b",
        "run_id": "run-123",
        "task_key": "analytics.daily_sales",
        "attempt": 2,
        "attempt_id": "01HQ123ATT",
        "dispatch_id": "dispatch:run-123:analytics.daily_sales:2",
        "worker_queue": "default-queue",
        "callback_base_url": "https://api.arco.dev",
        "task_token": "jwt-token",
        "token_expires_at": "2026-01-01T00:00:00Z",
        "payload": {}
    });

    let parsed: WorkerDispatchEnvelope =
        serde_json::from_value(legacy).expect("legacy envelope must deserialize");

    assert_eq!(parsed.partition_key, None);
    assert_eq!(parsed.heartbeat_timeout_sec, None);
    assert_eq!(parsed.requires_visible_output, None);
}

#[test]
fn worker_dispatch_envelope_omits_execution_location_when_absent() {
    let mut envelope = sample_envelope();
    envelope.execution_location_id = None;

    let value = serde_json::to_value(&envelope).expect("serialize envelope");

    assert!(value.get("executionLocationId").is_none());
}

#[test]
fn worker_dispatch_envelope_omits_partition_scope_when_absent() {
    let mut envelope = sample_envelope();
    envelope.partition_key = None;
    envelope.heartbeat_timeout_sec = None;
    envelope.requires_visible_output = None;

    let value = serde_json::to_value(&envelope).expect("serialize envelope");

    assert!(value.get("partitionKey").is_none());
    assert!(value.get("heartbeatTimeoutSec").is_none());
    assert!(value.get("requiresVisibleOutput").is_none());
}

#[test]
fn worker_dispatch_envelope_rejects_missing_required_fields() {
    let invalid = json!({
        "tenant_id": "tenant-a",
        "workspace_id": "workspace-b",
        "run_id": "run-123",
        "task_key": "analytics.daily_sales",
        "attempt": 2,
        "attempt_id": "01HQ123ATT",
        "dispatch_id": "dispatch:run-123:analytics.daily_sales:2",
        "worker_queue": "default-queue",
        "task_token": "jwt-token",
        "token_expires_at": "2026-01-01T00:00:00Z",
        "payload": {}
    });

    let err = serde_json::from_value::<WorkerDispatchEnvelope>(invalid)
        .expect_err("missing callback_base_url must fail");

    assert!(err.to_string().contains("callbackBaseUrl"));
}

#[test]
fn worker_dispatch_envelope_omits_traceparent_when_absent() {
    let mut envelope = sample_envelope();
    envelope.traceparent = None;

    let value = serde_json::to_value(&envelope).expect("serialize envelope");

    assert!(value.get("traceparent").is_none());
}
