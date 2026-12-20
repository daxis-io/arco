//! Worker contract round-trip tests.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::fs;
use std::path::PathBuf;

use arco_worker_contract::{
    CallbackErrorResponse, HeartbeatRequest, HeartbeatResponse, PublicationDescriptor,
    TASK_INPUTS_VERSION, TaskCompletedRequest, TaskInputBinding, TaskInputReadQuery, TaskInputs,
    TaskOutputUploadQuery, TaskOutputUploadResponse, TaskStartedRequest, WorkerDispatchEnvelope,
    callback_task_id, deterministic_attempt_id, parse_callback_task_id,
};
use serde::de::DeserializeOwned;
use serde_json::json;

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("worker_protocol")
        .join(name)
}

fn fixture_value(name: &str) -> serde_json::Value {
    let fixture = fs::read_to_string(fixture_path(name)).expect("read fixture");
    serde_json::from_str(&fixture).expect("parse fixture")
}

fn assert_fixture_roundtrip<T>(name: &str)
where
    T: DeserializeOwned + serde::Serialize,
{
    let value = fixture_value(name);
    let parsed: T = serde_json::from_value(value.clone()).expect("deserialize fixture");
    let serialized = serde_json::to_value(parsed).expect("serialize fixture");
    assert_eq!(serialized, value, "{name}");
}

#[test]
fn canonical_worker_dispatch_envelope_matches_fixture() {
    assert_fixture_roundtrip::<WorkerDispatchEnvelope>("worker_dispatch_envelope.json");
    let parsed: WorkerDispatchEnvelope =
        serde_json::from_value(fixture_value("worker_dispatch_envelope.json")).expect("fixture");
    assert_eq!(parsed.requires_visible_output, Some(true));
    let inputs = parsed.inputs.expect("fixture binds inputs");
    assert_eq!(inputs.version, TASK_INPUTS_VERSION);
    assert_eq!(
        inputs.binding("raw.events"),
        Some(&TaskInputBinding {
            name: "raw.events".to_string(),
            asset_key: "raw.events".to_string(),
            task_key: "raw.events".to_string(),
        })
    );
    assert_eq!(inputs.binding("raw.missing"), None);
}

#[test]
fn task_inputs_wire_types_use_camel_case_and_are_optional() {
    let inputs: TaskInputs = serde_json::from_value(json!({
        "version": 1,
        "bindings": [{"name": "raw.a", "asset_key": "raw.a", "task_key": "raw.a"}],
    }))
    .expect("snake_case binding aliases");
    assert_eq!(inputs.bindings[0].asset_key, "raw.a");
    let wire = serde_json::to_value(&inputs).expect("serialize inputs");
    assert_eq!(wire["bindings"][0]["assetKey"], "raw.a");
    assert_eq!(wire["bindings"][0]["taskKey"], "raw.a");

    let empty: TaskInputs = serde_json::from_value(json!({"version": 1})).expect("no bindings");
    assert!(empty.bindings.is_empty());

    let mut legacy = fixture_value("worker_dispatch_envelope.json");
    legacy.as_object_mut().expect("object").remove("inputs");
    let parsed: WorkerDispatchEnvelope = serde_json::from_value(legacy).expect("older envelope");
    assert_eq!(parsed.inputs, None);
    assert!(
        serde_json::to_value(parsed)
            .expect("serialize")
            .get("inputs")
            .is_none()
    );

    let query: TaskInputReadQuery =
        serde_json::from_value(json!({"attempt": 3, "attemptId": "att-3"})).expect("query");
    let alias: TaskInputReadQuery =
        serde_json::from_value(json!({"attempt": 3, "attempt_id": "att-3"})).expect("alias");
    assert_eq!(query, alias);
    assert_eq!(query.attempt_id, "att-3");
}

#[test]
fn future_input_versions_roundtrip_without_interpreting_their_bindings() {
    for future in [
        json!({"version": 2, "bindings": {"layout": "future"}, "newField": [1, 2]}),
        json!({"version": 2}),
    ] {
        let mut envelope = fixture_value("worker_dispatch_envelope.json");
        envelope["inputs"] = future;
        let parsed: WorkerDispatchEnvelope =
            serde_json::from_value(envelope.clone()).expect("opaque inputs");
        assert!(
            parsed
                .inputs
                .as_ref()
                .expect("future inputs")
                .binding("raw.events")
                .is_none()
        );
        assert_eq!(serde_json::to_value(parsed).expect("roundtrip"), envelope);
    }
}

#[test]
fn worker_dispatch_envelope_accepts_legacy_snake_case_fixture() {
    let value = fixture_value("worker_dispatch_envelope_legacy_snake_case.json");
    let parsed: WorkerDispatchEnvelope =
        serde_json::from_value(value).expect("legacy fixture should deserialize");

    assert_eq!(parsed.task_id, "analytics.daily_sales");
    assert_eq!(parsed.task_key, "analytics.daily_sales");
    assert_eq!(parsed.execution_location_id.as_deref(), Some("local-dev"));
    assert_eq!(parsed.partition_key, None);
    assert_eq!(parsed.heartbeat_timeout_sec, None);
    assert_eq!(parsed.requires_visible_output, None);

    let serialized = serde_json::to_value(parsed).expect("serialize canonical envelope");
    assert!(serialized.get("taskId").is_some());
    assert!(serialized.get("callbackBaseUrl").is_some());
    assert!(serialized.get("task_key").is_none());
    assert!(serialized.get("partitionKey").is_none());
    assert!(serialized.get("heartbeatTimeoutSec").is_none());
    assert!(serialized.get("requiresVisibleOutput").is_none());
}

#[test]
fn worker_dispatch_envelope_accepts_snake_case_partition_scope_aliases() {
    let payload = json!({
        "tenant_id": "tenant-a",
        "workspace_id": "workspace-b",
        "run_id": "run-123",
        "task_key": "analytics.daily_sales",
        "attempt": 1,
        "attempt_id": "att-123",
        "dispatch_id": "dispatch:run-123:analytics.daily_sales:1",
        "partition_key": "date=d:2026-01-01",
        "heartbeat_timeout_sec": 120,
        "requires_visible_output": false,
        "worker_queue": "default-queue",
        "callback_base_url": "https://callbacks.example",
        "task_token": "token",
        "token_expires_at": "2026-01-01T00:00:00Z",
        "payload": {}
    });

    let parsed: WorkerDispatchEnvelope =
        serde_json::from_value(payload).expect("snake_case aliases should deserialize");

    assert_eq!(parsed.partition_key.as_deref(), Some("date=d:2026-01-01"));
    assert_eq!(parsed.heartbeat_timeout_sec, Some(120));
    assert_eq!(parsed.requires_visible_output, Some(false));
}

#[test]
fn output_upload_wire_types_use_camel_case() {
    let query: TaskOutputUploadQuery =
        serde_json::from_value(json!({"attempt": 2, "attemptId": "att-2"})).expect("query");
    assert_eq!(query.attempt, 2);
    assert_eq!(query.attempt_id, "att-2");
    let legacy: TaskOutputUploadQuery =
        serde_json::from_value(json!({"attempt": 2, "attempt_id": "att-2"})).expect("alias");
    assert_eq!(legacy, query);

    let checksum = "ab".repeat(32);
    let publication = PublicationDescriptor::parquet_v1(
        "outputs/run-1/analytics.daily/attempt-2-att-2/part-00000.parquet",
        "opaque-version",
        checksum.clone(),
        42,
    );
    assert_eq!(publication.version, 1);
    assert_eq!(publication.manifest_id, format!("sha256:{checksum}"));
    assert_eq!(
        publication.schema_ref,
        format!("sha256:{checksum}#parquet-schema")
    );
    assert_eq!(publication.format, "parquet");
    assert!(publication.owner_evidence.is_none());

    let response = TaskOutputUploadResponse {
        created: true,
        publication,
    };
    let wire = serde_json::to_value(&response).expect("serialize response");
    assert_eq!(wire["created"], true);
    assert_eq!(wire["publication"]["objectVersion"], "opaque-version");
    assert_eq!(wire["publication"]["checksumSha256"], checksum);
    assert!(wire["publication"].get("ownerEvidence").is_none());
    let parsed: TaskOutputUploadResponse = serde_json::from_value(wire).expect("roundtrip");
    assert_eq!(parsed, response);

    let too_large: CallbackErrorResponse = serde_json::from_value(json!({
        "error": "payload_too_large",
        "message": "Task output exceeds the upload limit of 4194304 bytes",
        "limitBytes": 4_194_304,
    }))
    .expect("413 body");
    assert_eq!(too_large.limit_bytes, Some(4_194_304));
    let legacy: CallbackErrorResponse =
        serde_json::from_value(fixture_value("callback_error_payload.json")).expect("fixture");
    assert_eq!(legacy.limit_bytes, None);
    assert!(
        serde_json::to_value(legacy)
            .unwrap()
            .get("limitBytes")
            .is_none()
    );
}

#[test]
fn lease_loss_reason_is_optional_and_uses_stable_wire_codes() {
    let legacy = fixture_value("callback_error_payload.json");
    let decoded: CallbackErrorResponse = serde_json::from_value(legacy.clone()).unwrap();
    assert!(decoded.reason.is_none());
    for reason in ["lease_expired", "attempt_superseded", "not_running"] {
        let mut wire = legacy.clone();
        wire["reason"] = json!(reason);
        let decoded: CallbackErrorResponse = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), wire);
    }
}

#[test]
fn callback_request_fixtures_roundtrip() {
    assert_fixture_roundtrip::<TaskStartedRequest>("task_started_request.json");
    assert_fixture_roundtrip::<HeartbeatRequest>("heartbeat_request.json");
    assert_fixture_roundtrip::<HeartbeatResponse>("heartbeat_response.json");
    assert_fixture_roundtrip::<TaskCompletedRequest>("task_completed_request.json");
    assert_fixture_roundtrip::<CallbackErrorResponse>("callback_error_payload.json");
}

#[test]
fn callback_task_id_roundtrips_run_and_task_key() {
    let task_id = callback_task_id("run-123", "analytics.daily_sales");
    assert_eq!(task_id, "ct1_cnVuLTEyMwBhbmFseXRpY3MuZGFpbHlfc2FsZXM");

    let parsed = parse_callback_task_id(&task_id).expect("parse callback task id");
    assert_eq!(parsed.run_id, "run-123");
    assert_eq!(parsed.task_key, "analytics.daily_sales");
}

#[test]
fn callback_task_id_rejects_legacy_task_key() {
    let err = parse_callback_task_id("analytics.daily_sales").expect_err("legacy task key");
    assert!(err.to_string().contains("ct1_"));
}

#[test]
fn deterministic_attempt_id_matches_existing_contract() {
    let dispatch_id = "dispatch:run-123:analytics.daily_sales:1";
    assert_eq!(
        deterministic_attempt_id(dispatch_id),
        deterministic_attempt_id(dispatch_id)
    );
    assert!(deterministic_attempt_id(dispatch_id).starts_with("att_"));
}

#[test]
fn heartbeat_progress_rejects_values_above_one_hundred() {
    let err = serde_json::from_value::<HeartbeatRequest>(json!({
        "attempt": 1,
        "attemptId": "att-123",
        "workerId": "worker-1",
        "progressPct": 101
    }))
    .expect_err("invalid progress");

    assert!(err.to_string().contains("progressPct"));
}

#[test]
fn completed_request_accepts_legacy_result_alias() {
    let parsed = serde_json::from_value::<TaskCompletedRequest>(json!({
        "attempt": 1,
        "attemptId": "att-123",
        "workerId": "worker-1",
        "outcome": "SUCCEEDED",
        "result": {
            "rowCount": 1
        }
    }))
    .expect("legacy result alias");

    assert_eq!(parsed.output.expect("output").row_count, Some(1));
}
