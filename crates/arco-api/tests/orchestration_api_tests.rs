//! Orchestration API tests for create/idempotency behavior.

use anyhow::{Context, Result};
use arco_test_utils::{StorageOp, TracingMemoryBackend};
use axum::body::Body;
use axum::http::{Method, StatusCode, header};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use std::sync::Arc;
use tower::ServiceExt;

use arco_api::server::ServerBuilder;

#[path = "support/flow_workspace.rs"]
mod flow_workspace;

#[path = "orchestration_api_tests/keyed_replay_retention.rs"]
mod keyed_replay_retention;

fn test_router() -> axum::Router {
    let backend = Arc::new(arco_core::MemoryBackend::new());
    flow_workspace::provision(backend.clone());
    ServerBuilder::new()
        .debug(true)
        .storage_backend(backend)
        .build()
        .test_router()
}

async fn deploy_partitioned_manifest(router: axum::Router) -> Result<()> {
    let body = serde_json::json!({
        "manifestVersion": "1.0", "codeVersionId": "test-v1",
        "assets": [{ "key": {"namespace": "analytics", "name": "daily_sales"},
            "id": "daily_sales", "partitioning": {"is_partitioned": true,
            "dimensions": [{"name": "date", "kind": "time", "granularity": "day"}]} }]
    });
    let (status, _): (_, serde_json::Value) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/manifests",
        body,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateBackfillResponse {
    backfill_id: String,
    accepted_event_id: String,
    accepted_at: String,
}

#[derive(Debug, Deserialize)]
struct ApiErrorResponse {
    error: Option<String>,
    message: String,
    code: String,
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
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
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
}

const PREVIEW: &str = "/api/v1/workspaces/test-workspace/runs/preview-selection";

fn preview_router() -> (axum::Router, Arc<TracingMemoryBackend>) {
    let backend = Arc::new(TracingMemoryBackend::new());
    flow_workspace::provision(backend.clone());
    let router = ServerBuilder::new()
        .debug(true)
        .storage_backend(backend.clone())
        .build()
        .test_router();
    (router, backend)
}

async fn deploy_preview_manifest(router: axum::Router) -> Result<String> {
    use serde_json::{Value, json};

    let dependency = |ns, name| json!({"upstreamKey": {"namespace": ns, "name": name}});
    let manifest = json!({
        "manifestVersion": "1.0", "codeVersionId": "v1",
        "assets": [
            {"key":{"namespace":"raw","name":"orders"}, "id":"orders"},
            {"key":{"namespace":"raw","name":"audit"}, "id":"audit"},
            {"key":{"namespace":"raw","name":"customers"}, "id":"customers"},
            {"key":{"namespace":"mart","name":"joined"}, "id":"joined", "dependencies":[
                dependency("raw", "orders"), dependency("raw", "customers"),
                dependency("raw", "audit"), dependency("raw", "orders")]},
            {"key":{"namespace":"mart","name":"summary"}, "id":"summary", "dependencies":[
                dependency("mart", "joined"), dependency("raw", "audit")]}
        ]
    });
    let (status, deploy): (_, Value) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/manifests",
        manifest,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{deploy}");
    Ok(deploy
        .get("manifestId")
        .and_then(Value::as_str)
        .context("manifest ID")?
        .to_owned())
}

#[tokio::test]
async fn preview_selection_reports_only_omitted_direct_upstreams() -> Result<()> {
    use arco_core::{ApiPaths, ScopedStorage};
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};

    let (router, backend) = preview_router();
    let manifest_id = deploy_preview_manifest(router.clone()).await?;
    let storage = ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
    let bytes = storage
        .get_raw(&ApiPaths::manifest_path(&manifest_id))
        .await?;
    let checksum = hex::encode(Sha256::digest(bytes));
    backend.clear_operations();

    let pair = |task, upstream| json!({"taskKey": task, "upstreamAssetKey": upstream});
    for (request, expected) in [
        (
            json!({"selection":["mart/joined", "mart.joined"]}),
            json!([
                pair("mart.joined", "raw.audit"),
                pair("mart.joined", "raw.customers"),
                pair("mart.joined", "raw.orders")
            ]),
        ),
        (
            json!({"selection":["mart.joined"], "includeUpstream":true}),
            json!([]),
        ),
        (
            json!({"selection":["raw.orders"], "includeDownstream":true}),
            json!([
                pair("mart.joined", "raw.audit"),
                pair("mart.joined", "raw.customers"),
                pair("mart.summary", "raw.audit")
            ]),
        ),
    ] {
        let (status, preview): (_, Value) =
            helpers::post_json_with_headers(router.clone(), PREVIEW, request, &[]).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            preview,
            json!({
                "manifestId": manifest_id, "manifestSha256": checksum, "codeVersionId": "v1",
                "omittedUpstreams": expected
            })
        );
    }

    for (selection, expected_error) in [
        (json!(["raw/missing"]), "unknown asset keys: raw.missing"),
        (json!([]), "selection cannot be empty"),
        (json!(["bad key"]), "asset key cannot contain whitespace"),
    ] {
        let request = json!({"selection": selection});
        let (status, trigger): (_, Value) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/workspaces/test-workspace/runs",
            request.clone(),
            &[],
        )
        .await?;
        let (preview_status, preview): (_, Value) =
            helpers::post_json_with_headers(router.clone(), PREVIEW, request, &[]).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(trigger["message"], expected_error);
        assert_eq!(preview_status, status);
        assert_eq!(preview["message"], trigger["message"]);
    }
    let operations = backend.operations();
    assert!(
        operations
            .iter()
            .all(|op| matches!(op, StorageOp::Get { path } if path.contains("/manifests/"))),
        "expected only manifest reads, got {operations:?}"
    );

    let (status, run): (_, Value) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/runs",
        json!({"selection":["mart.joined"]}),
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{run}");
    assert!(
        backend
            .operations()
            .iter()
            .any(|op| matches!(op, StorageOp::Put { .. }))
    );
    Ok(())
}

#[tokio::test]
async fn preview_selection_rejects_other_modes_and_isolates_workspaces() -> Result<()> {
    use serde_json::json;

    let (router, backend) = preview_router();
    backend.clear_operations();
    for (field, value) in [
        ("partitionKey", json!("region=s:east")),
        ("partitions", json!([])),
        ("runKey", json!("prior-run")),
        ("labels", json!({})),
        ("mode", json!("subset")),
        ("parentRunId", json!("parent")),
        ("backfillId", json!("backfill")),
    ] {
        let request = helpers::make_request_with_headers(
            Method::POST,
            PREVIEW,
            Some(json!({"selection":["mart.joined"], (field):value})),
            &[],
        )?;
        assert_eq!(
            router.clone().oneshot(request).await?.status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "{field}"
        );
    }
    for (uri, headers) in [
        (
            "/api/v1/workspaces/test-workspace/runs/preview-selection?mode=subset",
            &[][..],
        ),
        (PREVIEW, &[("Idempotency-Key", "prior-run")][..]),
    ] {
        let request = helpers::make_request_with_headers(
            Method::POST,
            uri,
            Some(json!({"selection":["mart.joined"]})),
            headers,
        )?;
        assert_eq!(
            router.clone().oneshot(request).await?.status(),
            StatusCode::BAD_REQUEST
        );
    }
    let mut unauthenticated = helpers::make_request_with_headers(
        Method::POST,
        PREVIEW,
        Some(json!({"selection":["mart.joined"]})),
        &[],
    )?;
    unauthenticated.headers_mut().remove("X-Tenant-Id");
    assert_eq!(
        router.clone().oneshot(unauthenticated).await?.status(),
        StatusCode::UNAUTHORIZED
    );
    let request = helpers::make_request_with_headers(
        Method::POST,
        "/api/v1/workspaces/other/runs/preview-selection",
        Some(json!({"selection":["mart.joined"]})),
        &[],
    )?;
    assert_eq!(
        router.clone().oneshot(request).await?.status(),
        StatusCode::NOT_FOUND
    );
    assert!(backend.operations().is_empty());

    deploy_preview_manifest(router.clone()).await?;
    backend.clear_operations();
    let mut isolated = helpers::make_request_with_headers(
        Method::POST,
        "/api/v1/workspaces/other/runs/preview-selection",
        Some(json!({"selection":["mart.joined"]})),
        &[],
    )?;
    isolated
        .headers_mut()
        .insert("X-Workspace-Id", "other".parse()?);
    let response = router.oneshot(isolated).await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(response.into_body(), 4096).await?;
    let error: serde_json::Value = serde_json::from_slice(&body)?;
    assert!(
        error["message"]
            .as_str()
            .context("error message")?
            .contains("no manifest deployed")
    );

    let operations = backend.operations();
    assert!(
        operations
            .iter()
            .all(|op| !matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. })),
        "{operations:?}"
    );
    Ok(())
}

#[tokio::test]
async fn manual_and_backfill_partition_keys_share_window_rules() -> Result<()> {
    use arco_core::{ScopedStorage, storage::MemoryBackend};
    use arco_flow::orchestration::interim_manifest_planning::load_deployed_manifest;
    use std::sync::Arc;
    let backend = Arc::new(MemoryBackend::new());
    flow_workspace::provision(backend.clone());
    let router = ServerBuilder::new()
        .debug(true)
        .storage_backend(backend.clone())
        .build()
        .test_router();
    let storage = ScopedStorage::new(backend, "test-tenant", "test-workspace")?;
    let manifest = serde_json::json!({"manifestVersion":"1.0", "codeVersionId":"v1", "assets":[{"key":{"namespace":"analytics","name":"monthly"},"id":"monthly", "partitioning":{"dimensions":[{"name":"date","kind":"time","granularity":"month"}]}}]});
    let (status, _): (_, serde_json::Value) = helpers::post_json_with_headers(
        router.clone(),
        "/api/v1/workspaces/test-workspace/manifests",
        manifest,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let snapshot = load_deployed_manifest(&storage).await?;
    for (index, raw, valid) in [
        (0, "date=d:2025-01-01", true),
        (1, "date=d:2025-01-02", false),
        (2, "date=s:MjAyNS0wMQ", false),
    ] {
        let trigger = serde_json::json!({"selection":["analytics.monthly"], "partitionKey":raw, "runKey":format!("parity-{index}")});
        let (run_status, _): (_, serde_json::Value) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/workspaces/test-workspace/runs",
            trigger,
            &[],
        )
        .await?;
        let backfill = serde_json::json!({"assetSelection":["analytics.monthly"], "partitionSelector":{"type":"explicit", "partitions":[raw]}, "clientRequestId":format!("parity-{index}")});
        let (backfill_status, _): (_, serde_json::Value) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/workspaces/test-workspace/backfills",
            backfill,
            &[],
        )
        .await?;
        assert_eq!(run_status == StatusCode::CREATED, valid, "run {raw}");
        assert_eq!(
            snapshot
                .validate_partition_key(
                    &["analytics.monthly".into()],
                    raw,
                    None,
                    chrono::Utc::now()
                )
                .is_ok(),
            valid,
            "automation {raw}"
        );
        assert_eq!(
            backfill_status == StatusCode::ACCEPTED,
            valid,
            "backfill {raw}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn legacy_backfill_rejects_resume_but_cancels_its_child() -> Result<()> {
    use arco_core::{ScopedStorage, storage::MemoryBackend};
    use arco_flow::orchestration::{
        LedgerWriter,
        events::{BackfillState, OrchestrationEvent, OrchestrationEventData, PartitionSelector},
        flow_service::append_events_and_compact,
    };
    use std::sync::Arc;
    let backend = Arc::new(MemoryBackend::new());
    flow_workspace::provision(backend.clone());
    let router = ServerBuilder::new()
        .debug(true)
        .storage_backend(backend.clone())
        .build()
        .test_router();
    let storage = ScopedStorage::new(backend, "test-tenant", "test-workspace")?;
    let created = OrchestrationEvent::new(
        "test-tenant",
        "test-workspace",
        OrchestrationEventData::BackfillCreated {
            backfill_id: "legacy".into(),
            client_request_id: "legacy-request".into(),
            asset_selection: vec!["analytics.daily_sales".into()],
            code_version: None,
            partition_selector: PartitionSelector::Range {
                start: "2025-01-01".into(),
                end: "2025-01-02".into(),
            },
            total_partitions: 2,
            chunk_size: 2,
            max_concurrent_runs: 1,
            parent_backfill_id: None,
        },
    );
    let pause = OrchestrationEvent::new(
        "test-tenant",
        "test-workspace",
        OrchestrationEventData::BackfillStateChanged {
            backfill_id: "legacy".into(),
            from_state: BackfillState::Running,
            to_state: BackfillState::Paused,
            state_version: 2,
            changed_by: Some("operator".into()),
        },
    );
    let make = |data| OrchestrationEvent::new("test-tenant", "test-workspace", data);
    let run_key = "backfill:legacy:chunk:0";
    let chunk = make(OrchestrationEventData::BackfillChunkPlanned {
        backfill_id: "legacy".into(),
        chunk_id: "legacy:0".into(),
        chunk_index: 0,
        partition_keys: vec!["2025-01-01".into()],
        run_key: run_key.into(),
        request_fingerprint: "fp".into(),
    });
    let run = make(OrchestrationEventData::RunTriggered {
        run_id: "legacy-child".into(),
        plan_id: "p".into(),
        trigger: arco_flow::orchestration::events::TriggerInfo::Manual {
            user_id: "operator".into(),
        },
        root_assets: vec![],
        run_key: Some(run_key.into()),
        labels: std::collections::HashMap::new(),
        code_version: None,
    });
    append_events_and_compact(
        &LedgerWriter::new(storage.clone()),
        None,
        vec![created, chunk, run, pause],
    )
    .await?;
    let (status, body): (_, ApiErrorResponse) = helpers::post_json_with_headers(
        router.clone(),
        "/api/v1/workspaces/test-workspace/backfills/legacy/resume",
        serde_json::json!({}),
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body.message, "legacy_shape_unsupported/unpinned_range");
    let (status, row) = backfill_control(&router, "test-workspace", "legacy", "cancel").await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(row["state"], "CANCELLED");
    let (_, fold) = arco_flow::orchestration::compactor::MicroCompactor::new(storage)
        .load_state()
        .await?;
    assert!(fold.runs["legacy-child"].cancel_requested);
    Ok(())
}

#[tokio::test]
async fn test_create_backfill_requires_deployed_manifest() -> Result<()> {
    let body = serde_json::json!({"assetSelection": ["analytics.daily_sales"], "partitionSelector": {"type": "range", "start": "2025-01-01", "end": "2025-01-02"}, "clientRequestId": "missing_manifest"});
    let (status, response): (_, ApiErrorResponse) = helpers::post_json_with_headers(
        test_router(),
        "/api/v1/workspaces/test-workspace/backfills",
        body,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        response.message,
        "no manifest deployed for workspace; deploy a manifest before triggering a run"
    );
    Ok(())
}

#[tokio::test]
async fn create_backfill_reports_invalid_deployed_manifest_as_bad_request() -> Result<()> {
    use arco_core::{ApiPaths, ScopedStorage, WritePrecondition, storage::MemoryBackend};
    use std::sync::Arc;
    let backend = Arc::new(MemoryBackend::new());
    flow_workspace::provision(backend.clone());
    let router = ServerBuilder::new()
        .debug(true)
        .storage_backend(backend.clone())
        .build()
        .test_router();
    let storage = ScopedStorage::new(backend, "test-tenant", "test-workspace")?;
    storage
        .put_raw(
            ApiPaths::manifest_latest_index_path(),
            axum::body::Bytes::from_static(
                br#"{"latestManifestId":"stored","deployedAt":"2025-01-01T00:00:00Z"}"#,
            ),
            WritePrecondition::None,
        )
        .await?;

    let (status, response): (_, ApiErrorResponse) = helpers::post_json_with_headers(
        router.clone(),
        "/api/v1/workspaces/test-workspace/backfills",
        serde_json::json!({"assetSelection": ["analytics.daily_sales"], "partitionSelector": {"type": "range", "start": "2025-01-01", "end": "2025-01-02"}, "clientRequestId": "missing_manifest"}),
        &[],
    ).await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.message,
        "deployed manifest temporarily unavailable"
    );

    for (bytes, expected) in [
        ("{", "invalid deployed manifest"),
        (
            r#"{"manifestId":"other","tenantId":"test-tenant","workspaceId":"test-workspace","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[]}"#,
            "deployed manifest identity or scope mismatch",
        ),
    ] {
        storage
            .put_raw(
                &ApiPaths::manifest_path("stored"),
                axum::body::Bytes::from_static(bytes.as_bytes()),
                WritePrecondition::None,
            )
            .await?;
        let (status, response): (_, ApiErrorResponse) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/workspaces/test-workspace/backfills",
            serde_json::json!({"assetSelection": ["analytics.daily_sales"], "partitionSelector": {"type": "range", "start": "2025-01-01", "end": "2025-01-02"}, "clientRequestId": "invalid_manifest"}),
            &[],
        ).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{}", response.message);
        assert!(response.message.contains(expected), "{}", response.message);
    }
    Ok(())
}

#[tokio::test]
async fn test_create_backfill_accepts_range_selector() -> Result<()> {
    let router = test_router();
    deploy_partitioned_manifest(router.clone()).await?;

    let body = serde_json::json!({
        "assetSelection": ["analytics.daily_sales"],
        "partitionSelector": {
            "type": "range",
            "start": "2025-01-01",
            "end": "2025-01-10"
        },
        "clientRequestId": "req_01"
    });

    let (status, response): (_, CreateBackfillResponse) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/backfills",
        body,
        &[("Idempotency-Key", "idem_01")],
    )
    .await?;

    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(!response.backfill_id.is_empty());
    assert!(!response.accepted_event_id.is_empty());
    assert!(!response.accepted_at.is_empty());

    Ok(())
}

#[tokio::test]
async fn test_create_backfill_rejects_filter_without_bounds() -> Result<()> {
    let router = test_router();

    let body = serde_json::json!({
        "assetSelection": ["analytics.daily_sales"],
        "partitionSelector": {
            "type": "filter",
            "filters": {
                "start": "2025-01-01"
            }
        },
        "clientRequestId": "req_filter_invalid"
    });

    let (status, error): (_, ApiErrorResponse) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/backfills",
        body,
        &[("Idempotency-Key", "idem_filter_invalid")],
    )
    .await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error.code, "BAD_REQUEST");
    assert_eq!(error.message, "filter selector requires start/end bounds");
    assert!(error.error.is_none() || error.error.as_deref() == Some("bad_request"));

    Ok(())
}

#[tokio::test]
async fn test_create_backfill_rejects_filter_with_unsupported_keys() -> Result<()> {
    let router = test_router();

    let body = serde_json::json!({
        "assetSelection": ["analytics.daily_sales"],
        "partitionSelector": {
            "type": "filter",
            "filters": {
                "start": "2025-01-01",
                "end": "2025-01-03",
                "region": "us-*"
            }
        },
        "clientRequestId": "req_filter_extra_key"
    });

    let (status, error): (_, ApiErrorResponse) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/backfills",
        body,
        &[("Idempotency-Key", "idem_filter_extra_key")],
    )
    .await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error.code, "BAD_REQUEST");
    assert_eq!(
        error.message,
        "filter selector supports only start/end bounds"
    );
    assert!(error.error.is_none() || error.error.as_deref() == Some("bad_request"));

    Ok(())
}

#[tokio::test]
async fn test_create_backfill_rejects_range_with_invalid_date_format() -> Result<()> {
    let router = test_router();
    deploy_partitioned_manifest(router.clone()).await?;

    let body = serde_json::json!({
        "assetSelection": ["analytics.daily_sales"],
        "partitionSelector": {
            "type": "range",
            "start": "2025/01/01",
            "end": "2025-01-10"
        },
        "clientRequestId": "req_range_bad_format"
    });

    let (status, error): (_, ApiErrorResponse) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/backfills",
        body,
        &[("Idempotency-Key", "idem_range_bad_format")],
    )
    .await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error.code, "BAD_REQUEST");
    assert_eq!(error.message, "invalid day partition bound");
    assert!(error.error.is_none() || error.error.as_deref() == Some("bad_request"));

    Ok(())
}

#[tokio::test]
async fn test_create_backfill_rejects_range_with_start_after_end() -> Result<()> {
    let router = test_router();

    let body = serde_json::json!({
        "assetSelection": ["analytics.daily_sales"],
        "partitionSelector": {
            "type": "range",
            "start": "2025-01-10",
            "end": "2025-01-01"
        },
        "clientRequestId": "req_range_bad_order"
    });

    let (status, error): (_, ApiErrorResponse) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/backfills",
        body,
        &[("Idempotency-Key", "idem_range_bad_order")],
    )
    .await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error.code, "BAD_REQUEST");
    assert_eq!(
        error.message,
        "partition selector start must be less than or equal to end"
    );
    assert!(error.error.is_none() || error.error.as_deref() == Some("bad_request"));

    Ok(())
}

#[tokio::test]
async fn test_create_backfill_idempotent_on_key() -> Result<()> {
    let router = test_router();
    deploy_partitioned_manifest(router.clone()).await?;

    let body = serde_json::json!({
        "assetSelection": ["analytics.daily_sales"],
        "partitionSelector": {
            "type": "explicit",
            "partitions": ["date=d:2025-01-01", "date=d:2025-01-02"]
        },
        "chunkSize": 5,
        "maxConcurrentRuns": 2
    });

    let (status, first): (_, CreateBackfillResponse) = helpers::post_json_with_headers(
        router.clone(),
        "/api/v1/workspaces/test-workspace/backfills",
        body.clone(),
        &[("Idempotency-Key", "idem_02")],
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED);

    let (status, second): (_, CreateBackfillResponse) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/backfills",
        body,
        &[("Idempotency-Key", "idem_02")],
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first.backfill_id, second.backfill_id);
    assert_eq!(first.accepted_event_id, second.accepted_event_id);
    assert!(!first.accepted_at.is_empty());
    assert_eq!(first.accepted_at, second.accepted_at);

    Ok(())
}

#[tokio::test]
async fn test_create_backfill_conflicts_on_payload_mismatch() -> Result<()> {
    let router = test_router();
    deploy_partitioned_manifest(router.clone()).await?;

    let body = serde_json::json!({
        "assetSelection": ["analytics.daily_sales"],
        "partitionSelector": {
            "type": "explicit",
            "partitions": ["date=d:2025-01-01", "date=d:2025-01-02"]
        }
    });

    let (status, _): (_, CreateBackfillResponse) = helpers::post_json_with_headers(
        router.clone(),
        "/api/v1/workspaces/test-workspace/backfills",
        body,
        &[("Idempotency-Key", "idem_03")],
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED);

    let mismatch = serde_json::json!({
        "assetSelection": ["analytics.daily_sales"],
        "partitionSelector": {
            "type": "explicit",
            "partitions": ["date=d:2025-01-03"]
        }
    });

    let (status, error): (_, ApiErrorResponse) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/backfills",
        mismatch,
        &[("Idempotency-Key", "idem_03")],
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error.code, "CONFLICT");

    Ok(())
}

async fn backfill_control(
    router: &axum::Router,
    workspace: &str,
    id: &str,
    action: &str,
) -> Result<(StatusCode, serde_json::Value)> {
    helpers::post_json_with_headers(
        router.clone(),
        &format!("/api/v1/workspaces/{workspace}/backfills/{id}/{action}"),
        serde_json::json!({}),
        &[],
    )
    .await
}

#[tokio::test]
async fn backfill_controls_are_scoped_and_repeatable() -> Result<()> {
    let router = test_router();
    deploy_partitioned_manifest(router.clone()).await?;
    let (status, response): (_, CreateBackfillResponse) = helpers::post_json_with_headers(
        router.clone(),
        "/api/v1/workspaces/test-workspace/backfills",
        serde_json::json!({
            "assetSelection": ["analytics.daily_sales"],
            "partitionSelector": {"type": "explicit", "partitions": ["date=d:2025-01-01"]},
            "clientRequestId": "controls"
        }),
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED);
    let id = &response.backfill_id;
    for action in ["pause", "cancel"] {
        for (workspace, backfill) in [("foreign", id.as_str()), ("test-workspace", "unknown")] {
            assert_eq!(
                backfill_control(&router, workspace, backfill, action)
                    .await?
                    .0,
                StatusCode::NOT_FOUND
            );
        }
    }
    for (action, state, version) in [
        ("pause", "PAUSED", 2),
        ("pause", "PAUSED", 2),
        ("resume", "RUNNING", 3),
        ("cancel", "CANCELLED", 4),
        ("cancel", "CANCELLED", 4),
    ] {
        let (status, row) = backfill_control(&router, "test-workspace", id, action).await?;
        assert_eq!(status, StatusCode::OK, "{action}: {row}");
        assert_eq!(row["state"], state);
        assert_eq!(row["stateVersion"], version);
    }
    for action in ["pause", "resume"] {
        let (status, error) = backfill_control(&router, "test-workspace", id, action).await?;
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(
            error["message"]
                .as_str()
                .context("conflict reason")?
                .to_lowercase()
                .contains("cancelled")
        );
    }
    Ok(())
}
