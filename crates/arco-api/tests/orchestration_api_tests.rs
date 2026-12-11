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

const BACKFILL_PREVIEW: &str = "/api/v1/workspaces/test-workspace/backfills/preview";
const BACKFILLS: &str = "/api/v1/workspaces/test-workspace/backfills";

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BackfillPreview {
    manifest_id: String,
    manifest_sha256: String,
    code_version_id: String,
    chunk_size: u32,
    max_concurrent_runs: u32,
    total_partitions: u32,
    total_chunks: u32,
    total_runs: u32,
    partition_keys: Vec<String>,
    truncated: bool,
    last_partition_key: String,
}

/// What the backfill controller plans for a created backfill in one activation.
#[derive(Debug)]
struct PlannedBackfill {
    total_partitions: u32,
    chunk_size: u32,
    max_concurrent_runs: u32,
    code_version: Option<String>,
    pinned_manifest: Option<(String, String)>,
    chunks: u32,
    runs: usize,
    keys: Vec<String>,
}

fn backfill_preview_router() -> (axum::Router, Arc<TracingMemoryBackend>) {
    let backend = Arc::new(TracingMemoryBackend::new());
    let router = ServerBuilder::new()
        .debug(true)
        .storage_backend(backend.clone())
        .build()
        .test_router();
    (router, backend)
}

/// Deploys a daily asset and a static asset whose values are out of string order.
/// Returns the manifest ID and the SHA-256 of its stored bytes.
async fn deploy_backfill_preview_manifest(
    router: axum::Router,
    backend: Arc<TracingMemoryBackend>,
) -> Result<(String, String)> {
    use sha2::Digest as _;

    let manifest = serde_json::json!({
        "manifestVersion": "1.0", "codeVersionId": "preview-v1",
        "assets": [
            {"key": {"namespace": "analytics", "name": "daily_sales"}, "id": "daily_sales",
             "partitioning": {"dimensions": [{"name": "date", "kind": "time", "granularity": "day"}]}},
            {"key": {"namespace": "analytics", "name": "by_part"}, "id": "by_part",
             "partitioning": {"dimensions": [{"name": "part", "kind": "static",
                 "values": ["p3", "p10", "p2", "p1", "p11"]}]}}
        ]
    });
    let (status, deploy): (_, serde_json::Value) = helpers::post_json_with_headers(
        router,
        "/api/v1/workspaces/test-workspace/manifests",
        manifest,
        &[],
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{deploy}");
    let manifest_id = deploy
        .get("manifestId")
        .and_then(serde_json::Value::as_str)
        .context("manifest ID")?
        .to_owned();
    let storage = arco_core::ScopedStorage::new(backend, "test-tenant", "test-workspace")?;
    let bytes = storage
        .get_raw(&arco_core::ApiPaths::manifest_path(&manifest_id))
        .await?;
    Ok((manifest_id, hex::encode(sha2::Sha256::digest(bytes))))
}

fn static_key(value: &str) -> String {
    let mut key = arco_core::partition::PartitionKey::new();
    key.insert(
        "part",
        arco_core::partition::ScalarValue::String(value.to_owned()),
    );
    key.canonical_string()
}

fn daily_keys(start: chrono::NaiveDate, days: usize) -> Vec<String> {
    start
        .iter_days()
        .take(days)
        .map(|day| format!("date=d:{day}"))
        .collect()
}

/// Storage writes recorded since the last clear.
fn recorded_writes(backend: &TracingMemoryBackend) -> Vec<String> {
    backend
        .operations()
        .into_iter()
        .filter_map(|op| match op {
            StorageOp::Put { path, .. } | StorageOp::Delete { path } => Some(path),
            _ => None,
        })
        .collect()
}

/// Runs the production backfill planner once against a created backfill.
async fn plan_created_backfill(
    backend: Arc<TracingMemoryBackend>,
    backfill_id: &str,
) -> Result<PlannedBackfill> {
    use arco_flow::orchestration::compactor::MicroCompactor;
    use arco_flow::orchestration::controllers::BackfillController;
    use arco_flow::orchestration::events::OrchestrationEventData;
    use arco_flow::orchestration::interim_manifest_planning::{
        load_backfill_manifest, partition_resolver,
    };

    let storage = arco_core::ScopedStorage::new(backend, "test-tenant", "test-workspace")?;
    let (manifest, fold) = MicroCompactor::new(storage.clone()).load_state().await?;
    let row = fold
        .backfills
        .get(backfill_id)
        .context("created backfill row")?
        .clone();
    let backfills = std::collections::HashMap::from([(backfill_id.to_owned(), row.clone())]);
    let resolver = partition_resolver(&storage, &backfills).await?;
    let mut watermarks = manifest.watermarks.clone();
    watermarks.last_processed_at = chrono::Utc::now();
    let events = BackfillController::new(Arc::new(resolver)).reconcile(
        &watermarks,
        &backfills,
        &fold.backfill_chunks,
        &fold.runs,
    );
    let mut chunks = std::collections::BTreeMap::new();
    let mut runs = 0;
    for event in events {
        match event.data {
            OrchestrationEventData::BackfillChunkPlanned {
                chunk_index,
                partition_keys,
                ..
            } => {
                assert!(u32::try_from(partition_keys.len())? <= row.chunk_size);
                chunks.insert(chunk_index, partition_keys);
            }
            OrchestrationEventData::RunRequested { .. } => runs += 1,
            _ => {}
        }
    }
    assert!(
        chunks.keys().copied().eq(0..u32::try_from(chunks.len())?),
        "chunk indexes are contiguous: {:?}",
        chunks.keys()
    );
    let pinned_manifest = load_backfill_manifest(&storage, backfill_id)
        .await?
        .map(|snapshot| (snapshot.manifest.manifest_id, snapshot.manifest.sha256));
    Ok(PlannedBackfill {
        total_partitions: row.total_partitions,
        chunk_size: row.chunk_size,
        max_concurrent_runs: row.max_concurrent_runs,
        code_version: row.code_version,
        pinned_manifest,
        chunks: u32::try_from(chunks.len())?,
        runs,
        keys: chunks.into_values().flatten().collect(),
    })
}

/// One preview whose result is checked literally and against the created plan.
struct PreviewParityCase {
    name: &'static str,
    request: serde_json::Value,
    /// Expected `chunkSize` and `maxConcurrentRuns` after defaults.
    settings: (u32, u32),
    chunks: u32,
    /// Every key in planning order.
    keys: Vec<String>,
}

/// A day key spelled as a string value, which planning normalizes to a date.
fn string_day_key(day: &str) -> String {
    let mut key = arco_core::partition::PartitionKey::new();
    key.insert(
        "date",
        arco_core::partition::ScalarValue::String(day.to_owned()),
    );
    key.canonical_string()
}

fn backfill_preview_parity_cases() -> Result<Vec<PreviewParityCase>> {
    let jan_first = chrono::NaiveDate::from_ymd_opt(2025, 1, 1).context("date")?;
    let case = |name, request, settings, chunks, keys| PreviewParityCase {
        name,
        request,
        settings,
        chunks,
        keys,
    };
    let year = || serde_json::json!({"type": "range", "start": "2025-01-01", "end": "2025-12-31"});
    Ok(vec![
        case(
            "static range in string order includes p10 and p11; defaults apply",
            serde_json::json!({"assetSelection": ["analytics.by_part"],
                "partitionSelector": {"type": "range", "start": "p1", "end": "p2"}}),
            (10, 2),
            1,
            ["p1", "p10", "p11", "p2"].map(static_key).to_vec(),
        ),
        case(
            "static range clipped below the first declared value",
            serde_json::json!({"assetSelection": ["analytics.by_part"],
                "partitionSelector": {"type": "range", "start": "a", "end": "p10"},
                "chunkSize": 1, "maxConcurrentRuns": 8}),
            (1, 8),
            2,
            ["p1", "p10"].map(static_key).to_vec(),
        ),
        case(
            "filter selector clipped above the last declared value",
            serde_json::json!({"assetSelection": ["analytics/by_part"],
                "partitionSelector": {"type": "filter",
                    "filters": {"partition_start": "p2", "partition_end": "zz"}},
                "chunkSize": 1, "maxConcurrentRuns": 8}),
            (1, 8),
            2,
            ["p2", "p3"].map(static_key).to_vec(),
        ),
        case(
            "explicit keys keep request order and normalize a string-spelled day",
            serde_json::json!({"assetSelection": ["analytics.daily_sales"],
                "partitionSelector": {"type": "explicit", "partitions": [
                    "date=d:2025-01-03", string_day_key("2025-01-01"), "date=d:2025-01-02"]},
                "chunkSize": 2, "maxConcurrentRuns": 8}),
            (2, 8),
            2,
            [
                "date=d:2025-01-03",
                "date=d:2025-01-01",
                "date=d:2025-01-02",
            ]
            .map(str::to_owned)
            .to_vec(),
        ),
        case(
            "chunk size equal to 100 keys plans one untruncated chunk",
            serde_json::json!({"assetSelection": ["analytics.daily_sales"],
                "partitionSelector": {"type": "range", "start": "2025-01-01", "end": "2025-04-10"},
                "chunkSize": 100, "maxConcurrentRuns": 8}),
            (100, 8),
            1,
            daily_keys(jan_first, 100),
        ),
        case(
            "one key past the chunk size plans a second chunk and truncates",
            serde_json::json!({"assetSelection": ["analytics.daily_sales"],
                "partitionSelector": {"type": "range", "start": "2025-01-01", "end": "2025-04-11"},
                "chunkSize": 100, "maxConcurrentRuns": 8}),
            (100, 8),
            2,
            daily_keys(jan_first, 101),
        ),
        case(
            "daily range of a year is truncated",
            serde_json::json!({"assetSelection": ["analytics.daily_sales"],
                "partitionSelector": year(), "chunkSize": 10, "maxConcurrentRuns": 64}),
            (10, 64),
            37,
            daily_keys(jan_first, 365),
        ),
        case(
            "settings above i32::MAX, up to u32::MAX, plan one chunk",
            serde_json::json!({"assetSelection": ["analytics.daily_sales"],
                "partitionSelector": year(), "chunkSize": 4_294_967_295_u32,
                "maxConcurrentRuns": 3_000_000_000_u32}),
            (u32::MAX, 3_000_000_000),
            1,
            daily_keys(jan_first, 365),
        ),
    ])
}

/// Previews a case without writing and checks the response literally.
async fn assert_preview_without_writing(
    router: &axum::Router,
    backend: &TracingMemoryBackend,
    manifest: &(String, String),
    case: &PreviewParityCase,
) -> Result<BackfillPreview> {
    let name = case.name;
    let keys = &case.keys;
    backend.clear_operations();
    let (status, preview): (_, BackfillPreview) = helpers::post_json_with_headers(
        router.clone(),
        BACKFILL_PREVIEW,
        case.request.clone(),
        &[],
    )
    .await
    .with_context(|| name.to_owned())?;
    assert_eq!(status, StatusCode::OK, "{name}");
    let writes = recorded_writes(backend);
    assert!(writes.is_empty(), "{name}: preview wrote {writes:?}");
    assert!(
        !backend.operations().is_empty(),
        "{name}: preview read the manifest"
    );

    let total = u32::try_from(keys.len())?;
    assert_eq!(
        (&preview.manifest_id, &preview.manifest_sha256),
        (&manifest.0, &manifest.1),
        "{name}"
    );
    assert_eq!(preview.code_version_id, "preview-v1", "{name}");
    assert_eq!(
        (preview.chunk_size, preview.max_concurrent_runs),
        case.settings,
        "{name}"
    );
    assert_eq!(preview.total_partitions, total, "{name}");
    assert_eq!(preview.total_chunks, case.chunks, "{name}");
    assert_eq!(preview.total_runs, total, "{name}");
    assert_eq!(preview.truncated, keys.len() > 100, "{name}");
    let leading: Vec<_> = keys.iter().take(100).cloned().collect();
    assert_eq!(preview.partition_keys, leading, "{name}");
    assert_eq!(Some(&preview.last_partition_key), keys.last(), "{name}");
    Ok(preview)
}

/// Creates a previewed case and compares the preview with what the production
/// planner plans for the created backfill.
async fn assert_created_plan_matches_preview(
    router: &axum::Router,
    backend: &Arc<TracingMemoryBackend>,
    manifest: &(String, String),
    index: usize,
    case: PreviewParityCase,
    preview: &BackfillPreview,
) -> Result<()> {
    let name = case.name;
    let mut create = case.request;
    create.as_object_mut().context("request object")?.insert(
        "clientRequestId".to_owned(),
        serde_json::json!(format!("preview-parity-{index}")),
    );
    let (status, created): (_, CreateBackfillResponse) =
        helpers::post_json_with_headers(router.clone(), BACKFILLS, create, &[]).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{name}");
    assert!(
        !recorded_writes(backend).is_empty(),
        "{name}: the tracer observes create's writes"
    );
    let planned = plan_created_backfill(backend.clone(), &created.backfill_id).await?;
    assert_eq!(planned.total_partitions, preview.total_partitions, "{name}");
    assert_eq!(planned.chunk_size, preview.chunk_size, "{name}");
    assert_eq!(
        planned.max_concurrent_runs, preview.max_concurrent_runs,
        "{name}"
    );
    assert_eq!(planned.chunks, preview.total_chunks, "{name}");
    assert_eq!(u32::try_from(planned.runs)?, preview.total_runs, "{name}");
    assert_eq!(planned.keys, case.keys, "{name}");
    assert_eq!(
        planned.code_version.as_deref(),
        Some(preview.code_version_id.as_str()),
        "{name}"
    );
    // Range and filter selectors pin the previewed manifest; explicit keys do not.
    let expected_pin = (!name.starts_with("explicit")).then(|| manifest.clone());
    assert_eq!(planned.pinned_manifest, expected_pin, "{name}");
    Ok(())
}

#[tokio::test]
async fn backfill_preview_matches_created_plan_without_writing() -> Result<()> {
    let (router, backend) = backfill_preview_router();
    let manifest = deploy_backfill_preview_manifest(router.clone(), backend.clone()).await?;
    for (index, case) in backfill_preview_parity_cases()?.into_iter().enumerate() {
        let preview = assert_preview_without_writing(&router, &backend, &manifest, &case).await?;
        assert_created_plan_matches_preview(&router, &backend, &manifest, index, case, &preview)
            .await?;
    }

    // Zero values resolve to create's defaults: chunk size 10 and two concurrent runs.
    let (_, preview): (_, BackfillPreview) = helpers::post_json_with_headers(
        router,
        BACKFILL_PREVIEW,
        serde_json::json!({"assetSelection": ["analytics.by_part"],
            "partitionSelector": {"type": "range", "start": "p1", "end": "p1"},
            "chunkSize": 0, "maxConcurrentRuns": 0}),
        &[],
    )
    .await?;
    assert_eq!((preview.chunk_size, preview.max_concurrent_runs), (10, 2));
    Ok(())
}

/// Requests that create rejects once a manifest is deployed, with the expected
/// message (empty when only parity with create is asserted).
fn backfill_preview_rejection_cases() -> Vec<(&'static str, serde_json::Value, &'static str)> {
    vec![
        (
            "empty asset selection",
            serde_json::json!({"assetSelection": [],
                "partitionSelector": {"type": "explicit", "partitions": ["date=d:2025-01-01"]}}),
            "assetSelection cannot be empty",
        ),
        (
            "multiple assets",
            serde_json::json!({"assetSelection": ["analytics.daily_sales", "analytics.by_part"],
                "partitionSelector": {"type": "explicit", "partitions": ["date=d:2025-01-01"]}}),
            "multi-asset backfills are not supported yet",
        ),
        (
            "unknown asset",
            serde_json::json!({"assetSelection": ["analytics.missing"],
                "partitionSelector": {"type": "range", "start": "p1", "end": "p2"}}),
            "unknown asset key: analytics.missing",
        ),
        (
            "static range between declared values",
            serde_json::json!({"assetSelection": ["analytics.by_part"],
                "partitionSelector": {"type": "range", "start": "q", "end": "z"}}),
            "partition range resolves to zero partitions",
        ),
        (
            "static range start after end",
            serde_json::json!({"assetSelection": ["analytics.by_part"],
                "partitionSelector": {"type": "range", "start": "p3", "end": "p1"}}),
            "partition range start exceeds end",
        ),
        (
            "malformed day bound",
            serde_json::json!({"assetSelection": ["analytics.daily_sales"],
                "partitionSelector": {"type": "range", "start": "2025/01/01", "end": "2025-01-10"}}),
            "invalid day partition bound",
        ),
        (
            "unsupported filter key",
            serde_json::json!({"assetSelection": ["analytics.daily_sales"],
                "partitionSelector": {"type": "filter", "filters": {"start": "2025-01-01", "end": "2025-01-02", "region": "us"}}}),
            "filter selector supports only start/end bounds",
        ),
        (
            "duplicate explicit keys",
            serde_json::json!({"assetSelection": ["analytics.daily_sales"],
                "partitionSelector": {"type": "explicit", "partitions": ["date=d:2025-01-01", "date=d:2025-01-01"]}}),
            "partition selector contains duplicate keys",
        ),
        (
            "explicit keys that normalize to the same day",
            serde_json::json!({"assetSelection": ["analytics.daily_sales"],
                "partitionSelector": {"type": "explicit",
                    "partitions": ["date=d:2025-01-01", string_day_key("2025-01-01")]}}),
            "partition selector contains duplicate keys",
        ),
        (
            "explicit key outside the asset's partitioning",
            serde_json::json!({"assetSelection": ["analytics.daily_sales"],
                "partitionSelector": {"type": "explicit", "partitions": ["part=s:cDE"]}}),
            "",
        ),
    ]
}

#[tokio::test]
async fn backfill_preview_rejects_like_create_without_writing() -> Result<()> {
    let (router, backend) = backfill_preview_router();

    assert_preview_rejects_like_create(
        &router,
        &backend,
        "no deployed manifest",
        serde_json::json!({"assetSelection": ["analytics.daily_sales"],
            "partitionSelector": {"type": "range", "start": "2025-01-01", "end": "2025-01-02"}}),
        "no manifest deployed for workspace; deploy a manifest before triggering a run",
        0,
    )
    .await?;
    deploy_backfill_preview_manifest(router.clone(), backend.clone()).await?;
    for (index, (name, request, message)) in
        backfill_preview_rejection_cases().into_iter().enumerate()
    {
        assert_preview_rejects_like_create(&router, &backend, name, request, message, index + 1)
            .await?;
    }

    // Out-of-range settings, idempotency inputs, other workspaces, and missing authentication.
    let valid = serde_json::json!({"assetSelection": ["analytics.by_part"],
        "partitionSelector": {"type": "range", "start": "p1", "end": "p2"}});
    backend.clear_operations();
    let mut with_client_request_id = valid.clone();
    with_client_request_id["clientRequestId"] = serde_json::json!("preview-key");
    let mut above_u32 = valid.clone();
    above_u32["chunkSize"] = serde_json::json!(u64::from(u32::MAX) + 1);
    for (name, uri, body, headers, expected) in [
        (
            "chunkSize above u32::MAX",
            BACKFILL_PREVIEW,
            above_u32,
            &[][..],
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            "clientRequestId",
            BACKFILL_PREVIEW,
            with_client_request_id,
            &[][..],
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            "Idempotency-Key",
            BACKFILL_PREVIEW,
            valid.clone(),
            &[("Idempotency-Key", "preview-key")][..],
            StatusCode::BAD_REQUEST,
        ),
        (
            "other workspace",
            "/api/v1/workspaces/other/backfills/preview",
            valid.clone(),
            &[][..],
            StatusCode::NOT_FOUND,
        ),
    ] {
        let request = helpers::make_request_with_headers(Method::POST, uri, Some(body), headers)?;
        assert_eq!(
            router.clone().oneshot(request).await?.status(),
            expected,
            "{name}"
        );
    }
    // Create rejects the same out-of-range setting.
    let mut create_above_u32 = valid.clone();
    create_above_u32["chunkSize"] = serde_json::json!(u64::from(u32::MAX) + 1);
    create_above_u32["clientRequestId"] = serde_json::json!("above-u32");
    let request =
        helpers::make_request_with_headers(Method::POST, BACKFILLS, Some(create_above_u32), &[])?;
    assert_eq!(
        router.clone().oneshot(request).await?.status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    let mut unauthenticated =
        helpers::make_request_with_headers(Method::POST, BACKFILL_PREVIEW, Some(valid), &[])?;
    unauthenticated.headers_mut().remove("X-Tenant-Id");
    assert_eq!(
        router.oneshot(unauthenticated).await?.status(),
        StatusCode::UNAUTHORIZED
    );
    let writes = recorded_writes(&backend);
    assert!(writes.is_empty(), "rejected previews wrote {writes:?}");
    Ok(())
}

/// Asserts that preview and create reject a request with the same status and
/// message, and that the preview wrote nothing.
async fn assert_preview_rejects_like_create(
    router: &axum::Router,
    backend: &TracingMemoryBackend,
    name: &str,
    request: serde_json::Value,
    message: &str,
    index: usize,
) -> Result<()> {
    backend.clear_operations();
    let (status, preview): (_, ApiErrorResponse) =
        helpers::post_json_with_headers(router.clone(), BACKFILL_PREVIEW, request.clone(), &[])
            .await
            .with_context(|| name.to_owned())?;
    let writes = recorded_writes(backend);
    assert!(writes.is_empty(), "{name}: preview wrote {writes:?}");

    let mut create = request;
    create.as_object_mut().context("request object")?.insert(
        "clientRequestId".to_owned(),
        serde_json::json!(format!("preview-rejected-{index}")),
    );
    let (create_status, created): (_, ApiErrorResponse) =
        helpers::post_json_with_headers(router.clone(), BACKFILLS, create, &[])
            .await
            .with_context(|| name.to_owned())?;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "{name}: {}",
        preview.message
    );
    assert_eq!(status, create_status, "{name}");
    assert_eq!(preview.code, created.code, "{name}");
    assert_eq!(preview.message, created.message, "{name}");
    if !message.is_empty() {
        assert_eq!(preview.message, message, "{name}");
    }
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
