//! Catalog-bound validation for UC Delta preview commit routes.

#![allow(clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::Arc;

use arco_catalog::authz::privileges::Privilege;
use arco_catalog::{
    CatalogAuthorityBinding, CatalogAuthorityBindings, CatalogWriter, ColumnDefinition,
    RegisterTableInSchemaRequest, Tier1Compactor, WriteOptions,
};
use arco_core::storage::{MemoryBackend, WritePrecondition, WriteResult};
use arco_core::{DeltaPaths, ScopedStorage};
use arco_delta::{CommitDeltaRequest, DeltaCommitCoordinator};
use arco_uc::{UnityCatalogState, unity_catalog_router};
use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use bytes::Bytes;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

#[path = "support/delta_commit.rs"]
mod delta_commit;
#[path = "support/delta_preview.rs"]
mod delta_preview;

const TENANT: &str = "tenant1";
const WORKSPACE: &str = "workspace1";

#[derive(Debug)]
struct UcResponse {
    status: StatusCode,
    body: Value,
    body_text: String,
    request_id: Option<String>,
}

struct Harness {
    router: Router,
    storage: ScopedStorage,
}

fn make_harness() -> Harness {
    let backend = Arc::new(MemoryBackend::new());
    let state = UnityCatalogState::new(backend.clone());
    let router = unity_catalog_router(state);
    let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).expect("scoped storage");
    Harness { router, storage }
}

fn make_control_v1_harness() -> Harness {
    let backend = Arc::new(MemoryBackend::new());
    let bindings =
        CatalogAuthorityBindings::new([CatalogAuthorityBinding::control_v1(TENANT, WORKSPACE)])
            .expect("exact control/v1 binding");
    let state =
        UnityCatalogState::new(backend.clone()).with_catalog_authority_bindings(Arc::new(bindings));
    let router = unity_catalog_router(state);
    let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).expect("scoped storage");
    Harness { router, storage }
}

async fn initialize_catalog(storage: &ScopedStorage) -> Result<(), String> {
    let writer = catalog_writer(storage);
    writer
        .initialize()
        .await
        .map_err(|err| format!("initialize catalog: {err}"))?;
    writer
        .create_catalog("prod", Some("production"), WriteOptions::default())
        .await
        .map_err(|err| format!("create catalog: {err}"))?;
    writer
        .create_schema(
            "prod",
            "analytics",
            Some("analytics"),
            WriteOptions::default(),
        )
        .await
        .map_err(|err| format!("create schema: {err}"))?;
    Ok(())
}

fn catalog_writer(storage: &ScopedStorage) -> CatalogWriter {
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    CatalogWriter::new(storage.clone()).with_sync_compactor(compactor)
}

async fn seed_table(
    storage: &ScopedStorage,
    name: &str,
    location: &str,
    format: &str,
    table_type: Option<&str>,
) -> Result<arco_catalog::Table, String> {
    catalog_writer(storage)
        .register_table_in_schema(
            "prod",
            "analytics",
            RegisterTableInSchemaRequest {
                name: name.to_string(),
                description: None,
                location: Some(location.to_string()),
                format: Some(format.to_string()),
                table_type: table_type.map(str::to_string),
                properties: None,
                columns: vec![ColumnDefinition {
                    name: "id".to_string(),
                    data_type: "STRING".to_string(),
                    is_nullable: false,
                    ordinal: 0,
                    description: None,
                }],
            },
            WriteOptions::default(),
        )
        .await
        .map_err(|err| format!("seed table: {err}"))
}

async fn uc_request(
    router: &Router,
    method: Method,
    uri: &str,
    body: Value,
    idempotency_key: Option<&str>,
    request_id: Option<&str>,
) -> Result<UcResponse, String> {
    let mut builder = Request::builder()
        .extension(delta_preview::trusted_context(
            TENANT,
            WORKSPACE,
            idempotency_key,
            request_id,
        ))
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE);

    if let Some(idempotency_key) = idempotency_key {
        builder = builder.header("Idempotency-Key", idempotency_key);
    }
    if let Some(request_id) = request_id {
        builder = builder.header("X-Request-Id", request_id);
    }

    let req = builder
        .body(Body::from(body.to_string()))
        .map_err(|err| format!("build request: {err}"))?;

    let response = router
        .clone()
        .oneshot(req)
        .await
        .map_err(|err| format!("route request: {err}"))?;

    let status = response.status();
    let request_id = response
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .map_err(|err| format!("read response body: {err}"))?;
    let body_text = String::from_utf8(body.to_vec()).map_err(|err| format!("utf8 body: {err}"))?;
    let body = if body_text.is_empty() {
        Value::Null
    } else {
        serde_json::from_str(&body_text).map_err(|err| format!("parse response body: {err}"))?
    };

    Ok(UcResponse {
        status,
        body,
        body_text,
        request_id,
    })
}

fn commit_info(version: i64) -> Value {
    json!({
        "version": version,
        "timestamp": 1,
        "file_name": format!("{version:020}.json"),
        "file_size": 42,
        "file_modification_timestamp": 1
    })
}

fn assert_error(response: &UcResponse, status: StatusCode, code: &str, request_id: &str) {
    assert_eq!(response.status, status);
    assert_eq!(
        response
            .body
            .pointer("/error/error_code")
            .and_then(Value::as_str),
        Some(code)
    );
    assert_eq!(response.request_id.as_deref(), Some(request_id));
}

async fn assert_no_delta_side_effects(
    storage: &ScopedStorage,
    table_id: Uuid,
) -> Result<(), String> {
    for prefix in [
        format!("delta/staging/{table_id}/"),
        format!("delta/coordinator/{table_id}.json"),
        format!("delta/idempotency/{table_id}/"),
        format!("uc/delta_preview/{table_id}.json"),
        format!("tables/{table_id}/_delta_log/"),
    ] {
        let paths = storage
            .list(&prefix)
            .await
            .map_err(|err| format!("list {prefix}: {err}"))?;
        assert!(
            paths.is_empty(),
            "unexpected side effects under {prefix}: {paths:?}"
        );
    }
    Ok(())
}

async fn managed_orders_harness(privileges: &[Privilege]) -> Result<(Harness, Uuid), String> {
    let Harness { storage, .. } = make_harness();
    initialize_catalog(&storage).await?;
    let table = seed_table(
        &storage,
        "orders",
        "gs://bucket/orders",
        "delta",
        Some("MANAGED"),
    )
    .await?;
    let table_id = Uuid::parse_str(&table.id).map_err(|err| format!("parse table id: {err}"))?;
    let router =
        delta_preview::router_with_table_privileges(&storage, &[&table.id], privileges).await;
    Ok((Harness { router, storage }, table_id))
}

async fn seed_committed_version(storage: &ScopedStorage, table_id: Uuid) -> Result<(), String> {
    storage
        .put_raw(
            &format!("delta/coordinator/{table_id}.json"),
            Bytes::from_static(br#"{"latest_version":0,"inflight":null}"#),
            WritePrecondition::DoesNotExist,
        )
        .await
        .map_err(|err| format!("seed coordinator: {err}"))?;
    Ok(())
}

async fn stored_object_versions(
    storage: &ScopedStorage,
) -> Result<BTreeMap<String, String>, String> {
    let objects = storage
        .list_meta("")
        .await
        .map_err(|err| format!("list stored objects: {err}"))?;
    Ok(objects
        .into_iter()
        .map(|object| (object.path.as_str().to_string(), object.version))
        .collect())
}

#[tokio::test]
async fn uc_delta_history_requires_select() -> Result<(), String> {
    let (harness, table_id) = managed_orders_harness(&[Privilege::Modify]).await?;
    seed_committed_version(&harness.storage, table_id).await?;

    let response = uc_request(
        &harness.router,
        Method::GET,
        "/delta/preview/commits",
        json!({"table_id": table_id, "table_uri": "gs://bucket/orders", "start_version": 0}),
        None,
        Some("req-no-select"),
    )
    .await?;

    assert_error(
        &response,
        StatusCode::FORBIDDEN,
        "FORBIDDEN",
        "req-no-select",
    );
    Ok(())
}

#[tokio::test]
async fn uc_delta_commit_requires_modify_without_side_effects() -> Result<(), String> {
    let (harness, table_id) = managed_orders_harness(&[Privilege::Select]).await?;
    let before = stored_object_versions(&harness.storage).await?;

    let response = uc_request(
        &harness.router,
        Method::POST,
        "/delta/preview/commits",
        json!({
            "table_id": table_id,
            "table_uri": "gs://bucket/orders",
            "commit_info": commit_info(0)
        }),
        Some(&Uuid::now_v7().to_string()),
        Some("req-no-modify"),
    )
    .await?;

    assert_error(
        &response,
        StatusCode::FORBIDDEN,
        "FORBIDDEN",
        "req-no-modify",
    );
    assert_eq!(stored_object_versions(&harness.storage).await?, before);
    Ok(())
}

#[tokio::test]
async fn uc_delta_backfill_requires_modify_without_side_effects() -> Result<(), String> {
    let (harness, table_id) = managed_orders_harness(&[Privilege::Select]).await?;
    seed_committed_version(&harness.storage, table_id).await?;
    let before = stored_object_versions(&harness.storage).await?;

    let response = uc_request(
        &harness.router,
        Method::POST,
        "/delta/preview/commits",
        json!({
            "table_id": table_id,
            "table_uri": "gs://bucket/orders",
            "latest_backfilled_version": 0
        }),
        None,
        Some("req-backfill-no-modify"),
    )
    .await?;

    assert_error(
        &response,
        StatusCode::FORBIDDEN,
        "FORBIDDEN",
        "req-backfill-no-modify",
    );
    assert_eq!(stored_object_versions(&harness.storage).await?, before);
    Ok(())
}

#[tokio::test]
async fn preview_routes_reject_a_catalog_location_that_disagrees_with_the_bound_root()
-> Result<(), String> {
    let (harness, table_id) =
        managed_orders_harness(&[Privilege::Select, Privilege::Modify]).await?;
    harness
        .storage
        .put_raw(
            &format!("delta/coordinator/{table_id}.json"),
            Bytes::from_static(
                br#"{"table_root":"warehouse/previous","latest_version":0,"inflight":null}"#,
            ),
            WritePrecondition::DoesNotExist,
        )
        .await
        .map_err(|err| format!("seed bound coordinator: {err}"))?;
    let before = stored_object_versions(&harness.storage).await?;
    let request = json!({"table_id": table_id, "table_uri": "gs://bucket/orders"});
    let mut backfill = request.clone();
    backfill["latest_backfilled_version"] = json!(0);

    for (method, body) in [(Method::GET, request), (Method::POST, backfill)] {
        let response = uc_request(
            &harness.router,
            method,
            "/delta/preview/commits",
            body,
            None,
            Some("req-mismatched-root"),
        )
        .await?;
        assert_error(
            &response,
            StatusCode::CONFLICT,
            "CONFLICT",
            "req-mismatched-root",
        );
        assert_eq!(
            response.body["error"]["message"],
            "delta_coordinator_root_mismatch"
        );
    }
    assert_eq!(stored_object_versions(&harness.storage).await?, before);
    Ok(())
}

#[tokio::test]
async fn uc_delta_preview_rejects_unknown_table_before_existing_state() -> Result<(), String> {
    let mut harness = make_harness();
    initialize_catalog(&harness.storage).await?;
    let table_id = Uuid::now_v7();
    // Only a holder of a grant on the ID learns that no table has it.
    harness.router = delta_preview::router_with_table_privileges(
        &harness.storage,
        &[&table_id.to_string()],
        &[Privilege::Select, Privilege::Modify],
    )
    .await;
    harness
        .storage
        .put_raw(
            &format!("delta/coordinator/{table_id}.json"),
            Bytes::from_static(br#"{"latest_version":0,"inflight":null}"#),
            WritePrecondition::DoesNotExist,
        )
        .await
        .map_err(|err| format!("seed coordinator: {err}"))?;

    let get = uc_request(
        &harness.router,
        Method::GET,
        "/delta/preview/commits",
        json!({
            "table_id": table_id,
            "table_uri": "gs://bucket/path",
            "start_version": 0
        }),
        None,
        Some("req-unknown-get"),
    )
    .await?;
    assert_error(&get, StatusCode::NOT_FOUND, "NOT_FOUND", "req-unknown-get");

    let post = uc_request(
        &harness.router,
        Method::POST,
        "/delta/preview/commits",
        json!({
            "table_id": table_id,
            "table_uri": "gs://bucket/path",
            "commit_info": commit_info(0)
        }),
        Some(&Uuid::now_v7().to_string()),
        Some("req-unknown-post"),
    )
    .await?;
    assert_error(
        &post,
        StatusCode::NOT_FOUND,
        "NOT_FOUND",
        "req-unknown-post",
    );

    let staged_paths = harness
        .storage
        .list(&format!("delta/staging/{table_id}/"))
        .await
        .map_err(|err| format!("list staged: {err}"))?;
    assert!(
        staged_paths.is_empty(),
        "unknown table must not stage payloads"
    );

    Ok(())
}

#[tokio::test]
async fn control_v1_root_rejects_delta_commit_before_catalog_or_storage_access()
-> Result<(), String> {
    let harness = make_control_v1_harness();
    let table_id = Uuid::now_v7();
    let response = uc_request(
        &harness.router,
        Method::POST,
        "/delta/preview/commits",
        json!({
            "table_id": table_id,
            "table_uri": "gs://bucket/path",
            "commit_info": commit_info(0)
        }),
        Some(&Uuid::now_v7().to_string()),
        Some("req-control-v1-disabled"),
    )
    .await?;

    assert_error(
        &response,
        StatusCode::SERVICE_UNAVAILABLE,
        "CATALOG_AUTHORITY_TABLE_COMMIT_DISABLED",
        "req-control-v1-disabled",
    );
    assert!(!response.body_text.contains("StateToken"));
    assert_no_delta_side_effects(&harness.storage, table_id).await?;
    Ok(())
}

#[tokio::test]
async fn uc_delta_preview_rejects_non_delta_and_unmanaged_tables_without_side_effects()
-> Result<(), String> {
    let harness = make_harness();
    initialize_catalog(&harness.storage).await?;
    let non_delta = seed_table(
        &harness.storage,
        "orders_iceberg",
        "warehouse/prod/analytics/orders_iceberg",
        "iceberg",
        Some("MANAGED"),
    )
    .await?;
    let external_delta = seed_table(
        &harness.storage,
        "orders_external_delta",
        "warehouse/prod/analytics/orders_external_delta",
        "delta",
        Some("EXTERNAL"),
    )
    .await?;

    let router = delta_preview::router_with_table_privileges(
        &harness.storage,
        &[&non_delta.id, &external_delta.id],
        &[Privilege::Modify],
    )
    .await;
    for (table, request_id) in [
        (&non_delta, "req-non-delta"),
        (&external_delta, "req-external-delta"),
    ] {
        let table_id =
            Uuid::parse_str(&table.id).map_err(|err| format!("parse table id: {err}"))?;
        let response = uc_request(
            &router,
            Method::POST,
            "/delta/preview/commits",
            json!({
                "table_id": table.id,
                "table_uri": table.location,
                "commit_info": commit_info(0)
            }),
            Some(&Uuid::now_v7().to_string()),
            Some(request_id),
        )
        .await?;
        assert_error(&response, StatusCode::CONFLICT, "CONFLICT", request_id);
        assert_no_delta_side_effects(&harness.storage, table_id).await?;
    }

    Ok(())
}

#[tokio::test]
async fn uc_delta_preview_rejects_table_uri_mismatch_against_catalog_location() -> Result<(), String>
{
    let harness = make_harness();
    initialize_catalog(&harness.storage).await?;
    let table = seed_table(
        &harness.storage,
        "orders_managed_delta",
        "gs://safe-bucket/tenant=tenant1/workspace=workspace1/warehouse/prod/analytics/orders",
        "delta",
        Some("MANAGED"),
    )
    .await?;
    let table_id = Uuid::parse_str(&table.id).map_err(|err| format!("parse table id: {err}"))?;

    let router = delta_preview::router_with_table_privileges(
        &harness.storage,
        &[&table.id],
        &[Privilege::Modify],
    )
    .await;
    let response = uc_request(
        &router,
        Method::POST,
        "/delta/preview/commits",
        json!({
            "table_id": table.id,
            "table_uri": "gs://caller-secret/tenant=tenant1/workspace=workspace1/warehouse/prod/analytics/orders",
            "commit_info": commit_info(0)
        }),
        Some(&Uuid::now_v7().to_string()),
        Some("req-uri-mismatch"),
    )
    .await?;
    assert_error(
        &response,
        StatusCode::BAD_REQUEST,
        "BAD_REQUEST",
        "req-uri-mismatch",
    );
    assert!(
        !response.body_text.contains("safe-bucket")
            && !response.body_text.contains("caller-secret"),
        "table_uri mismatch must not echo raw URIs: {}",
        response.body_text
    );
    assert_no_delta_side_effects(&harness.storage, table_id).await?;

    Ok(())
}

const ORDERS_URI: &str = "gs://bucket/orders";
const ORDERS_LOG_V1: &str = "orders/_delta_log/00000000000000000001.json";

fn add_action() -> Value {
    json!({"add": {
        "path": "part-0001.parquet", "partitionValues": {}, "size": 10,
        "modificationTime": 1, "dataChange": true
    }})
}

fn remove_action() -> Value {
    json!({"remove": {"path": "part-0000.parquet", "deletionTimestamp": 1, "dataChange": true}})
}

/// Writes a commit file for version 1 where a client stages it, then registers it
/// twice with one key. A success must mean that the published log holds the
/// client's bytes, and a refusal must be typed and leave storage as it was.
async fn assert_registration_is_refused_without_writes(
    file_name: &str,
    actions: &[Value],
) -> Result<(), String> {
    let (harness, table_id) = managed_orders_harness(&[Privilege::Modify]).await?;
    delta_commit::commit_version(&harness.storage, table_id, ORDERS_URI, 0).await?;
    let lines = actions.iter().map(Value::to_string).collect::<Vec<_>>();
    let commit_file = format!("{}\n", lines.join("\n"));
    harness
        .storage
        .put_raw(
            &format!("orders/_delta_log/_staged_commits/{file_name}"),
            Bytes::from(commit_file.clone()),
            WritePrecondition::DoesNotExist,
        )
        .await
        .map_err(|err| format!("write client commit file: {err}"))?;
    let before = stored_object_versions(&harness.storage).await?;
    let info = json!({
        "version": 1,
        "timestamp": 1,
        "file_name": file_name,
        "file_size": commit_file.len(),
        "file_modification_timestamp": 1
    });
    let key = Uuid::now_v7().to_string();

    for request_id in ["req-register", "req-register-retry"] {
        let response = uc_request(
            &harness.router,
            Method::POST,
            "/delta/preview/commits",
            json!({"table_id": table_id, "table_uri": ORDERS_URI, "commit_info": info}),
            Some(&key),
            Some(request_id),
        )
        .await?;
        if response.status == StatusCode::OK {
            let log = harness
                .storage
                .get_raw(ORDERS_LOG_V1)
                .await
                .map_err(|err| format!("read published log: {err}"))?;
            assert_eq!(
                String::from_utf8_lossy(&log),
                commit_file,
                "the route returned 200 but did not publish the client's file actions"
            );
        }
        assert_commit_unsupported(&response, request_id);
        assert_eq!(stored_object_versions(&harness.storage).await?, before);
    }
    Ok(())
}

fn assert_commit_unsupported(response: &UcResponse, request_id: &str) {
    assert_error(
        response,
        StatusCode::NOT_IMPLEMENTED,
        "NOT_SUPPORTED",
        request_id,
    );
    assert!(
        response
            .body
            .pointer("/error/message")
            .and_then(Value::as_str)
            .is_some_and(|message| message.starts_with("delta_preview_commit_unsupported")),
        "{}",
        response.body_text
    );
}

#[tokio::test]
async fn registering_a_commit_with_an_add_is_refused_without_writes() -> Result<(), String> {
    assert_registration_is_refused_without_writes("00000000000000000001.json", &[add_action()])
        .await
}

#[tokio::test]
async fn registering_a_commit_with_a_remove_is_refused_without_writes() -> Result<(), String> {
    assert_registration_is_refused_without_writes("00000000000000000001.json", &[remove_action()])
        .await
}

#[tokio::test]
async fn registering_a_uuid_named_commit_is_refused_without_writes() -> Result<(), String> {
    let file_name = format!("00000000000000000001.{}.json", Uuid::new_v4());
    assert_registration_is_refused_without_writes(&file_name, &[add_action(), remove_action()])
        .await
}

/// Earlier releases committed their own object for a registered commit and kept
/// a receipt. A retry of such a request must not report success from it.
#[tokio::test]
async fn an_earlier_commit_receipt_does_not_replay_as_success() -> Result<(), String> {
    let (harness, table_id) = managed_orders_harness(&[Privilege::Modify]).await?;
    let storage = &harness.storage;
    let paths = DeltaPaths::from_table_location(table_id, Some(ORDERS_URI), TENANT, WORKSPACE)
        .map_err(|err| format!("resolve table root: {err}"))?;
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), paths);
    coordinator
        .ensure_root_authority()
        .await
        .map_err(|err| format!("bind table root: {err}"))?;
    let key = Uuid::now_v7().to_string();
    let staged_path = format!("delta/staging/{table_id}/{key}.json");
    let payload = json!({"commitInfo": commit_info(0), "tableUri": ORDERS_URI});
    let WriteResult::Success { version } = storage
        .put_raw(
            &staged_path,
            Bytes::from(format!("{payload}\n")),
            WritePrecondition::DoesNotExist,
        )
        .await
        .map_err(|err| format!("stage earlier payload: {err}"))?
    else {
        return Err("staged payload already exists".to_string());
    };
    coordinator
        .commit(
            CommitDeltaRequest {
                read_version: -1,
                staged_path: staged_path.clone(),
                staged_version: version,
                idempotency_key: key.clone(),
            },
            chrono::Utc::now(),
        )
        .await
        .map_err(|err| format!("commit earlier payload: {err}"))?;
    storage
        .delete(&staged_path)
        .await
        .map_err(|err| format!("clean staged payload: {err}"))?;
    let before = stored_object_versions(storage).await?;

    let replay = uc_request(
        &harness.router,
        Method::POST,
        "/delta/preview/commits",
        json!({"table_id": table_id, "table_uri": ORDERS_URI, "commit_info": commit_info(0)}),
        Some(&key),
        Some("req-earlier-receipt"),
    )
    .await?;

    assert_commit_unsupported(&replay, "req-earlier-receipt");
    assert_eq!(stored_object_versions(storage).await?, before);
    Ok(())
}
