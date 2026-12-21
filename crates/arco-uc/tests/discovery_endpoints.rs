//! Discovery endpoint behavior tests for the Unity Catalog facade.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking. clippy.toml scopes the restriction lints out of #[test] fns;
// this header extends the same policy to this file's shared helpers.
#![allow(clippy::expect_used)]
// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::too_many_lines)]

use std::sync::Arc;

use arco_catalog::{
    CatalogWriter, ColumnDefinition, RegisterTableInSchemaRequest, Tier1Compactor, WriteOptions,
    authz::compiler::{CompiledPermissionRow, CompiledPermissionSet},
    authz::privileges::Privilege,
    metastore::{
        ledger::MetastoreLedger,
        projections::{ProjectionRegistry, ProjectionSet, build_projection_set},
        publish::publish_metastore_projection_set,
    },
};
use arco_core::ScopedStorage;
use arco_core::storage::MemoryBackend;
use arco_uc::context::UnityCatalogRequestContext;
use arco_uc::{UnityCatalogState, unity_catalog_router};
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use serde_json::json;
use tower::ServiceExt;
use uuid::Uuid;

struct SeededRouter {
    app: axum::Router,
    table_id: String,
    table_uri: String,
}

async fn seeded_router() -> SeededRouter {
    let backend = Arc::new(MemoryBackend::new());
    let scoped =
        ScopedStorage::new(backend.clone(), "tenant1", "workspace1").expect("scoped storage");

    let compactor = Arc::new(Tier1Compactor::new(scoped.clone()));
    let writer = CatalogWriter::new(scoped.clone())
        .with_sync_compactor(compactor)
        // Tier-1 DDL now validates fencing token expiration; keep TTL comfortably above
        // any in-process compaction/IO jitter to avoid flakiness.
        .with_lock_policy(std::time::Duration::from_secs(5), 3);
    writer.initialize().await.expect("initialize");

    writer
        .create_catalog(
            "analytics",
            Some("Analytics catalog"),
            WriteOptions::default(),
        )
        .await
        .expect("create catalog");
    writer
        .create_schema(
            "analytics",
            "sales",
            Some("Sales schema"),
            WriteOptions::default(),
        )
        .await
        .expect("create schema");
    let table = writer
        .register_table_in_schema(
            "analytics",
            "sales",
            RegisterTableInSchemaRequest {
                name: "orders".to_string(),
                description: Some("Orders table".to_string()),
                location: Some("gs://arco-test/tenant1/workspace1/orders".to_string()),
                format: Some("delta".to_string()),
                table_type: None,
                properties: None,
                columns: vec![
                    ColumnDefinition {
                        name: "order_id".to_string(),
                        data_type: "LONG".to_string(),
                        is_nullable: false,
                        ordinal: 0,
                        description: None,
                    },
                    ColumnDefinition {
                        name: "amount".to_string(),
                        data_type: "DOUBLE".to_string(),
                        is_nullable: true,
                        ordinal: 1,
                        description: None,
                    },
                ],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register table");
    let catalog_snapshot_version = publish_empty_storage_governance_projection(&scoped).await;

    let state =
        UnityCatalogState::new(backend).with_compiled_permissions(CompiledPermissionSet::new(
            catalog_snapshot_version,
            "groups-rev-discovery",
            true,
            vec![
                // Table access requires parent usage (USE_CATALOG and USE_SCHEMA).
                permission_row("analytics", "CATALOG", Privilege::UseCatalog),
                permission_row("analytics.sales", "SCHEMA", Privilege::UseSchema),
                permission_row(&table.id, "TABLE", Privilege::Manage),
                permission_row(&table.id, "TABLE", Privilege::Select),
                permission_row(&table.id, "TABLE", Privilege::Modify),
            ],
        ));
    SeededRouter {
        app: unity_catalog_router(state),
        table_id: table.id,
        table_uri: table
            .location
            .unwrap_or_else(|| "gs://arco-test/tenant1/workspace1/orders".to_string()),
    }
}

async fn publish_empty_storage_governance_projection(scoped: &ScopedStorage) -> String {
    let ledger = MetastoreLedger::new(scoped.clone()).expect("metastore ledger");
    let latest = ledger
        .latest_watermark()
        .await
        .expect("load latest metastore watermark");
    let Some(latest) = latest else {
        publish_metastore_projection_set(scoped, &ProjectionSet { files: Vec::new() }, 0)
            .await
            .expect("publish empty storage-governance projection");
        return "empty".to_string();
    };

    let metastore = ledger.replay().await.expect("replay metastore");
    let projection_set =
        build_projection_set(&metastore, &ProjectionRegistry::default(), &latest.event_id)
            .expect("build empty storage-governance projection set");
    publish_metastore_projection_set(scoped, &projection_set, latest.sequence)
        .await
        .expect("publish empty storage-governance projection");
    latest.event_id
}

fn permission_row(
    object_id: &str,
    object_type: &str,
    privilege: Privilege,
) -> CompiledPermissionRow {
    CompiledPermissionRow {
        principal_id: "user_alice".to_string(),
        object_id: object_id.to_string(),
        object_type: object_type.to_string(),
        privilege,
        source: "grant".to_string(),
        source_grant_id: Some("grant_discovery".to_string()),
        source_principal_id: "user_alice".to_string(),
        source_object_id: object_id.to_string(),
        inheritance_path: object_id.to_string(),
        grant_option: false,
        group_snapshot_version: "groups-rev-discovery".to_string(),
    }
}

/// Attaches the trusted principal. Client identity headers are not
/// authoritative, so table reads and drops need the injected context.
fn authenticated(mut request: Request<Body>) -> Request<Body> {
    request.extensions_mut().insert(trusted_context());
    request
}

fn trusted_context() -> UnityCatalogRequestContext {
    UnityCatalogRequestContext {
        tenant: "tenant1".to_string(),
        workspace: "workspace1".to_string(),
        request_id: "request-discovery".to_string(),
        user_id: Some("user_alice".to_string()),
        idempotency_key: None,
    }
}

#[tokio::test]
async fn test_get_catalogs_returns_success() {
    let seeded = seeded_router().await;
    let app = seeded.app;
    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/catalogs")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_get_table_by_full_name_returns_success() {
    let seeded = seeded_router().await;
    let app = seeded.app;
    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/tables/analytics.sales.orders")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .body(Body::empty())
                .map(authenticated)
                .expect("request"),
        )
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_delete_catalog_native_table_returns_success() {
    let seeded = seeded_router().await;
    let app = seeded.app;
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/tables/analytics.sales.orders")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .body(Body::empty())
                .map(authenticated)
                .expect("request"),
        )
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::OK);

    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/tables/analytics.sales.orders")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .body(Body::empty())
                .map(authenticated)
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_get_permissions_returns_success() {
    let seeded = seeded_router().await;
    let app = seeded.app;
    let mut request = Request::builder()
        .method("GET")
        .uri("/permissions/table/analytics.sales.orders")
        .header("X-Tenant-Id", "tenant1")
        .header("X-Workspace-Id", "workspace1")
        .body(Body::empty())
        .expect("request");
    request.extensions_mut().insert(trusted_context());
    let response = app.oneshot(request).await.expect("response");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let payload: serde_json::Value = serde_json::from_slice(&body).expect("json payload");
    let assignments = payload
        .get("privilege_assignments")
        .and_then(serde_json::Value::as_array)
        .expect("permission assignments");
    assert_eq!(assignments.len(), 3);
    assert_eq!(assignments[0]["principal"], "user_alice");
    assert_eq!(assignments[0]["privileges"][0], "MANAGE");
}

#[tokio::test]
async fn test_post_temporary_path_credentials_unknown_operation_is_bad_request() {
    let seeded = seeded_router().await;
    let app = seeded.app;
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/temporary-path-credentials")
                .header("content-type", "application/json")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .body(Body::from(
                    json!({
                        "url": "gs://bucket/path",
                        "operation": "UNKNOWN_PATH_OPERATION"
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_permissions_principal_filter_returns_empty_assignments() {
    let seeded = seeded_router().await;
    let app = seeded.app;
    let mut request = Request::builder()
        .method("GET")
        .uri("/permissions/table/analytics.sales.orders?principal=someone-else")
        .header("X-Tenant-Id", "tenant1")
        .header("X-Workspace-Id", "workspace1")
        .body(Body::empty())
        .expect("request");
    request.extensions_mut().insert(trusted_context());
    let response = app.oneshot(request).await.expect("response");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let payload: serde_json::Value = serde_json::from_slice(&body).expect("json payload");
    assert_eq!(
        payload
            .get("privilege_assignments")
            .and_then(serde_json::Value::as_array)
            .map(Vec::len),
        Some(0)
    );
}

#[tokio::test]
async fn test_patch_permissions_remains_unsupported_until_grant_writer_lands() {
    let seeded = seeded_router().await;
    let app = seeded.app;
    let response = app
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri("/permissions/table/analytics.sales.orders")
                .header("content-type", "application/json")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .body(Body::from(r#"{"changes":[]}"#))
                .expect("request"),
        )
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);
}

#[tokio::test]
async fn test_post_temporary_table_credentials_denies_without_governance_binding() {
    let seeded = seeded_router().await;
    let app = seeded.app;
    let mut request = Request::builder()
        .method("POST")
        .uri("/temporary-table-credentials")
        .header("content-type", "application/json")
        .header("X-Tenant-Id", "tenant1")
        .header("X-Workspace-Id", "workspace1")
        .body(Body::from(
            json!({
                "table_id": seeded.table_id,
                "operation": "READ"
            })
            .to_string(),
        ))
        .expect("request");
    request.extensions_mut().insert(trusted_context());

    let response = app.oneshot(request).await.expect("response");

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let payload: serde_json::Value = serde_json::from_slice(&body).expect("json body");
    assert!(
        payload["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("credential_scope_denied:access_denied"))
    );
}

#[tokio::test]
async fn test_delta_commit_invalid_table_id_is_bad_request() {
    let seeded = seeded_router().await;
    let app = seeded.app;
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/delta/preview/commits")
                .header("content-type", "application/json")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .header("Idempotency-Key", Uuid::now_v7().to_string())
                .body(Body::from(
                    json!({
                        "table_id": "not-a-uuid",
                        "table_uri": "gs://bucket/path",
                        "commit_info": {
                            "version": 0,
                            "timestamp": 1,
                            "file_name": "00000000000000000000.json",
                            "file_size": 1,
                            "file_modification_timestamp": 1
                        }
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_delta_get_commits_unknown_table_returns_not_found() {
    let seeded = seeded_router().await;
    let app = seeded.app;
    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/delta/preview/commits")
                .header("content-type", "application/json")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .body(Body::from(
                    json!({
                        "table_id": "018f8c4b-a1de-7d57-b0d8-d98f1ef2443a",
                        "table_uri": "gs://bucket/path",
                        "start_version": 0
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_delta_commit_and_get_commits_roundtrip() {
    let seeded = seeded_router().await;
    let table_id = seeded.table_id.clone();
    let table_uri = seeded.table_uri.clone();
    let table_id_for_get = seeded.table_id.clone();
    let table_uri_for_get = seeded.table_uri.clone();
    let table_id_for_backfill = seeded.table_id.clone();
    let table_uri_for_backfill = seeded.table_uri.clone();
    let table_id_for_final_get = seeded.table_id.clone();
    let table_uri_for_final_get = seeded.table_uri.clone();
    let app = seeded.app;

    let idempotency_key = Uuid::now_v7().to_string();
    let commit_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/delta/preview/commits")
                .header("content-type", "application/json")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .header("Idempotency-Key", &idempotency_key)
                .extension(UnityCatalogRequestContext {
                    idempotency_key: Some(idempotency_key),
                    ..trusted_context()
                })
                .body(Body::from(
                    json!({
                        "table_id": table_id,
                        "table_uri": table_uri,
                        "commit_info": {
                            "version": 0,
                            "timestamp": 1,
                            "file_name": "00000000000000000000.json",
                            "file_size": 64,
                            "file_modification_timestamp": 1
                        }
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(commit_response.status(), StatusCode::OK);

    let get_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/delta/preview/commits")
                .header("content-type", "application/json")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .extension(trusted_context())
                .body(Body::from(
                    json!({
                        "table_id": table_id_for_get,
                        "table_uri": table_uri_for_get,
                        "start_version": 0
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(get_response.status(), StatusCode::OK);
    let get_body = to_bytes(get_response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let payload: serde_json::Value = serde_json::from_slice(&get_body).expect("json payload");
    assert_eq!(
        payload
            .get("latest_table_version")
            .and_then(serde_json::Value::as_i64),
        Some(0)
    );
    assert_eq!(
        payload
            .get("commits")
            .and_then(serde_json::Value::as_array)
            .map(Vec::len),
        Some(1)
    );

    let backfill_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/delta/preview/commits")
                .header("content-type", "application/json")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .extension(trusted_context())
                .body(Body::from(
                    json!({
                        "table_id": table_id_for_backfill,
                        "table_uri": table_uri_for_backfill,
                        "latest_backfilled_version": 0
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(backfill_response.status(), StatusCode::OK);

    let get_after_backfill = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/delta/preview/commits")
                .header("content-type", "application/json")
                .header("X-Tenant-Id", "tenant1")
                .header("X-Workspace-Id", "workspace1")
                .extension(trusted_context())
                .body(Body::from(
                    json!({
                        "table_id": table_id_for_final_get,
                        "table_uri": table_uri_for_final_get,
                        "start_version": 0
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(get_after_backfill.status(), StatusCode::OK);
    let backfilled_body = to_bytes(get_after_backfill.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let backfilled_payload: serde_json::Value =
        serde_json::from_slice(&backfilled_body).expect("json payload");
    assert_eq!(
        backfilled_payload
            .get("commits")
            .and_then(serde_json::Value::as_array)
            .map(Vec::len),
        Some(0)
    );
}
