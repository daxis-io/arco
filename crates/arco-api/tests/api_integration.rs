//! API integration tests.
//!
//! Tests the complete request flow: HTTP → routes → catalog → storage.

// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::too_many_lines)]

use std::sync::Arc;

use anyhow::{Context, Result};
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use tower::ServiceExt;

use arco_api::config::{
    Config, ControlV1CatalogRootConfig, ControlV1CursorKeyConfig, CorsConfig, Posture,
};
use arco_api::server::{Server, ServerBuilder};

const TEST_JWT_SECRET: &str = "test-jwt-secret";
const TEST_JWT_ISSUER: &str = "https://issuer.test";
const TEST_JWT_AUDIENCE: &str = "arco-api";

#[path = "support/flow_workspace.rs"]
mod flow_workspace;

/// Principal that the helpers send by default. It administers the metastore of
/// the helpers' tenant and workspace, so table DDL and reads are authorized
/// through the production permission source (ADR-045 section 3.5).
const ADMIN_PRINCIPAL: &str = "user_admin";

async fn seed_test_admin(storage: &Arc<dyn arco_core::storage::StorageBackend>) {
    seed_admin(storage, ADMIN_PRINCIPAL).await;
}

/// The same for the user that the signed test tokens name.
async fn seed_token_admin(storage: &Arc<dyn arco_core::storage::StorageBackend>) {
    seed_admin(storage, cross_cutting::TEST_USER_ID).await;
}

#[allow(
    clippy::expect_used,
    reason = "fixture scope for fixed test identifiers"
)]
async fn seed_admin(storage: &Arc<dyn arco_core::storage::StorageBackend>, principal: &str) {
    let scoped =
        arco_core::ScopedStorage::new(Arc::clone(storage), "test-tenant", "test-workspace")
            .expect("fixture scope");
    arco_test_utils::seed_metastore_admin(&scoped, principal).await;
}

fn test_router() -> axum::Router {
    let backend: Arc<dyn arco_core::storage::StorageBackend> =
        Arc::new(arco_core::storage::MemoryBackend::new());
    futures::executor::block_on(seed_test_admin(&backend));
    ServerBuilder::new()
        .debug(true)
        .storage_backend(backend)
        .build()
        .test_router()
}

fn test_router_control_v1() -> axum::Router {
    let config = Config {
        debug: true,
        catalog_control_v1_root: Some(ControlV1CatalogRootConfig {
            tenant_id: "test-tenant".to_string(),
            workspace_id: "test-workspace".to_string(),
        }),
        catalog_control_v1_cursor_key: Some(ControlV1CursorKeyConfig::new(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        )),
        ..Config::default()
    };
    Server::new(config).test_router()
}

fn test_router_prod() -> axum::Router {
    let config = Config {
        debug: false,
        posture: Posture::Private,
        jwt: arco_api::config::JwtConfig {
            hs256_secret: Some(TEST_JWT_SECRET.into()),
            issuer: Some(TEST_JWT_ISSUER.to_string()),
            audience: Some(TEST_JWT_AUDIENCE.to_string()),
            ..arco_api::config::JwtConfig::default()
        },
        ..Config::default()
    };

    Server::new(config).test_router()
}

fn test_router_public() -> axum::Router {
    let config = Config {
        debug: false,
        posture: Posture::Public,
        jwt: arco_api::config::JwtConfig {
            hs256_secret: Some(TEST_JWT_SECRET.into()),
            issuer: Some(TEST_JWT_ISSUER.to_string()),
            audience: Some(TEST_JWT_AUDIENCE.to_string()),
            ..arco_api::config::JwtConfig::default()
        },
        ..Config::default()
    };

    Server::new(config).test_router()
}

fn test_router_with_cors(allowed_origins: Vec<String>) -> axum::Router {
    let config = Config {
        debug: true,
        cors: CorsConfig {
            allowed_origins,
            max_age_seconds: 3600,
        },
        ..Config::default()
    };

    Server::new(config).test_router()
}

#[tokio::test]
async fn test_server_uses_provided_storage_backend() -> Result<()> {
    use std::sync::Arc;

    use arco_core::storage::{MemoryBackend, StorageBackend};

    let backend = Arc::new(MemoryBackend::new());

    let objects = backend.list("").await?;
    assert!(
        objects.is_empty(),
        "expected empty storage backend before requests"
    );
    let shared: Arc<dyn StorageBackend> = backend.clone();
    seed_test_admin(&shared).await;
    let seeded = backend.list("").await?.len();

    let router = ServerBuilder::new()
        .debug(true)
        .storage_backend(backend.clone())
        .build()
        .test_router();

    let (status, _): (_, serde_json::Value) = helpers::post_json(
        router,
        "/api/v1/namespaces",
        serde_json::json!({
            "name": "analytics",
            "description": "Analytics namespace"
        }),
    )
    .await?;

    assert_eq!(status, StatusCode::CREATED);

    let objects = backend
        .list("tenant=test-tenant/workspace=test-workspace/")
        .await?;
    assert!(
        objects.len() > seeded,
        "expected writes to go to the provided backend"
    );

    Ok(())
}

#[tokio::test]
async fn test_public_posture_blocks_metrics() -> Result<()> {
    let router = test_router_public();

    let request = Request::builder()
        .method(Method::GET)
        .uri("/metrics")
        .body(Body::empty())
        .context("build request")?;

    let response = router.oneshot(request).await.map_err(|err| match err {})?;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    Ok(())
}

async fn scoped_versions(
    storage: &arco_core::ScopedStorage,
) -> Result<std::collections::BTreeMap<String, String>> {
    Ok(storage
        .list_meta("")
        .await?
        .into_iter()
        .map(|meta| (meta.path.to_string(), meta.version))
        .collect())
}

mod helpers {
    use super::*;
    use serde::de::DeserializeOwned;

    pub fn make_request(
        method: Method,
        uri: &str,
        body: Option<serde_json::Value>,
    ) -> Result<Request<Body>> {
        make_request_with_headers(method, uri, body, &[])
    }

    pub fn make_request_with_headers(
        method: Method,
        uri: &str,
        body: Option<serde_json::Value>,
        headers: &[(&str, &str)],
    ) -> Result<Request<Body>> {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("X-Tenant-Id", "test-tenant")
            .header("X-Workspace-Id", "test-workspace")
            .header(header::CONTENT_TYPE, "application/json");
        if !headers
            .iter()
            .any(|(key, _)| key.eq_ignore_ascii_case("X-User-Id"))
        {
            builder = builder.header("X-User-Id", ADMIN_PRINCIPAL);
        }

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
        request: Request<Body>,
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

    pub async fn get_json<T: DeserializeOwned>(
        router: axum::Router,
        uri: &str,
    ) -> Result<(StatusCode, T)> {
        let request = make_request(Method::GET, uri, None)?;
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

    pub async fn get_text_with_headers(
        router: axum::Router,
        uri: &str,
    ) -> Result<(StatusCode, HeaderMap, String)> {
        let request = make_request(Method::GET, uri, None)?;
        let response = send(router, request).await?;
        let headers = response.headers().clone();
        let (status, body) = response_body(response).await?;
        let text = String::from_utf8(body.to_vec()).context("parse text response")?;
        Ok((status, headers, text))
    }

    pub async fn post_json<T: DeserializeOwned>(
        router: axum::Router,
        uri: &str,
        body: serde_json::Value,
    ) -> Result<(StatusCode, T)> {
        let request = make_request(Method::POST, uri, Some(body))?;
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

    pub async fn put_json<T: DeserializeOwned>(
        router: axum::Router,
        uri: &str,
        body: serde_json::Value,
    ) -> Result<(StatusCode, T)> {
        let request = make_request(Method::PUT, uri, Some(body))?;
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

    pub async fn delete(router: axum::Router, uri: &str) -> Result<StatusCode> {
        let request = make_request(Method::DELETE, uri, None)?;
        let response = send(router, request).await?;
        Ok(response.status())
    }
}

// ============================================================================
// Namespace Tests
// ============================================================================

mod namespaces {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    struct NamespaceResponse {
        id: String,
        name: String,
        description: Option<String>,
    }

    #[derive(Debug, Deserialize)]
    struct ListNamespacesResponse {
        namespaces: Vec<NamespaceResponse>,
        next_cursor: Option<String>,
    }

    #[tokio::test]
    async fn test_namespace_crud_lifecycle() -> Result<()> {
        let router = test_router();

        // Create namespace
        let (status, ns): (_, NamespaceResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/namespaces",
            serde_json::json!({
                "name": "analytics",
                "description": "Analytics namespace"
            }),
        )
        .await?;

        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(ns.name, "analytics");
        assert_eq!(ns.description.as_deref(), Some("Analytics namespace"));
        assert!(!ns.id.is_empty());

        // List namespaces
        let (status, list): (_, ListNamespacesResponse) =
            helpers::get_json(router.clone(), "/api/v1/namespaces").await?;
        assert_eq!(status, StatusCode::OK);
        assert!(list.namespaces.iter().any(|n| n.name == "analytics"));

        // Get namespace by name
        let (status, ns_get): (_, NamespaceResponse) =
            helpers::get_json(router.clone(), "/api/v1/namespaces/analytics").await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ns_get.id, ns.id);

        // Delete namespace
        let status = helpers::delete(router.clone(), "/api/v1/namespaces/analytics").await?;
        assert_eq!(status, StatusCode::NO_CONTENT);

        Ok(())
    }

    #[tokio::test]
    async fn test_get_nonexistent_namespace_returns_404() -> Result<()> {
        let router = test_router();

        let request = helpers::make_request(Method::GET, "/api/v1/namespaces/nonexistent", None)?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        Ok(())
    }

    #[tokio::test]
    async fn test_list_namespaces_is_bounded_and_cursor_paginated() -> Result<()> {
        let router = test_router();

        for name in ["alpha", "bravo", "charlie"] {
            let (status, _): (_, NamespaceResponse) = helpers::post_json(
                router.clone(),
                "/api/v1/namespaces",
                serde_json::json!({ "name": name }),
            )
            .await?;
            assert_eq!(status, StatusCode::CREATED);
        }

        let (status, first): (_, ListNamespacesResponse) =
            helpers::get_json(router.clone(), "/api/v1/namespaces?limit=2").await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            first
                .namespaces
                .iter()
                .map(|namespace| namespace.name.as_str())
                .collect::<Vec<_>>(),
            vec!["alpha", "bravo"]
        );
        let cursor = first.next_cursor.context("expected next page cursor")?;

        let (status, second): (_, ListNamespacesResponse) = helpers::get_json(
            router,
            &format!("/api/v1/namespaces?limit=2&cursor={cursor}"),
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            second
                .namespaces
                .iter()
                .map(|namespace| namespace.name.as_str())
                .collect::<Vec<_>>(),
            vec!["charlie"]
        );
        assert!(second.next_cursor.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_list_namespaces_rejects_invalid_pagination_inputs() -> Result<()> {
        let router = test_router();

        let (status, _): (_, NamespaceResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/namespaces",
            serde_json::json!({ "name": "analytics" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        for uri in [
            "/api/v1/namespaces?limit=0",
            "/api/v1/namespaces?limit=501",
            "/api/v1/namespaces?cursor=%2A%2A%2A",
            "/api/v1/namespaces?cursor=bnVsbA",
        ] {
            let request = helpers::make_request(Method::GET, uri, None)?;
            let response = router
                .clone()
                .oneshot(request)
                .await
                .map_err(|err| match err {})?;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }

        Ok(())
    }
}

// ============================================================================
// Table Tests
// ============================================================================

mod tables {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    struct ColumnResponse {
        name: String,
        data_type: String,
        nullable: bool,
        description: Option<String>,
    }

    #[derive(Debug, Deserialize)]
    struct TableResponse {
        id: String,
        namespace: String,
        name: String,
        description: Option<String>,
        format: String,
        columns: Vec<ColumnResponse>,
    }

    #[derive(Debug, Deserialize)]
    struct ListTablesResponse {
        tables: Vec<TableResponse>,
        next_cursor: Option<String>,
    }

    #[tokio::test]
    async fn test_table_crud_lifecycle() -> Result<()> {
        let router = test_router();

        // First create a namespace
        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/namespaces",
            serde_json::json!({
                "name": "sales",
                "description": "Sales data"
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        // Register a table
        let (status, table): (_, TableResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/namespaces/sales/tables",
            serde_json::json!({
                "name": "orders",
                "description": "Customer orders",
                "columns": [
                    {"name": "order_id", "data_type": "STRING", "nullable": false},
                    {"name": "customer_id", "data_type": "STRING", "nullable": false},
                    {"name": "total", "data_type": "DECIMAL", "nullable": true, "description": "Order total"}
                ]
            }),
        )
        .await?;

        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(table.name, "orders");
        assert_eq!(table.namespace, "sales");
        assert_eq!(table.format, "delta");
        assert_eq!(table.columns.len(), 3);
        assert!(!table.id.is_empty());

        // Verify column details
        let order_id_col = table
            .columns
            .iter()
            .find(|c| c.name == "order_id")
            .context("order_id column missing")?;
        assert!(!order_id_col.nullable);
        assert_eq!(order_id_col.data_type, "STRING");

        let total_col = table
            .columns
            .iter()
            .find(|c| c.name == "total")
            .context("total column missing")?;
        assert!(total_col.nullable);
        assert_eq!(total_col.description.as_deref(), Some("Order total"));

        // List tables in namespace
        let (status, list): (_, ListTablesResponse) =
            helpers::get_json(router.clone(), "/api/v1/namespaces/sales/tables").await?;
        assert_eq!(status, StatusCode::OK);
        assert!(list.tables.iter().any(|t| t.name == "orders"));

        // Get table by name
        let (status, table_get): (_, TableResponse) =
            helpers::get_json(router.clone(), "/api/v1/namespaces/sales/tables/orders").await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(table_get.id, table.id);

        // Update table description
        let (status, updated): (_, TableResponse) = helpers::put_json(
            router.clone(),
            "/api/v1/namespaces/sales/tables/orders",
            serde_json::json!({
                "description": "Updated: Customer order records"
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            updated.description.as_deref(),
            Some("Updated: Customer order records")
        );

        // Drop table
        let status =
            helpers::delete(router.clone(), "/api/v1/namespaces/sales/tables/orders").await?;
        assert_eq!(status, StatusCode::NO_CONTENT);

        Ok(())
    }

    #[tokio::test]
    async fn test_register_table_in_nonexistent_namespace_returns_error() -> Result<()> {
        let router = test_router();

        let request = helpers::make_request(
            Method::POST,
            "/api/v1/namespaces/nonexistent/tables",
            Some(serde_json::json!({
                "name": "test_table",
                "columns": [{"name": "id", "data_type": "STRING"}]
            })),
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;

        assert!(response.status().is_client_error() || response.status().is_server_error());
        Ok(())
    }

    #[tokio::test]
    async fn test_register_table_canonicalizes_explicit_format() -> Result<()> {
        let router = test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/namespaces",
            serde_json::json!({
                "name": "warehouse",
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, table): (_, TableResponse) = helpers::post_json(
            router,
            "/api/v1/namespaces/warehouse/tables",
            serde_json::json!({
                "name": "iceberg_orders",
                "format": "Iceberg",
                "columns": [],
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(table.format, "iceberg");
        Ok(())
    }

    #[tokio::test]
    async fn test_register_table_rejects_unknown_format() -> Result<()> {
        let router = test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/namespaces",
            serde_json::json!({
                "name": "lake",
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let request = helpers::make_request(
            Method::POST,
            "/api/v1/namespaces/lake/tables",
            Some(serde_json::json!({
                "name": "bad_format_table",
                "format": "orc",
                "columns": []
            })),
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        Ok(())
    }

    #[tokio::test]
    async fn test_list_tables_is_bounded_and_cursor_paginated() -> Result<()> {
        let router = test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/namespaces",
            serde_json::json!({ "name": "sales" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        for name in ["accounts", "bookings", "customers"] {
            let (status, _): (_, TableResponse) = helpers::post_json(
                router.clone(),
                "/api/v1/namespaces/sales/tables",
                serde_json::json!({
                    "name": name,
                    "columns": []
                }),
            )
            .await?;
            assert_eq!(status, StatusCode::CREATED);
        }

        let (status, first): (_, ListTablesResponse) =
            helpers::get_json(router.clone(), "/api/v1/namespaces/sales/tables?limit=2").await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            first
                .tables
                .iter()
                .map(|table| table.name.as_str())
                .collect::<Vec<_>>(),
            vec!["accounts", "bookings"]
        );
        let cursor = first.next_cursor.context("expected next page cursor")?;

        let (status, second): (_, ListTablesResponse) = helpers::get_json(
            router,
            &format!("/api/v1/namespaces/sales/tables?limit=2&cursor={cursor}"),
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            second
                .tables
                .iter()
                .map(|table| table.name.as_str())
                .collect::<Vec<_>>(),
            vec!["customers"]
        );
        assert!(second.next_cursor.is_none());

        Ok(())
    }
}

mod catalogs {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    struct CatalogResponse {
        name: String,
    }

    #[derive(Debug, Deserialize)]
    struct ListCatalogsResponse {
        catalogs: Vec<CatalogResponse>,
        next_cursor: Option<String>,
    }

    #[derive(Debug, Deserialize)]
    struct SchemaResponse {
        name: String,
    }

    #[derive(Debug, Deserialize)]
    struct ListSchemasResponse {
        schemas: Vec<SchemaResponse>,
        next_cursor: Option<String>,
    }

    #[derive(Debug, Deserialize)]
    struct SchemaTableResponse {
        #[allow(dead_code)]
        id: String,
        catalog: String,
        schema: String,
        name: String,
        format: String,
    }

    #[derive(Debug, Deserialize)]
    struct ListSchemaTablesResponse {
        tables: Vec<SchemaTableResponse>,
        next_cursor: Option<String>,
    }

    #[tokio::test]
    async fn test_register_table_in_schema_defaults_to_delta() -> Result<()> {
        let router = test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs",
            serde_json::json!({ "name": "analytics" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs/analytics/schemas",
            serde_json::json!({ "name": "sales" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, table): (_, SchemaTableResponse) = helpers::post_json(
            router,
            "/api/v1/catalogs/analytics/schemas/sales/tables",
            serde_json::json!({
                "name": "orders",
                "location": "warehouse/sales/orders",
                "columns": [],
            }),
        )
        .await?;

        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(table.catalog, "analytics");
        assert_eq!(table.schema, "sales");
        assert_eq!(table.name, "orders");
        assert_eq!(table.format, "delta");
        Ok(())
    }

    #[tokio::test]
    async fn test_register_table_in_schema_rejects_unknown_format() -> Result<()> {
        let router = test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs",
            serde_json::json!({ "name": "analytics" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs/analytics/schemas",
            serde_json::json!({ "name": "sales" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let request = helpers::make_request(
            Method::POST,
            "/api/v1/catalogs/analytics/schemas/sales/tables",
            Some(serde_json::json!({
                "name": "bad_orders",
                "location": "warehouse/sales/bad_orders",
                "format": "unknown",
                "columns": []
            })),
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        Ok(())
    }

    async fn seed_and_publish_governance(
        backend: &Arc<arco_core::storage::MemoryBackend>,
    ) -> Result<()> {
        use std::collections::BTreeMap;
        use std::sync::Arc;

        use arco_catalog::metastore::events::{
            ExternalLocationRecord, LifecycleState, MetastoreEvent, MetastoreMutation,
            StorageCredentialRecord, WorkspaceBindingRecord,
        };
        use arco_catalog::metastore::ledger::MetastoreLedger;
        use arco_catalog::metastore::projections::ProjectionRegistry;
        use arco_catalog::metastore::publish::publish_current_metastore_projection;
        use arco_core::{ControlPlaneScope, ScopedStorage};

        let scope = ControlPlaneScope::workspace_alias("test-tenant", "test-workspace")
            .context("control plane scope")?;
        let backend_dyn: Arc<dyn arco_core::storage::StorageBackend> = backend.clone();
        let storage = ScopedStorage::new(backend_dyn, "test-tenant", "test-workspace")
            .context("scoped storage")?;
        let events = vec![
            MetastoreEvent::new_scoped(
                &scope,
                "event_001",
                1,
                MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
                    credential_id: "cred_01".to_string(),
                    name: "lakehouse-prod".to_string(),
                    cloud: "gcs".to_string(),
                    owner: "owner".to_string(),
                    lifecycle_state: LifecycleState::Active,
                    updated_at_ms: 1_800_000_000_000,
                    properties: BTreeMap::new(),
                    secret_material_ref: None,
                    encrypted_payload: None,
                }),
            ),
            MetastoreEvent::new_scoped(
                &scope,
                "event_002",
                2,
                MetastoreMutation::ExternalLocationUpserted(ExternalLocationRecord {
                    location_id: "loc_orders".to_string(),
                    name: "orders".to_string(),
                    url: "gs://bucket/warehouse/orders/".to_string(),
                    credential_id: "cred_01".to_string(),
                    owner: "owner".to_string(),
                    lifecycle_state: LifecycleState::Active,
                    updated_at_ms: 1_800_000_000_001,
                    properties: BTreeMap::new(),
                }),
            ),
            MetastoreEvent::new_scoped(
                &scope,
                "event_003",
                3,
                MetastoreMutation::WorkspaceBindingUpserted(WorkspaceBindingRecord {
                    binding_id: "binding_orders".to_string(),
                    workspace_id: "test-workspace".to_string(),
                    object_id: "loc_orders".to_string(),
                    object_type: "EXTERNAL_LOCATION".to_string(),
                    owner: "owner".to_string(),
                    lifecycle_state: LifecycleState::Active,
                    updated_at_ms: 1_800_000_000_002,
                    properties: BTreeMap::new(),
                }),
            ),
        ];
        let ledger = MetastoreLedger::new(storage.clone()).context("metastore ledger")?;
        for event in events {
            ledger
                .append_event(&event)
                .await
                .map_err(|err| anyhow::anyhow!("append governance event: {err}"))?;
        }
        arco_test_utils::seed_metastore_admin(&storage, ADMIN_PRINCIPAL).await;
        publish_current_metastore_projection(&storage, &ProjectionRegistry::default())
            .await
            .map_err(|err| anyhow::anyhow!("publish governance projection: {err}"))?;
        Ok(())
    }

    /// #358 sibling-route closure: `register_table_in_schema` validates a
    /// client-supplied location against published storage governance —
    /// foreign locations are a typed 400 while governed locations register.
    #[tokio::test]
    async fn test_register_table_in_schema_enforces_governed_locations() -> Result<()> {
        use std::sync::Arc;

        use arco_core::storage::MemoryBackend;

        let backend = Arc::new(MemoryBackend::new());
        // This also seeds the administrator, who creates the catalog below.
        seed_and_publish_governance(&backend).await?;
        let router = ServerBuilder::new()
            .debug(true)
            .storage_backend(backend.clone())
            .build()
            .test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs",
            serde_json::json!({ "name": "analytics" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs/analytics/schemas",
            serde_json::json!({ "name": "sales" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let foreign = helpers::make_request(
            Method::POST,
            "/api/v1/catalogs/analytics/schemas/sales/tables",
            Some(serde_json::json!({
                "name": "exfil",
                "location": "gs://attacker-bucket/warehouse/exfil",
                "columns": []
            })),
        )?;
        let foreign_resp = router
            .clone()
            .oneshot(foreign)
            .await
            .map_err(|err| match err {})?;
        assert_eq!(
            foreign_resp.status(),
            StatusCode::BAD_REQUEST,
            "a foreign location must be denied under governance"
        );

        let (status, table): (_, SchemaTableResponse) = helpers::post_json(
            router,
            "/api/v1/catalogs/analytics/schemas/sales/tables",
            serde_json::json!({
                "name": "orders",
                "location": "gs://bucket/warehouse/orders/events",
                "columns": []
            }),
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "a governed location must register"
        );
        assert_eq!(table.name, "orders");
        Ok(())
    }

    /// #358: without a governance projection for the scope, client-supplied
    /// locations preserve current behavior unchanged.
    #[tokio::test]
    async fn test_register_table_in_schema_ungoverned_scope_preserves_location_behavior()
    -> Result<()> {
        let router = test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs",
            serde_json::json!({ "name": "analytics" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs/analytics/schemas",
            serde_json::json!({ "name": "sales" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, table): (_, SchemaTableResponse) = helpers::post_json(
            router,
            "/api/v1/catalogs/analytics/schemas/sales/tables",
            serde_json::json!({
                "name": "events",
                "location": "gs://any-bucket/warehouse/events",
                "columns": []
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(table.name, "events");
        Ok(())
    }

    #[tokio::test]
    async fn test_register_delta_table_in_schema_rejects_invalid_location() -> Result<()> {
        let router = test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs",
            serde_json::json!({ "name": "analytics" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs/analytics/schemas",
            serde_json::json!({ "name": "sales" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let empty_location = helpers::make_request(
            Method::POST,
            "/api/v1/catalogs/analytics/schemas/sales/tables",
            Some(serde_json::json!({
                "name": "orders_empty_location",
                "location": "   ",
                "format": "delta",
                "columns": []
            })),
        )?;
        let empty_location_resp = router
            .clone()
            .oneshot(empty_location)
            .await
            .map_err(|err| match err {})?;
        assert_eq!(empty_location_resp.status(), StatusCode::BAD_REQUEST);

        let traversal_location = helpers::make_request(
            Method::POST,
            "/api/v1/catalogs/analytics/schemas/sales/tables",
            Some(serde_json::json!({
                "name": "orders_traversal_location",
                "location": "../escape",
                "format": "delta",
                "columns": []
            })),
        )?;
        let traversal_location_resp = router
            .oneshot(traversal_location)
            .await
            .map_err(|err| match err {})?;
        assert_eq!(traversal_location_resp.status(), StatusCode::BAD_REQUEST);

        Ok(())
    }

    #[tokio::test]
    async fn test_list_catalogs_is_bounded_and_cursor_paginated() -> Result<()> {
        let router = test_router();

        for name in ["analytics", "finance", "marketing"] {
            let (status, _): (_, serde_json::Value) = helpers::post_json(
                router.clone(),
                "/api/v1/catalogs",
                serde_json::json!({ "name": name }),
            )
            .await?;
            assert_eq!(status, StatusCode::CREATED);
        }

        let (status, first): (_, ListCatalogsResponse) =
            helpers::get_json(router.clone(), "/api/v1/catalogs?limit=2").await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            first
                .catalogs
                .iter()
                .map(|catalog| catalog.name.as_str())
                .collect::<Vec<_>>(),
            vec!["analytics", "finance"]
        );
        let cursor = first.next_cursor.context("expected next page cursor")?;

        let (status, second): (_, ListCatalogsResponse) =
            helpers::get_json(router, &format!("/api/v1/catalogs?limit=2&cursor={cursor}")).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            second
                .catalogs
                .iter()
                .map(|catalog| catalog.name.as_str())
                .collect::<Vec<_>>(),
            vec!["marketing"]
        );
        assert!(second.next_cursor.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_list_catalog_children_are_bounded_and_cursor_paginated() -> Result<()> {
        let router = test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs",
            serde_json::json!({ "name": "analytics" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        for schema in ["core", "finance", "sales"] {
            let (status, _): (_, serde_json::Value) = helpers::post_json(
                router.clone(),
                "/api/v1/catalogs/analytics/schemas",
                serde_json::json!({ "name": schema }),
            )
            .await?;
            assert_eq!(status, StatusCode::CREATED);
        }

        let (status, schemas): (_, ListSchemasResponse) =
            helpers::get_json(router.clone(), "/api/v1/catalogs/analytics/schemas?limit=2").await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            schemas
                .schemas
                .iter()
                .map(|schema| schema.name.as_str())
                .collect::<Vec<_>>(),
            vec!["core", "finance"]
        );
        let schema_cursor = schemas.next_cursor.context("expected schema cursor")?;
        let (status, schemas): (_, ListSchemasResponse) = helpers::get_json(
            router.clone(),
            &format!("/api/v1/catalogs/analytics/schemas?limit=2&cursor={schema_cursor}"),
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            schemas
                .schemas
                .iter()
                .map(|schema| schema.name.as_str())
                .collect::<Vec<_>>(),
            vec!["sales"]
        );
        assert!(schemas.next_cursor.is_none());

        for name in ["accounts", "bookings", "customers"] {
            let (status, _): (_, SchemaTableResponse) = helpers::post_json(
                router.clone(),
                "/api/v1/catalogs/analytics/schemas/sales/tables",
                serde_json::json!({
                    "name": name,
                    "location": format!("warehouse/sales/{name}"),
                    "columns": [],
                }),
            )
            .await?;
            assert_eq!(status, StatusCode::CREATED);
        }

        let (status, tables): (_, ListSchemaTablesResponse) = helpers::get_json(
            router.clone(),
            "/api/v1/catalogs/analytics/schemas/sales/tables?limit=2",
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            tables
                .tables
                .iter()
                .map(|table| table.name.as_str())
                .collect::<Vec<_>>(),
            vec!["accounts", "bookings"]
        );
        let table_cursor = tables.next_cursor.context("expected table cursor")?;
        let (status, tables): (_, ListSchemaTablesResponse) = helpers::get_json(
            router,
            &format!(
                "/api/v1/catalogs/analytics/schemas/sales/tables?limit=2&cursor={table_cursor}"
            ),
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            tables
                .tables
                .iter()
                .map(|table| table.name.as_str())
                .collect::<Vec<_>>(),
            vec!["customers"]
        );
        assert!(tables.next_cursor.is_none());

        Ok(())
    }
}

mod delta {
    use super::*;
    use serde::Deserialize;
    use std::sync::Arc;
    use uuid::Uuid;

    #[derive(Debug, Deserialize)]
    struct SchemaTableResponse {
        id: String,
        format: String,
    }

    #[derive(Debug, Deserialize)]
    struct NamespaceTableResponse {
        id: String,
        format: String,
    }

    #[derive(Debug, Deserialize)]
    struct StageCommitResponse {
        staged_path: String,
        staged_version: String,
    }

    #[derive(Debug, Deserialize, PartialEq, Eq)]
    struct CommitResponse {
        version: i64,
        delta_log_path: String,
    }

    #[tokio::test]
    async fn test_delta_stage_rejects_missing_table() -> Result<()> {
        let router = test_router();

        let request = helpers::make_request(
            Method::POST,
            &format!("/api/v1/delta/tables/{}/commits/stage", Uuid::now_v7()),
            Some(serde_json::json!({
                "payload": "{\"commitInfo\":{\"timestamp\":1}}\\n"
            })),
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        Ok(())
    }

    #[tokio::test]
    async fn control_v1_root_rejects_managed_delta_staging_before_storage_write() -> Result<()> {
        let request = helpers::make_request(
            Method::POST,
            &format!("/api/v1/delta/tables/{}/commits/stage", Uuid::now_v7()),
            Some(serde_json::json!({
                "payload": "{\"commitInfo\":{\"timestamp\":1}}\n"
            })),
        )?;
        let response = test_router_control_v1()
            .oneshot(request)
            .await
            .map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get("Retry-After").unwrap(), "5");
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024).await?;
        let payload: serde_json::Value = serde_json::from_slice(&body)?;
        assert_eq!(payload["code"], "CATALOG_AUTHORITY_TABLE_COMMIT_DISABLED");
        assert!(payload.get("stateToken").is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_delta_stage_rejects_non_delta_table() -> Result<()> {
        let router = test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs",
            serde_json::json!({ "name": "analytics" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs/analytics/schemas",
            serde_json::json!({ "name": "sales" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, table): (_, SchemaTableResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs/analytics/schemas/sales/tables",
            serde_json::json!({
                "name": "orders_iceberg",
                "location": "warehouse/sales/orders_iceberg",
                "format": "iceberg",
                "columns": [],
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(table.format, "iceberg");

        let request = helpers::make_request(
            Method::POST,
            &format!("/api/v1/delta/tables/{}/commits/stage", table.id),
            Some(serde_json::json!({
                "payload": "{\"commitInfo\":{\"timestamp\":2}}\\n"
            })),
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        Ok(())
    }

    #[tokio::test]
    async fn test_delta_commit_rejects_missing_table() -> Result<()> {
        let router = test_router();
        let table_id = Uuid::now_v7();
        let idempotency_key = Uuid::now_v7().to_string();

        let request = helpers::make_request_with_headers(
            Method::POST,
            &format!("/api/v1/delta/tables/{table_id}/commits"),
            Some(serde_json::json!({
                "read_version": -1,
                "staged_path": format!("delta/staging/{table_id}/missing.json"),
                "staged_version": "missing-version"
            })),
            &[("Idempotency-Key", &idempotency_key)],
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        Ok(())
    }

    #[tokio::test]
    async fn test_delta_commit_rejects_non_delta_table() -> Result<()> {
        let router = test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs",
            serde_json::json!({ "name": "analytics" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs/analytics/schemas",
            serde_json::json!({ "name": "sales" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, table): (_, SchemaTableResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/catalogs/analytics/schemas/sales/tables",
            serde_json::json!({
                "name": "orders_iceberg_commit",
                "location": "warehouse/sales/orders_iceberg_commit",
                "format": "iceberg",
                "columns": [],
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let idempotency_key = Uuid::now_v7().to_string();
        let request = helpers::make_request_with_headers(
            Method::POST,
            &format!("/api/v1/delta/tables/{}/commits", table.id),
            Some(serde_json::json!({
                "read_version": -1,
                "staged_path": format!("delta/staging/{}/missing.json", table.id),
                "staged_version": "missing-version"
            })),
            &[("Idempotency-Key", &idempotency_key)],
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        Ok(())
    }

    #[tokio::test]
    async fn test_delta_commit_replay_succeeds_after_table_drop() -> Result<()> {
        const WRITER: &str = "delta-writer";
        let backend: Arc<dyn arco_core::storage::StorageBackend> =
            Arc::new(arco_core::storage::MemoryBackend::new());
        let storage =
            arco_core::ScopedStorage::new(Arc::clone(&backend), "test-tenant", "test-workspace")?;
        arco_test_utils::seed_metastore_admin(&storage, ADMIN_PRINCIPAL).await;
        let router = ServerBuilder::new()
            .debug(true)
            .storage_backend(backend)
            .build()
            .test_router();

        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/namespaces",
            serde_json::json!({ "name": "sales" }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, table): (_, NamespaceTableResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/namespaces/sales/tables",
            serde_json::json!({
                "name": "orders_delta_replay",
                "columns": [],
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(table.format, "delta");
        arco_test_utils::seed_table_owner(&storage, &table.id, WRITER).await;
        arco_test_utils::seed_schema_usage(&storage, "default", "sales", WRITER).await;

        let commit_path = format!("/api/v1/delta/tables/{}/commits", table.id);
        let (status, staged): (_, StageCommitResponse) = helpers::post_json_with_headers(
            router.clone(),
            &format!("{commit_path}/stage"),
            serde_json::json!({
                "payload": "{\"commitInfo\":{\"timestamp\":42}}\\n"
            }),
            &[("X-User-Id", WRITER)],
        )
        .await?;
        assert_eq!(status, StatusCode::OK);

        let idempotency_key = Uuid::now_v7().to_string();
        let writer_headers = [
            ("X-User-Id", WRITER),
            ("Idempotency-Key", idempotency_key.as_str()),
        ];
        let commit_body = serde_json::json!({
            "read_version": -1,
            "staged_path": staged.staged_path,
            "staged_version": staged.staged_version
        });

        let (status, committed): (_, CommitResponse) = helpers::post_json_with_headers(
            router.clone(),
            &commit_path,
            commit_body.clone(),
            &writer_headers,
        )
        .await?;
        assert_eq!(status, StatusCode::OK);

        let status = helpers::delete(
            router.clone(),
            "/api/v1/namespaces/sales/tables/orders_delta_replay",
        )
        .await?;
        assert_eq!(status, StatusCode::NO_CONTENT);

        let (status, replayed): (_, CommitResponse) = helpers::post_json_with_headers(
            router.clone(),
            &commit_path,
            commit_body.clone(),
            &writer_headers,
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(replayed, committed);

        let (status, _): (_, serde_json::Value) = helpers::post_json_with_headers(
            router,
            &commit_path,
            commit_body,
            &[
                ("X-User-Id", "stranger"),
                ("Idempotency-Key", &idempotency_key),
            ],
        )
        .await?;
        assert_eq!(status, StatusCode::FORBIDDEN);

        Ok(())
    }
}

// ============================================================================
// Lineage Tests
// ============================================================================

mod lineage {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    struct EdgeResponse {
        target_id: String,
        edge_type: String,
    }

    #[derive(Debug, Deserialize)]
    struct AddEdgesResponse {
        added: usize,
    }

    #[derive(Debug, Deserialize)]
    struct LineageResponse {
        table_id: String,
        upstream: Vec<EdgeResponse>,
        downstream: Vec<EdgeResponse>,
    }

    #[tokio::test]
    async fn test_lineage_edge_lifecycle() -> Result<()> {
        let router = test_router();

        // Add lineage edges
        let (status, result): (_, AddEdgesResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/lineage/edges",
            serde_json::json!({
                "edges": [
                    {
                        "source_id": "table-source-1",
                        "target_id": "table-target-1",
                        "edge_type": "derives_from",
                        "run_id": "run-123"
                    },
                    {
                        "source_id": "table-source-2",
                        "target_id": "table-target-1",
                        "edge_type": "transforms"
                    }
                ]
            }),
        )
        .await?;

        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(result.added, 2);

        // Get lineage for target table (should show upstream)
        let (status, lineage): (_, LineageResponse) =
            helpers::get_json(router.clone(), "/api/v1/lineage/table-target-1").await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(lineage.table_id, "table-target-1");
        assert_eq!(lineage.upstream.len(), 2);

        // Get lineage for source table (should show downstream)
        let (status, lineage): (_, LineageResponse) =
            helpers::get_json(router.clone(), "/api/v1/lineage/table-source-1").await?;
        assert_eq!(status, StatusCode::OK);
        let first = lineage
            .downstream
            .first()
            .context("expected at least one downstream edge")?;
        assert_eq!(first.target_id, "table-target-1");

        Ok(())
    }

    #[tokio::test]
    async fn test_lineage_edge_with_default_type() -> Result<()> {
        let router = test_router();

        // Add edge without specifying type (should default to "derives_from")
        let (status, _result): (_, AddEdgesResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/lineage/edges",
            serde_json::json!({
                "edges": [
                    {
                        "source_id": "src",
                        "target_id": "tgt"
                    }
                ]
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (_status, lineage): (_, LineageResponse) =
            helpers::get_json(router.clone(), "/api/v1/lineage/tgt").await?;
        let first = lineage
            .upstream
            .first()
            .context("expected at least one upstream edge")?;
        assert_eq!(first.edge_type, "derives_from");
        Ok(())
    }

    #[tokio::test]
    async fn test_lineage_duplicate_posts_converge_on_one_edge() -> Result<()> {
        let router = test_router();
        let body = serde_json::json!({
            "edges": [
                {
                    "source_id": "dup-src",
                    "target_id": "dup-tgt",
                    "edge_type": "derives_from",
                    "run_id": "run-dup"
                }
            ]
        });

        for _ in 0..2 {
            let (status, result): (_, AddEdgesResponse) =
                helpers::post_json(router.clone(), "/api/v1/lineage/edges", body.clone()).await?;
            assert_eq!(status, StatusCode::CREATED);
            assert_eq!(result.added, 1);
        }

        // The fold dedupes by the content-derived id: exactly one edge.
        let (status, lineage): (_, LineageResponse) =
            helpers::get_json(router.clone(), "/api/v1/lineage/dup-tgt").await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(lineage.upstream.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_lineage_within_request_duplicates_dedupe() -> Result<()> {
        let router = test_router();
        let edge = serde_json::json!({
            "source_id": "batch-src",
            "target_id": "batch-tgt",
            "edge_type": "copies"
        });
        let (status, result): (_, AddEdgesResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/lineage/edges",
            serde_json::json!({
                "edges": [
                    edge,
                    edge,
                    {
                        "source_id": "batch-src-2",
                        "target_id": "batch-tgt",
                        "edge_type": "copies"
                    }
                ]
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(result.added, 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_lineage_distinct_run_ids_produce_distinct_edges() -> Result<()> {
        let router = test_router();
        for run_id in ["run-a", "run-b"] {
            let (status, result): (_, AddEdgesResponse) = helpers::post_json(
                router.clone(),
                "/api/v1/lineage/edges",
                serde_json::json!({
                    "edges": [
                        {
                            "source_id": "runs-src",
                            "target_id": "runs-tgt",
                            "edge_type": "derives_from",
                            "run_id": run_id
                        }
                    ]
                }),
            )
            .await?;
            assert_eq!(status, StatusCode::CREATED);
            assert_eq!(result.added, 1);
        }

        let (_status, lineage): (_, LineageResponse) =
            helpers::get_json(router.clone(), "/api/v1/lineage/runs-tgt").await?;
        assert_eq!(lineage.upstream.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_lineage_rejects_invalid_edges() -> Result<()> {
        let router = test_router();

        let oversized_type = "x".repeat(65);
        let invalid_bodies = [
            // Empty batch.
            serde_json::json!({ "edges": [] }),
            // Empty source_id.
            serde_json::json!({
                "edges": [{ "source_id": "", "target_id": "t", "edge_type": "derives_from" }]
            }),
            // Whitespace-only target_id.
            serde_json::json!({
                "edges": [{ "source_id": "s", "target_id": "   ", "edge_type": "derives_from" }]
            }),
            // Oversized edge_type.
            serde_json::json!({
                "edges": [{ "source_id": "s", "target_id": "t", "edge_type": oversized_type }]
            }),
            // Blank run_id.
            serde_json::json!({
                "edges": [{
                    "source_id": "s",
                    "target_id": "t",
                    "edge_type": "derives_from",
                    "run_id": ""
                }]
            }),
            // NUL in target_id: the separator-injection shape that would have
            // collided with a NUL in source_id under a separator-only edge-id
            // encoding.
            serde_json::json!({
                "edges": [{ "source_id": "a", "target_id": "b\u{0000}c", "edge_type": "derives_from" }]
            }),
            // NUL in source_id: the other half of that pair.
            serde_json::json!({
                "edges": [{ "source_id": "a\u{0000}b", "target_id": "c", "edge_type": "derives_from" }]
            }),
            // Control character in edge_type.
            serde_json::json!({
                "edges": [{ "source_id": "s", "target_id": "t", "edge_type": "derives\u{0001}from" }]
            }),
            // Control character in run_id.
            serde_json::json!({
                "edges": [{
                    "source_id": "s",
                    "target_id": "t",
                    "edge_type": "derives_from",
                    "run_id": "run\u{0000}1"
                }]
            }),
        ];

        for body in invalid_bodies {
            let request = helpers::make_request(Method::POST, "/api/v1/lineage/edges", Some(body))?;
            let response = router
                .clone()
                .oneshot(request)
                .await
                .map_err(|err| match err {})?;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }

        // Batch above the cap.
        let too_many: Vec<serde_json::Value> = (0..1001)
            .map(|i| {
                serde_json::json!({
                    "source_id": format!("cap-src-{i}"),
                    "target_id": "cap-tgt",
                    "edge_type": "derives_from"
                })
            })
            .collect();
        let request = helpers::make_request(
            Method::POST,
            "/api/v1/lineage/edges",
            Some(serde_json::json!({ "edges": too_many })),
        )?;
        let response = router
            .clone()
            .oneshot(request)
            .await
            .map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        Ok(())
    }
}

// ============================================================================
// Browser URL Minting Tests
// ============================================================================

mod browser {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    struct MintUrlsResponse {
        ttl_seconds: u64,
    }

    #[tokio::test]
    async fn test_mint_urls_rejects_path_traversal() -> Result<()> {
        let router = test_router();

        let request = helpers::make_request(
            Method::POST,
            "/api/v1/browser/urls",
            Some(serde_json::json!({
                "domain": "catalog",
                "paths": ["../../../etc/passwd"]
            })),
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        Ok(())
    }

    #[tokio::test]
    async fn test_mint_urls_rejects_unknown_domain() -> Result<()> {
        let router = test_router();

        let request = helpers::make_request(
            Method::POST,
            "/api/v1/browser/urls",
            Some(serde_json::json!({
                "domain": "unknown_domain",
                "paths": ["some/path"]
            })),
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        Ok(())
    }

    #[tokio::test]
    async fn test_mint_urls_ttl_bounded() -> Result<()> {
        let router = test_router();

        // Ensure manifests exist for get_mintable_paths().
        let (status, _): (_, serde_json::Value) = helpers::post_json(
            router.clone(),
            "/api/v1/namespaces",
            serde_json::json!({"name": "init"}),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let (status, result): (_, MintUrlsResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/browser/urls",
            serde_json::json!({
                "domain": "catalog",
                "paths": [],
                "ttl_seconds": 999_999
            }),
        )
        .await?;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(result.ttl_seconds, 3600);
        Ok(())
    }
}

// ============================================================================
// Manifest Tests
// ============================================================================

mod manifests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct DeployManifestResponse {
        manifest_id: String,
        workspace_id: String,
        code_version_id: String,
        fingerprint: String,
        asset_count: u32,
        #[allow(dead_code)]
        deployed_at: String,
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct ManifestListItem {
        manifest_id: String,
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct ListManifestsResponse {
        manifests: Vec<ManifestListItem>,
    }

    #[tokio::test]
    async fn test_manifest_deploy_get_list_idempotent() -> Result<()> {
        let backend = Arc::new(arco_core::MemoryBackend::new());
        flow_workspace::provision(backend.clone());
        let router = ServerBuilder::new()
            .debug(true)
            .storage_backend(backend)
            .build()
            .test_router();

        let request = serde_json::json!({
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

        let (status, deploy): (_, DeployManifestResponse) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/workspaces/test-workspace/manifests",
            request.clone(),
            &[("Idempotency-Key", "idem-001")],
        )
        .await?;

        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(deploy.workspace_id, "test-workspace");
        assert_eq!(deploy.code_version_id, "abc123");
        assert_eq!(deploy.asset_count, 1);
        assert!(!deploy.fingerprint.is_empty());

        let (status, deploy_repeat): (_, DeployManifestResponse) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/workspaces/test-workspace/manifests",
            request,
            &[("Idempotency-Key", "idem-001")],
        )
        .await?;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(deploy_repeat.manifest_id, deploy.manifest_id);

        let get_path = format!(
            "/api/v1/workspaces/test-workspace/manifests/{}",
            deploy.manifest_id
        );
        let (status, stored): (_, serde_json::Value) =
            helpers::get_json(router.clone(), &get_path).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(stored["manifestId"], deploy.manifest_id);

        let (status, list): (_, ListManifestsResponse) = helpers::get_json(
            router.clone(),
            "/api/v1/workspaces/test-workspace/manifests",
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert!(
            list.manifests
                .iter()
                .any(|item| item.manifest_id == deploy.manifest_id)
        );

        let (status, _): (_, serde_json::Value) = helpers::get_json(
            router,
            "/api/v1/workspaces/test-workspace/manifests/does-not-exist",
        )
        .await?;
        assert_eq!(status, StatusCode::NOT_FOUND);

        Ok(())
    }

    #[tokio::test]
    async fn manifest_deploy_reports_a_missing_manifest_pointer_as_conflict() -> Result<()> {
        const POINTER: &str = "state/orchestration/manifest.pointer.json";
        const SNAPSHOT: &str = "state/orchestration/manifests/00000000000000000001.json";

        // The pointer is lost before anything was published, or after the first
        // deploy published a snapshot through it.
        for published in [false, true] {
            let backend = Arc::new(arco_core::MemoryBackend::new());
            flow_workspace::provision(backend.clone());
            let storage =
                arco_core::ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
            let router = ServerBuilder::new()
                .debug(true)
                .storage_backend(backend)
                .build()
                .test_router();

            let request = serde_json::json!({
                "manifestVersion": "1.0",
                "codeVersionId": "abc123",
                "assets": [{
                    "key": {"namespace": "analytics", "name": "users"},
                    "id": "01HQXYZ123"
                }],
                "schedules": [{
                    "id": "daily-users",
                    "cron": "0 0 * * *",
                    "assets": ["analytics/users"],
                    "timezone": "UTC"
                }]
            });
            let path = "/api/v1/workspaces/test-workspace/manifests";
            let mut unscheduled = request.clone();
            unscheduled["schedules"] = serde_json::json!([]);
            let mut snapshots: Vec<&str> = Vec::new();
            if published {
                let (status, _): (_, serde_json::Value) =
                    helpers::post_json(router.clone(), path, unscheduled.clone()).await?;
                assert_eq!(status, StatusCode::CREATED);
                snapshots.push(SNAPSHOT);
            }
            assert_eq!(arco_flow::orchestration_manifest_pointer_path(), POINTER);
            storage.delete(POINTER).await?;
            let before = scoped_versions(&storage).await?;
            let (status, body): (_, serde_json::Value) = helpers::post_json_with_headers(
                router.clone(),
                path,
                request,
                &[("Idempotency-Key", "scheduled")],
            )
            .await?;
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(body["code"], "CONFLICT");
            assert_eq!(
                body["message"],
                format!(
                    "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: {snapshots:?})"
                )
            );
            assert_eq!(scoped_versions(&storage).await?, before);

            // A deploy without schedules needs no orchestration state. It still
            // must not start a new chain in place of the lost pointer.
            let (status, _): (_, serde_json::Value) =
                helpers::post_json(router, path, unscheduled).await?;
            assert_eq!(status, StatusCode::CREATED);
            let state = |versions: std::collections::BTreeMap<String, String>| {
                versions
                    .into_iter()
                    .filter(|(path, _)| path.starts_with("state/"))
                    .collect::<Vec<_>>()
            };
            assert_eq!(state(scoped_versions(&storage).await?), state(before));
            assert!(storage.head_raw(POINTER).await?.is_none());
        }
        Ok(())
    }
}

// ============================================================================
// Orchestration Tests
// ============================================================================

mod orchestration {
    use super::*;
    use serde::Deserialize;
    use std::sync::Arc;

    use chrono::Utc;

    use arco_core::ScopedStorage;
    use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition, WriteResult};
    use arco_flow::orchestration::LedgerWriter;
    use arco_flow::orchestration::compactor::MicroCompactor;
    use arco_flow::orchestration::controllers::ReadyDispatchController;
    use arco_flow::orchestration::controllers::{
        PollSensorResult, PubSubMessage, SensorEvaluationError, SensorEvaluator,
    };
    use arco_flow::orchestration::events::{
        OrchestrationEvent, OrchestrationEventData, RunRequest,
    };

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct TriggerRunResponse {
        run_id: String,
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct RunResponse {
        run_id: String,
        tasks: Vec<TaskSummary>,
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct TaskSummary {
        task_key: String,
        attempt: u32,
        state: String,
        delta_table: Option<String>,
        delta_version: Option<i64>,
        delta_partition: Option<String>,
        execution_lineage_ref: Option<String>,
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct TaskCallbackResponse {
        acknowledged: bool,
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct ManualSensorEvaluateResponse {
        eval_id: String,
        message_id: String,
        status: String,
        message: Option<String>,
        #[serde(default)]
        run_requests: Vec<RunRequestResponse>,
        events_written: u32,
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    #[allow(dead_code)]
    struct RunRequestResponse {
        run_key: String,
        request_fingerprint: String,
        asset_selection: Vec<String>,
        partition_selection: Option<Vec<String>>,
    }

    #[derive(Debug)]
    struct ManualSensorEvaluator;

    impl SensorEvaluator for ManualSensorEvaluator {
        fn evaluate_push(
            &self,
            _sensor_id: &str,
            _message: &PubSubMessage,
        ) -> Result<Vec<RunRequest>, SensorEvaluationError> {
            Ok(vec![RunRequest {
                run_key: "sensor:manual:run_01".to_string(),
                request_fingerprint: "fp_manual".to_string(),
                asset_selection: vec!["analytics.summary".to_string()],
                partition_selection: None,
                code_version: None,
            }])
        }

        fn evaluate_poll(
            &self,
            _sensor_id: &str,
            _cursor_before: Option<&str>,
        ) -> Result<PollSensorResult, SensorEvaluationError> {
            Ok(PollSensorResult {
                cursor_after: None,
                run_requests: Vec::new(),
            })
        }
    }

    #[tokio::test]
    async fn fresh_push_submission_with_missing_pointer_does_not_stage_effects() -> Result<()> {
        use arco_flow::orchestration_manifest_pointer_path;
        use serde_json::{Value, json};

        const MANIFESTS: &str = "/api/v1/workspaces/test-workspace/manifests";
        const RUNS: &str = "/api/v1/workspaces/test-workspace/runs";
        for selected in [false, true] {
            let backend = Arc::new(MemoryBackend::new());
            flow_workspace::provision(backend.clone());
            let storage = ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
            let router = ServerBuilder::new()
                .debug(true)
                .storage_backend(backend)
                .build()
                .test_router();
            let (status, body): (_, Value) = helpers::post_json(
                router.clone(),
                MANIFESTS,
                json!({
                    "manifestVersion": "1.0", "codeVersionId": "code-1",
                    "assets": [{"key": {"namespace": "analytics", "name": "users"}, "id": "01HQXYZ123"}]
                }),
            )
            .await?;
            assert_eq!(status, StatusCode::CREATED, "{body}");

            if selected {
                let request = json!({"selection": ["analytics.users"], "runKey": "retry"});
                let (status, created): (_, Value) =
                    helpers::post_json(router.clone(), RUNS, request.clone()).await?;
                assert_eq!(status, StatusCode::CREATED, "{created}");
                let (status, replay): (_, Value) =
                    helpers::post_json(router.clone(), RUNS, request).await?;
                assert_eq!(status, StatusCode::OK, "{replay}");
                assert_eq!(created["runId"], replay["runId"]);
            }

            storage
                .delete(orchestration_manifest_pointer_path())
                .await?;
            let refusal = MicroCompactor::new(storage.clone())
                .load_state()
                .await
                .err()
                .context("expected the missing-pointer refusal")?
                .to_string();
            let before = scoped_versions(&storage).await?;
            for key in [None, Some("fresh")] {
                let mut request = json!({"selection": ["analytics.users"]});
                if let Some(key) = key {
                    request["runKey"] = json!(key);
                }
                let (status, body): (_, Value) =
                    helpers::post_json(router.clone(), RUNS, request).await?;
                assert_eq!(status, StatusCode::CONFLICT, "{body}");
                assert_eq!(body["code"], "CONFLICT");
                assert_eq!(body["message"], refusal);
            }
            assert_eq!(scoped_versions(&storage).await?, before);
        }
        Ok(())
    }

    #[tokio::test]
    async fn push_submission_refuses_pointer_loss_after_capability_establishment() -> Result<()> {
        use arco_core::{OrchestrationCompactRequest, OrchestrationCompactionResponse};
        use arco_flow::orchestration::compactor::CompactionVisibility;
        use arco_flow::orchestration::fold_capabilities::{
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1, manifest_supports,
        };
        use arco_flow::orchestration::run_key::get_reservation;
        use arco_flow::orchestration_manifest_pointer_path;
        use axum::Json;
        use axum::routing::post;
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicBool, Ordering};

        let backend = Arc::new(MemoryBackend::new());
        flow_workspace::provision(backend.clone());
        let storage = ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
        let remote_storage = storage.clone();
        let deploying = Arc::new(AtomicBool::new(true));
        let remote_deploying = Arc::clone(&deploying);
        let app = axum::Router::new().route(
            "/compact",
            post(move |Json(request): Json<OrchestrationCompactRequest>| {
                let storage = remote_storage.clone();
                let deploying = Arc::clone(&remote_deploying);
                async move {
                    assert!(
                        request.event_paths.is_empty(),
                        "expected a fence or the capability barrier"
                    );
                    // The deploy's fence comes first and asks for no capability.
                    let deploy_fence = deploying.swap(false, Ordering::SeqCst);
                    if deploy_fence {
                        assert!(request.required_fold_capabilities.is_empty());
                    } else {
                        assert_eq!(
                            request.required_fold_capabilities,
                            [DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1],
                        );
                    }
                    let result = MicroCompactor::new(storage.clone())
                        .require_fold_capabilities_fenced(
                            &request.required_fold_capabilities.into_iter().collect(),
                            request.fencing_token,
                            &request.lock_path,
                        )
                        .await
                        .expect("publish under the API fence");
                    assert_eq!(result.visibility_status, CompactionVisibility::Visible);
                    if !deploy_fence {
                        storage
                            .delete(orchestration_manifest_pointer_path())
                            .await
                            .expect("lose pointer before the API capability readback");
                    }
                    Json(OrchestrationCompactionResponse {
                        events_processed: result.events_processed,
                        delta_id: result.delta_id,
                        manifest_id: result.manifest_id,
                        manifest_revision: result.manifest_revision,
                        pointer_version: result.pointer_version,
                        visibility_status: result.visibility_status.into(),
                        repair_pending: result.repair_pending,
                        published: true,
                    })
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let config = Config {
            debug: true,
            orchestration_compactor_url: Some(format!("http://{}", listener.local_addr()?).into()),
            ..Config::default()
        };
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let router = Server::with_storage_backend(config, backend).test_router();
        let (status, body): (_, Value) = helpers::post_json(
            router.clone(),
            "/api/v1/workspaces/test-workspace/manifests",
            json!({
                "manifestVersion": "1.0", "codeVersionId": "code-1",
                "assets": [{"key": {"namespace": "analytics", "name": "users"}, "id": "01HQXYZ123"}],
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        assert!(
            !deploying.load(Ordering::SeqCst),
            "a deploy without schedules must fence through the remote compactor"
        );
        // The deploy published through the pointer without enabling the
        // capability, so the run still has to establish it.
        let deployed = MicroCompactor::new(storage.clone())
            .visible_manifest()
            .await?
            .context("the deploy publishes the first snapshot")?;
        assert!(!manifest_supports(
            &deployed,
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
        ));

        let reply = helpers::post_json::<Value>(
            router,
            "/api/v1/workspaces/test-workspace/runs",
            json!({"selection": ["analytics.users"], "runKey": "fresh"}),
        )
        .await;
        server.abort();
        let (status, body) = reply?;
        assert!(
            !storage
                .list("state/orchestration/manifests/")
                .await?
                .is_empty()
        );
        assert!(storage.list("accepted_plans/").await?.is_empty());
        assert!(get_reservation(&storage, "fresh").await?.is_none());
        assert!(storage.list("ledger/orchestration/").await?.is_empty());
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "CONFLICT");
        assert!(
            storage
                .head_raw(orchestration_manifest_pointer_path())
                .await?
                .is_none(),
            "a lost pointer must not be recreated"
        );
        let refusal = MicroCompactor::new(storage)
            .visible_manifest()
            .await
            .unwrap_err();
        assert_eq!(body["message"], refusal.to_string());
        Ok(())
    }

    #[tokio::test]
    async fn manual_computation_only_completion_and_default_output_requirement() -> Result<()> {
        for publishes_output in [false, true] {
            let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
            flow_workspace::provision(backend.clone());
            let router = ServerBuilder::new()
                .debug(true)
                .storage_backend(backend.clone())
                .build()
                .test_router();
            let mut manifest = serde_json::json!({
                "manifestVersion": "1.0", "codeVersionId": "abc123",
                "assets": [{"key": {"namespace": "analytics", "name": "users"}, "id": "asset1"}]
            });
            if !publishes_output {
                manifest["assets"][0]["publishesOutput"] = serde_json::json!(false);
            }
            let (status, _): (_, serde_json::Value) = helpers::post_json(
                router.clone(),
                "/api/v1/workspaces/test-workspace/manifests",
                manifest,
            )
            .await?;
            assert_eq!(status, StatusCode::CREATED);
            let (status, trigger): (_, TriggerRunResponse) = helpers::post_json(
                router.clone(),
                "/api/v1/workspaces/test-workspace/runs",
                serde_json::json!({"selection": ["analytics.users"]}),
            )
            .await?;
            assert_eq!(status, StatusCode::CREATED);
            let run_path = format!("/api/v1/workspaces/test-workspace/runs/{}", trigger.run_id);
            let (_, run): (_, RunResponse) = helpers::get_json(router.clone(), &run_path).await?;
            let task_key = &run.tasks.first().context("expected task")?.task_key;
            let storage = ScopedStorage::new(backend, "test-tenant", "test-workspace")?;
            let ledger = LedgerWriter::new(storage.clone());
            let compactor = MicroCompactor::new(storage);
            let (manifest, state) = compactor.load_state().await?;
            let events: Vec<_> = ReadyDispatchController::with_defaults()
                .reconcile(&manifest, &state)
                .into_iter()
                .filter_map(
                    arco_flow::orchestration::controllers::ReadyDispatchAction::into_event_data,
                )
                .map(|data| OrchestrationEvent::new("test-tenant", "test-workspace", data))
                .collect();
            let (attempt, attempt_id) = events
                .iter()
                .find_map(|event| match &event.data {
                    OrchestrationEventData::DispatchRequested {
                        attempt,
                        attempt_id,
                        ..
                    } => Some((*attempt, attempt_id.clone())),
                    _ => None,
                })
                .context("expected dispatch")?;
            let paths: Vec<_> = events.iter().map(LedgerWriter::event_path).collect();
            ledger.append_all(events).await?;
            compactor.compact_events(paths).await?;
            let (status, _): (_, TaskCallbackResponse) = helpers::post_json_with_headers(router.clone(), &format!("/api/v1/tasks/{task_key}/started"), serde_json::json!({"attempt": attempt, "attemptId": attempt_id, "workerId": "worker-1", "startedAt": Utc::now().to_rfc3339()}), &[("Authorization", "Bearer test-token")]).await?;
            assert_eq!(status, StatusCode::OK);
            let (status, _): (_, TaskCallbackResponse) = helpers::post_json_with_headers(router.clone(), &format!("/api/v1/tasks/{task_key}/completed"), serde_json::json!({"attempt": attempt, "attemptId": attempt_id, "workerId": "worker-1", "outcome": "SUCCEEDED", "completedAt": Utc::now().to_rfc3339()}), &[("Authorization", "Bearer test-token")]).await?;
            assert_eq!(status, StatusCode::OK);
            let (_, run): (_, serde_json::Value) = helpers::get_json(router, &run_path).await?;
            assert_eq!(run["tasks"][0]["requiresVisibleOutput"], publishes_output);
            if publishes_output {
                assert_ne!(run["state"], "SUCCEEDED");
                assert_eq!(run["tasks"][0]["outputVisibilityState"], "PENDING");
            } else {
                assert_eq!(run["state"], "SUCCEEDED");
                assert_eq!(run["tasks"][0]["state"], "SUCCEEDED");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_arco_flow_deploy_run_callbacks_and_logs() -> Result<()> {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        flow_workspace::provision(backend.clone());
        let router = ServerBuilder::new()
            .debug(true)
            .storage_backend(backend.clone())
            .build()
            .test_router();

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
                "assets": ["analytics.users"],
                "timezone": "UTC"
            }]
        });

        let (status, _deploy): (_, serde_json::Value) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/workspaces/test-workspace/manifests",
            manifest,
            &[("Idempotency-Key", "idem-arco-flow-001")],
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let run_request = serde_json::json!({
            "selection": ["analytics.users"],
            "partitions": []
        });
        let (status, trigger): (_, TriggerRunResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/workspaces/test-workspace/runs",
            run_request,
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);

        let run_path = format!("/api/v1/workspaces/test-workspace/runs/{}", trigger.run_id);
        let (status, run): (_, RunResponse) = helpers::get_json(router.clone(), &run_path).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(run.run_id, trigger.run_id);
        let task = run.tasks.first().context("expected run task")?;
        assert_eq!(task.attempt, 0);

        let task_key = task.task_key.clone();
        let storage = ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
        let ledger = LedgerWriter::new(storage.clone());
        let compactor = MicroCompactor::new(storage.clone());
        let (manifest, fold_state) = compactor.load_state().await?;
        let ready_controller = ReadyDispatchController::with_defaults();
        let ready_actions = ready_controller.reconcile(&manifest, &fold_state);
        let ready_events: Vec<_> = ready_actions
            .into_iter()
            .filter_map(arco_flow::orchestration::controllers::ReadyDispatchAction::into_event_data)
            .map(|data| OrchestrationEvent::new("test-tenant", "test-workspace", data))
            .collect();

        let (attempt, attempt_id) = ready_events
            .iter()
            .find_map(|event| match &event.data {
                OrchestrationEventData::DispatchRequested {
                    task_key: event_task_key,
                    attempt,
                    attempt_id,
                    ..
                } if event_task_key == &task_key => Some((*attempt, attempt_id.clone())),
                _ => None,
            })
            .context("expected DispatchRequested event for task")?;

        let event_paths: Vec<_> = ready_events.iter().map(LedgerWriter::event_path).collect();
        ledger.append_all(ready_events).await?;
        compactor.compact_events(event_paths).await?;

        let started_request = serde_json::json!({
            "attempt": attempt,
            "attemptId": attempt_id,
            "workerId": "worker-1",
            "startedAt": Utc::now().to_rfc3339(),
        });
        let (status, started): (_, TaskCallbackResponse) = helpers::post_json_with_headers(
            router.clone(),
            &format!("/api/v1/tasks/{task_key}/started"),
            started_request,
            &[("Authorization", "Bearer test-token")],
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert!(started.acknowledged);

        // Logs written before the legacy upload route was retired remain readable.
        let put = storage
            .put_raw(
                &format!("logs/{}/{task_key}/attempt-{attempt}.log", trigger.run_id),
                bytes::Bytes::from_static(
                    b"=== stdout ===\nhello stdout\n=== stderr ===\nhello stderr\n",
                ),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        assert!(matches!(put, WriteResult::Success { .. }));

        let completed_request = serde_json::json!({
            "attempt": attempt,
            "attemptId": attempt_id,
            "workerId": "worker-1",
            "outcome": "SUCCEEDED",
            "completedAt": Utc::now().to_rfc3339(),
            "output": {
                "materializationId": "mat-arco-flow-001",
                "rowCount": 42,
                "byteSize": 1024,
                "deltaTable": "analytics.users",
                "deltaVersion": 17,
                "deltaPartition": "date=2025-01-15"
            }
        });
        let (status, completed): (_, TaskCallbackResponse) = helpers::post_json_with_headers(
            router.clone(),
            &format!("/api/v1/tasks/{task_key}/completed"),
            completed_request,
            &[("Authorization", "Bearer test-token")],
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert!(completed.acknowledged);

        let (status, finished): (_, RunResponse) =
            helpers::get_json(router.clone(), &run_path).await?;
        assert_eq!(status, StatusCode::OK);
        let finished_task = finished
            .tasks
            .iter()
            .find(|task| task.task_key == task_key)
            .context("expected completed task")?;
        assert_eq!(finished_task.state, "SUCCEEDED");
        assert_eq!(
            finished_task.delta_table.as_deref(),
            Some("analytics.users")
        );
        assert_eq!(finished_task.delta_version, Some(17));
        assert_eq!(
            finished_task.delta_partition.as_deref(),
            Some("date=2025-01-15")
        );
        assert!(
            finished_task
                .execution_lineage_ref
                .as_ref()
                .is_some_and(|value| !value.is_empty())
        );

        let logs_path = format!(
            "/api/v1/workspaces/test-workspace/runs/{}/logs",
            trigger.run_id
        );
        let first_page_path = format!("{logs_path}?limit=1");
        let (status, headers, logs_text) =
            helpers::get_text_with_headers(router.clone(), &first_page_path).await?;
        assert_eq!(status, StatusCode::OK);
        assert!(logs_text.contains("=== stdout ==="));
        assert!(logs_text.contains("hello stdout"));
        assert!(logs_text.contains("=== stderr ==="));
        assert!(logs_text.contains("hello stderr"));

        let next_cursor = headers
            .get("x-arco-next-cursor")
            .context("full log page must carry a resume cursor")?
            .to_str()
            .context("log cursor header must be text")?;
        let exhaustion_path = format!("{logs_path}?limit=1&cursor={next_cursor}");
        let (status, headers, logs_text) =
            helpers::get_text_with_headers(router, &exhaustion_path).await?;
        assert_eq!(status, StatusCode::OK);
        assert!(logs_text.is_empty());
        assert!(!headers.contains_key("x-arco-next-cursor"));

        Ok(())
    }

    #[tokio::test]
    async fn test_manual_sensor_evaluate_endpoint() -> Result<()> {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        flow_workspace::provision(backend.clone());
        let router = ServerBuilder::new()
            .debug(true)
            .storage_backend(backend.clone())
            .sensor_evaluator(Arc::new(ManualSensorEvaluator))
            .build()
            .test_router();

        let request = serde_json::json!({
            "payload": {
                "bucket": "test-bucket",
                "object": "data/file.parquet"
            },
            "attributes": {
                "source": "manual"
            }
        });

        let (status, response): (_, ManualSensorEvaluateResponse) =
            helpers::post_json_with_headers(
                router,
                "/api/v1/workspaces/test-workspace/sensors/01HQTESTSENSOR/evaluate",
                request,
                &[("Idempotency-Key", "manual-eval-001")],
            )
            .await?;

        assert_eq!(status, StatusCode::OK);
        assert!(!response.eval_id.is_empty());
        assert_eq!(response.message_id, "manual-eval-001");
        assert_eq!(response.status, "triggered");
        assert!(response.message.is_none());
        assert_eq!(response.run_requests.len(), 1);
        assert_eq!(response.run_requests[0].run_key, "sensor:manual:run_01");
        assert_eq!(response.events_written, 2);

        Ok(())
    }
}

// ============================================================================
// Cross-Cutting Tests
// ============================================================================

mod cross_cutting {
    use super::*;
    use serde::Deserialize;

    const TEST_RSA_PRIVATE_KEY_PEM: &str = r"-----BEGIN RSA PRIVATE KEY-----
MIIEpAIBAAKCAQEAyRE6rHuNR0QbHO3H3Kt2pOKGVhQqGZXInOduQNxXzuKlvQTL
UTv4l4sggh5/CYYi/cvI+SXVT9kPWSKXxJXBXd/4LkvcPuUakBoAkfh+eiFVMh2V
rUyWyj3MFl0HTVF9KwRXLAcwkREiS3npThHRyIxuy0ZMeZfxVL5arMhw1SRELB8H
oGfG/AtH89BIE9jDBHZ9dLelK9a184zAf8LwoPLxvJb3Il5nncqPcSfKDDodMFBI
Mc4lQzDKL5gvmiXLXB1AGLm8KBjfE8s3L5xqi+yUod+j8MtvIj812dkS4QMiRVN/
by2h3ZY8LYVGrqZXZTcgn2ujn8uKjXLZVD5TdQIDAQABAoIBAHREk0I0O9DvECKd
WUpAmF3mY7oY9PNQiu44Yaf+AoSuyRpRUGTMIgc3u3eivOE8ALX0BmYUO5JtuRNZ
Dpvt4SAwqCnVUinIf6C+eH/wSurCpapSM0BAHp4aOA7igptyOMgMPYBHNA1e9A7j
E0dCxKWMl3DSWNyjQTk4zeRGEAEfbNjHrq6YCtjHSZSLmWiG80hnfnYos9hOr5Jn
LnyS7ZmFE/5P3XVrxLc/tQ5zum0R4cbrgzHiQP5RgfxGJaEi7XcgherCCOgurJSS
bYH29Gz8u5fFbS+Yg8s+OiCss3cs1rSgJ9/eHZuzGEdUZVARH6hVMjSuwvqVTFaE
8AgtleECgYEA+uLMn4kNqHlJS2A5uAnCkj90ZxEtNm3E8hAxUrhssktY5XSOAPBl
xyf5RuRGIImGtUVIr4HuJSa5TX48n3Vdt9MYCprO/iYl6moNRSPt5qowIIOJmIjY
2mqPDfDt/zw+fcDD3lmCJrFlzcnh0uea1CohxEbQnL3cypeLt+WbU6kCgYEAzSp1
9m1ajieFkqgoB0YTpt/OroDx38vvI5unInJlEeOjQ+oIAQdN2wpxBvTrRorMU6P0
7mFUbt1j+Co6CbNiw+X8HcCaqYLR5clbJOOWNR36PuzOpQLkfK8woupBxzW9B8gZ
mY8rB1mbJ+/WTPrEJy6YGmIEBkWylQ2VpW8O4O0CgYEApdbvvfFBlwD9YxbrcGz7
MeNCFbMz+MucqQntIKoKJ91ImPxvtc0y6e/Rhnv0oyNlaUOwJVu0yNgNG117w0g4
t/+Q38mvVC5xV7/cn7x9UMFk6MkqVir3dYGEqIl/OP1grY2Tq9HtB5iyG9L8NIam
QOLMyUqqMUILxdthHyFmiGkCgYEAn9+PjpjGMPHxL0gj8Q8VbzsFtou6b1deIRRA
2CHmSltltR1gYVTMwXxQeUhPMmgkMqUXzs4/WijgpthY44hK1TaZEKIuoxrS70nJ
4WQLf5a9k1065fDsFZD6yGjdGxvwEmlGMZgTwqV7t1I4X0Ilqhav5hcs5apYL7gn
PYPeRz0CgYALHCj/Ji8XSsDoF/MhVhnGdIs2P99NNdmo3R2Pv0CuZbDKMU559LJH
UvrKS8WkuWRDuKrz1W/EQKApFjDGpdqToZqriUFQzwy7mR3ayIiogzNtHcvbDHx8
oFnGY0OFksX/ye0/XGpy2SFxYRwGU98HPYeBvAQQrVjdkzfy7BmXQQ==
-----END RSA PRIVATE KEY-----";

    const TEST_RSA_PUBLIC_KEY_PEM: &str = r"-----BEGIN RSA PUBLIC KEY-----
MIIBCgKCAQEAyRE6rHuNR0QbHO3H3Kt2pOKGVhQqGZXInOduQNxXzuKlvQTLUTv4
l4sggh5/CYYi/cvI+SXVT9kPWSKXxJXBXd/4LkvcPuUakBoAkfh+eiFVMh2VrUyW
yj3MFl0HTVF9KwRXLAcwkREiS3npThHRyIxuy0ZMeZfxVL5arMhw1SRELB8HoGfG
/AtH89BIE9jDBHZ9dLelK9a184zAf8LwoPLxvJb3Il5nncqPcSfKDDodMFBIMc4l
QzDKL5gvmiXLXB1AGLm8KBjfE8s3L5xqi+yUod+j8MtvIj812dkS4QMiRVN/by2h
3ZY8LYVGrqZXZTcgn2ujn8uKjXLZVD5TdQIDAQAB
-----END RSA PUBLIC KEY-----";

    pub const TEST_USER_ID: &str = "test-user";

    fn release_config(compactor_url: Option<String>) -> Config {
        Config {
            debug: false,
            posture: Posture::Private,
            storage: arco_api::config::StorageConfig {
                bucket: Some("test-bucket".to_string()),
                managed_delta_root: None,
            },
            jwt: arco_api::config::JwtConfig {
                hs256_secret: Some(TEST_JWT_SECRET.into()),
                issuer: Some(TEST_JWT_ISSUER.to_string()),
                audience: Some(TEST_JWT_AUDIENCE.to_string()),
                ..Default::default()
            },
            compactor_url: compactor_url.map(arco_core::Redacted::new),
            ..Config::default()
        }
    }

    fn make_test_jwt(tenant: &str, workspace: &str) -> Result<String> {
        use serde::Serialize;
        use std::time::{Duration, SystemTime, UNIX_EPOCH};

        #[derive(Debug, Serialize)]
        struct Claims<'a> {
            tenant: &'a str,
            workspace: &'a str,
            sub: &'a str,
            iss: &'a str,
            aud: &'a str,
            exp: u64,
        }

        let exp = SystemTime::now()
            .checked_add(Duration::from_hours(1))
            .context("compute JWT expiry")?
            .duration_since(UNIX_EPOCH)
            .context("system time before unix epoch")?
            .as_secs();

        let claims = Claims {
            tenant,
            workspace,
            sub: TEST_USER_ID,
            iss: TEST_JWT_ISSUER,
            aud: TEST_JWT_AUDIENCE,
            exp,
        };

        jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &claims,
            &jsonwebtoken::EncodingKey::from_secret(TEST_JWT_SECRET.as_bytes()),
        )
        .context("encode JWT")
    }

    fn make_test_jwt_without_user(tenant: &str, workspace: &str) -> Result<String> {
        use serde::Serialize;
        use std::time::{Duration, SystemTime, UNIX_EPOCH};

        #[derive(Debug, Serialize)]
        struct Claims<'a> {
            tenant: &'a str,
            workspace: &'a str,
            iss: &'a str,
            aud: &'a str,
            exp: u64,
        }

        let exp = SystemTime::now()
            .checked_add(Duration::from_hours(1))
            .context("compute JWT expiry")?
            .duration_since(UNIX_EPOCH)
            .context("system time before unix epoch")?
            .as_secs();

        let claims = Claims {
            tenant,
            workspace,
            iss: TEST_JWT_ISSUER,
            aud: TEST_JWT_AUDIENCE,
            exp,
        };

        jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &claims,
            &jsonwebtoken::EncodingKey::from_secret(TEST_JWT_SECRET.as_bytes()),
        )
        .context("encode JWT")
    }

    fn make_test_jwt_missing_issuer(tenant: &str, workspace: &str) -> Result<String> {
        use serde::Serialize;
        use std::time::{Duration, SystemTime, UNIX_EPOCH};

        #[derive(Debug, Serialize)]
        struct Claims<'a> {
            tenant: &'a str,
            workspace: &'a str,
            sub: &'a str,
            aud: &'a str,
            exp: u64,
        }

        let exp = SystemTime::now()
            .checked_add(Duration::from_hours(1))
            .context("compute JWT expiry")?
            .duration_since(UNIX_EPOCH)
            .context("system time before unix epoch")?
            .as_secs();

        let claims = Claims {
            tenant,
            workspace,
            sub: TEST_USER_ID,
            aud: TEST_JWT_AUDIENCE,
            exp,
        };

        jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &claims,
            &jsonwebtoken::EncodingKey::from_secret(TEST_JWT_SECRET.as_bytes()),
        )
        .context("encode JWT")
    }

    fn make_test_jwt_missing_audience(tenant: &str, workspace: &str) -> Result<String> {
        use serde::Serialize;
        use std::time::{Duration, SystemTime, UNIX_EPOCH};

        #[derive(Debug, Serialize)]
        struct Claims<'a> {
            tenant: &'a str,
            workspace: &'a str,
            sub: &'a str,
            iss: &'a str,
            exp: u64,
        }

        let exp = SystemTime::now()
            .checked_add(Duration::from_hours(1))
            .context("compute JWT expiry")?
            .duration_since(UNIX_EPOCH)
            .context("system time before unix epoch")?
            .as_secs();

        let claims = Claims {
            tenant,
            workspace,
            sub: TEST_USER_ID,
            iss: TEST_JWT_ISSUER,
            exp,
        };

        jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &claims,
            &jsonwebtoken::EncodingKey::from_secret(TEST_JWT_SECRET.as_bytes()),
        )
        .context("encode JWT")
    }

    fn make_test_jwt_rs256(tenant: &str, workspace: &str) -> Result<String> {
        use serde::Serialize;
        use std::time::{Duration, SystemTime, UNIX_EPOCH};

        #[derive(Debug, Serialize)]
        struct Claims<'a> {
            tenant: &'a str,
            workspace: &'a str,
            sub: &'a str,
            iss: &'a str,
            aud: &'a str,
            exp: u64,
        }

        let exp = SystemTime::now()
            .checked_add(Duration::from_hours(1))
            .context("compute JWT expiry")?
            .duration_since(UNIX_EPOCH)
            .context("system time before unix epoch")?
            .as_secs();

        let claims = Claims {
            tenant,
            workspace,
            sub: TEST_USER_ID,
            iss: TEST_JWT_ISSUER,
            aud: TEST_JWT_AUDIENCE,
            exp,
        };

        jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
            &claims,
            &jsonwebtoken::EncodingKey::from_rsa_pem(TEST_RSA_PRIVATE_KEY_PEM.as_bytes())
                .context("load RSA private key")?,
        )
        .context("encode JWT")
    }

    #[tokio::test]
    async fn test_missing_tenant_header_returns_401() -> Result<()> {
        let router = test_router();

        let request = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/namespaces")
            .header("X-Workspace-Id", "test-workspace")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        Ok(())
    }

    #[tokio::test]
    async fn test_missing_workspace_header_returns_401() -> Result<()> {
        let router = test_router();

        let request = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/namespaces")
            .header("X-Tenant-Id", "test-tenant")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        Ok(())
    }

    #[tokio::test]
    async fn test_production_mode_requires_authorization_header() -> Result<()> {
        #[derive(Debug, Deserialize)]
        struct ErrorBody {
            code: String,
        }

        let router = test_router_prod();

        // Note: tenant/workspace headers are ignored in production mode.
        let request = helpers::make_request(Method::GET, "/api/v1/namespaces", None)?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .context("read response body")?;
        let error: ErrorBody = serde_json::from_slice(&body).context("parse JSON body")?;
        assert_eq!(error.code, "MISSING_AUTH");

        Ok(())
    }

    #[tokio::test]
    async fn test_production_mode_rejects_missing_user_claim() -> Result<()> {
        #[derive(Debug, Deserialize)]
        struct ErrorBody {
            code: String,
        }

        let router = test_router_prod();
        let jwt = make_test_jwt_without_user("test-tenant", "test-workspace")?;

        let request = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/namespaces")
            .header(header::AUTHORIZATION, format!("Bearer {jwt}"))
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .context("read response body")?;
        let error: ErrorBody = serde_json::from_slice(&body).context("parse JSON body")?;
        assert_eq!(error.code, "INVALID_TOKEN");

        Ok(())
    }

    #[tokio::test]
    async fn test_production_mode_rejects_missing_issuer_claim() -> Result<()> {
        #[derive(Debug, Deserialize)]
        struct ErrorBody {
            code: String,
        }

        let router = test_router_prod();
        let jwt = make_test_jwt_missing_issuer("test-tenant", "test-workspace")?;

        let request = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/namespaces")
            .header(header::AUTHORIZATION, format!("Bearer {jwt}"))
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .context("read response body")?;
        let error: ErrorBody = serde_json::from_slice(&body).context("parse JSON body")?;
        assert_eq!(error.code, "INVALID_TOKEN");

        Ok(())
    }

    #[tokio::test]
    async fn test_production_mode_rejects_missing_audience_claim() -> Result<()> {
        #[derive(Debug, Deserialize)]
        struct ErrorBody {
            code: String,
        }

        let router = test_router_prod();
        let jwt = make_test_jwt_missing_audience("test-tenant", "test-workspace")?;

        let request = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/namespaces")
            .header(header::AUTHORIZATION, format!("Bearer {jwt}"))
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .context("read response body")?;
        let error: ErrorBody = serde_json::from_slice(&body).context("parse JSON body")?;
        assert_eq!(error.code, "INVALID_TOKEN");

        Ok(())
    }

    async fn assert_scope_case_rejected(tenant: &str, workspace: &str, field: &str) -> Result<()> {
        let backend: Arc<dyn arco_core::storage::StorageBackend> =
            Arc::new(arco_core::storage::MemoryBackend::new());
        seed_token_admin(&backend).await;
        let router = Server::with_storage_backend(release_config(None), backend).test_router();

        for (tenant, workspace, name, expected) in [
            (
                "test-tenant",
                "test-workspace",
                "first",
                StatusCode::CREATED,
            ),
            (tenant, workspace, "second", StatusCode::BAD_REQUEST),
        ] {
            let jwt = make_test_jwt(tenant, workspace)?;
            let request = Request::post("/api/v1/namespaces")
                .header(header::AUTHORIZATION, format!("Bearer {jwt}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header("X-Request-Id", "scope-case")
                .body(Body::from(serde_json::to_vec(
                    &serde_json::json!({ "name": name }),
                )?))?;
            let response = router
                .clone()
                .oneshot(request)
                .await
                .map_err(|err| match err {})?;
            assert_eq!(response.status(), expected);
            if expected == StatusCode::BAD_REQUEST {
                let body = axum::body::to_bytes(response.into_body(), 64 * 1024).await?;
                let error: serde_json::Value = serde_json::from_slice(&body)?;
                assert_eq!(
                    error,
                    serde_json::json!({
                        "code": "BAD_REQUEST",
                        "requestId": "scope-case",
                        "message": format!("{field} contains invalid characters (allowed: a-z, 0-9, '-', '_')")
                    })
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn rejects_uppercase_tenant_claim() -> Result<()> {
        assert_scope_case_rejected("Test-tenant", "test-workspace", "tenant_id").await
    }

    #[tokio::test]
    async fn rejects_uppercase_workspace_claim() -> Result<()> {
        assert_scope_case_rejected("test-tenant", "Test-workspace", "workspace_id").await
    }

    #[tokio::test]
    async fn test_production_mode_accepts_bearer_jwt() -> Result<()> {
        let backend: Arc<dyn arco_core::storage::StorageBackend> =
            Arc::new(arco_core::storage::MemoryBackend::new());
        seed_token_admin(&backend).await;
        let router = Server::with_storage_backend(release_config(None), backend).test_router();

        let jwt = make_test_jwt("test-tenant", "test-workspace")?;

        let body = serde_json::to_vec(&serde_json::json!({ "name": "prod_ns" }))
            .context("serialize body")?;

        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/namespaces")
            .header(header::AUTHORIZATION, format!("Bearer {jwt}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::CREATED);

        Ok(())
    }

    #[tokio::test]
    async fn release_api_instances_share_local_tier1_publication() -> Result<()> {
        use std::sync::Arc;

        use arco_core::storage::{MemoryBackend, StorageBackend};

        let config = release_config(None);
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        seed_token_admin(&backend).await;
        let first =
            Server::with_storage_backend(config.clone(), Arc::clone(&backend)).test_router();
        let second = Server::with_storage_backend(config, Arc::clone(&backend)).test_router();
        let jwt = make_test_jwt("test-tenant", "test-workspace")?;
        for (router, name) in [(first.clone(), "first"), (second.clone(), "second")] {
            let response = router
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/api/v1/namespaces")
                        .header(header::AUTHORIZATION, format!("Bearer {jwt}"))
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(serde_json::json!({"name": name}).to_string()))
                        .context("request")?,
                )
                .await
                .map_err(|error| match error {})?;
            assert_eq!(StatusCode::CREATED, response.status(), "{name} write");
        }
        let response = first
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/api/v1/namespaces")
                    .header(header::AUTHORIZATION, format!("Bearer {jwt}"))
                    .body(Body::empty())
                    .context("request")?,
            )
            .await
            .map_err(|error| match error {})?;
        assert_eq!(StatusCode::OK, response.status());
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024).await?;
        let json: serde_json::Value = serde_json::from_slice(&body)?;
        let names: Vec<_> = json["namespaces"]
            .as_array()
            .context("namespaces")?
            .iter()
            .filter_map(|row| row["name"].as_str())
            .collect();
        assert!(
            names.contains(&"first") && names.contains(&"second"),
            "{names:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn release_iceberg_crud_uses_local_tier1_compaction() -> Result<()> {
        use std::sync::Arc;

        use arco_core::storage::{MemoryBackend, StorageBackend};

        let mut config = release_config(None);
        config.iceberg.enabled = true;
        config.iceberg.allow_namespace_crud = true;
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        seed_token_admin(&backend).await;
        let router = Server::with_storage_backend(config, backend).test_router();
        let jwt = make_test_jwt("test-tenant", "test-workspace")?;
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/iceberg/v1/arco/namespaces")
                    .header(header::AUTHORIZATION, format!("Bearer {jwt}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"namespace":["iceberg_local"],"properties":{}}"#,
                    ))
                    .context("request")?,
            )
            .await
            .map_err(|error| match error {})?;
        assert_eq!(StatusCode::OK, response.status());
        Ok(())
    }

    #[tokio::test]
    async fn release_api_writes_through_remote_tier1_compactor() -> Result<()> {
        use std::sync::Arc;

        use arco_catalog::{SyncCompactor, Tier1Compactor};
        use arco_core::ScopedStorage;
        use arco_core::storage::{MemoryBackend, StorageBackend};
        use arco_core::sync_compact::SyncCompactRequest;
        use axum::Json;
        use axum::routing::post;

        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        seed_token_admin(&backend).await;
        let storage = ScopedStorage::new(Arc::clone(&backend), "test-tenant", "test-workspace")?;
        let compactor = Arc::new(Tier1Compactor::new(storage));
        let app = axum::Router::new().route(
            "/internal/sync-compact",
            post(move |Json(request): Json<SyncCompactRequest>| {
                let compactor = Arc::clone(&compactor);
                async move {
                    Json(
                        SyncCompactor::sync_compact(compactor.as_ref(), request)
                            .await
                            .expect("remote compaction"),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let compactor_url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let router =
            Server::with_storage_backend(release_config(Some(compactor_url)), Arc::clone(&backend))
                .test_router();
        let jwt = make_test_jwt("test-tenant", "test-workspace")?;
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/namespaces")
                    .header(header::AUTHORIZATION, format!("Bearer {jwt}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"name":"remote"}"#))
                    .context("request")?,
            )
            .await
            .map_err(|error| match error {})?;
        server.abort();
        assert_eq!(StatusCode::CREATED, response.status());
        Ok(())
    }

    #[tokio::test]
    async fn test_production_mode_accepts_rs256_jwt() -> Result<()> {
        let config = Config {
            debug: false,
            posture: Posture::Private,
            jwt: arco_api::config::JwtConfig {
                rs256_public_key_pem: Some(TEST_RSA_PUBLIC_KEY_PEM.into()),
                issuer: Some(TEST_JWT_ISSUER.to_string()),
                audience: Some(TEST_JWT_AUDIENCE.to_string()),
                ..arco_api::config::JwtConfig::default()
            },
            ..Config::default()
        };
        let backend: Arc<dyn arco_core::storage::StorageBackend> =
            Arc::new(arco_core::storage::MemoryBackend::new());
        seed_token_admin(&backend).await;
        let router = Server::with_storage_backend(config, backend).test_router();

        let jwt = make_test_jwt_rs256("test-tenant", "test-workspace")?;

        let body = serde_json::to_vec(&serde_json::json!({ "name": "prod_rs_ns" }))
            .context("serialize body")?;

        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/namespaces")
            .header(header::AUTHORIZATION, format!("Bearer {jwt}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::CREATED);

        Ok(())
    }

    #[tokio::test]
    async fn test_idempotency_key_accepted() -> Result<()> {
        let router = test_router();

        let body = serde_json::to_vec(&serde_json::json!({ "name": "idempotent_ns" }))
            .context("serialize body")?;

        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/namespaces")
            .header("X-Tenant-Id", "test-tenant")
            .header("X-Workspace-Id", "test-workspace")
            .header("X-User-Id", ADMIN_PRINCIPAL)
            .header("Idempotency-Key", "01924a7c-8d9f-7000-8000-000000000001")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert!(response.status() == StatusCode::CREATED || response.status() == StatusCode::OK);
        Ok(())
    }

    #[tokio::test]
    async fn test_cors_disabled_by_default() -> Result<()> {
        let router = test_router();

        let request = Request::builder()
            .method(Method::GET)
            .uri("/health")
            .header("Origin", "http://localhost:3000")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            !response
                .headers()
                .contains_key("access-control-allow-origin")
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_cors_preflight_request() -> Result<()> {
        let router = test_router_with_cors(vec!["*".to_string()]);

        // CORS preflight request
        let request = Request::builder()
            .method(Method::OPTIONS)
            .uri("/api/v1/namespaces")
            .header("Origin", "http://localhost:3000")
            .header("Access-Control-Request-Method", "POST")
            .header("Access-Control-Request-Headers", "content-type,x-tenant-id")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;

        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response
                .headers()
                .contains_key("access-control-allow-origin")
        );
        assert!(
            response
                .headers()
                .contains_key("access-control-allow-methods")
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_cors_headers_on_response() -> Result<()> {
        let router = test_router_with_cors(vec!["*".to_string()]);

        // Regular request with Origin header
        let request = Request::builder()
            .method(Method::GET)
            .uri("/health")
            .header("Origin", "http://localhost:3000")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response
                .headers()
                .contains_key("access-control-allow-origin")
        );
        let exposed_headers = response
            .headers()
            .get("access-control-expose-headers")
            .context("expected exposed CORS headers")?
            .to_str()
            .context("exposed CORS headers must be text")?;
        assert!(
            exposed_headers.contains("x-arco-next-cursor"),
            "browser clients must be able to read the log pagination cursor"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_cors_specific_origin_allows_matching_origin() -> Result<()> {
        let router = test_router_with_cors(vec!["https://allowed.example".to_string()]);

        let request = Request::builder()
            .method(Method::GET)
            .uri("/health")
            .header("Origin", "https://allowed.example")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::OK);

        let origin = response
            .headers()
            .get("access-control-allow-origin")
            .context("missing access-control-allow-origin")?;
        assert_eq!(origin, "https://allowed.example");

        Ok(())
    }

    #[tokio::test]
    async fn test_cors_specific_origin_rejects_non_matching_origin() -> Result<()> {
        let router = test_router_with_cors(vec!["https://allowed.example".to_string()]);

        let request = Request::builder()
            .method(Method::GET)
            .uri("/health")
            .header("Origin", "https://not-allowed.example")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            !response
                .headers()
                .contains_key("access-control-allow-origin")
        );

        Ok(())
    }
}

mod audit {
    use super::*;

    #[tokio::test]
    async fn test_audit_emits_auth_allow_on_success() -> Result<()> {
        use arco_core::audit::{AuditAction, AuditEmitter, TestAuditSink};

        let sink = Arc::new(TestAuditSink::new());
        let emitter = Arc::new(AuditEmitter::with_test_sink(sink.clone()));

        let backend: Arc<dyn arco_core::storage::StorageBackend> =
            Arc::new(arco_core::storage::MemoryBackend::new());
        seed_test_admin(&backend).await;
        let router = ServerBuilder::new()
            .debug(true)
            .storage_backend(backend)
            .audit_emitter(emitter)
            .build()
            .test_router();

        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/namespaces")
            .header("X-Tenant-Id", "test-tenant")
            .header("X-Workspace-Id", "test-workspace")
            .header("X-User-Id", ADMIN_PRINCIPAL)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"name": "audit-test-ns", "description": "test"}"#,
            ))
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::CREATED);

        let events = sink.events();
        let auth_allows = events
            .iter()
            .filter(|e| e.action == AuditAction::AuthAllow)
            .count();
        assert!(auth_allows >= 1, "expected at least one AuthAllow event");

        Ok(())
    }

    #[tokio::test]
    async fn test_audit_emits_auth_deny_on_missing_auth() -> Result<()> {
        use arco_core::audit::{AuditAction, AuditEmitter, TestAuditSink};

        let sink = Arc::new(TestAuditSink::new());
        let emitter = Arc::new(AuditEmitter::with_test_sink(sink.clone()));

        let config = Config {
            debug: false,
            posture: Posture::Private,
            jwt: arco_api::config::JwtConfig {
                hs256_secret: Some(TEST_JWT_SECRET.into()),
                issuer: Some(TEST_JWT_ISSUER.to_string()),
                audience: Some(TEST_JWT_AUDIENCE.to_string()),
                ..arco_api::config::JwtConfig::default()
            },
            ..Config::default()
        };

        let router = ServerBuilder::new()
            .config(config)
            .storage_backend(Arc::new(arco_core::storage::MemoryBackend::new()))
            .audit_emitter(emitter)
            .build()
            .test_router();

        let request = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/namespaces")
            .body(Body::empty())
            .context("build request")?;

        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let events = sink.events();
        let auth_denies = events
            .iter()
            .filter(|e| e.action == AuditAction::AuthDeny)
            .count();
        assert!(auth_denies >= 1, "expected at least one AuthDeny event");

        let deny_event = events
            .iter()
            .find(|e| e.action == AuditAction::AuthDeny)
            .context("should have AuthDeny event")?;
        assert_eq!(deny_event.decision_reason, "missing_token");

        Ok(())
    }
}

mod idempotency {
    use super::*;
    use serde::Deserialize;
    use std::sync::Arc;

    use arco_core::storage::MemoryBackend;

    #[derive(Debug, Deserialize)]
    struct NamespaceResponse {
        id: String,
        name: String,
    }

    #[derive(Debug, Deserialize)]
    struct TableResponse {
        id: String,
        #[allow(dead_code)]
        name: String,
    }

    fn router_with_shared_storage() -> (axum::Router, Arc<MemoryBackend>) {
        let backend = Arc::new(MemoryBackend::new());
        let dyn_backend: Arc<dyn arco_core::storage::StorageBackend> = backend.clone();
        futures::executor::block_on(seed_test_admin(&dyn_backend));
        let router = ServerBuilder::new()
            .debug(true)
            .storage_backend(backend.clone())
            .build()
            .test_router();
        (router, backend)
    }

    #[tokio::test]
    async fn test_create_namespace_idempotent_replay() -> Result<()> {
        let (router, _) = router_with_shared_storage();
        let idempotency_key = "01924a7c-8d9f-7000-8000-000000000001";

        let body = serde_json::json!({
            "name": "idempotent-ns",
            "description": "Test namespace"
        });

        let (status1, ns1): (_, NamespaceResponse) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/namespaces",
            body.clone(),
            &[("Idempotency-Key", idempotency_key)],
        )
        .await?;
        assert_eq!(status1, StatusCode::CREATED);

        let (status2, ns2): (_, NamespaceResponse) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/namespaces",
            body,
            &[("Idempotency-Key", idempotency_key)],
        )
        .await?;
        assert_eq!(status2, StatusCode::CREATED);
        assert_eq!(ns1.id, ns2.id);
        assert_eq!(ns1.name, ns2.name);

        Ok(())
    }

    #[tokio::test]
    async fn test_create_namespace_conflict_on_different_payload() -> Result<()> {
        let (router, _) = router_with_shared_storage();
        let idempotency_key = "01924a7c-8d9f-7000-8000-000000000002";

        let (status1, _): (_, NamespaceResponse) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/namespaces",
            serde_json::json!({
                "name": "ns-v1",
                "description": "First version"
            }),
            &[("Idempotency-Key", idempotency_key)],
        )
        .await?;
        assert_eq!(status1, StatusCode::CREATED);

        let request = helpers::make_request_with_headers(
            Method::POST,
            "/api/v1/namespaces",
            Some(serde_json::json!({
                "name": "ns-v2",
                "description": "Different version"
            })),
            &[("Idempotency-Key", idempotency_key)],
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::CONFLICT);

        Ok(())
    }

    #[tokio::test]
    async fn test_register_table_idempotent_replay() -> Result<()> {
        let (router, _) = router_with_shared_storage();

        let (_, _): (_, NamespaceResponse) = helpers::post_json(
            router.clone(),
            "/api/v1/namespaces",
            serde_json::json!({ "name": "test-ns" }),
        )
        .await?;

        let idempotency_key = "01924a7c-8d9f-7000-8000-000000000003";
        let table_body = serde_json::json!({
            "name": "test-table",
            "columns": [
                {"name": "id", "data_type": "INTEGER", "nullable": false}
            ]
        });

        let (status1, t1): (_, TableResponse) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/namespaces/test-ns/tables",
            table_body.clone(),
            &[("Idempotency-Key", idempotency_key)],
        )
        .await?;
        assert_eq!(status1, StatusCode::CREATED);

        let (status2, t2): (_, TableResponse) = helpers::post_json_with_headers(
            router.clone(),
            "/api/v1/namespaces/test-ns/tables",
            table_body,
            &[("Idempotency-Key", idempotency_key)],
        )
        .await?;
        assert_eq!(status2, StatusCode::CREATED);
        assert_eq!(t1.id, t2.id);

        Ok(())
    }

    #[tokio::test]
    async fn test_invalid_idempotency_key_rejected() -> Result<()> {
        let router = test_router();

        let request = helpers::make_request_with_headers(
            Method::POST,
            "/api/v1/namespaces",
            Some(serde_json::json!({ "name": "test-ns" })),
            &[("Idempotency-Key", "not-a-valid-uuid")],
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        Ok(())
    }

    #[tokio::test]
    async fn test_uuidv4_idempotency_key_rejected() -> Result<()> {
        let router = test_router();

        let request = helpers::make_request_with_headers(
            Method::POST,
            "/api/v1/namespaces",
            Some(serde_json::json!({ "name": "test-ns" })),
            &[("Idempotency-Key", "550e8400-e29b-41d4-a716-446655440000")],
        )?;
        let response = router.oneshot(request).await.map_err(|err| match err {})?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        Ok(())
    }
}

mod retired_query_routes {
    use super::*;

    #[tokio::test]
    async fn sql_execution_routes_are_not_registered() -> Result<()> {
        let router = test_router();
        for path in ["/api/v1/query", "/api/v1/query-data"] {
            let request = helpers::make_request(
                Method::POST,
                path,
                Some(serde_json::json!({ "sql": "SELECT 1" })),
            )?;
            let response = router
                .clone()
                .oneshot(request)
                .await
                .map_err(|err| match err {})?;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        }
        Ok(())
    }
}
