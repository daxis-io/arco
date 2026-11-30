//! ADR-045 phase P2 production activation check on the request paths
//! (ADR-045 section 14.3), with real marker objects:
//!
//! - a marker whose writer minimum is above this binary's writer level
//!   serves this binary's reads and refuses every write;
//! - an invalid marker, or one bound to another scope, refuses reads too;
//! - a scope without a marker is served exactly as before.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use arco_api::config::Config;
use arco_api::server::ServerBuilder;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation, minimums_above_this_writer,
    publish_format_marker,
};
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition};
use arco_core::{AuthorityScope, ScopedStorage};
use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use serde_json::{Value, json};
use tower::ServiceExt;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";

fn router(backend: &Arc<dyn StorageBackend>) -> Router {
    let mut config = Config {
        debug: true,
        ..Config::default()
    };
    config.unity_catalog.enabled = true;
    config.iceberg.enabled = true;
    config.iceberg.allow_write = true;
    config.iceberg.allow_namespace_crud = true;
    config.iceberg.allow_table_crud = true;
    ServerBuilder::new()
        .config(config)
        .storage_backend(Arc::clone(backend))
        .build()
        .test_router()
}

fn storage(backend: &Arc<dyn StorageBackend>, workspace: &str) -> ScopedStorage {
    ScopedStorage::new(Arc::clone(backend), TENANT, workspace).expect("storage")
}

/// A marker whose writer minimum is one above this binary's writer level:
/// the scope serves this binary's reads and refuses its writes.
fn marker(workspace: &str) -> FormatCapabilityMarkerV1 {
    let mut marker = FormatCapabilityMarkerV1::new(
        &AuthorityScope::workspace(TENANT, workspace).expect("scope"),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    marker.minimum = minimums_above_this_writer();
    marker
}

async fn call(
    router: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header("X-User-Id", "alice")
        .header(header::CONTENT_TYPE, "application/json")
        .body(body.map_or_else(Body::empty, |value| Body::from(value.to_string())))
        .expect("request");
    let response = router.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn writes(router: &Router) -> Vec<(&'static str, StatusCode, Value)> {
    let mut results = Vec::new();
    for (name, uri, body) in [
        (
            "native catalog",
            "/api/v1/catalogs",
            json!({"name": "sales"}),
        ),
        (
            "uc catalog",
            "/api/2.1/unity-catalog/catalogs",
            json!({"name": "uc_cat"}),
        ),
        (
            "iceberg namespace",
            "/iceberg/v1/arco/namespaces",
            json!({"namespace": ["ice"], "properties": {}}),
        ),
    ] {
        let (status, body) = call(router, Method::POST, uri, Some(body)).await;
        results.push((name, status, body));
    }
    results
}

async fn reads(router: &Router) -> Vec<(&'static str, StatusCode)> {
    let mut results = Vec::new();
    for (name, uri) in [
        ("native catalogs", "/api/v1/catalogs"),
        ("iceberg namespaces", "/iceberg/v1/arco/namespaces"),
    ] {
        results.push((name, call(router, Method::GET, uri, None).await.0));
    }
    results
}

#[tokio::test]
async fn without_a_marker_every_protocol_serves_and_writes_as_before() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let router = router(&backend);
    for (name, status, body) in writes(&router).await {
        assert!(status.is_success(), "{name}: {status} {body}");
    }
    for (name, status) in reads(&router).await {
        assert_eq!(status, StatusCode::OK, "{name}");
    }
}

#[tokio::test]
async fn a_marker_above_this_writer_serves_reads_and_refuses_every_protocol_write() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let router = router(&backend);
    // Seed objects to read before the marker.
    for (name, status, body) in writes(&router).await {
        assert!(status.is_success(), "{name}: {status} {body}");
    }
    publish_format_marker(&storage(&backend, WORKSPACE), &marker(WORKSPACE))
        .await
        .expect("publish");

    for (name, status) in reads(&router).await {
        assert_eq!(status, StatusCode::OK, "{name}");
    }
    for (name, uri, body) in [
        (
            "native catalog",
            "/api/v1/catalogs",
            json!({"name": "more"}),
        ),
        (
            "native schema",
            "/api/v1/catalogs/sales/schemas",
            json!({"name": "raw"}),
        ),
        (
            "uc schema",
            "/api/2.1/unity-catalog/schemas",
            json!({"name": "raw", "catalog_name": "uc_cat"}),
        ),
        (
            "iceberg namespace",
            "/iceberg/v1/arco/namespaces",
            json!({"namespace": ["more"], "properties": {}}),
        ),
    ] {
        let (status, body) = call(&router, Method::POST, uri, Some(body)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{name}: {body}");
    }
    let (_, body) = call(
        &router,
        Method::POST,
        "/api/v1/catalogs",
        Some(json!({"name": "more"})),
    )
    .await;
    assert_eq!(body["code"], "CATALOG_AUTHORITY_UNSUPPORTED_FORMAT");
}

#[tokio::test]
async fn invalid_or_foreign_markers_refuse_reads_and_writes() {
    for case in ["invalid", "foreign"] {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let router = router(&backend);
        let scope = storage(&backend, WORKSPACE);
        let bytes = if case == "invalid" {
            Bytes::from_static(b"{\"version\": 9}")
        } else {
            let other = storage(&backend, "other");
            publish_format_marker(&other, &marker("other"))
                .await
                .expect("publish other");
            other.get_raw(FORMAT_MARKER_PATH).await.expect("bytes")
        };
        scope
            .put_raw(FORMAT_MARKER_PATH, bytes, WritePrecondition::DoesNotExist)
            .await
            .expect("place marker");
        for (name, status) in reads(&router).await {
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{case}: {name}");
        }
        for (name, status, body) in writes(&router).await {
            assert_eq!(
                status,
                StatusCode::SERVICE_UNAVAILABLE,
                "{case}: {name}: {body}"
            );
        }
    }
}
