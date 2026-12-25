//! Read routes share the decoded catalog snapshot; read-then-write routes do not.

#![allow(clippy::expect_used)]

use std::sync::Arc;

use arco_catalog::{CatalogWriter, Tier1Compactor, WriteOptions};
use arco_core::ScopedStorage;
use arco_iceberg::router::iceberg_router;
use arco_iceberg::state::{IcebergConfig, IcebergState};
use arco_test_utils::storage::{StorageOp, TracingMemoryBackend};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

#[tokio::test]
async fn only_read_routes_reuse_a_decoded_catalog_snapshot() {
    let backend = Arc::new(TracingMemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), "acme", "analytics").expect("storage");
    let writer = CatalogWriter::new(storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(storage)));
    writer.initialize().await.expect("initialize");
    writer
        .create_namespace("sales", None, WriteOptions::default())
        .await
        .expect("create namespace");
    let config = IcebergConfig {
        allow_namespace_crud: true,
        ..Default::default()
    };
    let app = iceberg_router(IcebergState::with_config(backend.clone(), config));

    let namespace = "/v1/arco/namespaces/sales";
    let properties = "/v1/arco/namespaces/sales/properties";
    // The property is unsupported, so the update reads the namespace, finds
    // nothing to change and answers without writing.
    let update = r#"{"removals":[],"updates":{"unsupported":"value"}}"#;
    for (method, uri, body, snapshot_reads) in [
        ("GET", namespace, "", 4),
        ("GET", namespace, "", 0),
        ("GET", "/v1/arco/namespaces", "", 0),
        ("POST", properties, update, 4),
        ("GET", namespace, "", 0),
    ] {
        backend.clear_operations();
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header("X-Tenant-Id", "acme")
            .header("X-Workspace-Id", "analytics")
            .header("Content-Type", "application/json")
            .body(Body::from(body))
            .expect("request");
        let response = app.clone().oneshot(request).await.expect("response");
        assert_eq!(response.status(), StatusCode::OK, "{method} {uri}");
        let gets = backend.operations().into_iter().filter_map(|op| match op {
            StorageOp::Get { path } => Some(path),
            _ => None,
        });
        let gets = gets.collect::<Vec<_>>();
        let count = |suffix: &str| gets.iter().filter(|path| path.ends_with(suffix)).count();
        assert_eq!(count(".parquet"), snapshot_reads, "{method} {uri}");
        assert_eq!(count("/catalog.pointer.json"), 1, "{method} {uri}");
    }
}
