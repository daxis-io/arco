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

/// alice creates a catalog or namespace on every protocol, so she administers
/// the metastore.
async fn seed_admin(backend: &Arc<dyn StorageBackend>) {
    arco_test_utils::seed_metastore_admin(&storage(backend, WORKSPACE), "alice").await;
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
    seed_admin(&backend).await;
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
    seed_admin(&backend).await;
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
        seed_admin(&backend).await;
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

/// Every object in the backend, by key.
async fn objects(backend: &Arc<dyn StorageBackend>) -> std::collections::BTreeMap<String, Bytes> {
    let mut out = std::collections::BTreeMap::new();
    for meta in backend.list("").await.expect("list") {
        let bytes = backend.get(&meta.path).await.expect("get");
        out.insert(meta.path, bytes);
    }
    out
}

/// Places a refusing marker in the analytics scope: `higher-writer`,
/// `invalid`, or (any other case) a marker copied from another scope.
async fn place_refusing_marker(backend: &Arc<dyn StorageBackend>, case: &str) {
    let scope = storage(backend, WORKSPACE);
    let bytes = match case {
        "higher-writer" => {
            publish_format_marker(&scope, &marker(WORKSPACE))
                .await
                .expect("publish");
            return;
        }
        "invalid" => Bytes::from_static(b"{\"version\": 9}"),
        _ => {
            let other = storage(backend, "other");
            publish_format_marker(&other, &marker("other"))
                .await
                .expect("publish other");
            other.get_raw(FORMAT_MARKER_PATH).await.expect("bytes")
        }
    };
    scope
        .put_raw(FORMAT_MARKER_PATH, bytes, WritePrecondition::DoesNotExist)
        .await
        .expect("place marker");
}

async fn keyed(router: &Router, uri: &str, key: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header("X-User-Id", "alice")
        .header("Idempotency-Key", key)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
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

/// P2a review round 2 (blocker 2): a keyed native create in a scope whose
/// marker this binary cannot write is refused before its idempotency claim,
/// so nothing is written and a retry is refused the same way.
#[tokio::test]
async fn refused_keyed_native_creates_write_no_claim() {
    for case in ["higher-writer", "invalid", "foreign"] {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let router = router(&backend);
        // alice may create tables in sales.raw, so an authorized request reaches
        // the format gate under test.
        arco_test_utils::seed_table_creator(&storage(&backend, WORKSPACE), "sales", "raw", "alice")
            .await;
        place_refusing_marker(&backend, case).await;
        let before = objects(&backend).await;
        for attempt in 0..2 {
            for (uri, key, body) in [
                (
                    "/api/v1/catalogs",
                    "0190d2a0-0000-7000-8000-0000000000c1",
                    json!({"name": "sales"}),
                ),
                (
                    "/api/v1/catalogs/sales/schemas",
                    "0190d2a0-0000-7000-8000-0000000000c2",
                    json!({"name": "raw"}),
                ),
                (
                    "/api/v1/catalogs/sales/schemas/raw/tables",
                    "0190d2a0-0000-7000-8000-0000000000c3",
                    json!({"name": "events", "columns": []}),
                ),
            ] {
                let (status, body) = keyed(&router, uri, key, body).await;
                assert_eq!(
                    status,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{case} attempt {attempt} {uri}: {body}"
                );
            }
            assert_eq!(
                objects(&backend).await,
                before,
                "{case} attempt {attempt}: nothing is written"
            );
        }
    }
}

/// P2a review round 2 (blocker 3): under a refusing marker, write resolution
/// on a fresh scope and a Unity Catalog credential read leave storage byte
/// for byte unchanged: no constructor initializes or writes before the gate,
/// and reads never initialize.
#[tokio::test]
async fn refused_write_resolution_and_uc_credential_reads_write_nothing() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let router = router(&backend);
    let table_id = "0190d2a0-0000-7000-8000-0000000000d4";
    arco_test_utils::seed_table_owner(&storage(&backend, WORKSPACE), table_id, "alice").await;
    arco_catalog::metastore::publish::publish_current_metastore_projection(
        &storage(&backend, WORKSPACE),
        &arco_catalog::metastore::projections::ProjectionRegistry::default(),
    )
    .await
    .expect("publish governance projection");
    publish_format_marker(&storage(&backend, WORKSPACE), &marker(WORKSPACE))
        .await
        .expect("publish");
    let before = objects(&backend).await;

    let (status, body) = call(
        &router,
        Method::POST,
        "/api/v1/namespaces",
        Some(json!({"name": "fresh"})),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(objects(&backend).await, before, "write resolution");

    let (status, body) = call(
        &router,
        Method::POST,
        "/api/2.1/unity-catalog/temporary-table-credentials",
        Some(json!({"table_id": table_id, "operation": "READ"})),
    )
    .await;
    // Authorization passed and the read reached the catalog constructor: the
    // fresh scope has no catalog manifest, so the read-only constructor finds
    // nothing (an initializing one would have written the manifests).
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(objects(&backend).await, before, "UC credential read");
}

/// Refuses every operation on the marker key and serves everything else.
struct MarkerRefusingBackend {
    inner: Arc<MemoryBackend>,
}

impl MarkerRefusingBackend {
    fn refuse(path: &str) -> arco_core::Result<()> {
        if path.ends_with(FORMAT_MARKER_PATH) {
            Err(arco_core::Error::storage("access denied"))
        } else {
            Ok(())
        }
    }
}

#[async_trait::async_trait]
impl StorageBackend for MarkerRefusingBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        Self::refuse(path)?;
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: std::ops::Range<u64>) -> arco_core::Result<Bytes> {
        Self::refuse(path)?;
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<arco_core::storage::WriteResult> {
        Self::refuse(path)?;
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        Self::refuse(path)?;
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<arco_core::storage::ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<arco_core::storage::ObjectMeta>> {
        Self::refuse(path)?;
        self.inner.head(path).await
    }

    async fn signed_url(
        &self,
        path: &str,
        expiry: std::time::Duration,
    ) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// P2a review round 2 (blocker 4): a deployment that cannot read the marker
/// key is refused with the documented error that names the key, on reads
/// and writes, with no other side effect. "Cannot read" is never "no
/// marker".
#[tokio::test]
async fn an_unreadable_marker_is_the_documented_error_with_no_side_effect() {
    let inner = Arc::new(MemoryBackend::new());
    let backend: Arc<dyn StorageBackend> = Arc::new(MarkerRefusingBackend {
        inner: Arc::clone(&inner),
    });
    let router = router(&backend);
    let unrestricted: Arc<dyn StorageBackend> = inner;
    let before = objects(&unrestricted).await;
    for (method, uri, body) in [
        (Method::GET, "/api/v1/catalogs", None),
        (
            Method::POST,
            "/api/v1/catalogs",
            Some(json!({"name": "sales"})),
        ),
    ] {
        let (status, body) = call(&router, method, uri, body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}: {body}");
        assert_eq!(body["code"], "FORMAT_MARKER_UNREADABLE", "{uri}: {body}");
        assert!(
            body["message"]
                .as_str()
                .is_some_and(|message| message.contains(FORMAT_MARKER_PATH)),
            "{body}"
        );
    }
    let (status, body) = call(&router, Method::GET, "/iceberg/v1/arco/namespaces", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .is_some_and(|message| message.starts_with("FORMAT_MARKER_UNREADABLE:")),
        "{body}"
    );
    assert_eq!(objects(&unrestricted).await, before, "no side effect");
}

/// P2a review round 2 (blocker 5): Iceberg keeps the spec `type` and status
/// and carries the exact stable code `CATALOG_AUTHORITY_UNSUPPORTED_FORMAT`
/// as the message prefix.
#[tokio::test]
async fn iceberg_refusals_carry_the_stable_code() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let router = router(&backend);
    seed_admin(&backend).await;
    publish_format_marker(&storage(&backend, WORKSPACE), &marker(WORKSPACE))
        .await
        .expect("publish");
    let (status, body) = call(
        &router,
        Method::POST,
        "/iceberg/v1/arco/namespaces",
        Some(json!({"namespace": ["ice"], "properties": {}})),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(
        body["error"]["type"], "ServiceUnavailableException",
        "{body}"
    );
    assert_eq!(body["error"]["code"], 503, "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .is_some_and(|message| message.starts_with("CATALOG_AUTHORITY_UNSUPPORTED_FORMAT:")),
        "{body}"
    );
}

/// P2a review round 3 (blocker 3): the lineage route checks the scope's
/// marker before it initializes the catalog writer (which writes manifests),
/// and its refusal is the same 503 as every other write path. Storage stays
/// byte for byte unchanged, on a fresh scope too.
#[tokio::test]
async fn lineage_writes_are_refused_before_the_writer_initializes() {
    for case in ["higher-writer", "invalid", "foreign"] {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let router = router(&backend);
        // alice may create tables in sales.raw, so an authorized request reaches
        // the format gate under test.
        arco_test_utils::seed_table_creator(&storage(&backend, WORKSPACE), "sales", "raw", "alice")
            .await;
        place_refusing_marker(&backend, case).await;
        let before = objects(&backend).await;
        let (status, body) = call(
            &router,
            Method::POST,
            "/api/v1/lineage/edges",
            Some(json!({"edges": [{
                "source_id": "table-a",
                "target_id": "table-b",
                "edge_type": "derives_from",
            }]})),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{case}: {body}");
        assert_eq!(
            objects(&backend).await,
            before,
            "{case}: nothing is written"
        );
    }
}
