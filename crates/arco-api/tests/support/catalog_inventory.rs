use std::sync::Arc;

use anyhow::{Context, Result};
use axum::body::Body;
use axum::http::{Method, Request, header};

use arco_api::server::ServerBuilder;
use arco_core::storage::MemoryBackend;

/// Principal that administers the test tenant's workspaces, so table DDL in the
/// seeded inventory fixtures is authorized (ADR-045 section 3.5).
pub const ADMIN_PRINCIPAL: &str = "user_inventory_admin";

#[allow(
    clippy::expect_used,
    reason = "fixture scope for fixed test identifiers"
)]
pub fn test_router_with_backend() -> (axum::Router, Arc<MemoryBackend>) {
    let backend = Arc::new(MemoryBackend::new());
    for workspace in ["test-workspace", "analytics", "other-workspace"] {
        let storage = arco_core::ScopedStorage::new(backend.clone(), "test-tenant", workspace)
            .expect("fixture scope");
        futures::executor::block_on(arco_test_utils::seed_metastore_admin(
            &storage,
            ADMIN_PRINCIPAL,
        ));
    }
    let router = ServerBuilder::new()
        .debug(true)
        .storage_backend(backend.clone())
        .build()
        .test_router();
    (router, backend)
}

pub mod helpers {
    use super::*;

    pub fn make_request(
        method: Method,
        uri: &str,
        body: Option<serde_json::Value>,
    ) -> Result<Request<Body>> {
        make_request_with_scope(method, uri, "test-tenant", "test-workspace", body)
    }

    /// Builds a scoped request with no principal, so a create takes the ownerless
    /// path that records its `would_deny` (ADR-045 section 4.1).
    #[allow(
        dead_code,
        reason = "used by the storage trace test, which includes this module by path"
    )]
    pub fn make_anonymous_request(
        method: Method,
        uri: &str,
        body: Option<serde_json::Value>,
    ) -> Result<Request<Body>> {
        let body = match body {
            Some(value) => {
                Body::from(serde_json::to_vec(&value).context("serialize request body")?)
            }
            None => Body::empty(),
        };
        Request::builder()
            .method(method)
            .uri(uri)
            .header("X-Tenant-Id", "test-tenant")
            .header("X-Workspace-Id", "test-workspace")
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .context("build request")
    }

    pub fn make_request_with_scope(
        method: Method,
        uri: &str,
        tenant: &str,
        workspace: &str,
        body: Option<serde_json::Value>,
    ) -> Result<Request<Body>> {
        let body = match body {
            Some(value) => {
                Body::from(serde_json::to_vec(&value).context("serialize request body")?)
            }
            None => Body::empty(),
        };
        Request::builder()
            .method(method)
            .uri(uri)
            .header("X-Tenant-Id", tenant)
            .header("X-Workspace-Id", workspace)
            .header("X-User-Id", ADMIN_PRINCIPAL)
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .context("build request")
    }
}
