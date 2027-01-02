//! Signed URL publication and security tests.
//!
//! Tests the Arco-owned catalog and URL path:
//! 1. Create namespace and register table (via API)
//! 2. Mint signed URLs for catalog domain
//! 3. Verify a minted URL serves the published Parquet bytes
//!
//! Also tests signed URL security invariants:
//! - Path traversal rejection
//! - Non-allowlist path rejection
//! - TTL bounding
//! - Domain validation

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking. clippy.toml scopes the restriction lints out of #[test] fns;
// this header extends the same policy to this file's shared helpers.
#![allow(clippy::print_stderr)]

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tower::ServiceExt;

use arco_api::config::{Config, CorsConfig};
use arco_api::server::Server;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_test_utils::http_signed_url::HttpSignedUrlBackend;

// ============================================================================
// Test Config Helper
// ============================================================================

fn test_config() -> Config {
    Config {
        http_port: 0,
        grpc_port: 0,
        debug: true, // Enable header-based auth for tests
        cors: CorsConfig {
            allowed_origins: vec!["*".to_string()], // Enable CORS for tests
            max_age_seconds: 3600,
        },
        ..Config::default()
    }
}

#[derive(Clone)]
struct DummyHttpSignedUrlBackend {
    inner: Arc<dyn StorageBackend>,
    signed_url_calls: Arc<AtomicUsize>,
}

impl DummyHttpSignedUrlBackend {
    fn new(inner: Arc<dyn StorageBackend>) -> Self {
        Self {
            inner,
            signed_url_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn signed_url_for(path: &str, expiry: Duration) -> String {
        let expires = expiry.as_secs();
        format!("http://signed-url.invalid/objects/{path}?expires={expires}&sig=dummy")
    }

    fn signed_url_calls(&self) -> usize {
        self.signed_url_calls.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl StorageBackend for DummyHttpSignedUrlBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.signed_url_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Self::signed_url_for(path, expiry))
    }
}

fn is_local_bind_not_permitted(err: &arco_core::Error) -> bool {
    let arco_core::Error::Storage { message, .. } = err else {
        return false;
    };
    if !message.contains("failed to bind http signed-url listener") {
        return false;
    }
    message.contains("Operation not permitted") || message.contains("Permission denied")
}

async fn test_router() -> Result<axum::Router> {
    let inner = Arc::new(MemoryBackend::new());
    let backend: Arc<dyn StorageBackend> = match HttpSignedUrlBackend::new(inner.clone()).await {
        Ok(backend) => Arc::new(backend),
        Err(err) if is_local_bind_not_permitted(&err) => {
            Arc::new(DummyHttpSignedUrlBackend::new(inner.clone()))
        }
        Err(err) => return Err(anyhow::Error::new(err)).context("create HttpSignedUrlBackend"),
    };
    seed_browser_admin(&inner).await?;
    Ok(Server::with_storage_backend(test_config(), backend).test_router())
}

/// Like [`test_router`], but also exposes the underlying storage so tests can
/// resolve the manifest allowlist. Falls back to the dummy signed-url backend
/// when the environment forbids binding a local listener.
async fn test_router_with_fallback_storage() -> Result<(axum::Router, Arc<MemoryBackend>)> {
    let inner = Arc::new(MemoryBackend::new());
    let backend: Arc<dyn StorageBackend> = match HttpSignedUrlBackend::new(inner.clone()).await {
        Ok(backend) => Arc::new(backend),
        Err(err) if is_local_bind_not_permitted(&err) => {
            Arc::new(DummyHttpSignedUrlBackend::new(inner.clone()))
        }
        Err(err) => return Err(anyhow::Error::new(err)).context("create HttpSignedUrlBackend"),
    };
    seed_browser_admin(&inner).await?;
    Ok((
        Server::with_storage_backend(test_config(), backend).test_router(),
        inner,
    ))
}

/// The publication fixtures create namespaces and tables as this administrator.
async fn seed_browser_admin(storage: &Arc<MemoryBackend>) -> Result<()> {
    arco_test_utils::seed_metastore_admin(
        &arco_core::ScopedStorage::new(storage.clone(), "test-tenant", "test-workspace")?,
        BROWSER_ADMIN,
    )
    .await;
    Ok(())
}

async fn test_router_with_storage() -> Result<Option<(axum::Router, Arc<MemoryBackend>)>> {
    let inner = Arc::new(MemoryBackend::new());
    seed_browser_admin(&inner).await?;
    let backend = match HttpSignedUrlBackend::new(inner.clone()).await {
        Ok(backend) => Arc::new(backend),
        Err(err) if is_local_bind_not_permitted(&err) => {
            eprintln!("skipping HTTP signed-url tests (bind not permitted): {err}");
            return Ok(None);
        }
        Err(err) => return Err(anyhow::Error::new(err)).context("create HttpSignedUrlBackend"),
    };
    let router = Server::with_storage_backend(test_config(), backend).test_router();
    Ok(Some((router, inner)))
}

fn dummy_router_with_storage() -> (
    axum::Router,
    Arc<MemoryBackend>,
    Arc<DummyHttpSignedUrlBackend>,
) {
    dummy_router_with_config(test_config())
}

fn dummy_router_with_config(
    config: Config,
) -> (
    axum::Router,
    Arc<MemoryBackend>,
    Arc<DummyHttpSignedUrlBackend>,
) {
    let inner = Arc::new(MemoryBackend::new());
    let signer = Arc::new(DummyHttpSignedUrlBackend::new(inner.clone()));
    let backend: Arc<dyn StorageBackend> = signer.clone();
    let router = Server::with_storage_backend(config, backend).test_router();
    (router, inner, signer)
}

// ============================================================================
// Test Request Types
// ============================================================================

#[derive(Debug, Serialize)]
struct CreateNamespaceRequest {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
}

#[derive(Debug, Serialize)]
struct RegisterTableRequest {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    columns: Vec<ColumnDef>,
}

#[derive(Debug, Serialize)]
struct ColumnDef {
    name: String,
    data_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    nullable: Option<bool>,
}

#[derive(Debug, Serialize)]
struct MintUrlsRequest {
    domain: String,
    paths: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ttl_seconds: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct MintUrlsResponse {
    urls: Vec<SignedUrl>,
    ttl_seconds: u64,
}

#[derive(Debug, Deserialize)]
struct SignedUrl {
    path: String,
    url: String,
}

/// API error response (flat structure).
#[derive(Debug, Deserialize)]
struct ApiErrorResponse {
    code: String,
    message: String,
}

// ============================================================================
// Helper Functions
// ============================================================================

/// Administers the test scope, so the lifecycle test may register its table.
const BROWSER_ADMIN: &str = "user_browser_admin";

async fn post_json(
    router: &axum::Router,
    uri: &str,
    body: impl Serialize,
) -> Result<axum::response::Response> {
    post_as(router, uri, body, BROWSER_ADMIN).await
}

async fn post_as(
    router: &axum::Router,
    uri: &str,
    body: impl Serialize,
    principal: &str,
) -> Result<axum::response::Response> {
    let body_bytes = serde_json::to_vec(&body).context("serialize body")?;

    let request = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header("X-Tenant-Id", "test-tenant")
        .header("X-Workspace-Id", "test-workspace")
        .header("X-User-Id", principal)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body_bytes))
        .context("build request")?;

    let response = router
        .clone()
        .oneshot(request)
        .await
        .map_err(|err| match err {})?;
    Ok(response)
}

async fn response_json<T: serde::de::DeserializeOwned>(
    response: axum::response::Response,
) -> Result<T> {
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .context("read body")?;
    serde_json::from_slice(&body)
        .with_context(|| format!("deserialize JSON: {}", String::from_utf8_lossy(&body)))
}

mod authorization {
    use super::*;
    use arco_catalog::manifest::DomainManifestPointer;
    use arco_core::audit::{AuditAction, AuditEmitter, TestAuditSink};
    use arco_core::{CatalogDomain, CatalogPaths, ControlPlaneScope, ScopedStorage};
    use arco_test_utils::{StorageOp, TracingMemoryBackend, seed_grant, seed_principal};

    const MEMBER: &str = "user_member";

    // Use the reader's versioned legacy allowlist for Tier 1 and a published
    // snapshot path for executions. No execution compaction is needed.
    async fn publish(
        storage: &ScopedStorage,
        domain: CatalogDomain,
        version: u64,
    ) -> Result<String> {
        let manifest_path = if domain == CatalogDomain::Executions {
            CatalogPaths::domain_manifest(domain)
        } else {
            let pointer = storage
                .get_raw(&CatalogPaths::domain_manifest_pointer(domain))
                .await?;
            serde_json::from_slice::<DomainManifestPointer>(&pointer)?.manifest_path
        };
        let mut manifest: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(&storage.get_raw(&manifest_path).await?)?;
        manifest.insert("snapshotVersion".into(), version.into());
        if domain == CatalogDomain::Executions {
            manifest.insert(
                "snapshotPath".into(),
                CatalogPaths::snapshot_file(domain, version, "runs.parquet").into(),
            );
        }
        storage
            .put_raw(
                &manifest_path,
                serde_json::to_vec(&manifest)?.into(),
                WritePrecondition::None,
            )
            .await?;
        let path = arco_catalog::CatalogReader::new(storage.clone())
            .get_mintable_paths(domain)
            .await?
            .pop()
            .context("published path")?;
        storage
            .put_raw(
                &path,
                Bytes::from_static(b"fixture"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        Ok(path)
    }

    async fn mint(
        router: &axum::Router,
        principal: &str,
        domain: &str,
        path: &str,
    ) -> Result<(StatusCode, Bytes)> {
        let response = post_as(
            router,
            "/api/v1/browser/urls",
            serde_json::json!({"domain": domain, "paths": [path]}),
            principal,
        )
        .await?;
        Ok((
            response.status(),
            axum::body::to_bytes(response.into_body(), 8192).await?,
        ))
    }

    fn assert_no_manifest_reads(backend: &TracingMemoryBackend) {
        for op in backend.operations() {
            let path = match op {
                StorageOp::Get { path }
                | StorageOp::GetRange { path, .. }
                | StorageOp::Head { path } => path,
                StorageOp::List { prefix } => prefix,
                StorageOp::Put { .. } | StorageOp::Delete { .. } => continue,
            };
            assert!(
                !path.contains("/manifests/"),
                "unexpected manifest access: {path}"
            );
        }
    }

    #[tokio::test]
    async fn hidden_snapshots_are_indistinguishable_before_path_checks() -> Result<()> {
        let backend = Arc::new(TracingMemoryBackend::new());
        let storage = ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
        arco_catalog::Tier1Writer::new(storage.clone())
            .initialize()
            .await?;
        seed_principal(&storage, MEMBER).await;
        let sink = Arc::new(TestAuditSink::new());
        let router = Server::builder()
            .config(test_config())
            .storage_backend(backend.clone())
            .audit_emitter(Arc::new(AuditEmitter::with_test_sink(sink.clone())))
            .build()
            .test_router();
        for domain in [
            CatalogDomain::Catalog,
            CatalogDomain::Lineage,
            CatalogDomain::Search,
        ] {
            let path = publish(&storage, domain, 1).await?;
            backend.clear_operations();
            let hidden = mint(&router, MEMBER, domain.as_str(), &path).await?;
            assert_eq!(hidden.0, StatusCode::NOT_FOUND, "{domain}");
            let invented = ["invented.parquet", "../invalid", "commits.parquet"];
            for other in invented {
                assert_eq!(mint(&router, MEMBER, domain.as_str(), other).await?, hidden);
            }
            assert_no_manifest_reads(&backend);
            let events = sink.events();
            let audit = serde_json::to_string(&events)?;
            for requested in std::iter::once(path.as_str()).chain(invented) {
                assert!(!audit.contains(requested), "requested path in audit");
            }
            let denial = events
                .iter()
                .rev()
                .find(|e| e.action == AuditAction::UrlMintDeny)
                .context("mint denial")?;
            assert_eq!(denial.resource, format!("browser/urls:{domain}"));
            assert_eq!(denial.decision_reason, "metastore_select_required");
        }
        Ok(())
    }

    #[tokio::test]
    async fn metastore_select_allows_protected_domains_but_narrower_grants_do_not() -> Result<()> {
        let (router, inner, signer) = dummy_router_with_storage();
        let storage = ScopedStorage::new(inner, "test-tenant", "test-workspace")?;
        arco_catalog::Tier1Writer::new(storage.clone())
            .initialize()
            .await?;
        let path = publish(&storage, CatalogDomain::Catalog, 1).await?;
        let scope =
            ControlPlaneScope::workspace_alias(storage.tenant_id(), storage.workspace_id())?;
        arco_test_utils::seed_metastore_admin(&storage, BROWSER_ADMIN).await;
        for (principal, id, kind) in [
            (
                "user_table",
                "0190d6a4-0000-7000-8000-000000000001",
                "TABLE",
            ),
            (
                "user_schema",
                "0190d6a4-0000-7000-8000-000000000002",
                "SCHEMA",
            ),
            (
                "user_catalog",
                "0190d6a4-0000-7000-8000-000000000003",
                "CATALOG",
            ),
        ] {
            seed_principal(&storage, principal).await;
            arco_test_utils::seed_securable_owner(&storage, id, kind, BROWSER_ADMIN).await;
            seed_grant(&storage, id, kind, principal, "SELECT").await;
            assert_eq!(
                mint(&router, principal, "CaTaLoG", &path).await?.0,
                StatusCode::NOT_FOUND,
                "{kind}"
            );
        }
        assert_eq!(signer.signed_url_calls(), 0);
        seed_principal(&storage, MEMBER).await;
        seed_grant(
            &storage,
            scope.metastore_id(),
            "METASTORE",
            MEMBER,
            "SELECT",
        )
        .await;
        for principal in [MEMBER, BROWSER_ADMIN] {
            let (status, body) = mint(&router, principal, "CaTaLoG", &path).await?;
            assert_eq!(status, StatusCode::OK);
            let result: MintUrlsResponse = serde_json::from_slice(&body)?;
            assert_eq!(result.urls.first().context("signed URL")?.path, path);
        }
        for domain in [CatalogDomain::Lineage, CatalogDomain::Search] {
            let path = publish(&storage, domain, 1).await?;
            let (status, body) = mint(&router, MEMBER, domain.as_str(), &path).await?;
            assert_eq!(status, StatusCode::OK, "{domain}");
            let result: MintUrlsResponse = serde_json::from_slice(&body)?;
            assert_eq!(result.urls.first().context("signed URL")?.path, path);
        }
        assert_eq!(signer.signed_url_calls(), 4);
        Ok(())
    }

    #[tokio::test]
    async fn refused_batches_spend_only_the_request_quota() -> Result<()> {
        let mut config = test_config();
        // The mint limiter gets half the burst. Four requests fit, with no extra paths.
        config.rate_limit.burst_size = 8;
        config.rate_limit.url_minting_requests_per_minute = 1;
        let (router, inner, signer) = dummy_router_with_config(config);
        seed_browser_admin(&inner).await?;
        let storage = ScopedStorage::new(inner, "test-tenant", "test-workspace")?;
        seed_principal(&storage, MEMBER).await;
        arco_catalog::Tier1Writer::new(storage.clone())
            .initialize()
            .await?;
        let path = publish(&storage, CatalogDomain::Catalog, 1).await?;
        let mut first_body = None;
        for count in [0, 26, 2] {
            let batch: Vec<_> = (0..count).map(|i| format!("file-{i}.parquet")).collect();
            let response = post_as(
                &router,
                "/api/v1/browser/urls",
                serde_json::json!({"domain": "catalog", "paths": batch}),
                MEMBER,
            )
            .await?;
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
            let body = axum::body::to_bytes(response.into_body(), 8192).await?;
            assert_eq!(first_body.get_or_insert_with(|| body.clone()), &body);
            assert_eq!(
                serde_json::from_slice::<ApiErrorResponse>(&body)?.message,
                "Snapshot not found"
            );
        }
        assert_eq!(
            mint(&router, BROWSER_ADMIN, "catalog", &path).await?.0,
            StatusCode::OK
        );
        assert_eq!(
            mint(&router, BROWSER_ADMIN, "catalog", &path).await?.0,
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(signer.signed_url_calls(), 1);
        Ok(())
    }

    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn stale_permission_view_returns_503_before_manifest_reads() -> Result<()> {
        use arco_catalog::authz::compiler::CompiledPermissionSet;

        struct Stale;
        #[async_trait::async_trait]
        impl arco_uc::CompiledPermissionSource for Stale {
            async fn compiled_permissions(
                &self,
                _tenant: &str,
                _workspace: &str,
            ) -> arco_catalog::Result<Arc<CompiledPermissionSet>> {
                Ok(Arc::new(CompiledPermissionSet::new(
                    "event_1",
                    "groups",
                    false,
                    vec![],
                )))
            }
        }

        let backend = Arc::new(TracingMemoryBackend::new());
        let sink = Arc::new(TestAuditSink::new());
        let router = Server::builder()
            .config(test_config())
            .storage_backend(backend.clone())
            .audit_emitter(Arc::new(AuditEmitter::with_test_sink(sink.clone())))
            .build()
            .test_router_with_catalog_permissions(Arc::new(Stale));
        let (status, body) = mint(&router, MEMBER, "catalog", "hidden.parquet").await?;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            serde_json::from_slice::<ApiErrorResponse>(&body)?.code,
            "TABLE_AUTHORIZATION_UNAVAILABLE"
        );
        assert_no_manifest_reads(&backend);
        let events = sink.events();
        assert!(
            events
                .iter()
                .any(|event| event.action == AuditAction::UrlMintDeny
                    && event.decision_reason == "table_authorization_unavailable")
        );
        assert!(!serde_json::to_string(&events)?.contains("hidden.parquet"));
        Ok(())
    }

    #[tokio::test]
    async fn unavailable_view_blocks_catalog_but_executions_needs_no_grant() -> Result<()> {
        let backend = Arc::new(TracingMemoryBackend::new());
        let storage = ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
        arco_catalog::Tier1Writer::new(storage.clone())
            .initialize()
            .await?;
        seed_principal(&storage, MEMBER).await;
        let catalog = publish(&storage, CatalogDomain::Catalog, 1).await?;
        let executions = publish(&storage, CatalogDomain::Executions, 1).await?;
        backend.inject_failure("tenant=test-tenant/workspace=test-workspace/ledger/");
        let router = Server::with_storage_backend(test_config(), backend.clone()).test_router();
        backend.clear_operations();
        let (status, body) = mint(&router, MEMBER, "catalog", &catalog).await?;
        assert_no_manifest_reads(&backend);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            serde_json::from_slice::<ApiErrorResponse>(&body)?.code,
            "TABLE_AUTHORIZATION_UNAVAILABLE"
        );
        assert_eq!(
            mint(&router, MEMBER, "executions", &executions).await?.0,
            StatusCode::OK
        );
        Ok(())
    }

    #[tokio::test]
    async fn metastore_admin_grant_does_not_cross_workspaces() -> Result<()> {
        let backend = Arc::new(TracingMemoryBackend::new());
        let signer = Arc::new(DummyHttpSignedUrlBackend::new(backend.clone()));
        let router = Server::with_storage_backend(test_config(), signer.clone()).test_router();
        let other = ScopedStorage::new(backend.clone(), "test-tenant", "other-workspace")?;
        let requested = ScopedStorage::new(backend.clone(), "test-tenant", "test-workspace")?;
        arco_test_utils::seed_metastore_admin(&other, BROWSER_ADMIN).await;
        seed_principal(&requested, BROWSER_ADMIN).await;
        arco_catalog::Tier1Writer::new(requested.clone())
            .initialize()
            .await?;
        let path = publish(&requested, CatalogDomain::Catalog, 1).await?;
        backend.clear_operations();
        let (status, body) = mint(&router, BROWSER_ADMIN, "catalog", &path).await?;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            serde_json::from_slice::<ApiErrorResponse>(&body)?.message,
            "Snapshot not found"
        );
        assert_eq!(signer.signed_url_calls(), 0);
        assert_no_manifest_reads(&backend);
        Ok(())
    }

    #[tokio::test]
    async fn workspace_allowlist_rejects_a_path_published_only_elsewhere() -> Result<()> {
        let (router, inner, signer) = dummy_router_with_storage();
        seed_browser_admin(&inner).await?;
        let here = ScopedStorage::new(inner.clone(), "test-tenant", "test-workspace")?;
        let other = ScopedStorage::new(inner, "test-tenant", "other-workspace")?;
        arco_catalog::Tier1Writer::new(here).initialize().await?;
        arco_catalog::Tier1Writer::new(other.clone())
            .initialize()
            .await?;
        let path = publish(&other, CatalogDomain::Catalog, 2).await?;
        assert_eq!(
            mint(&router, BROWSER_ADMIN, "catalog", &path).await?.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(signer.signed_url_calls(), 0);
        Ok(())
    }
}

// ============================================================================
// Signed URL Publication Tests (Task 5.2)
// ============================================================================

mod signed_url_publication {
    use super::*;

    #[tokio::test]
    async fn test_catalog_signed_url_full_lifecycle() -> Result<()> {
        // This test verifies Arco's catalog publication and URL contract:
        // 1. Initialize catalog by creating a namespace
        // 2. Register a table with columns
        // 3. Mint signed URLs for the catalog domain
        // 4. Fetch a byte range from the published Parquet file

        use arco_catalog::CatalogReader;
        use arco_core::CatalogDomain;
        use arco_core::ScopedStorage;
        let Some((router, inner)) = test_router_with_storage().await? else {
            // This environment does not allow binding to localhost, so we can't
            // validate the HTTP signed-URL path. The signed URL
            // minting security tests still run using a dummy backend.
            return Ok(());
        };

        // Step 1: Create namespace (initializes catalog + writes snapshot v2)
        let create_ns = CreateNamespaceRequest {
            name: "test_ns".to_string(),
            description: Some("Test namespace".to_string()),
        };
        let response = post_json(&router, "/api/v1/namespaces", &create_ns).await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        // Step 2: Register a table (writes snapshot v3)
        let register_table = RegisterTableRequest {
            name: "test_table".to_string(),
            description: Some("Test table".to_string()),
            columns: vec![
                ColumnDef {
                    name: "id".to_string(),
                    data_type: "STRING".to_string(),
                    nullable: Some(false),
                },
                ColumnDef {
                    name: "name".to_string(),
                    data_type: "STRING".to_string(),
                    nullable: Some(true),
                },
            ],
        };
        let response = post_json(
            &router,
            "/api/v1/namespaces/test_ns/tables",
            &register_table,
        )
        .await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        // Determine mintable paths from the manifest allowlist.
        let storage = ScopedStorage::new(inner, "test-tenant", "test-workspace")?;
        let reader = CatalogReader::new(storage);
        let mintable = reader.get_mintable_paths(CatalogDomain::Catalog).await?;

        let namespaces_path = mintable
            .iter()
            .find(|p| p.ends_with("/namespaces.parquet"))
            .cloned()
            .context("namespaces.parquet not mintable")?;
        let _ = mintable
            .iter()
            .find(|p| p.ends_with("/catalogs.parquet"))
            .context("catalogs.parquet not mintable")?;

        // Step 3: Request signed URLs for the catalog domain
        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![namespaces_path.clone()],
            ttl_seconds: Some(300),
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::OK);

        let mint_response: MintUrlsResponse = response_json(response).await?;

        // Verify response structure
        assert_eq!(mint_response.urls.len(), 1);
        assert_eq!(mint_response.ttl_seconds, 300);

        let signed = mint_response
            .urls
            .into_iter()
            .next()
            .context("missing signed url")?;
        assert_eq!(signed.path, namespaces_path);
        assert!(
            signed.url.starts_with("http://"),
            "expected http signed url"
        );

        assert!(
            signed.url.contains("/objects/"),
            "expected signed URL path to include /objects/"
        );

        let response = reqwest::Client::new()
            .get(&signed.url)
            .header(header::RANGE, "bytes=0-3")
            .timeout(Duration::from_secs(30))
            .send()
            .await
            .context("fetch published Parquet header")?;
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.bytes().await?, Bytes::from_static(b"PAR1"));

        Ok(())
    }

    #[tokio::test]
    async fn test_signed_url_empty_catalog() -> Result<()> {
        let router = test_router().await?;

        // Catalog isn't initialized (no manifests), so minting should fail.
        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec!["snapshots/catalog/v1/namespaces.parquet".to_string()],
            ttl_seconds: None,
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        Ok(())
    }

    #[tokio::test]
    async fn test_signed_url_different_domains() -> Result<()> {
        let router = test_router().await?;

        // Initialize catalog
        let create_ns = CreateNamespaceRequest {
            name: "domain_test_ns".to_string(),
            description: None,
        };
        let response = post_json(&router, "/api/v1/namespaces", &create_ns).await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        // Test each valid domain
        for domain in ["catalog", "lineage", "executions", "search"] {
            let mint_req = MintUrlsRequest {
                domain: domain.to_string(),
                paths: vec![], // Empty paths should be OK (nothing to mint)
                ttl_seconds: None,
            };
            let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
            assert_eq!(
                response.status(),
                StatusCode::OK,
                "domain {domain} should be valid"
            );
        }

        Ok(())
    }
}

// ============================================================================
// Signed URL Security Tests (Task 5.3)
// ============================================================================

mod signed_url_security {
    use super::*;

    #[tokio::test]
    async fn test_path_traversal_rejected() -> Result<()> {
        let router = test_router().await?;

        // Path traversal should be rejected BEFORE any I/O
        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec!["../../../etc/passwd".to_string()],
            ttl_seconds: None,
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;

        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        let error: ApiErrorResponse = response_json(response).await?;
        assert_eq!(error.code, "FORBIDDEN");
        assert!(
            error
                .message
                .to_ascii_lowercase()
                .contains("path traversal"),
            "unexpected error message: {}",
            error.message
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_path_traversal_various_patterns() -> Result<()> {
        let router = test_router().await?;

        let traversal_patterns = vec![
            "../secret",
            "foo/../../../bar",
            "..%2F..%2Fetc",
            "snapshots/catalog/v1/../../ledger/events.json",
        ];

        for pattern in traversal_patterns {
            let mint_req = MintUrlsRequest {
                domain: "catalog".to_string(),
                paths: vec![pattern.to_string()],
                ttl_seconds: None,
            };
            let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
            assert_eq!(
                response.status(),
                StatusCode::FORBIDDEN,
                "pattern '{pattern}' should be rejected"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_unknown_domain_rejected() -> Result<()> {
        let router = test_router().await?;

        let mint_req = MintUrlsRequest {
            domain: "invalid_domain".to_string(),
            paths: vec!["some/path.parquet".to_string()],
            ttl_seconds: None,
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let error: ApiErrorResponse = response_json(response).await?;
        assert_eq!(error.code, "BAD_REQUEST");
        Ok(())
    }

    #[tokio::test]
    async fn test_ttl_bounded_to_maximum() -> Result<()> {
        use arco_catalog::CatalogReader;
        use arco_core::{CatalogDomain, ScopedStorage};

        let Some((router, inner)) = test_router_with_storage().await? else {
            return Ok(());
        };

        // Initialize catalog first.
        let create_ns = CreateNamespaceRequest {
            name: "ttl_test_ns".to_string(),
            description: None,
        };
        let response = post_json(&router, "/api/v1/namespaces", &create_ns).await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        let storage = ScopedStorage::new(inner, "test-tenant", "test-workspace")?;
        let reader = CatalogReader::new(storage);
        let mintable = reader.get_mintable_paths(CatalogDomain::Catalog).await?;
        let namespaces_path = mintable
            .iter()
            .find(|p| p.ends_with("/namespaces.parquet"))
            .cloned()
            .context("namespaces.parquet not mintable")?;

        // Request with excessive TTL (2 hours = 7200 seconds)
        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![namespaces_path],
            ttl_seconds: Some(7200), // Exceeds MAX_TTL_SECONDS (3600)
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::OK);

        let mint_response: MintUrlsResponse = response_json(response).await?;
        assert_eq!(mint_response.ttl_seconds, 3600);
        Ok(())
    }

    #[tokio::test]
    async fn test_ttl_default_applied() -> Result<()> {
        use arco_catalog::CatalogReader;
        use arco_core::{CatalogDomain, ScopedStorage};

        let Some((router, inner)) = test_router_with_storage().await? else {
            return Ok(());
        };

        // Initialize catalog.
        let create_ns = CreateNamespaceRequest {
            name: "default_ttl_ns".to_string(),
            description: None,
        };
        let response = post_json(&router, "/api/v1/namespaces", &create_ns).await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        let storage = ScopedStorage::new(inner, "test-tenant", "test-workspace")?;
        let reader = CatalogReader::new(storage);
        let mintable = reader.get_mintable_paths(CatalogDomain::Catalog).await?;
        let namespaces_path = mintable
            .iter()
            .find(|p| p.ends_with("/namespaces.parquet"))
            .cloned()
            .context("namespaces.parquet not mintable")?;

        // Request without TTL
        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![namespaces_path],
            ttl_seconds: None,
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::OK);

        let mint_response: MintUrlsResponse = response_json(response).await?;
        assert_eq!(mint_response.ttl_seconds, 900);
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_paths_are_signed_once() -> Result<()> {
        use arco_catalog::CatalogReader;
        use arco_core::{CatalogDomain, ScopedStorage};

        let (router, inner, signer) = dummy_router_with_storage();
        seed_browser_admin(&inner).await?;
        let create_ns = CreateNamespaceRequest {
            name: "dedup_test_ns".to_string(),
            description: None,
        };
        let response = post_json(&router, "/api/v1/namespaces", &create_ns).await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        let storage = ScopedStorage::new(inner, "test-tenant", "test-workspace")?;
        let reader = CatalogReader::new(storage);
        let path = reader
            .get_mintable_paths(CatalogDomain::Catalog)
            .await?
            .into_iter()
            .find(|path| path.ends_with("/namespaces.parquet"))
            .context("namespaces.parquet not mintable")?;

        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![path.clone(); 25],
            ttl_seconds: Some(300),
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::OK);

        let mint_response: MintUrlsResponse = response_json(response).await?;
        assert_eq!(mint_response.urls.len(), 1);
        let url_entry = mint_response
            .urls
            .into_iter()
            .next()
            .context("missing signed URL")?;
        assert_eq!(url_entry.path, path);
        assert_eq!(signer.signed_url_calls(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn submitted_path_count_above_limit_is_rejected_before_signing() -> Result<()> {
        use arco_catalog::CatalogReader;
        use arco_core::{CatalogDomain, ScopedStorage};

        let (router, inner, signer) = dummy_router_with_storage();
        seed_browser_admin(&inner).await?;
        let create_ns = CreateNamespaceRequest {
            name: "cap_test_ns".to_string(),
            description: None,
        };
        let response = post_json(&router, "/api/v1/namespaces", &create_ns).await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        let storage = ScopedStorage::new(inner, "test-tenant", "test-workspace")?;
        let reader = CatalogReader::new(storage);
        let path = reader
            .get_mintable_paths(CatalogDomain::Catalog)
            .await?
            .into_iter()
            .find(|path| path.ends_with("/namespaces.parquet"))
            .context("namespaces.parquet not mintable")?;

        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![path; 26],
            ttl_seconds: Some(300),
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(signer.signed_url_calls(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn url_minting_rate_limit_charges_each_unique_path() -> Result<()> {
        use arco_catalog::CatalogReader;
        use arco_core::{CatalogDomain, ScopedStorage};

        let mut config = test_config();
        config.rate_limit.url_minting_requests_per_minute = 100;
        config.rate_limit.burst_size = 8;
        let (router, inner, _signer) = dummy_router_with_config(config);
        seed_browser_admin(&inner).await?;

        let create_ns = CreateNamespaceRequest {
            name: "weighted_limit_test_ns".to_string(),
            description: None,
        };
        let response = post_json(&router, "/api/v1/namespaces", &create_ns).await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        let storage = ScopedStorage::new(inner, "test-tenant", "test-workspace")?;
        let reader = CatalogReader::new(storage);
        let paths: Vec<String> = reader
            .get_mintable_paths(CatalogDomain::Catalog)
            .await?
            .into_iter()
            .take(4)
            .collect();
        assert_eq!(paths.len(), 4, "fixture must expose four mintable paths");
        let first_path = paths.first().cloned().context("missing first path")?;

        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: paths.clone(),
            ttl_seconds: Some(300),
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::OK);

        let next_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![first_path],
            ttl_seconds: Some(300),
        };
        let response = post_json(&router, "/api/v1/browser/urls", &next_req).await?;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        Ok(())
    }

    #[tokio::test]
    async fn test_non_allowlist_path_rejected() -> Result<()> {
        let router = test_router().await?;

        // Initialize catalog
        let create_ns = CreateNamespaceRequest {
            name: "allowlist_test_ns".to_string(),
            description: None,
        };
        let response = post_json(&router, "/api/v1/namespaces", &create_ns).await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        // Request a path that's not in the manifest allowlist
        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec!["ledger/catalog/event-001.json".to_string()], // Ledger paths are never mintable
            ttl_seconds: None,
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        let error: ApiErrorResponse = response_json(response).await?;
        assert_eq!(error.code, "FORBIDDEN");
        assert!(
            error.message.contains("manifest allowlist"),
            "unexpected error message: {}",
            error.message
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_manifest_paths_not_mintable() -> Result<()> {
        let router = test_router().await?;

        // Initialize catalog
        let create_ns = CreateNamespaceRequest {
            name: "manifest_test_ns".to_string(),
            description: None,
        };
        let response = post_json(&router, "/api/v1/namespaces", &create_ns).await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        // Try to mint URL for manifest file (security violation)
        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec!["manifests/root.manifest.json".to_string()],
            ttl_seconds: None,
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        Ok(())
    }

    /// Regression for #354: the raw `commits.parquet` artifact carries the
    /// private commit-authority columns (`manifest_id`,
    /// `event_witnesses_json`). Minting a signed URL would expose them, so the
    /// browser route must refuse it with a typed error even
    /// though the manifest snapshot file list contains it - while benign
    /// artifacts from the same snapshot keep minting normally.
    #[tokio::test]
    async fn test_commits_parquet_never_mintable_while_benign_artifacts_still_mint() -> Result<()> {
        use arco_catalog::CatalogReader;
        use arco_core::CatalogDomain;
        use arco_core::ScopedStorage;

        let (router, inner) = test_router_with_fallback_storage().await?;

        // Seed a catalog so the manifest allowlist contains real snapshot files.
        let create_ns = CreateNamespaceRequest {
            name: "redaction_test_ns".to_string(),
            description: None,
        };
        let response = post_json(&router, "/api/v1/namespaces", &create_ns).await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        let storage = ScopedStorage::new(inner, "test-tenant", "test-workspace")?;
        let reader = CatalogReader::new(storage);
        let artifacts = reader
            .get_snapshot_artifact_paths(CatalogDomain::Catalog)
            .await?;
        let commits_path = artifacts
            .iter()
            .find(|p| p.ends_with("/commits.parquet"))
            .cloned()
            .context("commits.parquet must be in the manifest snapshot file list")?;
        let mintable = reader.get_mintable_paths(CatalogDomain::Catalog).await?;
        assert!(
            !mintable.iter().any(|p| p == &commits_path),
            "the reader must keep the internal artifact out of the mint allowlist: {mintable:?}"
        );
        let namespaces_path = mintable
            .iter()
            .find(|p| p.ends_with("/namespaces.parquet"))
            .cloned()
            .context("namespaces.parquet not mintable")?;

        // The raw commits artifact is refused with the typed projection error.
        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![commits_path.clone()],
            ttl_seconds: Some(300),
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let error: ApiErrorResponse = response_json(response).await?;
        assert_eq!(error.code, "PROJECTION_ONLY_ARTIFACT");
        assert!(
            error.message.contains("internal artifact"),
            "denial must identify the protected artifact: {}",
            error.message
        );

        // A batch containing the internal artifact mints nothing.
        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![namespaces_path.clone(), commits_path],
            ttl_seconds: Some(300),
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        // A benign artifact from the same snapshot still mints.
        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![namespaces_path.clone()],
            ttl_seconds: Some(300),
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::OK);
        let mint_response: MintUrlsResponse = response_json(response).await?;
        assert_eq!(mint_response.urls.len(), 1);
        assert_eq!(mint_response.urls[0].path, namespaces_path);
        assert!(!mint_response.urls[0].url.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn test_cross_tenant_paths_not_mintable() -> Result<()> {
        let router = test_router().await?;

        // Initialize catalog so we have a manifest allowlist.
        let create_ns = CreateNamespaceRequest {
            name: "cross_tenant_test_ns".to_string(),
            description: None,
        };
        let response = post_json(&router, "/api/v1/namespaces", &create_ns).await?;
        assert_eq!(response.status(), StatusCode::CREATED);

        // Attempt to mint a scope-prefixed path (should never be allowed).
        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![
                "tenant=other/workspace=other/snapshots/catalog/v1/namespaces.parquet".to_string(),
            ],
            ttl_seconds: None,
        };
        let response = post_json(&router, "/api/v1/browser/urls", &mint_req).await?;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        Ok(())
    }

    #[tokio::test]
    async fn test_missing_tenant_header_rejected() -> Result<()> {
        let router = test_router().await?;

        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![],
            ttl_seconds: None,
        };
        let body_bytes = serde_json::to_vec(&mint_req).context("serialize")?;

        // Request without X-Tenant-Id header
        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/browser/urls")
            .header("X-Workspace-Id", "test-workspace")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body_bytes))
            .context("build request")?;

        let response = router
            .clone()
            .oneshot(request)
            .await
            .map_err(|err| match err {})?;

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        Ok(())
    }

    #[tokio::test]
    async fn test_missing_workspace_header_rejected() -> Result<()> {
        let router = test_router().await?;

        let mint_req = MintUrlsRequest {
            domain: "catalog".to_string(),
            paths: vec![],
            ttl_seconds: None,
        };
        let body_bytes = serde_json::to_vec(&mint_req).context("serialize")?;

        // Request without X-Workspace-Id header
        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/browser/urls")
            .header("X-Tenant-Id", "test-tenant")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body_bytes))
            .context("build request")?;

        let response = router
            .clone()
            .oneshot(request)
            .await
            .map_err(|err| match err {})?;

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        Ok(())
    }
}

// ============================================================================
// CORS Tests (Browser Access)
// ============================================================================

mod cors {
    use super::*;

    #[tokio::test]
    async fn test_cors_preflight() -> Result<()> {
        let router = test_router().await?;

        let request = Request::builder()
            .method(Method::OPTIONS)
            .uri("/api/v1/browser/urls")
            .header("Origin", "http://localhost:3000")
            .header("Access-Control-Request-Method", "POST")
            .header(
                "Access-Control-Request-Headers",
                "content-type,x-tenant-id,x-workspace-id",
            )
            .body(Body::empty())
            .context("build request")?;

        let response = router
            .clone()
            .oneshot(request)
            .await
            .map_err(|err| match err {})?;

        assert!(
            response.status().is_success() || response.status() == StatusCode::NO_CONTENT,
            "preflight should succeed: {}",
            response.status()
        );

        let headers = response.headers();
        assert!(headers.contains_key("access-control-allow-origin"));
        assert!(headers.contains_key("access-control-allow-methods"));
        Ok(())
    }

    #[tokio::test]
    async fn test_cors_headers_on_response() -> Result<()> {
        let router = test_router().await?;

        // Initialize catalog
        let create_ns = CreateNamespaceRequest {
            name: "cors_test_ns".to_string(),
            description: None,
        };

        let body_bytes = serde_json::to_vec(&create_ns).context("serialize")?;

        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/namespaces")
            .header("Origin", "http://localhost:3000")
            .header("X-Tenant-Id", "test-tenant")
            .header("X-Workspace-Id", "test-workspace")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body_bytes))
            .context("build request")?;

        let response = router
            .clone()
            .oneshot(request)
            .await
            .map_err(|err| match err {})?;

        assert!(
            response
                .headers()
                .contains_key("access-control-allow-origin")
        );
        Ok(())
    }
}
