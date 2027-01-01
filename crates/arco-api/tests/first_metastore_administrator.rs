//! The offline command that makes a new metastore's first administrator, and
//! what that principal can then do over HTTP.

use std::process::Command;
use std::sync::Arc;

use anyhow::Result;
use arco_api::config::Config;
use arco_api::server::Server;
use arco_catalog::CatalogError;
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_core::ScopedStorage;
use arco_core::storage::{MemoryBackend, StorageBackend};
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use serde_json::{Value, json};
use tower::ServiceExt as _;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";
const UC: &str = "/api/2.1/unity-catalog";
const ICEBERG: &str = "/iceberg/v1/arco";

fn storage(backend: &Arc<dyn StorageBackend>) -> Result<ScopedStorage> {
    Ok(ScopedStorage::new(Arc::clone(backend), TENANT, WORKSPACE)?)
}

fn router(backend: &Arc<dyn StorageBackend>) -> Router {
    let mut config = Config {
        debug: true,
        ..Config::default()
    };
    config.unity_catalog.enabled = true;
    config.iceberg.enabled = true;
    config.iceberg.allow_namespace_crud = true;
    Server::with_storage_backend(config, Arc::clone(backend)).test_router()
}

async fn post(router: &Router, user: &str, uri: &str, body: &Value) -> Result<StatusCode> {
    let request = Request::builder()
        .method("POST")
        .uri(uri)
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header("X-User-Id", user)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))?;
    Ok(router.clone().oneshot(request).await?.status())
}

/// On an empty deployment nobody may create a catalog until the operator names
/// the first administrator, who then may on every protocol.
#[tokio::test]
async fn the_first_administrator_creates_the_first_catalog_and_schema() -> Result<()> {
    let surfaces = [
        vec![
            ("/api/v1/catalogs".to_string(), json!({"name": "first"})),
            (
                "/api/v1/catalogs/first/schemas".to_string(),
                json!({"name": "one"}),
            ),
        ],
        vec![
            (format!("{UC}/catalogs"), json!({"name": "first"})),
            (
                format!("{UC}/schemas"),
                json!({"name": "one", "catalog_name": "first"}),
            ),
        ],
        // The default catalog comes into being with its first namespace.
        vec![(
            format!("{ICEBERG}/namespaces"),
            json!({"namespace": ["one"], "properties": {}}),
        )],
    ];
    for requests in surfaces {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let router = router(&backend);
        for (uri, body) in &requests {
            let status = post(&router, "alice", uri, body).await?;
            assert_eq!(status, StatusCode::FORBIDDEN, "{uri} before");
        }
        let ledger = MetastoreLedger::new(storage(&backend)?)?;
        assert!(
            ledger
                .grant_first_administrator("alice", "operator")
                .await?
        );
        for (uri, body) in &requests {
            let status = post(&router, "bob", uri, body).await?;
            assert_eq!(status, StatusCode::FORBIDDEN, "{uri} as another principal");
            let status = post(&router, "alice", uri, body).await?;
            assert!(status.is_success(), "{uri}: {status}");
        }
    }
    Ok(())
}

/// It never adds a second administrator, and repeating it changes nothing.
#[tokio::test]
async fn a_metastore_with_an_administrator_is_left_alone() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let ledger = MetastoreLedger::new(storage(&backend)?)?;
    assert!(
        ledger
            .grant_first_administrator("alice", "operator")
            .await?
    );
    let head = ledger.latest_watermark().await?;

    assert!(
        !ledger
            .grant_first_administrator("alice", "operator")
            .await?
    );
    let refused = ledger.grant_first_administrator("bob", "operator").await;
    assert!(
        matches!(refused, Err(CatalogError::PreconditionFailed { .. })),
        "{refused:?}"
    );
    assert_eq!(ledger.latest_watermark().await?, head);
    Ok(())
}

/// A run that stopped after registering the principal is finished by the next.
#[tokio::test]
async fn an_interrupted_run_is_finished_by_the_next() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = storage(&backend)?;
    arco_test_utils::seed_principal(&storage, "alice").await;
    let ledger = MetastoreLedger::new(storage)?;
    assert!(
        ledger
            .grant_first_administrator("alice", "operator")
            .await?
    );
    let status = post(
        &router(&backend),
        "alice",
        "/api/v1/catalogs",
        &json!({"name": "first"}),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    Ok(())
}

#[test]
fn invalid_requests_exit_before_storage() -> Result<()> {
    for (args, expected) in [
        (vec!["tenant", "workspace", "operator"], "usage:"),
        (
            vec!["tenant", "workspace", "operator", "--principal"],
            "usage:",
        ),
        (
            vec!["tenant", "workspace", "operator", "--principal", "alice"],
            "ARCO_STORAGE_BUCKET",
        ),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_arco-api"))
            .arg("grant-first-admin")
            .args(args)
            .env_remove("ARCO_STORAGE_BUCKET")
            .output()?;
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(expected), "{error}");
    }
    Ok(())
}

#[test]
fn overlap_listing_requires_a_workspace_and_a_bucket() -> Result<()> {
    for (args, expected) in [
        (vec!["tenant"], "usage:"),
        (vec!["tenant", "workspace", "extra"], "usage:"),
        (vec!["tenant", "workspace"], "ARCO_STORAGE_BUCKET"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_arco-api"))
            .arg("list-overlapping-tables")
            .args(args)
            .env_remove("ARCO_STORAGE_BUCKET")
            .output()?;
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(expected), "{error}");
    }
    Ok(())
}
