//! The offline command that makes a new metastore's first administrator, and
//! what that principal can then do over HTTP.

use std::process::Command;
use std::sync::Arc;

use anyhow::Result;
use arco_api::config::Config;
use arco_api::server::Server;
use arco_catalog::CatalogError;
use arco_catalog::metastore::events::{
    LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::publish::{
    load_published_storage_governance, publish_storage_governance_projection,
};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ControlPlaneScope, ScopedStorage};
use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use bytes::Bytes;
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

async fn seed_principal_of_kind(
    storage: &ScopedStorage,
    id: &str,
    kind: PrincipalKind,
) -> Result<()> {
    let ledger = MetastoreLedger::new(storage.clone())?;
    let sequence = ledger
        .latest_watermark()
        .await?
        .map_or(1, |head| head.sequence + 1);
    let scope = ControlPlaneScope::workspace_alias(TENANT, WORKSPACE)?;
    let event = MetastoreEvent::new_scoped(
        &scope,
        format!("principal_{sequence}"),
        sequence,
        MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: id.into(),
            name: id.into(),
            principal_kind: kind,
            owner: "fixture".into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: std::collections::BTreeMap::new(),
        }),
    );
    ledger.append_event(&event).await?;
    Ok(())
}

async fn may_create_a_catalog(backend: &Arc<dyn StorageBackend>, user: &str) -> Result<bool> {
    let body = json!({"name": format!("by_{user}")});
    let status = post(&router(backend), user, "/api/v1/catalogs", &body).await?;
    Ok(status.is_success())
}

/// The command and the server agree on who administers a metastore, however
/// that principal became its administrator.
#[tokio::test]
async fn an_administrator_is_who_the_server_takes_for_one() -> Result<()> {
    for how in ["owner", "owner of a lower-case record", "lower-case grant"] {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = storage(&backend)?;
        arco_test_utils::seed_principal(&storage, "root").await;
        match how {
            "owner" => {
                arco_test_utils::seed_securable_owner(&storage, WORKSPACE, "METASTORE", "root")
                    .await;
            }
            "owner of a lower-case record" => {
                arco_test_utils::seed_securable_owner(&storage, WORKSPACE, "metastore", "root")
                    .await;
            }
            _ => {
                arco_test_utils::seed_grant(&storage, WORKSPACE, "metastore", "root", "manage")
                    .await;
            }
        }
        assert!(may_create_a_catalog(&backend, "root").await?, "{how}");
        let ledger = MetastoreLedger::new(storage)?;
        let refused = ledger.grant_first_administrator("bob", "operator").await;
        assert!(
            matches!(refused, Err(CatalogError::PreconditionFailed { .. })),
            "{how}: {refused:?}"
        );
        assert!(!may_create_a_catalog(&backend, "bob").await?, "{how}");
        assert!(
            !ledger.grant_first_administrator("root", "operator").await?,
            "{how}"
        );
    }
    Ok(())
}

/// A grant to an external subject has no effect on the server. It does not
/// count as an administrator, and the command does not make another such one.
#[tokio::test]
async fn an_external_subject_is_not_an_administrator() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = storage(&backend)?;
    seed_principal_of_kind(&storage, "partner", PrincipalKind::ExternalSubject).await?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let refused = ledger
        .grant_first_administrator("partner", "operator")
        .await;
    assert!(
        matches!(refused, Err(CatalogError::PreconditionFailed { .. })),
        "{refused:?}"
    );
    arco_test_utils::seed_grant(&storage, WORKSPACE, "METASTORE", "partner", "MANAGE").await;
    assert!(!may_create_a_catalog(&backend, "partner").await?);
    assert!(
        ledger
            .grant_first_administrator("alice", "operator")
            .await?
    );
    assert!(may_create_a_catalog(&backend, "alice").await?);
    Ok(())
}

/// A workspace with storage governance keeps answering after the command, and
/// a run that was interrupted before the publication is finished by the next.
#[tokio::test]
async fn governed_workspaces_stay_available() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = storage(&backend)?;
    seed_principal_of_kind(&storage, "other", PrincipalKind::User).await?;
    publish_storage_governance_projection(&storage).await?;
    load_published_storage_governance(&storage).await?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    assert!(
        ledger
            .grant_first_administrator("alice", "operator")
            .await?
    );
    load_published_storage_governance(&storage).await?;

    seed_principal_of_kind(&storage, "late", PrincipalKind::User).await?;
    assert!(load_published_storage_governance(&storage).await.is_err());
    assert!(
        !ledger
            .grant_first_administrator("alice", "operator")
            .await?
    );
    load_published_storage_governance(&storage).await?;
    Ok(())
}

/// A workspace without storage governance does not get it from the command:
/// that would refuse every location.
#[tokio::test]
async fn ungoverned_workspaces_stay_ungoverned() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = storage(&backend)?;
    MetastoreLedger::new(storage.clone())?
        .grant_first_administrator("alice", "operator")
        .await?;
    assert!(
        arco_catalog::metastore::publish::load_published_storage_governance_if_configured(&storage)
            .await?
            .is_none()
    );
    Ok(())
}

/// Success and refusal both leave a durable record.
#[tokio::test]
async fn every_decision_is_recorded() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let ledger = MetastoreLedger::new(storage(&backend)?)?;
    ledger
        .grant_first_administrator("alice", "operator")
        .await?;
    assert!(
        ledger
            .grant_first_administrator("bob", "operator")
            .await
            .is_err()
    );
    let mut seen = Vec::new();
    for object in backend.list("").await? {
        if !object.path.contains("/decision-audit/v1/outcomes/") {
            continue;
        }
        let record: Value = serde_json::from_slice(&backend.get(&object.path).await?)?;
        seen.push((
            record["fields"]["operation"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            record["fields"]["principal"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            record["fields"]["reason"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            record["kind"]["outcome"]["result"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
        ));
    }
    seen.sort();
    let expected = [
        ("alice", "first_administrator", "committed"),
        ("bob", "metastore_already_has_an_administrator", "failed"),
    ]
    .map(|(who, reason, result)| {
        (
            format!("grant_first_administrator:{who}"),
            "operator".to_string(),
            reason.to_string(),
            result.to_string(),
        )
    });
    assert_eq!(seen, expected);
    Ok(())
}

/// Storage that takes every write except those of the decision audit.
struct NoAudit(Arc<dyn StorageBackend>);

#[async_trait]
impl StorageBackend for NoAudit {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.0.get(path).await
    }

    async fn get_range(&self, path: &str, range: std::ops::Range<u64>) -> arco_core::Result<Bytes> {
        self.0.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        if path.contains("/decision-audit/") {
            return Err(arco_core::Error::storage("audit refused"));
        }
        self.0.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.0.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.0.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.0.head(path).await
    }

    async fn signed_url(
        &self,
        path: &str,
        expiry: std::time::Duration,
    ) -> arco_core::Result<String> {
        self.0.signed_url(path, expiry).await
    }
}

#[tokio::test]
async fn nothing_changes_without_the_audit() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let no_audit: Arc<dyn StorageBackend> = Arc::new(NoAudit(Arc::clone(&backend)));
    let refused = MetastoreLedger::new(storage(&no_audit)?)?
        .grant_first_administrator("alice", "operator")
        .await;
    assert!(
        matches!(refused, Err(CatalogError::AuditUnavailable)),
        "{refused:?}"
    );
    assert!(backend.list("").await?.is_empty());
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
