//! Object authorization of the transaction service's catalog operations.
//!
//! `ApplyCatalogDdl` and catalog participants of `CommitRootTransaction` need
//! the privileges of the native table routes. A refused request leaves every
//! stored object unchanged, including idempotency claims. The gRPC cases are in
//! `src/grpc_transactions_tests.rs`.

#![allow(clippy::expect_used)]
#![allow(missing_docs)]

use std::sync::Arc;

use anyhow::{Context, Result};
use axum::body::to_bytes;
use axum::http::StatusCode;
use prost::Message;
use serde_json::Value;
use tower::ServiceExt;

use arco_catalog::CatalogReader;
use arco_core::ScopedStorage;
use arco_core::storage::{MemoryBackend, StorageBackend};
use arco_proto::arco::controlplane::v1::{
    ApplyCatalogDdlRequest, ApplyCatalogDdlResponse, CommitRootTransactionRequest, DomainMutation,
    domain_mutation,
};

#[path = "support/control_plane_transactions.rs"]
mod support;
#[path = "support/transaction_runs.rs"]
mod transaction_runs;

use support::catalog_grants::{
    grant, grant_again, register_table, revoke, seed_metastore_admin, seed_principal,
    seed_table_fixture, store_cut,
};
use support::{
    SCHEMA, USER, catalog_create_catalog_request, catalog_create_schema_request,
    catalog_drop_table_request, catalog_rename_table_request, catalog_request,
    catalog_update_table_request, root_request, scoped_storage, test_router_with_backend,
};

const APPLY: &str = "/api/v1/transactions/applyCatalogDdl";
const ROOT: &str = "/api/v1/transactions/commitRootTransaction";
const ADMIN: &str = "fixture-admin";
const TABLE: &str = "orders";

/// How a catalog operation reaches the shared executor over HTTP.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Surface {
    Apply,
    Root,
}

const SURFACES: [Surface; 2] = [Surface::Apply, Surface::Root];

struct Reply {
    status: StatusCode,
    body: Vec<u8>,
}

impl Reply {
    fn message(&self) -> String {
        serde_json::from_slice::<Value>(&self.body)
            .ok()
            .and_then(|body| body["message"].as_str().map(str::to_string))
            .unwrap_or_default()
    }

    fn assert_forbidden(&self, message: &str, what: &str) {
        assert_eq!(self.status, StatusCode::FORBIDDEN, "{what}");
        assert_eq!(self.message(), message, "{what}");
    }

    fn assert_ok(&self, what: &str) {
        assert_eq!(self.status, StatusCode::OK, "{what}: {}", self.message());
    }
}

async fn post<T: Message>(
    router: &axum::Router,
    path: &str,
    message: &T,
    key: &str,
    user: Option<&str>,
) -> Result<Reply> {
    let mut request =
        support::protobuf_request(path, message, key, &format!("req-{}", ulid::Ulid::new()))?;
    request.headers_mut().remove("X-User-Id");
    if let Some(user) = user {
        request.headers_mut().insert("X-User-Id", user.parse()?);
    }
    let response = router
        .clone()
        .oneshot(request)
        .await
        .map_err(|err| match err {})?;
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await?.to_vec();
    Ok(Reply { status, body })
}

async fn send(
    router: &axum::Router,
    surface: Surface,
    request: &ApplyCatalogDdlRequest,
    key: &str,
    user: Option<&str>,
) -> Result<Reply> {
    match surface {
        Surface::Apply => post(router, APPLY, request, key, user).await,
        Surface::Root => {
            let root = CommitRootTransactionRequest {
                mutations: vec![DomainMutation {
                    kind: request.ddl.clone().map(domain_mutation::Kind::Catalog),
                }],
            };
            post(router, ROOT, &root, key, user).await
        }
    }
}

struct Fixture {
    backend: Arc<dyn StorageBackend>,
    storage: ScopedStorage,
    router: axum::Router,
    table_id: String,
}

impl Fixture {
    /// `default.fixture.orders`; [`USER`] may use the schema and `SELECT` from
    /// the table, and [`ADMIN`] administers the metastore.
    async fn new() -> Result<Self> {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = scoped_storage(backend.clone());
        seed_table_fixture(&storage, SCHEMA, USER).await?;
        seed_metastore_admin(&storage, ADMIN).await?;
        let table_id = register_table(&storage, SCHEMA, TABLE, USER).await?;
        let router = test_router_with_backend(backend.clone());
        Ok(Self {
            backend,
            storage,
            router,
            table_id,
        })
    }

    async fn table(&self, name: &str) -> Result<Option<arco_catalog::writer::Table>> {
        Ok(CatalogReader::new(self.storage.clone())
            .get_table_in_schema("default", SCHEMA, name)
            .await?)
    }

    /// Asserts that a request is refused with `message` and stores nothing.
    async fn assert_refused(
        &self,
        surface: Surface,
        request: &ApplyCatalogDdlRequest,
        key: &str,
        user: Option<&str>,
        message: &str,
    ) -> Result<()> {
        let what = format!("{surface:?} {key} as {user:?}");
        let before = store_cut(&self.backend).await?;
        send(&self.router, surface, request, key, user)
            .await?
            .assert_forbidden(message, &what);
        assert_eq!(store_cut(&self.backend).await?, before, "{what} wrote");
        Ok(())
    }
}

fn update(description: &str) -> ApplyCatalogDdlRequest {
    catalog_update_table_request("", "", SCHEMA, TABLE, Some(description))
}

fn drop_table() -> ApplyCatalogDdlRequest {
    catalog_drop_table_request("", "", SCHEMA, TABLE)
}

struct Case {
    prefix: &'static str,
    request: ApplyCatalogDdlRequest,
    privilege: &'static str,
    object_type: &'static str,
    object_id: String,
}

impl Case {
    fn unmet(&self) -> String {
        format!(
            "{}:authz_absence_of_allow:requires_{}_on_{}",
            self.prefix, self.privilege, self.object_type
        )
    }
}

fn cases(table_id: &str) -> Vec<Case> {
    let on_table = |prefix, request| Case {
        prefix,
        request,
        privilege: "MANAGE",
        object_type: "TABLE",
        object_id: table_id.to_string(),
    };
    vec![
        Case {
            prefix: "create_table_denied",
            request: catalog_request("", "", "created"),
            privilege: "CREATE_TABLE",
            object_type: "SCHEMA",
            object_id: format!("default.{SCHEMA}"),
        },
        on_table("update_table_denied", update("changed")),
        on_table("drop_table_denied", drop_table()),
    ]
}

/// Each operation: refused without a principal, for an unknown principal, with
/// only `SELECT`, and after its grant is revoked. The key a refusal used is
/// free, so the same request succeeds once the grant exists.
#[tokio::test]
async fn table_operations_need_their_grant() -> Result<()> {
    for surface in SURFACES {
        for index in 0..3 {
            let fixture = Fixture::new().await?;
            let case = cases(&fixture.table_id).swap_remove(index);
            let object = (case.object_type, case.object_id.as_str());
            let key = case.prefix;
            let unmet = case.unmet();

            fixture
                .assert_refused(
                    surface,
                    &case.request,
                    key,
                    None,
                    &format!("{}:unauthenticated_principal", case.prefix),
                )
                .await?;
            fixture
                .assert_refused(
                    surface,
                    &case.request,
                    key,
                    Some("stranger"),
                    &format!(
                        "{}:authz_absence_of_allow:requires_USE_CATALOG_on_CATALOG",
                        case.prefix
                    ),
                )
                .await?;
            // SELECT and the usage privileges only.
            fixture
                .assert_refused(surface, &case.request, key, Some(USER), &unmet)
                .await?;
            grant(&fixture.storage, USER, case.privilege, object).await?;
            revoke(&fixture.storage, USER, case.privilege, object).await?;
            fixture
                .assert_refused(surface, &case.request, key, Some(USER), &unmet)
                .await?;

            grant_again(&fixture.storage, USER, case.privilege, object, "restore").await?;
            let what = format!("{surface:?} {key}");
            send(&fixture.router, surface, &case.request, key, Some(USER))
                .await?
                .assert_ok(&what);
            let table = fixture.table(TABLE).await?;
            match index {
                0 => assert!(fixture.table("created").await?.is_some(), "{what}"),
                1 => assert_eq!(
                    table.context("updated table")?.description.as_deref(),
                    Some("changed")
                ),
                _ => assert!(table.is_none(), "{what}"),
            }
        }
    }
    Ok(())
}

/// No privilege is defined for these on this service, so not even a metastore
/// administrator may run them.
#[tokio::test]
async fn operations_without_a_privilege_model_are_refused() -> Result<()> {
    let fixture = Fixture::new().await?;
    for surface in SURFACES {
        for (prefix, request) in [
            (
                "create_catalog_denied",
                catalog_create_catalog_request("", "", "lake"),
            ),
            (
                "create_schema_denied",
                catalog_create_schema_request("", "", "default", "bronze"),
            ),
            (
                "rename_table_denied",
                catalog_rename_table_request("", "", "default", SCHEMA, TABLE, "renamed"),
            ),
        ] {
            for user in [Some(ADMIN), Some(USER), None] {
                fixture
                    .assert_refused(
                        surface,
                        &request,
                        prefix,
                        user,
                        &format!("{prefix}:no_privilege_model"),
                    )
                    .await?;
            }
        }
    }
    Ok(())
}

/// A root is refused as a whole: an orchestration participant listed before the
/// refused catalog operation does not take effect either.
#[tokio::test]
async fn a_refused_catalog_operation_stops_the_whole_root() -> Result<()> {
    let fixture = Fixture::new().await?;
    transaction_runs::seed_runs(&fixture.storage, &["run-root"]).await?;
    let mut request = root_request("", "", "created", "run-root");
    request.mutations.reverse();

    let before = store_cut(&fixture.backend).await?;
    post(&fixture.router, ROOT, &request, "root-mixed", Some(USER))
        .await?
        .assert_forbidden(
            "create_table_denied:authz_absence_of_allow:requires_CREATE_TABLE_on_SCHEMA",
            "mixed root",
        );
    assert_eq!(store_cut(&fixture.backend).await?, before);

    let schema = format!("default.{SCHEMA}");
    grant(
        &fixture.storage,
        USER,
        "CREATE_TABLE",
        ("SCHEMA", schema.as_str()),
    )
    .await?;
    post(&fixture.router, ROOT, &request, "root-mixed", Some(USER))
        .await?
        .assert_ok("mixed root");
    assert!(fixture.table("created").await?.is_some());
    Ok(())
}

/// Replaying another principal's applied request, key and all, gives an
/// unauthorized caller the answer an unused key gives.
#[tokio::test]
async fn an_unauthorized_replay_does_not_disclose_the_outcome() -> Result<()> {
    for surface in SURFACES {
        for index in 0..3 {
            let fixture = Fixture::new().await?;
            let case = cases(&fixture.table_id).swap_remove(index);
            send(
                &fixture.router,
                surface,
                &case.request,
                "applied",
                Some(ADMIN),
            )
            .await?
            .assert_ok(case.prefix);

            // An applied drop leaves only the schema to authorize on.
            let unmet = if case.prefix == "drop_table_denied" {
                "drop_table_denied:authz_absence_of_allow:requires_MANAGE_on_SCHEMA".to_string()
            } else {
                case.unmet()
            };
            for key in ["applied", "unused"] {
                fixture
                    .assert_refused(surface, &case.request, key, Some(USER), &unmet)
                    .await?;
            }
            fixture
                .assert_refused(
                    surface,
                    &case.request,
                    "applied",
                    None,
                    &format!("{}:unauthenticated_principal", case.prefix),
                )
                .await?;
        }
    }
    Ok(())
}

/// A table's manager can retry a drop that applied, though the name no longer
/// resolves. After the name is reused, the retry still returns the first
/// outcome to them, and is refused for a manager of only the new table.
#[tokio::test]
async fn a_drop_retry_is_authorized_on_the_table_it_dropped() -> Result<()> {
    let fixture = Fixture::new().await?;
    let schema = format!("default.{SCHEMA}");
    grant(
        &fixture.storage,
        USER,
        "MANAGE",
        ("TABLE", &fixture.table_id),
    )
    .await?;
    let first = send(
        &fixture.router,
        Surface::Apply,
        &drop_table(),
        "drop",
        Some(USER),
    )
    .await?;
    first.assert_ok("drop");
    let receipt = ApplyCatalogDdlResponse::decode(first.body.as_slice())?.receipt;
    assert!(receipt.is_some());

    let assert_replays = |reply: Reply| -> Result<()> {
        reply.assert_ok("drop retry");
        assert_eq!(
            ApplyCatalogDdlResponse::decode(reply.body.as_slice())?.receipt,
            receipt
        );
        Ok(())
    };
    assert_replays(
        send(
            &fixture.router,
            Surface::Apply,
            &drop_table(),
            "drop",
            Some(USER),
        )
        .await?,
    )?;

    let replacement = register_table(&fixture.storage, SCHEMA, TABLE, USER).await?;
    assert_replays(
        send(
            &fixture.router,
            Surface::Apply,
            &drop_table(),
            "drop",
            Some(USER),
        )
        .await?,
    )?;

    seed_principal(&fixture.storage, "newcomer").await?;
    for (privilege, object) in [
        ("USE_CATALOG", ("CATALOG", "default")),
        ("USE_SCHEMA", ("SCHEMA", schema.as_str())),
        ("MANAGE", ("TABLE", replacement.as_str())),
    ] {
        grant(&fixture.storage, "newcomer", privilege, object).await?;
    }
    let refused = send(
        &fixture.router,
        Surface::Apply,
        &drop_table(),
        "drop",
        Some("newcomer"),
    )
    .await?;
    assert_eq!(refused.status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(
        fixture.table(TABLE).await?.context("replacement")?.id,
        replacement
    );
    Ok(())
}

/// An administrator is refused too when the permission view cannot be read.
#[tokio::test]
async fn an_unreadable_permission_ledger_refuses_every_table_operation() -> Result<()> {
    let fixture = Fixture::new().await?;
    let cut = store_cut(&fixture.backend).await?;
    let mut damaged = 0;
    for path in cut.keys().filter(|path| path.contains("watermark")) {
        fixture
            .backend
            .put(
                path,
                bytes::Bytes::from_static(b"not json"),
                arco_core::storage::WritePrecondition::None,
            )
            .await?;
        damaged += 1;
    }
    assert!(damaged > 0, "the fixture ledger has watermark markers");
    for surface in SURFACES {
        for case in cases(&fixture.table_id) {
            fixture
                .assert_refused(
                    surface,
                    &case.request,
                    case.prefix,
                    Some(ADMIN),
                    &format!("{}:permissions_unavailable", case.prefix),
                )
                .await?;
        }
    }
    Ok(())
}

/// The table is dropped and registered again after authorization read it and
/// before the operation commits.
#[cfg(feature = "test-utils")]
mod replaced_during_the_request {
    use std::sync::Mutex;

    use arco_api::config::Config;
    use arco_api::server::Server;
    use arco_catalog::WriteOptions;
    use arco_catalog::authz::compiler::CompiledPermissionSet;
    use arco_core::control_plane_transactions::{ControlPlaneTxDomain, ControlPlaneTxStatus};
    use arco_uc::permissions::{CompiledPermissionSource, MetastorePermissionSource};

    use super::support::catalog_grants::catalog_writer;
    use super::support::{load_catalog_tx_record, load_idempotency_record};
    use super::*;

    /// Resolves permissions like production, and replaces the table on the
    /// first resolution, which follows the read of the table to authorize.
    struct ReplacingPermissions {
        inner: MetastorePermissionSource,
        storage: ScopedStorage,
        armed: Mutex<bool>,
        replacement: Mutex<Option<String>>,
    }

    impl ReplacingPermissions {
        async fn replace(&self) -> Result<String> {
            catalog_writer(&self.storage)
                .await?
                .drop_table_in_schema("default", SCHEMA, TABLE, WriteOptions::default())
                .await?;
            // Permissions are being resolved: only the catalog may change here.
            Ok(catalog_writer(&self.storage)
                .await?
                .register_table_in_schema(
                    "default",
                    SCHEMA,
                    arco_catalog::RegisterTableInSchemaRequest {
                        name: TABLE.to_string(),
                        description: None,
                        location: None,
                        format: None,
                        table_type: None,
                        properties: None,
                        columns: Vec::new(),
                    },
                    WriteOptions::default(),
                )
                .await?
                .id)
        }
    }

    #[async_trait::async_trait]
    impl CompiledPermissionSource for ReplacingPermissions {
        async fn compiled_permissions(
            &self,
            tenant: &str,
            workspace: &str,
        ) -> arco_catalog::Result<Arc<CompiledPermissionSet>> {
            let armed = std::mem::take(&mut *self.armed.lock().expect("armed"));
            if armed {
                let replacement = self.replace().await.expect("replace the table");
                *self.replacement.lock().expect("replacement") = Some(replacement);
            }
            self.inner.compiled_permissions(tenant, workspace).await
        }
    }

    #[tokio::test]
    async fn no_operation_applies_the_authorization_to_the_replacement() -> Result<()> {
        for surface in SURFACES {
            for (key, request) in [("update", update("changed")), ("drop", drop_table())] {
                let what = format!("{surface:?} {key}");
                let fixture = Fixture::new().await?;
                let source = Arc::new(ReplacingPermissions {
                    inner: MetastorePermissionSource::new(fixture.backend.clone()),
                    storage: fixture.storage.clone(),
                    armed: Mutex::new(true),
                    replacement: Mutex::new(None),
                });
                let config = Config {
                    debug: true,
                    ..Config::default()
                };
                let router = Server::with_storage_backend(config, fixture.backend.clone())
                    .test_router_with_catalog_permissions(source.clone());

                let reply = send(&router, surface, &request, key, Some(ADMIN)).await?;
                assert_eq!(reply.status, StatusCode::PRECONDITION_FAILED, "{what}");
                assert_eq!(
                    reply.message(),
                    "table identity changed after authorization",
                    "{what}"
                );
                let replacement = source
                    .replacement
                    .lock()
                    .expect("replacement")
                    .clone()
                    .context("the table was replaced")?;
                assert_ne!(replacement, fixture.table_id);
                let table = fixture.table(TABLE).await?.context("replacement")?;
                assert_eq!(table.id, replacement, "{what}");
                assert_eq!(table.description, None, "{what}");

                // The attempt recorded no event, so nothing can apply it later.
                let claim_key = match surface {
                    Surface::Apply => key.to_string(),
                    Surface::Root => format!("root:{key}:catalog"),
                };
                let claim = load_idempotency_record(
                    fixture.backend.clone(),
                    ControlPlaneTxDomain::Catalog,
                    &claim_key,
                )
                .await?;
                let record = load_catalog_tx_record(fixture.backend.clone(), &claim.tx_id).await?;
                assert_eq!(record.status, ControlPlaneTxStatus::Aborted, "{what}");
                assert!(record.durable_append.is_none(), "{what}");
            }
        }
        Ok(())
    }
}
