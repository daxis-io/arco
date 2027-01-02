//! Object authorization of every catalog change on every HTTP surface.
//!
//! Each case sends one change through the deployed router as a principal
//! without grants, without a principal, and then as a principal that holds what
//! the change needs. A refused request answers `403` and leaves every stored
//! object unchanged, idempotency claims included.
//!
//! `cargo test ... -- --nocapture` prints one `MATRIX` line for each case. The
//! outcomes are collected before they are asserted, so a build without the
//! checks reports every open case and not only the first one. The gRPC cases
//! are in `src/grpc_transactions_tests.rs`.

#![allow(clippy::expect_used, clippy::indexing_slicing, clippy::too_many_lines)]
#![allow(clippy::print_stdout)] // the matrix
#![allow(missing_docs)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use bytes::Bytes;
use serde_json::{Value, json};
use tower::ServiceExt;

use arco_api::config::Config;
use arco_catalog::metastore::events::{
    CatalogObjectRecord, ExternalLocationRecord, LifecycleState, MetastoreEvent, MetastoreMutation,
    StorageCredentialRecord, WorkspaceBindingRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::projections::ProjectionRegistry;
use arco_catalog::metastore::publish::publish_current_metastore_projection;
use arco_catalog::{CatalogReader, RegisterTableInSchemaRequest, WriteOptions};
use arco_core::catalog_paths::{CatalogDomain, CatalogPaths};
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition};
use arco_core::{ControlPlaneScope, ScopedStorage};
use arco_proto::arco::catalog::v1::{TableFormat, catalog_ddl_operation};
use arco_proto::arco::controlplane::v1::{
    ApplyCatalogDdlRequest, CommitRootTransactionRequest, DomainMutation, domain_mutation,
};

#[path = "support/control_plane_transactions.rs"]
mod support;

use support::catalog_grants::{
    self, catalog_writer, grant_named as grant, revoke_named as revoke, seed_metastore_admin,
    seed_named_securable as seed_securable, seed_owner, seed_principal, store_cut,
};
use support::{TENANT, WORKSPACE};

const ROOT_URL: &str = "s3://object-authz-bucket";
/// Holds `MANAGE` on the catalogs, schemas and tables of the fixture, and
/// nothing on the metastore.
const OWNER: &str = "object-owner";
/// A registered principal of the same workspace without any grant.
const OTHER: &str = "object-other";
/// Administers the metastore.
const ADMIN: &str = "object-admin";

const UC: &str = "/api/2.1/unity-catalog";
const ICE: &str = "/iceberg/v1/arco";
const APPLY: &str = "/api/v1/transactions/applyCatalogDdl";
const ROOT: &str = "/api/v1/transactions/commitRootTransaction";

struct Reply {
    status: StatusCode,
    body: Bytes,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

/// One change as a client sends it.
#[derive(Clone)]
enum Change {
    Json(&'static str, String, Option<Value>),
    Apply(ApplyCatalogDdlRequest),
    Root(ApplyCatalogDdlRequest),
}

struct Case {
    surface: &'static str,
    operation: &'static str,
    change: Change,
    /// The least privileged fixture principal that may make the change.
    allowed: &'static str,
    /// What the change answers for that principal.
    success: StatusCode,
}

struct Fixture {
    backend: Arc<dyn StorageBackend>,
    storage: ScopedStorage,
    router: Router,
}

fn router(backend: &Arc<dyn StorageBackend>) -> Router {
    let mut config = Config::default();
    config.storage.bucket = Some(ROOT_URL.to_string());
    config.unity_catalog.enabled = true;
    config.unity_catalog.table_reads_enabled = true;
    config.iceberg.enabled = true;
    config.iceberg.allow_write = true;
    config.iceberg.allow_namespace_crud = true;
    config.iceberg.allow_table_crud = true;
    config.iceberg.allow_multi_table_transactions = true;
    support::test_router_with_config_backend(config, Arc::clone(backend))
}

fn object_url(path: &str) -> String {
    format!("{ROOT_URL}/tenant={TENANT}/workspace={WORKSPACE}/{path}")
}

impl Fixture {
    /// Catalogs `default` (schemas `sales` with table `orders`, and empty
    /// `spare`), `lake` (schemas `bronze` with table `events`, and empty
    /// `spare`) and empty `spare`. `OWNER` manages each of them.
    async fn new() -> Result<Self> {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = support::scoped_storage(Arc::clone(&backend));
        let writer = catalog_writer(&storage).await?;
        for (schema, table) in [("sales", Some("orders")), ("spare", None)] {
            writer
                .create_namespace(schema, None, WriteOptions::default())
                .await?;
            if let Some(table) = table {
                register(&storage, "default", schema, table, None).await?;
            }
        }
        for catalog in ["lake", "spare"] {
            writer
                .create_catalog(catalog, None, WriteOptions::default())
                .await?;
        }
        for schema in ["bronze", "spare"] {
            writer
                .create_schema("lake", schema, None, WriteOptions::default())
                .await?;
        }
        register(&storage, "lake", "bronze", "events", None).await?;

        seed_owner(&storage).await?;
        seed_principal(&storage, OWNER).await?;
        seed_principal(&storage, OTHER).await?;
        seed_metastore_admin(&storage, ADMIN).await?;
        for catalog in ["default", "lake", "spare"] {
            own(&storage, "CATALOG", catalog).await?;
        }
        for schema in [
            "default.sales",
            "default.spare",
            "lake.bronze",
            "lake.spare",
        ] {
            own(&storage, "SCHEMA", schema).await?;
        }
        for (catalog, schema, table) in
            [("default", "sales", "orders"), ("lake", "bronze", "events")]
        {
            let id = table_id(&storage, catalog, schema, table)
                .await?
                .context("fixture table")?;
            own(&storage, "TABLE", &id).await?;
        }
        let router = router(&backend);
        Ok(Self {
            backend,
            storage,
            router,
        })
    }

    /// [`Self::new`] with the Iceberg table `default.sales.ice`.
    async fn with_iceberg_table() -> Result<Self> {
        let fixture = Self::new().await?;
        let created = fixture
            .send(
                &Change::Json(
                    "POST",
                    format!("{ICE}/namespaces/sales/tables"),
                    Some(iceberg_table("ice")),
                ),
                None,
                Some(ADMIN),
            )
            .await?;
        ensure!(
            created.status == StatusCode::OK,
            "create the Iceberg table: {}",
            created.text()
        );
        let id = table_id(&fixture.storage, "default", "sales", "ice")
            .await?
            .context("Iceberg table")?;
        own(&fixture.storage, "TABLE", &id).await?;
        Ok(fixture)
    }

    async fn send(&self, change: &Change, key: Option<&str>, user: Option<&str>) -> Result<Reply> {
        let mut request = match change {
            Change::Json(method, uri, body) => {
                let body = body
                    .as_ref()
                    .map_or_else(Body::empty, |body| Body::from(body.to_string()));
                Request::builder()
                    .method(*method)
                    .uri(uri)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("X-Tenant-Id", TENANT)
                    .header("X-Workspace-Id", WORKSPACE)
                    .body(body)?
            }
            Change::Apply(message) => {
                support::protobuf_request(APPLY, message, "unused", &request_id())?
            }
            Change::Root(message) => {
                let root = CommitRootTransactionRequest {
                    mutations: vec![DomainMutation {
                        kind: message.ddl.clone().map(domain_mutation::Kind::Catalog),
                    }],
                };
                support::protobuf_request(ROOT, &root, "unused", &request_id())?
            }
        };
        let headers = request.headers_mut();
        headers.remove("X-User-Id");
        headers.remove("Idempotency-Key");
        if let Some(user) = user {
            headers.insert("X-User-Id", user.parse()?);
        }
        let fallback = uuid::Uuid::now_v7().to_string();
        match key {
            Some(key) => {
                headers.insert("Idempotency-Key", key.parse()?);
            }
            // The transaction routes require a key.
            None if !matches!(change, Change::Json(..)) => {
                headers.insert("Idempotency-Key", fallback.parse()?);
            }
            None => {}
        }
        let response = self
            .router
            .clone()
            .oneshot(request)
            .await
            .map_err(|err| match err {})?;
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await?;
        Ok(Reply { status, body })
    }

    /// The paths that differ from `before`.
    async fn changed(&self, before: &BTreeMap<String, Bytes>) -> Result<Vec<String>> {
        let after = store_cut(&self.backend).await?;
        let paths: BTreeSet<_> = before.keys().chain(after.keys()).collect();
        Ok(paths
            .into_iter()
            .filter(|path| before.get(*path) != after.get(*path))
            .cloned()
            .collect())
    }
}

fn request_id() -> String {
    format!("req-{}", ulid::Ulid::new())
}

async fn own(storage: &ScopedStorage, object_type: &str, object_id: &str) -> Result<()> {
    seed_securable(storage, object_type, object_id).await?;
    grant(storage, OWNER, "MANAGE", (object_type, object_id)).await
}

async fn register(
    storage: &ScopedStorage,
    catalog: &str,
    schema: &str,
    table: &str,
    location: Option<String>,
) -> Result<String> {
    Ok(catalog_writer(storage)
        .await?
        .register_table_in_schema(
            catalog,
            schema,
            RegisterTableInSchemaRequest {
                name: table.to_string(),
                description: None,
                format: location.is_some().then(|| "parquet".to_string()),
                location,
                table_type: None,
                properties: None,
                columns: Vec::new(),
            },
            WriteOptions::default(),
        )
        .await?
        .id)
}

async fn table_id(
    storage: &ScopedStorage,
    catalog: &str,
    schema: &str,
    table: &str,
) -> Result<Option<String>> {
    Ok(CatalogReader::new(storage.clone())
        .get_table_in_schema(catalog, schema, table)
        .await?
        .map(|table| table.id))
}

fn iceberg_table(name: &str) -> Value {
    json!({
        "name": name,
        "schema": {
            "schema-id": 0,
            "type": "struct",
            "fields": [{"id": 1, "name": "id", "type": "long", "required": true}]
        },
        "properties": {}
    })
}

fn columns() -> Value {
    json!([{"name": "id", "data_type": "LONG", "nullable": false}])
}

fn native_cases() -> Vec<Case> {
    let case = |operation, method, path: &str, body, allowed, success| Case {
        surface: "native",
        operation,
        change: Change::Json(method, format!("/api/v1{path}"), body),
        allowed,
        success,
    };
    let created = StatusCode::CREATED;
    vec![
        case(
            "create catalog",
            "POST",
            "/catalogs",
            Some(json!({"name": "fresh"})),
            ADMIN,
            created,
        ),
        case(
            "create schema",
            "POST",
            "/catalogs/lake/schemas",
            Some(json!({"name": "silver"})),
            OWNER,
            created,
        ),
        case(
            "create namespace",
            "POST",
            "/namespaces",
            Some(json!({"name": "returns"})),
            OWNER,
            created,
        ),
        case(
            "drop namespace",
            "DELETE",
            "/namespaces/spare",
            None,
            OWNER,
            StatusCode::NO_CONTENT,
        ),
        case(
            "register table in namespace",
            "POST",
            "/namespaces/sales/tables",
            Some(json!({"name": "fresh", "format": "delta", "columns": columns()})),
            OWNER,
            created,
        ),
        case(
            "register table in schema",
            "POST",
            "/catalogs/lake/schemas/bronze/tables",
            Some(json!({"name": "fresh", "format": "delta", "columns": columns()})),
            OWNER,
            created,
        ),
        case(
            "update table",
            "PUT",
            "/namespaces/sales/tables/orders",
            Some(json!({"description": "changed"})),
            OWNER,
            StatusCode::OK,
        ),
        case(
            "drop table",
            "DELETE",
            "/namespaces/sales/tables/orders",
            None,
            OWNER,
            StatusCode::NO_CONTENT,
        ),
    ]
}

/// Wraps one DDL request for a transaction route.
type DdlRoute = fn(ApplyCatalogDdlRequest) -> Change;

fn unity_cases() -> Vec<Case> {
    let case = |operation, method, path: &str, body, allowed, success| Case {
        surface: "unity",
        operation,
        change: Change::Json(method, format!("{UC}{path}"), body),
        allowed,
        success,
    };
    let ok = StatusCode::OK;
    vec![
        case(
            "create catalog",
            "POST",
            "/catalogs",
            Some(json!({"name": "fresh"})),
            ADMIN,
            ok,
        ),
        case(
            "update catalog",
            "PATCH",
            "/catalogs/lake",
            Some(json!({"comment": "changed"})),
            OWNER,
            ok,
        ),
        case(
            "rename catalog",
            "PATCH",
            "/catalogs/lake",
            Some(json!({"new_name": "pond"})),
            ADMIN,
            ok,
        ),
        case(
            "change catalog storage root",
            "PATCH",
            "/catalogs/lake",
            Some(json!({"storage_root": object_url("elsewhere")})),
            ADMIN,
            ok,
        ),
        case("drop catalog", "DELETE", "/catalogs/spare", None, OWNER, ok),
        // A principal without the grant must not learn that it has schemas.
        case(
            "drop catalog with schemas",
            "DELETE",
            "/catalogs/lake",
            None,
            OWNER,
            StatusCode::CONFLICT,
        ),
        case(
            "force-drop catalog",
            "DELETE",
            "/catalogs/lake?force=true",
            None,
            OWNER,
            ok,
        ),
        case(
            "create schema",
            "POST",
            "/schemas",
            Some(json!({"name": "silver", "catalog_name": "lake"})),
            OWNER,
            ok,
        ),
        case(
            "update schema",
            "PATCH",
            "/schemas/lake.bronze",
            Some(json!({"comment": "changed"})),
            OWNER,
            ok,
        ),
        case(
            "rename schema",
            "PATCH",
            "/schemas/lake.bronze",
            Some(json!({"new_name": "copper"})),
            OWNER,
            ok,
        ),
        case(
            "change schema storage root",
            "PATCH",
            "/schemas/lake.bronze",
            Some(json!({"storage_root": object_url("elsewhere")})),
            ADMIN,
            ok,
        ),
        case(
            "drop schema",
            "DELETE",
            "/schemas/lake.spare",
            None,
            OWNER,
            ok,
        ),
        case(
            "drop schema with tables",
            "DELETE",
            "/schemas/lake.bronze",
            None,
            OWNER,
            StatusCode::CONFLICT,
        ),
        case(
            "force-drop schema",
            "DELETE",
            "/schemas/lake.bronze?force=true",
            None,
            OWNER,
            ok,
        ),
        case(
            "drop table",
            "DELETE",
            "/tables/lake.bronze.events",
            None,
            OWNER,
            ok,
        ),
    ]
}

fn transaction_cases() -> Vec<Case> {
    let requests = [
        (
            "create catalog",
            support::catalog_create_catalog_request("", "", "fresh"),
            ADMIN,
        ),
        (
            "create schema",
            support::catalog_create_schema_request("", "", "lake", "silver"),
            OWNER,
        ),
        (
            "register table",
            support::catalog_register_table_request("", "", "sales", "fresh"),
            OWNER,
        ),
        (
            "update table",
            support::catalog_update_table_request("", "", "sales", "orders", Some("changed")),
            OWNER,
        ),
        (
            "rename table",
            support::catalog_rename_table_request("", "", "lake", "bronze", "events", "facts"),
            OWNER,
        ),
        (
            "drop table",
            support::catalog_drop_table_request("", "", "sales", "orders"),
            OWNER,
        ),
    ];
    requests
        .into_iter()
        .flat_map(|(operation, request, allowed)| {
            [
                ("applyCatalogDdl", Change::Apply(request.clone())),
                ("commitRootTransaction", Change::Root(request)),
            ]
            .map(|(surface, change)| Case {
                surface,
                operation,
                change,
                allowed,
                success: StatusCode::OK,
            })
        })
        .collect()
}

fn iceberg_cases() -> Vec<Case> {
    let case = |operation, method, path: &str, body, success| Case {
        surface: "iceberg",
        operation,
        change: Change::Json(method, format!("{ICE}{path}"), body),
        allowed: OWNER,
        success,
    };
    let no_content = StatusCode::NO_CONTENT;
    let commit = json!({
        "requirements": [],
        "updates": [{"action": "set-properties", "updates": {"note": "changed"}}]
    });
    let mut transaction = commit.clone();
    transaction["identifier"] = json!({"namespace": ["sales"], "name": "ice"});
    vec![
        case(
            "create namespace",
            "POST",
            "/namespaces",
            Some(json!({"namespace": ["returns"], "properties": {}})),
            StatusCode::OK,
        ),
        case(
            "drop namespace",
            "DELETE",
            "/namespaces/spare",
            None,
            no_content,
        ),
        case(
            "create table",
            "POST",
            "/namespaces/sales/tables",
            Some(iceberg_table("fresh")),
            StatusCode::OK,
        ),
        case(
            "commit table",
            "POST",
            "/namespaces/sales/tables/ice",
            Some(commit),
            StatusCode::OK,
        ),
        case(
            "commit transaction",
            "POST",
            "/transactions/commit",
            Some(json!({"table-changes": [transaction]})),
            no_content,
        ),
        case(
            "rename table",
            "POST",
            "/tables/rename",
            Some(json!({
                "source": {"namespace": ["sales"], "name": "ice"},
                "destination": {"namespace": ["sales"], "name": "frost"}
            })),
            no_content,
        ),
        case(
            "drop table",
            "DELETE",
            "/namespaces/sales/tables/ice",
            None,
            no_content,
        ),
    ]
}

/// Runs each case on its own fixture and returns what is wrong with it.
async fn check(cases: Vec<Case>, iceberg: bool) -> Result<Vec<String>> {
    let mut wrong = Vec::new();
    for case in cases {
        let what = format!("{} | {}", case.surface, case.operation);
        let mut seen = Vec::new();
        for user in [Some(OTHER), None, Some(case.allowed)] {
            // A fresh fixture: without the check, an earlier request succeeded.
            let fixture = if iceberg {
                Fixture::with_iceberg_table().await?
            } else {
                Fixture::new().await?
            };
            let before = store_cut(&fixture.backend).await?;
            let reply = fixture.send(&case.change, None, user).await?;
            let changed = fixture.changed(&before).await?;
            seen.push(format!(
                "{}={}{}",
                user.unwrap_or("no principal"),
                reply.status.as_u16(),
                if changed.is_empty() { "" } else { " wrote" }
            ));
            if user == Some(case.allowed) {
                if reply.status != case.success {
                    wrong.push(format!(
                        "{what}: {user:?} got {} {}",
                        reply.status,
                        reply.text()
                    ));
                }
            } else if reply.status != StatusCode::FORBIDDEN || !changed.is_empty() {
                wrong.push(format!(
                    "{what}: {user:?} got {} and changed {changed:?}",
                    reply.status
                ));
            }
        }
        println!("MATRIX | {what} | {}", seen.join(" | "));
    }
    Ok(wrong)
}

fn assert_none(wrong: &[String]) {
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn native_catalog_changes_need_their_grant() -> Result<()> {
    assert_none(&check(native_cases(), false).await?);
    Ok(())
}

#[tokio::test]
async fn unity_catalog_changes_need_their_grant() -> Result<()> {
    assert_none(&check(unity_cases(), false).await?);
    Ok(())
}

#[tokio::test]
async fn transaction_catalog_changes_need_their_grant() -> Result<()> {
    assert_none(&check(transaction_cases(), false).await?);
    Ok(())
}

#[tokio::test]
async fn iceberg_catalog_changes_need_their_grant() -> Result<()> {
    assert_none(&check(iceberg_cases(), true).await?);
    Ok(())
}

/// The answer for an object the caller may not change does not say whether it
/// exists, on the surfaces that address catalogs and schemas by name.
#[tokio::test]
async fn refusals_do_not_depend_on_existence() -> Result<()> {
    let fixture = Fixture::new().await?;
    for (method, present, absent, body) in [
        ("DELETE", "/catalogs/lake", "/catalogs/none", None),
        (
            "PATCH",
            "/catalogs/lake",
            "/catalogs/none",
            Some(json!({"comment": "x"})),
        ),
        ("DELETE", "/schemas/lake.bronze", "/schemas/lake.none", None),
        (
            "PATCH",
            "/schemas/lake.bronze",
            "/schemas/none.none",
            Some(json!({"comment": "x"})),
        ),
    ] {
        let send = |path: &str| Change::Json(method, format!("{UC}{path}"), body.clone());
        let present_reply = fixture.send(&send(present), None, Some(OTHER)).await?;
        let absent_reply = fixture.send(&send(absent), None, Some(OTHER)).await?;
        assert_eq!(present_reply.status, StatusCode::FORBIDDEN, "{present}");
        assert_eq!(present_reply.status, absent_reply.status, "{method}");
        assert_eq!(
            present_reply.json()["error"]["message"],
            absent_reply.json()["error"]["message"],
            "{method} {present}"
        );
    }
    Ok(())
}

/// A retry is decided again: neither another principal nor the same principal
/// after a revoke gets the stored outcome of a keyed create.
#[tokio::test]
async fn keyed_replays_are_authorized_again() -> Result<()> {
    let native = Change::Json(
        "POST",
        "/api/v1/catalogs/lake/schemas".to_string(),
        Some(json!({"name": "silver"})),
    );
    let request = support::catalog_create_schema_request("", "", "lake", "silver");
    for change in [
        native,
        Change::Apply(request.clone()),
        Change::Root(request),
    ] {
        let fixture = Fixture::new().await?;
        let key = uuid::Uuid::now_v7().to_string();
        let first = fixture.send(&change, Some(&key), Some(OWNER)).await?;
        assert!(first.status.is_success(), "{}", first.text());
        let replay = fixture.send(&change, Some(&key), Some(OWNER)).await?;
        assert_eq!(replay.status, first.status, "{}", replay.text());

        let other = fixture.send(&change, Some(&key), Some(OTHER)).await?;
        assert_eq!(other.status, StatusCode::FORBIDDEN, "{}", other.text());
        revoke(&fixture.storage, OWNER, "MANAGE", ("CATALOG", "lake")).await?;
        let revoked = fixture.send(&change, Some(&key), Some(OWNER)).await?;
        assert_eq!(revoked.status, StatusCode::FORBIDDEN, "{}", revoked.text());
        assert!(!revoked.text().contains("silver"), "{}", revoked.text());
    }
    Ok(())
}

/// A new workspace has no catalog. Its administrator creates the first catalog,
/// schema and table on each surface.
#[tokio::test]
async fn an_administrator_creates_the_first_catalog_and_schema() -> Result<()> {
    let json = |uri: String, body| Change::Json("POST", uri, Some(body));
    let apply = Change::Apply;
    let surfaces = [
        [
            json("/api/v1/catalogs".into(), json!({"name": "first"})),
            json(
                "/api/v1/catalogs/first/schemas".into(),
                json!({"name": "one"}),
            ),
        ],
        [
            json(format!("{UC}/catalogs"), json!({"name": "first"})),
            json(
                format!("{UC}/schemas"),
                json!({"name": "one", "catalog_name": "first"}),
            ),
        ],
        [
            apply(support::catalog_create_catalog_request("", "", "first")),
            apply(support::catalog_create_schema_request(
                "", "", "first", "one",
            )),
        ],
    ];
    for changes in surfaces {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = support::scoped_storage(Arc::clone(&backend));
        seed_metastore_admin(&storage, ADMIN).await?;
        let fixture = Fixture {
            router: router(&backend),
            backend,
            storage,
        };
        for change in &changes {
            let reply = fixture.send(change, None, Some(ADMIN)).await?;
            assert!(reply.status.is_success(), "{}", reply.text());
        }
        let register = apply(support::catalog_register_table_in_schema_request(
            "", "", "first", "one", "table",
        ));
        let reply = fixture.send(&register, None, Some(ADMIN)).await?;
        assert!(reply.status.is_success(), "{}", reply.text());
        assert!(
            table_id(&fixture.storage, "first", "one", "table")
                .await?
                .is_some()
        );
    }
    Ok(())
}

/// The Unity Catalog reads give a principal without grants the fields of the
/// native reads. Storage roots and properties need `MANAGE` on the object.
#[tokio::test]
async fn unity_reads_hide_storage_and_properties() -> Result<()> {
    let fixture = Fixture::new().await?;
    let secret = object_url("private");
    let body = json!({"storage_root": secret, "properties": {"team": "private-team"}});
    for path in ["/catalogs/lake", "/schemas/lake.bronze"] {
        let change = Change::Json("PATCH", format!("{UC}{path}"), Some(body.clone()));
        let reply = fixture.send(&change, None, Some(ADMIN)).await?;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    }
    for path in [
        "/catalogs",
        "/catalogs/lake",
        "/schemas?catalog_name=lake",
        "/schemas/lake.bronze",
    ] {
        let get = Change::Json("GET", format!("{UC}{path}"), None);
        for (user, shown) in [
            (Some(OTHER), false),
            (None, false),
            (Some(OWNER), true),
            (Some(ADMIN), true),
        ] {
            let reply = fixture.send(&get, None, user).await?;
            assert_eq!(reply.status, StatusCode::OK, "{path} {user:?}");
            for value in [secret.as_str(), "private-team"] {
                assert_eq!(
                    reply.text().contains(value),
                    shown,
                    "{path} as {user:?}: {}",
                    reply.text()
                );
            }
        }
    }
    Ok(())
}

/// The Iceberg reads hide a table from a principal that the native reads hide
/// it from.
#[tokio::test]
async fn iceberg_reads_follow_table_visibility() -> Result<()> {
    let fixture = Fixture::with_iceberg_table().await?;
    let get = |method, path: &str| Change::Json(method, format!("{ICE}{path}"), None);
    let table = "/namespaces/sales/tables/ice";
    for method in ["GET", "HEAD"] {
        for user in [Some(OTHER), None] {
            let reply = fixture.send(&get(method, table), None, user).await?;
            assert!(
                [StatusCode::NOT_FOUND, StatusCode::FORBIDDEN].contains(&reply.status),
                "{method} as {user:?}: {}",
                reply.status
            );
        }
        let reply = fixture.send(&get(method, table), None, Some(OWNER)).await?;
        assert!(reply.status.is_success(), "{method}: {}", reply.text());
    }
    let list = get("GET", "/namespaces/sales/tables");
    let hidden = fixture.send(&list, None, Some(OTHER)).await?;
    assert_eq!(hidden.status, StatusCode::NOT_FOUND, "{}", hidden.text());
    let shown = fixture.send(&list, None, Some(OWNER)).await?;
    assert_eq!(shown.json()["identifiers"][0]["name"], "ice");
    Ok(())
}

/// Approves the workspace prefix of [`ROOT_URL`] for governed storage.
async fn govern_storage(storage: &ScopedStorage) -> Result<()> {
    set_governed_storage(storage, LifecycleState::Active).await
}

/// Publishes the external location of [`ROOT_URL`] in the given state.
async fn set_governed_storage(storage: &ScopedStorage, state: LifecycleState) -> Result<()> {
    let location = "location_object_authz";
    let owner = || "fixture-owner".to_string();
    let mutations = [
        MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
            credential_id: "credential_object_authz".to_string(),
            name: "object-authz-storage".to_string(),
            cloud: "s3".to_string(),
            owner: owner(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
            secret_material_ref: None,
            encrypted_payload: None,
        }),
        MetastoreMutation::ExternalLocationUpserted(ExternalLocationRecord {
            location_id: location.to_string(),
            name: "object-authz-root".to_string(),
            url: object_url(""),
            credential_id: "credential_object_authz".to_string(),
            owner: owner(),
            lifecycle_state: state,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        }),
        MetastoreMutation::WorkspaceBindingUpserted(WorkspaceBindingRecord {
            binding_id: "binding_object_authz".to_string(),
            workspace_id: WORKSPACE.to_string(),
            object_id: location.to_string(),
            object_type: "EXTERNAL_LOCATION".to_string(),
            owner: owner(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        }),
    ];
    let scope = ControlPlaneScope::workspace_alias(TENANT, WORKSPACE)?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    for (index, mutation) in mutations.into_iter().enumerate() {
        let sequence = ledger
            .latest_watermark()
            .await?
            .map_or(1, |watermark| watermark.sequence + 1);
        let event_id = format!("governed_storage_{}_{index}", state.as_str());
        ledger
            .append_event(&MetastoreEvent::new_scoped(
                &scope, &event_id, sequence, mutation,
            ))
            .await?;
    }
    publish_current_metastore_projection(storage, &ProjectionRegistry::default()).await?;
    Ok(())
}

/// A small Parquet object with one `revenue` value.
fn parquet(value: i64) -> Result<Bytes> {
    use arrow::array::{ArrayRef, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "revenue",
        DataType::Int64,
        false,
    )]));
    let revenue: ArrayRef = Arc::new(Int64Array::from(vec![value]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![revenue])?;
    let mut writer = parquet::arrow::ArrowWriter::try_new(Vec::new(), schema, None)?;
    writer.write(&batch)?;
    Ok(Bytes::from(writer.into_inner()?))
}

fn move_table(table: &str, location: String) -> ApplyCatalogDdlRequest {
    let mut request = support::catalog_update_table_request("", "", "sales", table, None);
    if let Some(catalog_ddl_operation::Op::UpdateTable(update)) =
        request.ddl.as_mut().and_then(|ddl| ddl.op.as_mut())
    {
        update.location = Some(location);
    }
    request
}

/// A principal that may read one table points it at another table's object and
/// reads through it. Neither `SELECT` nor `MANAGE` on the first table allows
/// that, on either transaction route.
#[tokio::test]
async fn a_moved_table_cannot_read_another_tables_data() -> Result<()> {
    let (own_bytes, private_bytes) = (parquet(1)?, parquet(2)?);
    let mut wrong = Vec::new();
    for privilege in ["SELECT", "MANAGE"] {
        for root in [false, true] {
            let fixture = Fixture::new().await?;
            let storage = &fixture.storage;
            for (path, bytes) in [
                ("data/mine.parquet", &own_bytes),
                ("data/private.parquet", &private_bytes),
            ] {
                storage
                    .put_raw(path, bytes.clone(), WritePrecondition::None)
                    .await?;
            }
            let mine = object_url("data/mine.parquet");
            let private = object_url("data/private.parquet");
            let mine_id = register(storage, "default", "sales", "mine", Some(mine.clone())).await?;
            let private_id = register(
                storage,
                "default",
                "sales",
                "private",
                Some(private.clone()),
            )
            .await?;
            for id in [&mine_id, &private_id] {
                seed_securable(storage, "TABLE", id).await?;
            }
            for (privilege, object) in [
                ("USE_CATALOG", ("CATALOG", "default")),
                ("USE_SCHEMA", ("SCHEMA", "default.sales")),
                (privilege, ("TABLE", mine_id.as_str())),
            ] {
                grant(storage, OTHER, privilege, object).await?;
            }
            govern_storage(storage).await?;

            let read = |id: &str| {
                Change::Json(
                    "POST",
                    format!("{UC}/extensions/table-reads/{id}"),
                    Some(json!({})),
                )
            };
            // The fixture works: the caller reads its table and not the other.
            let reply = fixture.send(&read(&mine_id), None, Some(OTHER)).await?;
            assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
            assert_eq!(reply.body, own_bytes);
            let reply = fixture.send(&read(&private_id), None, Some(OTHER)).await?;
            assert_eq!(reply.status, StatusCode::FORBIDDEN, "{}", reply.text());

            let request = move_table("mine", private);
            let change = if root {
                Change::Root(request)
            } else {
                Change::Apply(request)
            };
            let before = store_cut(&fixture.backend).await?;
            let moved = fixture.send(&change, None, Some(OTHER)).await?;
            let changed = fixture.changed(&before).await?;
            let read = fixture.send(&read(&mine_id), None, Some(OTHER)).await?;
            let leaked = read.body == private_bytes;
            println!(
                "MATRIX | {} | move table holding {privilege}, then read | move={}{} | read={} \
                 other table's data={leaked}",
                if root {
                    "commitRootTransaction"
                } else {
                    "applyCatalogDdl"
                },
                moved.status.as_u16(),
                if changed.is_empty() { "" } else { " wrote" },
                read.status.as_u16(),
            );
            let refusal = if privilege == "SELECT" {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::BAD_REQUEST
            };
            if leaked || moved.status != refusal || !changed.is_empty() || read.body != own_bytes {
                wrong.push(format!(
                    "{privilege} root={root}: move {} {}, changed {changed:?}, leaked {leaked}",
                    moved.status,
                    moved.text()
                ));
            }
        }
    }
    assert_none(&wrong);
    Ok(())
}

/// Not even an administrator moves a table, and a table registered through a
/// transaction route needs a governed location like one registered natively.
#[tokio::test]
async fn transaction_locations_are_fixed_and_governed() -> Result<()> {
    let fixture = Fixture::new().await?;
    govern_storage(&fixture.storage).await?;
    let register_at = |name: &str, location: &str| {
        let mut request = support::catalog_register_table_request("", "", "sales", name);
        if let Some(catalog_ddl_operation::Op::RegisterTable(register)) =
            request.ddl.as_mut().and_then(|ddl| ddl.op.as_mut())
        {
            register.location = Some(location.to_string());
        }
        request
    };
    for wrap in [Change::Apply, Change::Root] {
        let before = store_cut(&fixture.backend).await?;
        for request in [
            move_table("orders", object_url("data/orders")),
            register_at("outside", "s3://ungoverned-bucket/data"),
        ] {
            let reply = fixture.send(&wrap(request), None, Some(ADMIN)).await?;
            assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{}", reply.text());
        }
        assert_eq!(fixture.changed(&before).await?, Vec::<String>::new());
    }
    let governed = register_at("inside", &object_url("data/inside"));
    let reply = fixture
        .send(&Change::Apply(governed), None, Some(ADMIN))
        .await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    Ok(())
}

/// A registration that committed is answered from its receipt, also when its
/// location is no longer governed. Everything else on that location is refused
/// alike, whether the key is unused or was used for something else.
#[tokio::test]
async fn a_committed_registration_replays_after_its_location_lost_governance() -> Result<()> {
    type Wrap = fn(ApplyCatalogDdlRequest) -> Change;

    let fixture = Fixture::new().await?;
    govern_storage(&fixture.storage).await?;
    let register_at = |name: &str| {
        let mut request = support::catalog_register_table_request("", "", "sales", name);
        if let Some(catalog_ddl_operation::Op::RegisterTable(register)) =
            request.ddl.as_mut().and_then(|ddl| ddl.op.as_mut())
        {
            register.location = Some(at(&format!("data/{name}")));
        }
        request
    };
    let routes: [(&str, Wrap); 2] = [("first", Change::Apply), ("second", Change::Root)];
    let mut committed = Vec::new();
    for (name, wrap) in routes {
        let reply = fixture
            .send(&wrap(register_at(name)), Some(name), Some(ADMIN))
            .await?;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
        committed.push(reply.text());
    }
    set_governed_storage(&fixture.storage, LifecycleState::Disabled).await?;

    let before = store_cut(&fixture.backend).await?;
    for ((name, wrap), first) in routes.into_iter().zip(committed) {
        let reply = fixture
            .send(&wrap(register_at(name)), Some(name), Some(ADMIN))
            .await?;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
        assert_eq!(reply.text(), first, "{name}");
        for key in [name, "unused-key"] {
            let reply = fixture
                .send(&wrap(register_at("another")), Some(key), Some(ADMIN))
                .await?;
            assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{name} {key}");
        }
    }
    assert_eq!(fixture.changed(&before).await?, Vec::<String>::new());
    Ok(())
}

/// The seeded securables have an owner of record other than the callers, so the
/// cases above depend on grants. Ownership itself also authorizes.
#[tokio::test]
async fn an_owner_of_record_manages_its_catalog() -> Result<()> {
    let fixture = Fixture::new().await?;
    let spare = arco_test_utils::object_id(&fixture.storage, "spare").await;
    let scope = ControlPlaneScope::workspace_alias(TENANT, WORKSPACE)?;
    let ledger = MetastoreLedger::new(fixture.storage.clone())?;
    let sequence = ledger
        .latest_watermark()
        .await?
        .map_or(1, |watermark| watermark.sequence + 1);
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            "transfer_spare",
            sequence,
            MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
                object_id: spare,
                object_type: "CATALOG".to_string(),
                qualified_name: "spare".to_string(),
                owner: OTHER.to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 2,
                properties: BTreeMap::new(),
            }),
        ))
        .await?;
    let drop = |name: &str| Change::Json("DELETE", format!("{UC}/catalogs/{name}"), None);
    let refused = fixture.send(&drop("lake"), None, Some(OTHER)).await?;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    let dropped = fixture.send(&drop("spare"), None, Some(OTHER)).await?;
    assert_eq!(dropped.status, StatusCode::OK, "{}", dropped.text());
    Ok(())
}

/// A principal that may create tables and holds nothing on existing ones.
const CREATOR: &str = "object-creator";
/// The table whose files nobody else may reach. Its name and ID must not
/// appear in an answer.
const VICTIM: &str = "payroll";

fn at(relative: &str) -> String {
    object_url(relative)
}

/// Locations that reach the files of a table registered at `data/private`.
fn overlapping_locations() -> Vec<(&'static str, String)> {
    let scope = format!("tenant={TENANT}/workspace={WORKSPACE}");
    vec![
        ("same", at("data/private")),
        ("trailing slash", at("data/private/")),
        ("parent", at("data")),
        ("child", at("data/private/part")),
        ("doubled slash", at("data//private")),
        ("other case", at("data/PRIVATE")),
        (
            "other scheme and bucket case",
            at("data/private").replace("s3://object", "S3A://Object"),
        ),
        ("percent-encoded", at("data/priv%61te")),
        ("percent-encoded twice", at("data/priv%2561te")),
        ("encoded separator", at("data%2Fprivate")),
        ("dot segment", at("data/./private")),
        ("parent segment", at("data/open/../private")),
        ("encoded parent segment", at("data/open/%2E%2E/private")),
        ("relative", "data/private".to_string()),
        ("scope-relative", format!("{scope}/data/private")),
        ("whole workspace", at("")),
        ("whole bucket", format!("{ROOT_URL}/")),
    ]
}

/// Locations next to `data/private` that share only a name prefix with it.
fn sibling_locations() -> Vec<(&'static str, String)> {
    vec![
        ("longer sibling", at("data/private2")),
        ("shorter sibling", at("data/priv")),
        ("sibling below a longer name", at("data/private.old/part")),
    ]
}

fn iceberg_metadata(location: &str) -> Value {
    json!({
        "format-version": 2,
        "table-uuid": "550e8400-e29b-41d4-a716-446655440000",
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 1_700_000_000_000_i64,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{
            "schema-id": 0,
            "type": "struct",
            "fields": [{"id": 1, "name": "id", "type": "long", "required": true}]
        }],
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "properties": {},
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 0,
        "refs": {},
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}]
    })
}

async fn stage_metadata(storage: &ScopedStorage, path: &str, location: &str) -> Result<()> {
    let bytes = Bytes::from(iceberg_metadata(location).to_string());
    storage
        .put_raw(path, bytes, WritePrecondition::None)
        .await?;
    Ok(())
}

const STAGED: &str = "staged/metadata/v1.metadata.json";

fn iceberg_register(name: &str, metadata: &str, overwrite: bool) -> Change {
    Change::Json(
        "POST",
        format!("{ICE}/namespaces/sales/register"),
        Some(json!({"name": name, "metadata-location": metadata, "overwrite": overwrite})),
    )
}

/// The registration of `default.sales.fresh` at `location` on each route that
/// accepts a location, with the answer for success.
fn registrations(location: &str) -> Vec<(&'static str, Change, StatusCode)> {
    let mut ddl = support::catalog_register_table_request("", "", "sales", "fresh");
    if let Some(catalog_ddl_operation::Op::RegisterTable(register)) =
        ddl.ddl.as_mut().and_then(|ddl| ddl.op.as_mut())
    {
        register.location = Some(location.to_string());
        register.format = Some(TableFormat::Parquet as i32);
    }
    let mut iceberg = iceberg_table("fresh");
    iceberg["location"] = json!(location);
    vec![
        (
            "native",
            Change::Json(
                "POST",
                "/api/v1/catalogs/default/schemas/sales/tables".to_string(),
                Some(json!({
                    "name": "fresh", "format": "parquet", "location": location,
                    "columns": columns()
                })),
            ),
            StatusCode::CREATED,
        ),
        (
            "applyCatalogDdl",
            Change::Apply(ddl.clone()),
            StatusCode::OK,
        ),
        ("commitRootTransaction", Change::Root(ddl), StatusCode::OK),
        (
            "unity",
            Change::Json(
                "POST",
                format!("{UC}/tables"),
                Some(json!({
                    "name": "fresh", "catalog_name": "default", "schema_name": "sales",
                    "table_type": "EXTERNAL", "data_source_format": "PARQUET",
                    "storage_location": location,
                    "columns": [{
                        "name": "id", "type_text": "bigint", "type_json": "\"long\"",
                        "type_name": "LONG", "position": 0, "nullable": false
                    }]
                })),
            ),
            StatusCode::OK,
        ),
        (
            "iceberg create",
            Change::Json(
                "POST",
                format!("{ICE}/namespaces/sales/tables"),
                Some(iceberg),
            ),
            StatusCode::OK,
        ),
        (
            "iceberg register",
            iceberg_register("fresh", STAGED, false),
            StatusCode::OK,
        ),
    ]
}

/// [`Fixture::new`] with [`VICTIM`] at `location` and [`CREATOR`].
async fn with_victim(location: &str) -> Result<(Fixture, String)> {
    let fixture = Fixture::new().await?;
    let storage = &fixture.storage;
    let id = register(
        storage,
        "default",
        "sales",
        VICTIM,
        Some(location.to_string()),
    )
    .await?;
    own(storage, "TABLE", &id).await?;
    seed_principal(storage, CREATOR).await?;
    for (privilege, object) in [
        ("USE_CATALOG", ("CATALOG", "default")),
        ("USE_SCHEMA", ("SCHEMA", "default.sales")),
        ("CREATE_TABLE", ("SCHEMA", "default.sales")),
    ] {
        grant(storage, CREATOR, privilege, object).await?;
    }
    Ok((fixture, id))
}

/// `CREATE_TABLE` does not let a principal put a table over another table's
/// files, on any route and however the location is spelled.
#[tokio::test]
async fn a_new_table_cannot_overlap_another_table() -> Result<()> {
    let mut wrong = Vec::new();
    for (overlaps, spellings) in [
        (true, overlapping_locations()),
        (false, sibling_locations()),
    ] {
        for (what, location) in spellings {
            for (surface, change, success) in registrations(&location) {
                let (fixture, victim) = with_victim(&at("data/private")).await?;
                stage_metadata(&fixture.storage, STAGED, &location).await?;
                let reply = fixture.send(&change, None, Some(CREATOR)).await?;
                let registered = table_id(&fixture.storage, "default", "sales", "fresh")
                    .await?
                    .is_some();
                let named = reply.text().contains(VICTIM)
                    || reply.text().contains(&victim)
                    || reply.text().contains(OWNER);
                println!(
                    "MATRIX | {surface} | register at {what} | {}{}",
                    reply.status.as_u16(),
                    if registered { " registered" } else { "" }
                );
                let right = if overlaps {
                    matches!(reply.status, StatusCode::CONFLICT | StatusCode::BAD_REQUEST)
                        && !registered
                        && !named
                } else {
                    reply.status == success && registered
                };
                if !right {
                    wrong.push(format!(
                        "{surface} | {what}: {} registered={registered} {}",
                        reply.status,
                        reply.text()
                    ));
                }
            }
        }
    }
    assert_none(&wrong);
    Ok(())
}

/// The same for a table without a location, whose files are below
/// `tables/{id}`.
#[tokio::test]
async fn a_new_table_cannot_overlap_a_default_location() -> Result<()> {
    let fixture = Fixture::new().await?;
    grant(
        &fixture.storage,
        OTHER,
        "CREATE_TABLE",
        ("SCHEMA", "default.sales"),
    )
    .await?;
    for (privilege, object) in [
        ("USE_CATALOG", ("CATALOG", "default")),
        ("USE_SCHEMA", ("SCHEMA", "default.sales")),
    ] {
        grant(&fixture.storage, OTHER, privilege, object).await?;
    }
    let orders = table_id(&fixture.storage, "default", "sales", "orders")
        .await?
        .context("orders")?;
    let mut wrong = Vec::new();
    for (name, location) in [
        ("one", format!("tables/{orders}")),
        // The Delta coordinator ignores the bucket.
        ("two", format!("s3://another-bucket/tables/{orders}")),
    ] {
        let change = Change::Json(
            "POST",
            "/api/v1/catalogs/default/schemas/sales/tables".to_string(),
            Some(json!({
                "name": name, "format": "delta", "location": location, "columns": columns()
            })),
        );
        let reply = fixture.send(&change, None, Some(OTHER)).await?;
        println!(
            "MATRIX | native | register Delta at a default location | {}",
            reply.status.as_u16()
        );
        if reply.status != StatusCode::CONFLICT {
            wrong.push(format!("{location}: {}", reply.status));
        }
    }
    assert_none(&wrong);
    Ok(())
}

/// A Parquet table in another bucket shares nothing with `orders`. As a Delta
/// table it would use the log of `orders`.
#[tokio::test]
async fn a_format_change_cannot_reach_another_table() -> Result<()> {
    let fixture = Fixture::new().await?;
    let storage = &fixture.storage;
    let orders = table_id(storage, "default", "sales", "orders")
        .await?
        .context("orders")?;
    let location = format!("s3://another-bucket/tables/{orders}");
    let id = register(storage, "default", "sales", "mine", Some(location)).await?;
    seed_securable(storage, "TABLE", &id).await?;
    for (privilege, object) in [
        ("USE_CATALOG", ("CATALOG", "default")),
        ("USE_SCHEMA", ("SCHEMA", "default.sales")),
        ("MANAGE", ("TABLE", id.as_str())),
    ] {
        grant(storage, OTHER, privilege, object).await?;
    }
    let mut wrong = Vec::new();
    let routes: [(&str, DdlRoute); 2] = [
        ("applyCatalogDdl", Change::Apply),
        ("commitRootTransaction", Change::Root),
    ];
    for (surface, wrap) in routes {
        let describe = support::catalog_update_table_request("", "", "sales", "mine", Some("x"));
        let mut change = describe.clone();
        if let Some(catalog_ddl_operation::Op::UpdateTable(update)) =
            change.ddl.as_mut().and_then(|ddl| ddl.op.as_mut())
        {
            update.format = Some(TableFormat::Delta as i32);
        }
        let described = fixture.send(&wrap(describe), None, Some(OTHER)).await?;
        assert_eq!(described.status, StatusCode::OK, "{}", described.text());
        let reply = fixture.send(&wrap(change), None, Some(OTHER)).await?;
        println!(
            "MATRIX | {surface} | change format onto another table's files | {}",
            reply.status.as_u16()
        );
        if reply.status != StatusCode::CONFLICT {
            wrong.push(format!("{surface}: {} {}", reply.status, reply.text()));
        }
    }
    assert_none(&wrong);
    Ok(())
}

/// Iceberg registration returns the metadata file that it was pointed at, so
/// it must not read one that belongs to another table. A refused overwrite
/// keeps the table that it would have replaced.
#[tokio::test]
async fn iceberg_register_does_not_return_another_tables_metadata() -> Result<()> {
    let (fixture, _) = with_victim(&at("data/private")).await?;
    let storage = &fixture.storage;
    let inside = "data/private/metadata/v1.metadata.json";
    let mut secret = iceberg_metadata(&at("data/elsewhere"));
    secret["properties"] = json!({"note": "only for payroll readers"});
    storage
        .put_raw(
            inside,
            Bytes::from(secret.to_string()),
            WritePrecondition::None,
        )
        .await?;
    let reply = fixture
        .send(
            &iceberg_register("fresh", inside, false),
            None,
            Some(CREATOR),
        )
        .await?;
    println!(
        "MATRIX | iceberg register | metadata file of another table | {} returned={}",
        reply.status.as_u16(),
        reply.text().contains("only for")
    );
    assert_eq!(reply.status, StatusCode::CONFLICT, "{}", reply.text());
    assert!(!reply.text().contains("only for"));
    // A file that does not exist gets the same answer.
    let absent = fixture
        .send(
            &iceberg_register("fresh", "data/private/metadata/none.json", false),
            None,
            Some(CREATOR),
        )
        .await?;
    assert_eq!((absent.status, absent.body), (reply.status, reply.body));

    let own_location = at("data/ice");
    stage_metadata(storage, STAGED, &own_location).await?;
    let overwrite = iceberg_register("ice", STAGED, true);
    let reply = fixture.send(&overwrite, None, Some(ADMIN)).await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    // The same location again: the table it replaces does not count.
    let reply = fixture.send(&overwrite, None, Some(ADMIN)).await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    let kept = table_id(storage, "default", "sales", "ice").await?;
    stage_metadata(storage, STAGED, &at("data/private")).await?;
    let reply = fixture.send(&overwrite, None, Some(ADMIN)).await?;
    assert_eq!(reply.status, StatusCode::CONFLICT, "{}", reply.text());
    assert_eq!(table_id(storage, "default", "sales", "ice").await?, kept);
    Ok(())
}

/// A commit cannot send a table's files to another table, and may use any path
/// inside its own location.
#[tokio::test]
async fn an_iceberg_commit_cannot_write_into_another_table() -> Result<()> {
    let mut wrong = Vec::new();
    for key in [
        "write.data.path",
        "write.metadata.path",
        "write.object-storage.path",
    ] {
        let fixture = Fixture::with_iceberg_table().await?;
        register(
            &fixture.storage,
            "default",
            "sales",
            VICTIM,
            Some(at("data/private")),
        )
        .await?;
        let own = format!("tenant={TENANT}/workspace={WORKSPACE}/warehouse/sales/ice/files");
        for (what, path, allowed) in [
            ("another table", at("data/private/part"), false),
            ("its own location", own, true),
        ] {
            let commit = json!({
                "requirements": [],
                "updates": [{"action": "set-properties", "updates": {key: path}}]
            });
            let mut transaction = commit.clone();
            transaction["identifier"] = json!({"namespace": ["sales"], "name": "ice"});
            for (surface, change, success) in [
                (
                    "iceberg commit",
                    Change::Json(
                        "POST",
                        format!("{ICE}/namespaces/sales/tables/ice"),
                        Some(commit.clone()),
                    ),
                    StatusCode::OK,
                ),
                (
                    "iceberg transaction",
                    Change::Json(
                        "POST",
                        format!("{ICE}/transactions/commit"),
                        Some(json!({"table-changes": [transaction]})),
                    ),
                    StatusCode::NO_CONTENT,
                ),
            ] {
                let reply = fixture.send(&change, None, Some(OWNER)).await?;
                println!(
                    "MATRIX | {surface} | set {key} to {what} | {}",
                    reply.status.as_u16()
                );
                let right = if allowed {
                    reply.status == success
                } else {
                    reply.status == StatusCode::BAD_REQUEST && !reply.text().contains(VICTIM)
                };
                if !right {
                    wrong.push(format!("{surface} {key} {what}: {}", reply.text()));
                }
            }
        }
    }
    assert_none(&wrong);
    Ok(())
}

/// Paths that only some reader takes for a path inside the table, and the
/// older names of the path properties.
#[tokio::test]
async fn an_iceberg_commit_cannot_redirect_by_another_reading() -> Result<()> {
    let scope = format!("tenant={TENANT}/workspace={WORKSPACE}");
    let mut wrong = Vec::new();
    for (location, key, path) in [
        (
            Some(format!("{ROOT_URL}/raw/a")),
            "write.data.path",
            format!("{ROOT_URL}/victim/{scope}/raw/a"),
        ),
        (
            None,
            "write.data.path",
            "s3://corp/warehouse/sales/fresh".to_string(),
        ),
        (
            Some(at("raw/a")),
            "write.data.path",
            format!("{ROOT_URL}/raw/a"),
        ),
        (None, "write.folder-storage.path", at("data/private/part")),
        (None, "write.files.path", at("data/private/part")),
    ] {
        let fixture = Fixture::new().await?;
        let mut body = iceberg_table("fresh");
        if let Some(location) = &location {
            body["location"] = json!(location);
        }
        let create = Change::Json("POST", format!("{ICE}/namespaces/sales/tables"), Some(body));
        let created = fixture.send(&create, None, Some(ADMIN)).await?;
        ensure!(created.status == StatusCode::OK, "{}", created.text());
        let id = table_id(&fixture.storage, "default", "sales", "fresh")
            .await?
            .context("fresh")?;
        // `MODIFY` is enough to commit.
        seed_securable(&fixture.storage, "TABLE", &id).await?;
        for (privilege, object) in [
            ("USE_CATALOG", ("CATALOG", "default")),
            ("USE_SCHEMA", ("SCHEMA", "default.sales")),
            ("SELECT", ("TABLE", id.as_str())),
            ("MODIFY", ("TABLE", id.as_str())),
        ] {
            grant(&fixture.storage, OTHER, privilege, object).await?;
        }
        let commit = |updates: Value| {
            Change::Json(
                "POST",
                format!("{ICE}/namespaces/sales/tables/fresh"),
                Some(json!({"requirements": [], "updates": [
                    {"action": "set-properties", "updates": updates}
                ]})),
            )
        };
        let harmless = fixture
            .send(&commit(json!({"owner": "x"})), None, Some(OTHER))
            .await?;
        ensure!(harmless.status == StatusCode::OK, "{}", harmless.text());
        let reply = fixture
            .send(&commit(json!({key: path})), None, Some(OTHER))
            .await?;
        println!(
            "MATRIX | iceberg commit | {key}={path} for a table at {} | {}",
            location.as_deref().unwrap_or("its default location"),
            reply.status.as_u16()
        );
        if reply.status != StatusCode::BAD_REQUEST {
            wrong.push(format!("{location:?} {key} {path}: {}", reply.status));
        }
    }
    assert_none(&wrong);
    Ok(())
}

/// The whole path: register over another table's file, then read it through
/// the table-read extension.
#[tokio::test]
async fn a_new_table_cannot_read_another_tables_data() -> Result<()> {
    let file = at("data/private.parquet");
    let private_bytes = parquet(2)?;
    let mut wrong = Vec::new();
    for (surface, change, _) in registrations(&file) {
        if surface.starts_with("iceberg") {
            continue;
        }
        let (fixture, _) = with_victim(&file).await?;
        let storage = &fixture.storage;
        storage
            .put_raw(
                "data/private.parquet",
                private_bytes.clone(),
                WritePrecondition::None,
            )
            .await?;
        govern_storage(storage).await?;
        let reply = fixture.send(&change, None, Some(CREATOR)).await?;
        let leaked = if let Some(id) = table_id(storage, "default", "sales", "fresh").await? {
            // The registrant's own table: it gets the read grant.
            seed_securable(storage, "TABLE", &id).await?;
            grant(storage, CREATOR, "SELECT", ("TABLE", &id)).await?;
            publish_current_metastore_projection(storage, &ProjectionRegistry::default()).await?;
            let read = Change::Json(
                "POST",
                format!("{UC}/extensions/table-reads/{id}"),
                Some(json!({})),
            );
            fixture.send(&read, None, Some(CREATOR)).await?.body == private_bytes
        } else {
            false
        };
        println!(
            "MATRIX | {surface} | register over another table, then read | {} other table's \
             data={leaked}",
            reply.status.as_u16()
        );
        if leaked || reply.status != StatusCode::CONFLICT {
            wrong.push(format!("{surface}: {} leaked={leaked}", reply.status));
        }
    }
    assert_none(&wrong);
    Ok(())
}

/// Two registrations of one location at the same time: one of them commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_registrations_of_one_location_cannot_both_pass() -> Result<()> {
    let (fixture, _) = with_victim(&at("data/private")).await?;
    let mut both = Vec::new();
    for round in 0..8 {
        let register_at = |name: &str, location: String| {
            Change::Json(
                "POST",
                "/api/v1/catalogs/default/schemas/sales/tables".to_string(),
                Some(json!({
                    "name": name, "format": "parquet", "location": location,
                    "columns": columns()
                })),
            )
        };
        let left = register_at(&format!("left{round}"), at(&format!("race/{round}")));
        let right = register_at(
            &format!("right{round}"),
            at(&format!("race/{round}/inner/")),
        );
        let (one, two) = tokio::join!(
            fixture.send(&left, None, Some(CREATOR)),
            fixture.send(&right, None, Some(CREATOR)),
        );
        let created = [one?, two?]
            .iter()
            .filter(|reply| reply.status == StatusCode::CREATED)
            .count();
        if created != 1 {
            both.push(format!("round {round}: {created} registrations passed"));
        }
    }
    println!(
        "MATRIX | native | concurrent registrations of one location | rounds wrong={}",
        both.len()
    );
    assert_none(&both);
    Ok(())
}

/// Names may hold a dot, so `a` + `b.c` and `a.b` + `c` are two schemas. A
/// grant on one is not a grant on the other, and a grant recorded under a name,
/// plain or escaped, is on neither.
#[tokio::test]
async fn a_grant_on_a_dotted_name_covers_only_its_own_schema() -> Result<()> {
    for (by_name, expected) in [
        (None, StatusCode::CREATED),
        (Some("a~1b~~c"), StatusCode::FORBIDDEN),
        (Some("a.b.c"), StatusCode::FORBIDDEN),
    ] {
        let fixture = Fixture::new().await?;
        let storage = &fixture.storage;
        let writer = catalog_writer(storage).await?;
        let mut granted = String::new();
        for (catalog, schema) in [("a", "b.c"), ("a.b", "c")] {
            let id = writer
                .create_catalog(catalog, None, WriteOptions::default())
                .await?
                .id;
            granted = writer
                .create_schema(catalog, schema, None, WriteOptions::default())
                .await?
                .id;
            catalog_grants::seed_securable(storage, "CATALOG", &id).await?;
            catalog_grants::grant(storage, OTHER, "USE_CATALOG", ("CATALOG", &id)).await?;
        }
        let granted = by_name.unwrap_or(&granted);
        catalog_grants::seed_securable(storage, "SCHEMA", granted).await?;
        for privilege in ["USE_SCHEMA", "CREATE_TABLE"] {
            catalog_grants::grant(storage, OTHER, privilege, ("SCHEMA", granted)).await?;
        }
        for (path, status) in [
            ("catalogs/a/schemas/b.c", StatusCode::FORBIDDEN),
            ("catalogs/a.b/schemas/c", expected),
        ] {
            let change = Change::Json(
                "POST",
                format!("/api/v1/{path}/tables"),
                Some(json!({"name": "fresh", "format": "delta", "columns": columns()})),
            );
            let reply = fixture.send(&change, None, Some(OTHER)).await?;
            assert_eq!(reply.status, status, "{granted} {path}: {}", reply.text());
        }
    }
    Ok(())
}

/// A rename takes a name as a creation does, so it also takes the right to
/// create the new name.
#[tokio::test]
async fn a_rename_needs_the_right_to_create_the_new_name() -> Result<()> {
    let fixture = Fixture::new().await?;
    let storage = &fixture.storage;
    seed_principal(storage, CREATOR).await?;
    for (privilege, object) in [
        ("USE_CATALOG", ("CATALOG", "lake")),
        ("MANAGE", ("SCHEMA", "lake.bronze")),
    ] {
        grant(storage, CREATOR, privilege, object).await?;
    }
    let patch = |path: &str, body| Change::Json("PATCH", format!("{UC}{path}"), Some(body));
    let mut wrong = Vec::new();
    for (what, user, path, body, expected) in [
        (
            "schema comment by its manager",
            CREATOR,
            "/schemas/lake.bronze",
            json!({"comment": "x"}),
            StatusCode::OK,
        ),
        (
            "schema rename by its manager",
            CREATOR,
            "/schemas/lake.bronze",
            json!({"new_name": "copper"}),
            StatusCode::FORBIDDEN,
        ),
        (
            "schema rename to its own name by its manager",
            CREATOR,
            "/schemas/lake.bronze",
            json!({"new_name": "bronze"}),
            StatusCode::OK,
        ),
        (
            "catalog rename to its own name by its manager",
            OWNER,
            "/catalogs/lake",
            json!({"new_name": "lake"}),
            StatusCode::OK,
        ),
        (
            "schema rename by the catalog's manager",
            OWNER,
            "/schemas/lake.bronze",
            json!({"new_name": "copper"}),
            StatusCode::OK,
        ),
        (
            "catalog rename by its manager",
            OWNER,
            "/catalogs/lake",
            json!({"new_name": "pond"}),
            StatusCode::FORBIDDEN,
        ),
        (
            "catalog rename by an administrator",
            ADMIN,
            "/catalogs/lake",
            json!({"new_name": "pond"}),
            StatusCode::OK,
        ),
    ] {
        let reply = fixture.send(&patch(path, body), None, Some(user)).await?;
        if reply.status != expected {
            wrong.push(format!("{what}: {} {}", reply.status, reply.text()));
        }
    }
    assert_none(&wrong);
    Ok(())
}

/// The Delta routes name a table by ID. They follow the same rules as every
/// other commit, and a caller who may not commit learns neither whether the
/// table exists nor its format.
#[tokio::test]
async fn delta_commits_follow_the_catalog_rules() -> Result<()> {
    type Route<'a> = (&'a str, Box<dyn Fn(&str) -> Change + 'a>);

    let fixture = Fixture::new().await?;
    let storage = &fixture.storage;
    let orders = table_id(storage, "default", "sales", "orders")
        .await?
        .context("orders")?;
    let parquet = register(
        storage,
        "default",
        "sales",
        "files",
        Some(at("data/files.parquet")),
    )
    .await?;
    seed_principal(storage, CREATOR).await?;
    grant(storage, CREATOR, "MODIFY", ("TABLE", &orders)).await?;
    let absent = uuid::Uuid::now_v7().to_string();

    let stage = |table: &str| {
        Change::Json(
            "POST",
            format!("/api/v1/delta/tables/{table}/commits/stage"),
            Some(json!({"payload": "{\"commitInfo\":{}}\n"})),
        )
    };
    let commit = |table: &str| {
        Change::Json(
            "POST",
            format!("/api/v1/delta/tables/{table}/commits"),
            Some(json!({
                "read_version": -1,
                "staged_path": format!("delta/staging/{table}/x.json"),
                "staged_version": "1"
            })),
        )
    };
    let preview = |method: &'static str| {
        move |table: &str| {
            Change::Json(
                method,
                format!("{UC}/delta/preview/commits"),
                Some(json!({
                    "table_id": table, "table_uri": "s3://lake/x", "start_version": 0,
                    "latest_backfilled_version": 0
                })),
            )
        }
    };
    let routes: [Route<'_>; 4] = [
        ("stage", Box::new(stage)),
        ("commit", Box::new(commit)),
        ("preview list", Box::new(preview("GET"))),
        ("preview backfill", Box::new(preview("POST"))),
    ];
    let key = uuid::Uuid::now_v7().to_string();
    let mut wrong = Vec::new();
    for (what, route) in &routes {
        let mut answers = BTreeSet::new();
        for table in [&orders, &parquet, &absent] {
            let reply = fixture.send(&route(table), Some(&key), Some(OTHER)).await?;
            let body = reply.json();
            let message = body["message"]
                .as_str()
                .or_else(|| body["error"]["message"].as_str())
                .unwrap_or_default()
                .to_string();
            answers.insert((reply.status, message));
        }
        if answers.len() != 1
            || !answers
                .iter()
                .all(|(status, _)| *status == StatusCode::FORBIDDEN)
        {
            wrong.push(format!("{what} without a grant: {answers:?}"));
        }
        // The administrator gets past the decision, and then the answer of
        // the table: these requests name no staged file and no table location.
        let reply = fixture
            .send(&route(&orders), Some(&key), Some(ADMIN))
            .await?;
        if reply.status == StatusCode::FORBIDDEN {
            wrong.push(format!("{what} by an administrator: {}", reply.text()));
        }
        let missing = fixture
            .send(&route(&absent), Some(&key), Some(ADMIN))
            .await?;
        if missing.status != StatusCode::NOT_FOUND {
            wrong.push(format!("{what} of a missing table: {}", missing.text()));
        }
    }
    let reply = fixture.send(&stage(&orders), None, Some(CREATOR)).await?;
    if reply.status != StatusCode::FORBIDDEN {
        wrong.push(format!("MODIFY without usage: {}", reply.status));
    }
    // Without a principal the catalog is not read, so its state does not matter.
    let pointer = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
    let intact = storage.get_raw(&pointer).await?;
    let damaged = Bytes::from_static(b"not json");
    storage
        .put_raw(&pointer, damaged, WritePrecondition::None)
        .await?;
    for (what, route) in &routes {
        let reply = fixture.send(&route(&orders), Some(&key), None).await?;
        if reply.status != StatusCode::FORBIDDEN {
            wrong.push(format!("{what} without a principal: {}", reply.status));
        }
    }
    storage
        .put_raw(&pointer, intact, WritePrecondition::None)
        .await?;
    grant(storage, CREATOR, "USE_CATALOG", ("CATALOG", "default")).await?;
    grant(storage, CREATOR, "USE_SCHEMA", ("SCHEMA", "default.sales")).await?;
    let reply = fixture.send(&stage(&orders), None, Some(CREATOR)).await?;
    if reply.status != StatusCode::OK {
        wrong.push(format!("MODIFY with usage: {}", reply.text()));
    }
    assert_none(&wrong);
    Ok(())
}
