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

#![allow(clippy::expect_used)]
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
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition};
use arco_core::{ControlPlaneScope, ScopedStorage};
use arco_proto::arco::catalog::v1::catalog_ddl_operation;
use arco_proto::arco::controlplane::v1::{
    ApplyCatalogDdlRequest, CommitRootTransactionRequest, DomainMutation, domain_mutation,
};

#[path = "support/control_plane_transactions.rs"]
mod support;

use support::catalog_grants::{
    catalog_writer, grant, revoke, seed_metastore_admin, seed_owner, seed_principal,
    seed_securable, store_cut,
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
            OWNER,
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
            lifecycle_state: LifecycleState::Active,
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
        let event_id = format!("governed_storage_{index}");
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

/// The seeded securables have an owner of record other than the callers, so the
/// cases above depend on grants. Ownership itself also authorizes.
#[tokio::test]
async fn an_owner_of_record_manages_its_catalog() -> Result<()> {
    let fixture = Fixture::new().await?;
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
                object_id: "spare".to_string(),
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
