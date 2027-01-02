//! Catalog and schema permissions follow the object, not its name (ADR-054),
//! through the production router and on both catalog authorities.
//!
//! Every fixture grants on the object's stable ID and also on its name, as
//! older ledgers do. The name-keyed rows must never have an effect.

#![allow(clippy::expect_used, clippy::indexing_slicing, clippy::panic)]

use std::sync::{Arc, Mutex};

use arco_api::config::{Config, ControlV1CatalogRootConfig, ControlV1CursorKeyConfig};
use arco_api::server::Server;
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_core::ScopedStorage;
use arco_core::storage::{MemoryBackend, StorageBackend};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use tower::ServiceExt;

#[path = "support/control_plane_transactions.rs"]
mod support;
use support::catalog_grants::{grant, seed_owner, seed_principal, seed_securable};
use support::{TENANT, WORKSPACE};

const UC: &str = "/api/2.1/unity-catalog";
const ICEBERG: &str = "/iceberg/v1/arco";
const ADMIN: &str = "admin";
/// Manages one catalog or schema, and nothing else.
const OWNER: &str = "alice";

/// The object under test: the catalog `lake`, or the schema `default.sales`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Catalog,
    Schema,
}

/// Runs each check as a separate test for every object type and authority.
macro_rules! for_each_case {
    ($($check:ident),+ $(,)?) => {
        $(mod $check {
            use super::Kind;

            #[tokio::test]
            async fn legacy_catalog() {
                super::$check(Kind::Catalog, false).await;
            }

            #[tokio::test]
            async fn legacy_schema() {
                super::$check(Kind::Schema, false).await;
            }

            #[tokio::test]
            async fn control_v1_catalog() {
                super::$check(Kind::Catalog, true).await;
            }

            #[tokio::test]
            async fn control_v1_schema() {
                super::$check(Kind::Schema, true).await;
            }
        })+
    };
}

for_each_case!(
    a_recreated_object_has_none_of_the_old_grants,
    a_renamed_object_keeps_its_grants,
    an_object_that_takes_the_name_does_not_take_the_grants,
    grants_on_a_name_give_nothing,
);

/// A change that a manager of the object may make, and the refusal of one that
/// was authorized on another object.
struct Change {
    what: &'static str,
    method: &'static str,
    uri: String,
    body: Option<Value>,
    user: &'static str,
    identity_changed: StatusCode,
}

impl Kind {
    const fn name(self) -> &'static str {
        match self {
            Self::Catalog => "lake",
            Self::Schema => "sales",
        }
    }

    const fn object_type(self) -> &'static str {
        match self {
            Self::Catalog => "CATALOG",
            Self::Schema => "SCHEMA",
        }
    }

    fn uri(self, name: &str) -> String {
        match self {
            Self::Catalog => format!("{UC}/catalogs/{name}"),
            Self::Schema => format!("{UC}/schemas/default.{name}"),
        }
    }

    fn permissions_uri(self, name: &str) -> String {
        match self {
            Self::Catalog => format!("{UC}/permissions/catalog/{name}"),
            Self::Schema => format!("{UC}/permissions/schema/default.{name}"),
        }
    }

    /// Creates of a child, which leave the object itself in place.
    fn child_creates(self, name: &str) -> Vec<Change> {
        let change = |what, uri, body, identity_changed| Change {
            what,
            method: "POST",
            uri,
            body: Some(body),
            user: OWNER,
            identity_changed,
        };
        match self {
            Self::Catalog => vec![
                change(
                    "native create schema",
                    format!("/api/v1/catalogs/{name}/schemas"),
                    json!({"name": "native_child"}),
                    StatusCode::PRECONDITION_FAILED,
                ),
                change(
                    "UC create schema",
                    format!("{UC}/schemas"),
                    json!({"name": "uc_child", "catalog_name": name}),
                    StatusCode::CONFLICT,
                ),
            ],
            Self::Schema => vec![
                change(
                    "native create table",
                    format!("/api/v1/catalogs/default/schemas/{name}/tables"),
                    native_table("native_child"),
                    StatusCode::PRECONDITION_FAILED,
                ),
                change(
                    "namespace create table",
                    format!("/api/v1/namespaces/{name}/tables"),
                    native_table("namespace_child"),
                    StatusCode::PRECONDITION_FAILED,
                ),
                change(
                    "UC create table",
                    format!("{UC}/tables"),
                    json!({
                        "name": "uc_child", "catalog_name": "default", "schema_name": name,
                        "table_type": "EXTERNAL", "data_source_format": "DELTA",
                        "columns": [], "storage_location": "s3://bucket/uc_child",
                    }),
                    StatusCode::CONFLICT,
                ),
                change(
                    "Iceberg create table",
                    format!("{ICEBERG}/namespaces/{name}/tables"),
                    json!({
                        "name": "iceberg_child",
                        "schema": {"type": "struct", "schema-id": 0, "fields": [
                            {"id": 1, "name": "id", "required": true, "type": "long"},
                        ]},
                    }),
                    StatusCode::CONFLICT,
                ),
            ],
        }
    }

    /// Changes of the object itself.
    fn changes(self, name: &str) -> Vec<Change> {
        let uri = self.uri(name);
        let change = |what, method, uri, body, identity_changed| Change {
            what,
            method,
            uri,
            body,
            user: OWNER,
            identity_changed,
        };
        let mut changes = vec![
            change(
                "UC update",
                "PATCH",
                uri.clone(),
                Some(json!({"comment": "changed"})),
                StatusCode::CONFLICT,
            ),
            // A new catalog name needs CREATE_CATALOG, which only metastore
            // MANAGE gives today.
            Change {
                user: if self == Self::Catalog { ADMIN } else { OWNER },
                ..change(
                    "UC rename",
                    "PATCH",
                    uri.clone(),
                    Some(json!({"new_name": "moved"})),
                    StatusCode::CONFLICT,
                )
            },
            change("UC drop", "DELETE", uri.clone(), None, StatusCode::CONFLICT),
            change(
                "UC force drop",
                "DELETE",
                format!("{uri}?force=true"),
                None,
                StatusCode::CONFLICT,
            ),
        ];
        if self == Self::Schema {
            changes.extend([
                change(
                    "native drop",
                    "DELETE",
                    format!("/api/v1/namespaces/{name}"),
                    None,
                    StatusCode::PRECONDITION_FAILED,
                ),
                change(
                    "Iceberg update",
                    "POST",
                    format!("{ICEBERG}/namespaces/{name}/properties"),
                    Some(json!({"removals": [], "updates": {"comment": "changed"}})),
                    StatusCode::CONFLICT,
                ),
                change(
                    "Iceberg drop",
                    "DELETE",
                    format!("{ICEBERG}/namespaces/{name}"),
                    None,
                    StatusCode::CONFLICT,
                ),
            ]);
        }
        changes
    }
}

fn native_table(name: &str) -> Value {
    json!({
        "name": name, "format": "delta",
        "columns": [{"name": "id", "data_type": "INT64", "nullable": false}],
    })
}

fn server(backend: &Arc<dyn StorageBackend>, control_v1: bool) -> Server {
    let mut config = Config {
        debug: true,
        ..Config::default()
    };
    config.unity_catalog.enabled = true;
    config.iceberg.enabled = true;
    config.iceberg.allow_write = true;
    config.iceberg.allow_namespace_crud = true;
    config.iceberg.allow_table_crud = true;
    if control_v1 {
        config.catalog_control_v1_root = Some(ControlV1CatalogRootConfig {
            tenant_id: TENANT.into(),
            workspace_id: WORKSPACE.into(),
        });
        config.catalog_control_v1_cursor_key = Some(ControlV1CursorKeyConfig::new(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        ));
    }
    Server::with_storage_backend(config, Arc::clone(backend))
}

async fn send(
    app: &Router,
    user: &str,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header("X-User-Id", user)
        .body(body.map_or_else(Body::empty, |value| Body::from(value.to_string())))
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[derive(Clone)]
struct Fixture {
    app: Router,
    backend: Arc<dyn StorageBackend>,
    storage: ScopedStorage,
    kind: Kind,
    control_v1: bool,
}

impl Fixture {
    /// A metastore administrator from the production bootstrap command, the
    /// catalog `default`, and the object under test.
    async fn new(kind: Kind, control_v1: bool) -> Self {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = support::scoped_storage(Arc::clone(&backend));
        assert!(
            MetastoreLedger::new(storage.clone())
                .expect("ledger")
                .grant_first_administrator(ADMIN, "operator")
                .await
                .expect("first administrator")
        );
        seed_owner(&storage).await.expect("securable owner");
        seed_principal(&storage, OWNER).await.expect("principal");
        let fixture = Self {
            app: server(&backend, control_v1).test_router(),
            backend,
            storage,
            kind,
            control_v1,
        };
        fixture
            .admin("POST", "/api/v1/catalogs", Some(json!({"name": "default"})))
            .await;
        fixture.create(kind.name()).await;
        fixture
    }

    async fn send(&self, user: &str, change: &Change) -> (StatusCode, Value) {
        send(
            &self.app,
            user,
            change.method,
            &change.uri,
            change.body.clone(),
        )
        .await
    }

    async fn admin(&self, method: &str, uri: &str, body: Option<Value>) -> Value {
        let (status, value) = send(&self.app, ADMIN, method, uri, body).await;
        assert!(status.is_success(), "{method} {uri}: {status} {value}");
        value
    }

    async fn create(&self, name: &str) {
        let (uri, body) = match self.kind {
            Kind::Catalog => ("catalogs", json!({"name": name})),
            Kind::Schema => ("schemas", json!({"name": name, "catalog_name": "default"})),
        };
        self.admin("POST", &format!("{UC}/{uri}"), Some(body)).await;
    }

    /// Creates `kept` in the object.
    async fn create_child(&self, name: &str) {
        let (uri, body) = match self.kind {
            Kind::Catalog => (format!("{name}/schemas"), json!({"name": "kept"})),
            Kind::Schema => (
                format!("default/schemas/{name}/tables"),
                native_table("kept"),
            ),
        };
        self.admin("POST", &format!("/api/v1/catalogs/{uri}"), Some(body))
            .await;
    }

    async fn rename(&self, from: &str, to: &str) {
        self.admin("PATCH", &self.kind.uri(from), Some(json!({"new_name": to})))
            .await;
    }

    async fn drop_object(&self, name: &str) {
        let uri = format!("{}?force=true", self.kind.uri(name));
        self.admin("DELETE", &uri, None).await;
    }

    async fn catalog_id(&self, name: &str) -> String {
        let catalogs = self.admin("GET", "/api/v1/catalogs", None).await;
        id_of(&catalogs["catalogs"], name)
    }

    /// The stable ID of the object that has `name`.
    async fn id(&self, name: &str) -> String {
        match self.kind {
            Kind::Catalog => self.catalog_id(name).await,
            Kind::Schema => {
                let uri = "/api/v1/catalogs/default/schemas";
                id_of(&self.admin("GET", uri, None).await["schemas"], name)
            }
        }
    }

    /// Everything a client can read about the object and its children.
    async fn content(&self, name: &str) -> Value {
        let children = match self.kind {
            Kind::Catalog => format!("{UC}/schemas?catalog_name={name}"),
            Kind::Schema => format!("{UC}/tables?catalog_name=default&schema_name={name}"),
        };
        json!([
            self.id(name).await,
            self.admin("GET", &self.kind.uri(name), None).await,
            self.admin("GET", &children, None).await,
        ])
    }

    async fn grant_on(&self, object_type: &str, object_id: &str, privileges: &[&str]) {
        seed_securable(&self.storage, object_type, object_id)
            .await
            .expect("securable");
        for privilege in privileges {
            grant(&self.storage, OWNER, privilege, (object_type, object_id))
                .await
                .expect("grant");
        }
    }

    /// Grants on the names, as ledgers from before this rule have them.
    async fn grant_by_name(&self) {
        match self.kind {
            Kind::Catalog => {
                self.grant_on("CATALOG", "lake", &["MANAGE"]).await;
            }
            Kind::Schema => {
                self.grant_on("CATALOG", "default", &["MANAGE"]).await;
                self.grant_on("SCHEMA", "default.sales", &["MANAGE"]).await;
            }
        }
    }

    /// Lets [`OWNER`] manage the object, by its ID and by its name. A schema's
    /// manager also manages the catalog `default`, which renaming it needs.
    async fn grant_management(&self) {
        self.grant_by_name().await;
        if self.kind == Kind::Schema {
            let catalog = self.catalog_id("default").await;
            self.grant_on("CATALOG", &catalog, &["MANAGE"]).await;
        }
        let id = self.id(self.kind.name()).await;
        self.grant_on(self.kind.object_type(), &id, &["MANAGE"])
            .await;
    }

    /// Asserts that [`OWNER`] may do nothing with the object called `name`, and
    /// gets the answers of an object that does not exist.
    async fn assert_no_access(&self, name: &str) {
        let what = format!("{:?} control_v1={}", self.kind, self.control_v1);
        let before = self.content(name).await;
        let all = |name: &str| {
            let mut all = self.kind.child_creates(name);
            all.extend(self.kind.changes(name));
            all
        };
        for (change, missing) in all(name).iter().zip(all("missing")) {
            let (status, body) = self.send(OWNER, change).await;
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "{what} {}: {body}",
                change.what
            );
            let (status, other) = self.send(OWNER, &missing).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{what} missing: {other}");
            assert_eq!(
                without_request_id(body),
                without_request_id(other),
                "{what} {}: a denied object must look like a missing one",
                change.what
            );
        }
        for name in [name, "missing"] {
            let uri = self.kind.permissions_uri(name);
            let (status, body) = send(&self.app, OWNER, "GET", &uri, None).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{what} {uri}: {body}");
        }
        assert_eq!(self.content(name).await, before, "{what}: changed");
    }

    /// Asserts that [`OWNER`] manages the object called `name`. This drops it.
    async fn assert_manages(&self, name: &str) {
        let what = format!("{:?} control_v1={}", self.kind, self.control_v1);
        let uri = self.kind.permissions_uri(name);
        let (status, body) = send(&self.app, OWNER, "GET", &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{what} {uri}: {body}");
        assert!(
            body["privilege_assignments"]
                .as_array()
                .expect("assignments")
                .iter()
                .any(|row| row["principal"] == OWNER && row["privileges"] == json!(["MANAGE"])),
            "{what}: {body}"
        );
        for change in self.kind.child_creates(name) {
            let (status, body) = self.send(OWNER, &change).await;
            assert!(
                status.is_success(),
                "{what} {}: {status} {body}",
                change.what
            );
        }
        for wanted in ["UC update", "UC force drop"] {
            let change = self
                .kind
                .changes(name)
                .into_iter()
                .find(|change| change.what == wanted)
                .expect("change");
            let (status, body) = self.send(OWNER, &change).await;
            assert!(status.is_success(), "{what} {wanted}: {status} {body}");
        }
    }
}

fn id_of(objects: &Value, name: &str) -> String {
    objects
        .as_array()
        .and_then(|objects| objects.iter().find(|object| object["name"] == name))
        .and_then(|object| object["id"].as_str())
        .unwrap_or_else(|| panic!("no {name} in {objects}"))
        .to_string()
}

fn without_request_id(mut body: Value) -> Value {
    if let Some(fields) = body.as_object_mut() {
        fields.remove("request_id");
    }
    body
}

async fn a_recreated_object_has_none_of_the_old_grants(kind: Kind, control_v1: bool) {
    let fixture = Fixture::new(kind, control_v1).await;
    fixture.grant_management().await;
    let old = fixture.id(kind.name()).await;
    fixture.drop_object(kind.name()).await;
    fixture.create(kind.name()).await;
    assert_ne!(fixture.id(kind.name()).await, old);
    fixture.assert_no_access(kind.name()).await;
}

async fn a_renamed_object_keeps_its_grants(kind: Kind, control_v1: bool) {
    let fixture = Fixture::new(kind, control_v1).await;
    fixture.grant_management().await;
    fixture.rename(kind.name(), "renamed").await;
    fixture.assert_manages("renamed").await;
}

async fn an_object_that_takes_the_name_does_not_take_the_grants(kind: Kind, control_v1: bool) {
    let fixture = Fixture::new(kind, control_v1).await;
    fixture.grant_management().await;
    fixture.create("other").await;
    fixture.rename(kind.name(), "renamed").await;
    fixture.rename("other", kind.name()).await;
    fixture.assert_no_access(kind.name()).await;
    fixture.assert_manages("renamed").await;
}

/// Name-keyed rows are neither honored nor converted. The metastore
/// administrator, whose grant names the metastore ID, is not affected.
async fn grants_on_a_name_give_nothing(kind: Kind, control_v1: bool) {
    let fixture = Fixture::new(kind, control_v1).await;
    fixture.grant_by_name().await;
    fixture.assert_no_access(kind.name()).await;
    let admin = fixture.content(kind.name()).await;
    assert_eq!(admin[0], fixture.id(kind.name()).await);
}

/// What a user of the schema `default.sales` and of its table `kept` sees under
/// `name`, on each route that reads tables.
async fn reads(fixture: &Fixture, name: &str) -> Vec<StatusCode> {
    let mut statuses = Vec::new();
    for uri in [
        format!("/api/v1/catalogs/default/schemas/{name}/tables"),
        format!("/api/v1/catalogs/default/schemas/{name}/tables/kept"),
        format!("/api/v1/namespaces/{name}/tables"),
        format!("/api/v1/namespaces/{name}/tables/kept"),
        format!("{UC}/tables?catalog_name=default&schema_name={name}"),
        format!("{UC}/tables/default.{name}.kept"),
    ] {
        statuses.push(send(&fixture.app, OWNER, "GET", &uri, None).await.0);
    }
    statuses
}

/// Usage of a schema, which decides what reads show, follows the schema too.
#[tokio::test]
async fn table_reads_follow_the_schema() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(Kind::Schema, control_v1).await;
        fixture.create_child("sales").await;
        let catalog = fixture.catalog_id("default").await;
        let schema = fixture.id("sales").await;
        let uri = "/api/v1/catalogs/default/schemas/sales/tables";
        let table = id_of(&fixture.admin("GET", uri, None).await["tables"], "kept");
        for catalog in [catalog.as_str(), "default"] {
            fixture.grant_on("CATALOG", catalog, &["USE_CATALOG"]).await;
        }
        for schema in [schema.as_str(), "default.sales"] {
            fixture.grant_on("SCHEMA", schema, &["USE_SCHEMA"]).await;
        }
        fixture.grant_on("TABLE", &table, &["SELECT"]).await;
        let shown = vec![StatusCode::OK; 6];
        let hidden = vec![StatusCode::NOT_FOUND; 6];
        assert_eq!(reads(&fixture, "sales").await, shown, "{control_v1}");

        fixture.rename("sales", "renamed").await;
        assert_eq!(reads(&fixture, "renamed").await, shown, "{control_v1}");
        fixture.create("sales").await;
        fixture.create_child("sales").await;
        assert_eq!(reads(&fixture, "sales").await, hidden, "{control_v1}");
    }
}

/// Removing a catalog's schemas with it needs the catalog only, so the grants
/// on a dropped schema's ID give nothing when the catalog comes back.
#[tokio::test]
async fn a_schema_in_a_recreated_catalog_has_none_of_the_old_grants() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(Kind::Catalog, control_v1).await;
        let schemas = "/api/v1/catalogs/lake/schemas";
        let create = || fixture.admin("POST", schemas, Some(json!({"name": "sales"})));
        create().await;
        let schema = id_of(
            &fixture.admin("GET", schemas, None).await["schemas"],
            "sales",
        );
        let catalog = fixture.catalog_id("lake").await;
        for (object_type, ids) in [
            ("CATALOG", [catalog.as_str(), "lake"]),
            ("SCHEMA", [schema.as_str(), "lake.sales"]),
        ] {
            for id in ids {
                fixture.grant_on(object_type, id, &["MANAGE"]).await;
            }
        }
        fixture.drop_object("lake").await;
        fixture.create("lake").await;
        create().await;
        for (method, uri, body) in [
            (
                "DELETE",
                format!("{UC}/schemas/lake.sales?force=true"),
                None,
            ),
            (
                "POST",
                format!("{schemas}/sales/tables"),
                Some(native_table("child")),
            ),
        ] {
            let (status, body) = send(&fixture.app, OWNER, method, &uri, body).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}: {body}");
        }
    }
}

/// Another object gets the name between the permission check and the commit.
#[cfg(feature = "test-utils")]
mod swapped_during_the_request {
    use arco_catalog::authz::compiler::CompiledPermissionSet;
    use arco_proto::arco::controlplane::v1::{
        CommitRootTransactionRequest, DomainMutation, domain_mutation,
    };
    use arco_uc::permissions::{CompiledPermissionSource, MetastorePermissionSource};

    use super::support::{catalog_create_schema_request, catalog_register_table_request};
    use super::*;

    for_each_case!(no_change_reaches_the_replacement);

    /// Resolves permissions like production. The first resolution follows the
    /// lookup of the object, and replaces that object before it returns.
    struct SwappingPermissions {
        inner: MetastorePermissionSource,
        fixture: Fixture,
        armed: Mutex<bool>,
        replacement: Mutex<Option<Value>>,
    }

    #[async_trait::async_trait]
    impl CompiledPermissionSource for SwappingPermissions {
        async fn compiled_permissions(
            &self,
            tenant: &str,
            workspace: &str,
        ) -> arco_catalog::Result<Arc<CompiledPermissionSet>> {
            let armed = std::mem::take(&mut *self.armed.lock().expect("armed"));
            if armed {
                let name = self.fixture.kind.name();
                self.fixture.drop_object(name).await;
                self.fixture.create(name).await;
                self.fixture.create_child(name).await;
                let content = self.fixture.content(name).await;
                *self.replacement.lock().expect("replacement") = Some(content);
            }
            self.inner.compiled_permissions(tenant, workspace).await
        }
    }

    impl SwappingPermissions {
        async fn assert_replacement_unchanged(&self, what: &str) {
            let replacement = self.replacement.lock().expect("replacement").take();
            let replacement = replacement.expect("the object was replaced during the request");
            let content = self.fixture.content(self.fixture.kind.name()).await;
            assert_eq!(content, replacement, "{what}");
        }
    }

    /// A router on the fixture that swaps the object during the first request.
    fn swapping_router(fixture: &Fixture) -> (Router, Arc<SwappingPermissions>) {
        let source = Arc::new(SwappingPermissions {
            inner: MetastorePermissionSource::new(Arc::clone(&fixture.backend)),
            fixture: fixture.clone(),
            armed: Mutex::new(true),
            replacement: Mutex::new(None),
        });
        let app = server(&fixture.backend, fixture.control_v1)
            .test_router_with_catalog_permissions(source.clone());
        (app, source)
    }

    async fn no_change_reaches_the_replacement(kind: Kind, control_v1: bool) {
        let mut changes = kind.child_creates(kind.name());
        changes.extend(kind.changes(kind.name()));
        for change in changes {
            let what = format!("{kind:?} control_v1={control_v1} {}", change.what);
            let fixture = Fixture::new(kind, control_v1).await;
            fixture.grant_management().await;
            let (app, source) = swapping_router(&fixture);
            let (status, body) = send(
                &app,
                change.user,
                change.method,
                &change.uri,
                change.body.clone(),
            )
            .await;
            assert_eq!(status, change.identity_changed, "{what}: {body}");
            assert!(
                body.to_string()
                    .contains("identity changed after authorization"),
                "{what}: {body}"
            );
            source.assert_replacement_unchanged(&what).await;
        }
    }

    /// The transaction service, alone and in a root, creates a child in the
    /// object that it was authorized on or nowhere. It serves the legacy
    /// authority only.
    #[tokio::test]
    async fn no_transaction_reaches_the_replacement() {
        for kind in [Kind::Catalog, Kind::Schema] {
            let request = match kind {
                Kind::Catalog => catalog_create_schema_request("", "", "lake", "child"),
                Kind::Schema => catalog_register_table_request("", "", "sales", "child"),
            };
            let root = CommitRootTransactionRequest {
                mutations: vec![DomainMutation {
                    kind: request.ddl.clone().map(domain_mutation::Kind::Catalog),
                }],
            };
            for in_root in [false, true] {
                let what = format!("{kind:?} in_root={in_root}");
                let fixture = Fixture::new(kind, false).await;
                fixture.grant_management().await;
                let (app, source) = swapping_router(&fixture);
                let request = if in_root {
                    let path = "/api/v1/transactions/commitRootTransaction";
                    support::protobuf_request(path, &root, "swap", "req-swap")
                } else {
                    let path = "/api/v1/transactions/applyCatalogDdl";
                    support::protobuf_request(path, &request, "swap", "req-swap")
                };
                let mut request = request.expect("request");
                request
                    .headers_mut()
                    .insert("X-User-Id", OWNER.parse().expect("user"));
                let response = app.oneshot(request).await.expect("response");
                let status = response.status();
                let body = to_bytes(response.into_body(), usize::MAX)
                    .await
                    .expect("body");
                let body = String::from_utf8_lossy(&body);
                assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{what}: {body}");
                assert!(
                    body.contains("identity changed after authorization"),
                    "{what}: {body}"
                );
                source.assert_replacement_unchanged(&what).await;
            }
        }
    }
}
