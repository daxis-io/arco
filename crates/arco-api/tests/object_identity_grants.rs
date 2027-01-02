//! Catalog and schema permissions follow the object, not its name (ADR-054),
//! through the production router and on both catalog authorities.
//!
//! Every fixture grants on the object's stable ID and also on its name, as
//! older ledgers do. The name-keyed rows must never have an effect.

#![allow(clippy::expect_used, clippy::indexing_slicing, clippy::panic)]

use std::collections::BTreeSet;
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
    a_name_that_reads_as_an_id_gives_nothing,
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
        // The swap tests replace an object while a request commits. That must not
        // use up the time that the request has to commit, also on a slow machine.
        config.catalog_control_v1_conflict_budget_ms = Some(30_000);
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
    send_keyed(app, user, method, uri, body, None).await
}

async fn send_keyed(
    app: &Router,
    user: &str,
    method: &str,
    uri: &str,
    body: Option<Value>,
    key: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header("X-User-Id", user);
    if let Some(key) = key {
        request = request.header("Idempotency-Key", key);
    }
    let request = request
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
    /// The format of the table that [`Self::create_child`] makes.
    table_format: &'static str,
    /// The securables that the ledger has.
    seeded: Arc<Mutex<BTreeSet<(String, String)>>>,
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
            table_format: "delta",
            seeded: Arc::default(),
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
        let (uri, mut body) = match self.kind {
            Kind::Catalog => (format!("{name}/schemas"), json!({"name": "kept"})),
            Kind::Schema => (
                format!("default/schemas/{name}/tables"),
                native_table("kept"),
            ),
        };
        if self.kind == Kind::Schema {
            body["format"] = json!(self.table_format);
        }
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

    /// Registers a securable once.
    async fn seed(&self, object_type: &str, object_id: &str) {
        let securable = (object_type.to_string(), object_id.to_string());
        if self.seeded.lock().expect("seeded").insert(securable) {
            seed_securable(&self.storage, object_type, object_id)
                .await
                .expect("securable");
        }
    }

    async fn grant_on(&self, object_type: &str, object_id: &str, privileges: &[&str]) {
        self.seed(object_type, object_id).await;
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

/// An object can be called like the ID of another one, or like a key that ledgers
/// from before this rule have. Neither leads to the grants on that ID or key.
async fn a_name_that_reads_as_an_id_gives_nothing(kind: Kind, control_v1: bool) {
    let fixture = Fixture::new(kind, control_v1).await;
    fixture.grant_management().await;
    let managed = fixture.id(kind.name()).await;
    let object_type = kind.object_type();
    for name in [managed.as_str(), "a~1b~~c", "default.sales"] {
        // The fixture already grants on the old key of the schema `default.sales`.
        if name != managed && !(kind == Kind::Schema && name == "default.sales") {
            fixture.grant_on(object_type, name, &["MANAGE"]).await;
        }
        let (parent, children, child) = match kind {
            Kind::Catalog => (
                "/api/v1/catalogs".to_string(),
                format!("/api/v1/catalogs/{name}/schemas"),
                json!({"name": "child"}),
            ),
            Kind::Schema => (
                "/api/v1/catalogs/default/schemas".to_string(),
                format!("/api/v1/catalogs/default/schemas/{name}/tables"),
                native_table("child"),
            ),
        };
        fixture
            .admin("POST", &parent, Some(json!({"name": name})))
            .await;
        let what = format!("{kind:?} control_v1={control_v1} {name}");
        let (status, body) = send(&fixture.app, OWNER, "POST", &children, Some(child)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{what}: {body}");
    }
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

/// A retry of a finished change names objects that may be gone, or whose names may
/// lead to others. Its receipt admits it instead (ADR-045 section 7).
mod finished_changes {
    use super::support::catalog_grants::{publish_marker, revoke};
    use super::*;

    /// Has the same grants as [`OWNER`].
    const TWIN: &str = "bob";
    const KEY: &str = "0190d6a4-0000-7000-8000-0000000000a1";
    const UNUSED_KEY: &str = "0190d6a4-0000-7000-8000-0000000000a2";

    /// The Iceberg create and property update are decided by other rules.
    const KEYED: [&str; 11] = [
        "native create schema",
        "UC create schema",
        "native create table",
        "namespace create table",
        "UC create table",
        "UC update",
        "UC rename",
        "UC drop",
        "UC force drop",
        "native drop",
        "Iceberg drop",
    ];

    struct Retry {
        fixture: Fixture,
        change: Change,
        what: String,
        /// The grants of [`OWNER`] and [`TWIN`].
        grants: Vec<(&'static str, String, &'static str)>,
        first: (StatusCode, Value),
    }

    /// Every keyed change that [`OWNER`] may make to an object of this kind.
    fn changes(kind: Kind) -> Vec<Change> {
        let mut changes = kind.child_creates(kind.name());
        changes.extend(kind.changes(kind.name()));
        changes.retain(|change| change.user == OWNER && KEYED.contains(&change.what));
        changes
    }

    impl Retry {
        /// [`OWNER`] makes the change. Then the object, if it is left, gets another
        /// name, and a new object takes the one in the request.
        async fn after(kind: Kind, change: Change, bound: bool) -> Self {
            let fixture = Fixture::new(kind, true).await;
            if bound {
                publish_marker(&fixture.storage).await.expect("marker");
            }
            seed_principal(&fixture.storage, TWIN).await.expect("twin");
            let what = format!("{kind:?} bound={bound} {}", change.what);
            let mut retry = Self {
                fixture,
                change,
                what,
                grants: Vec::new(),
                first: (StatusCode::OK, Value::Null),
            };
            let name = kind.name();
            if kind == Kind::Schema {
                let catalog = retry.fixture.catalog_id("default").await;
                retry.grant("CATALOG", catalog, "MANAGE").await;
            }
            let id = retry.fixture.id(name).await;
            retry.grant(kind.object_type(), id, "MANAGE").await;

            retry.first = retry.send(OWNER, KEY).await;
            let (status, body) = &retry.first;
            assert!(status.is_success(), "{}: {status} {body}", retry.what);
            if kind == Kind::Schema && retry.change.method == "POST" {
                let uri = format!("/api/v1/catalogs/default/schemas/{name}/tables");
                let tables = retry.fixture.admin("GET", &uri, None).await;
                let child = retry.change.body.as_ref().expect("body")["name"].clone();
                let id = id_of(&tables["tables"], child.as_str().expect("name"));
                retry.grant("TABLE", id, "SELECT").await;
            }
            if retry.change.method != "DELETE" {
                let renamed = retry.change.what == "UC rename";
                let from = if renamed { "moved" } else { name };
                retry.fixture.rename(from, "elsewhere").await;
            }
            retry.fixture.create(name).await;
            retry
        }

        async fn grant(&mut self, object_type: &'static str, id: String, privilege: &'static str) {
            let storage = &self.fixture.storage;
            self.fixture.seed(object_type, &id).await;
            for user in [OWNER, TWIN] {
                grant(storage, user, privilege, (object_type, &id))
                    .await
                    .expect("grant");
            }
            self.grants.push((object_type, id, privilege));
        }

        async fn revoke_all(&mut self) {
            for (object_type, id, privilege) in self.grants.drain(..) {
                let object = (object_type, id.as_str());
                revoke(&self.fixture.storage, OWNER, privilege, object)
                    .await
                    .expect("revoke");
            }
        }

        async fn send(&self, user: &str, key: &str) -> (StatusCode, Value) {
            let Change {
                method, uri, body, ..
            } = &self.change;
            let (status, body) = send_keyed(
                &self.fixture.app,
                user,
                method,
                uri,
                body.clone(),
                Some(key),
            )
            .await;
            (status, without_request_id(body))
        }

        async fn assert_refused_as_unused(&self, user: &str, why: &str) {
            let what = format!("{} {why}", self.what);
            let (status, body) = self.send(user, KEY).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{what}: {body}");
            assert_eq!((status, body), self.send(user, UNUSED_KEY).await, "{what}");
        }
    }

    async fn a_retry_is_answered_from_its_own_receipt(kind: Kind) {
        for change in changes(kind) {
            let mut retry = Retry::after(kind, change, true).await;
            let what = retry.what.clone();
            let replacement = retry.fixture.content(kind.name()).await;

            assert_eq!(retry.send(OWNER, KEY).await, retry.first, "{what}");
            retry.assert_refused_as_unused(TWIN, "other caller").await;
            let original = retry.change.body.clone();
            if let Some(body) = &mut retry.change.body {
                body["comment"] = json!("another request");
                body["description"] = json!("another request");
                if retry.change.method == "PATCH" {
                    body.as_object_mut().expect("body").remove("description");
                }
                retry.assert_refused_as_unused(OWNER, "other request").await;
            }
            retry.change.body = original;

            // Without read access to the recorded object a retry learns only that
            // the change was made. A drop is also refused, as for a table.
            retry.revoke_all().await;
            let id = "0190d6a4-0000-7000-8000-0000000000ff".to_string();
            retry.grant("CATALOG", id, "BROWSE").await;
            let status_only = json!({"status": "committed", "replayed": true});
            if retry.change.method == "DELETE" {
                retry.assert_refused_as_unused(OWNER, "revoked").await;
            } else {
                let reply = retry.send(OWNER, KEY).await;
                assert_eq!(reply, (StatusCode::OK, status_only.clone()), "{what}");
            }
            // Rights on the replacement do not open the receipt, and the receipt does
            // not say that the replacement was dropped.
            if kind == Kind::Schema {
                let catalog = retry.fixture.catalog_id("default").await;
                retry.grant("CATALOG", catalog, "USE_CATALOG").await;
            }
            let id = retry.fixture.id(kind.name()).await;
            retry.grant(kind.object_type(), id, "MANAGE").await;
            let (status, body) = retry.send(OWNER, KEY).await;
            if retry.change.method == "DELETE" {
                assert_eq!(status, retry.change.identity_changed, "{what}: {body}");
            } else {
                assert_eq!((status, body), (StatusCode::OK, status_only), "{what}");
            }
            // A principal without any right is not admitted.
            retry.revoke_all().await;
            retry.assert_refused_as_unused(OWNER, "no right left").await;
            let content = retry.fixture.content(kind.name()).await;
            assert_eq!(content, replacement, "{what}: the replacement changed");
        }
    }

    #[tokio::test]
    async fn a_catalog_retry_is_answered_from_its_own_receipt() {
        a_retry_is_answered_from_its_own_receipt(Kind::Catalog).await;
    }

    #[tokio::test]
    async fn a_schema_retry_is_answered_from_its_own_receipt() {
        a_retry_is_answered_from_its_own_receipt(Kind::Schema).await;
    }

    /// As the other changes, for a catalog create. Only an administrator may make
    /// one, so the caller loses that right instead.
    #[tokio::test]
    async fn a_catalog_create_retry_is_answered_from_its_own_receipt() {
        let scope = arco_core::ControlPlaneScope::workspace_alias(TENANT, WORKSPACE);
        let metastore = scope.expect("scope").metastore_id().to_string();
        let status_only = json!({"status": "committed", "replayed": true});
        for uri in ["/api/v1/catalogs".to_string(), format!("{UC}/catalogs")] {
            let fixture = Fixture::new(Kind::Catalog, true).await;
            let storage = &fixture.storage;
            publish_marker(storage).await.expect("marker");
            seed_principal(storage, TWIN).await.expect("twin");
            let object = ("METASTORE", metastore.as_str());
            for user in [OWNER, TWIN] {
                grant(storage, user, "MANAGE", object).await.expect("grant");
            }
            let send = |user: &'static str, key: &'static str| {
                let (app, uri) = (fixture.app.clone(), uri.clone());
                async move {
                    let body = Some(json!({"name": "fresh"}));
                    let (status, body) =
                        send_keyed(&app, user, "POST", &uri, body, Some(key)).await;
                    (status, without_request_id(body))
                }
            };
            let first = send(OWNER, KEY).await;
            assert!(first.0.is_success(), "{uri}: {first:?}");
            let created = fixture.catalog_id("fresh").await;
            fixture.rename("fresh", "elsewhere").await;
            fixture.create("fresh").await;
            assert_eq!(send(OWNER, KEY).await, first, "{uri}");

            for user in [OWNER, TWIN] {
                revoke(storage, user, "MANAGE", object)
                    .await
                    .expect("revoke");
            }
            let replacement = fixture.catalog_id("fresh").await;
            fixture.grant_on("CATALOG", &replacement, &["BROWSE"]).await;
            let reply = send(OWNER, KEY).await;
            assert_eq!(reply, (StatusCode::OK, status_only.clone()), "{uri}");
            let refused = send(TWIN, KEY).await;
            assert_eq!(refused.0, StatusCode::FORBIDDEN, "{uri}: {refused:?}");
            assert_eq!(refused, send(TWIN, UNUSED_KEY).await, "{uri}");
            fixture.grant_on("CATALOG", &created, &["BROWSE"]).await;
            let (status, body) = send(OWNER, KEY).await;
            assert_eq!(status, first.0, "{uri}: {body}");
            assert_eq!(body["name"], "fresh", "{uri}: {body}");
        }
    }

    /// `BROWSE` shows that the object exists, and not where its data is or what its
    /// properties say.
    #[tokio::test]
    async fn a_retry_with_browse_hides_storage_fields_and_properties() {
        let mut creates = Kind::Schema.child_creates("sales");
        creates.retain(|change| ["native create table", "UC create table"].contains(&change.what));
        for create in &mut creates {
            let body = create.body.as_mut().expect("body");
            if create.what == "UC create table" {
                body["properties"] = json!({"team": "finance"});
            } else {
                body["location"] = json!("s3://bucket/native_child");
            }
        }
        let mut cases: Vec<_> = creates.into_iter().map(|c| (Kind::Schema, c)).collect();
        for kind in [Kind::Catalog, Kind::Schema] {
            let updates = kind.changes(kind.name()).into_iter();
            cases.extend(
                updates
                    .filter(|change| change.what == "UC update")
                    .map(|mut change| {
                        change.body = Some(json!({"properties": {"team": "finance"}}));
                        (kind, change)
                    }),
            );
        }
        assert_eq!(cases.len(), 4);
        for (kind, change) in cases {
            let what = format!("{kind:?} {}", change.what);
            let fixture = Fixture::new(kind, true).await;
            publish_marker(&fixture.storage).await.expect("marker");
            let parent = if kind == Kind::Schema {
                "default"
            } else {
                "lake"
            };
            let catalog = fixture.catalog_id(parent).await;
            fixture.grant_on("CATALOG", &catalog, &["MANAGE"]).await;
            let object = fixture.id(kind.name()).await;
            let mut managed = vec![("CATALOG", &catalog)];
            if kind == Kind::Schema {
                fixture.grant_on("SCHEMA", &object, &["MANAGE"]).await;
                managed.push(("SCHEMA", &object));
            }
            let send = || {
                let body = change.body.clone();
                let app = &fixture.app;
                send_keyed(app, OWNER, change.method, &change.uri, body, Some(KEY))
            };
            let (status, first) = send().await;
            assert!(status.is_success(), "{what}: {status} {first}");

            fixture.grant_on("CATALOG", &catalog, &["BROWSE"]).await;
            for (object_type, id) in managed {
                revoke(&fixture.storage, OWNER, "MANAGE", (object_type, id))
                    .await
                    .expect("revoke");
            }
            let (again, shown) = send().await;
            assert_eq!(again, status, "{what}: {shown}");
            let text = shown.to_string();
            assert!(!text.contains("s3://"), "{what}: {shown}");
            assert!(!text.contains("finance"), "{what}: {shown}");
            assert_eq!(shown["name"], first["name"], "{what}: {shown}");
            assert!(shown.get("status").is_none(), "{what}: {shown}");
            let all = first.to_string();
            assert!(all.contains("s3://") || all.contains("finance"), "{all}");
        }
    }

    /// A receipt from before the format-capability marker names no caller. It
    /// admits nobody, and a caller who may change the replacement is not shown the
    /// object that the receipt is about.
    #[tokio::test]
    async fn a_receipt_that_names_no_caller_admits_no_retry() {
        for kind in [Kind::Catalog, Kind::Schema] {
            for change in changes(kind) {
                let mut retry = Retry::after(kind, change, false).await;
                retry.assert_refused_as_unused(OWNER, "own").await;
                retry.assert_refused_as_unused(TWIN, "other caller").await;
                let replacement = retry.fixture.content(kind.name()).await;
                let id = retry.fixture.id(kind.name()).await;
                retry.grant(kind.object_type(), id, "MANAGE").await;
                let (status, body) = retry.send(OWNER, KEY).await;
                let what = &retry.what;
                assert_eq!(status, retry.change.identity_changed, "{what}: {body}");
                let content = retry.fixture.content(kind.name()).await;
                assert_eq!(content, replacement, "{what}");
            }
        }
    }
}

/// The caller may no longer use the schema that held the table, and may use the one
/// that has its name now. A retry of a change of the table is decided on the former.
#[tokio::test]
async fn a_table_retry_is_decided_on_the_schema_that_held_the_table() {
    use support::catalog_grants::{publish_marker, revoke};
    const KEY: &str = "0190d6a4-0000-7000-8000-0000000000b1";
    for (method, uri, body) in [
        (
            "PUT",
            "/api/v1/namespaces/sales/tables/kept".to_string(),
            Some(json!({"description": "changed"})),
        ),
        (
            "DELETE",
            "/api/v1/namespaces/sales/tables/kept".to_string(),
            None,
        ),
        ("DELETE", format!("{UC}/tables/default.sales.kept"), None),
        (
            "POST",
            format!("{ICEBERG}/tables/rename"),
            Some(json!({
                "source": {"namespace": ["sales"], "name": "kept"},
                "destination": {"namespace": ["sales"], "name": "moved"},
            })),
        ),
    ] {
        let fixture = Fixture::new(Kind::Schema, true).await;
        publish_marker(&fixture.storage).await.expect("marker");
        fixture.create_child("sales").await;
        let catalog = fixture.catalog_id("default").await;
        let schema = fixture.id("sales").await;
        let tables = "/api/v1/catalogs/default/schemas/sales/tables";
        let table = id_of(&fixture.admin("GET", tables, None).await["tables"], "kept");
        fixture
            .grant_on("CATALOG", &catalog, &["USE_CATALOG"])
            .await;
        let usage = ["USE_SCHEMA", "CREATE_TABLE"];
        fixture.grant_on("SCHEMA", &schema, &usage).await;
        fixture.grant_on("TABLE", &table, &["MANAGE"]).await;
        let change = || {
            let body = body.clone();
            send_keyed(&fixture.app, OWNER, method, &uri, body, Some(KEY))
        };
        let (status, first) = change().await;
        assert!(status.is_success(), "{method} {uri}: {status} {first}");

        fixture.rename("sales", "elsewhere").await;
        fixture.create("sales").await;
        fixture.create_child("sales").await;
        let replacement = fixture.content("sales").await;
        assert_eq!(change().await, (status, first), "{method} {uri}");

        let replaced = fixture.id("sales").await;
        fixture.grant_on("SCHEMA", &replaced, &usage).await;
        for privilege in usage {
            revoke(&fixture.storage, OWNER, privilege, ("SCHEMA", &schema))
                .await
                .expect("revoke");
        }
        let (status, reply) = change().await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}: {reply}");
        assert_eq!(fixture.content("sales").await, replacement, "{uri}");
    }
}

/// The answer to an Iceberg create has the table's metadata. A retry gets it only
/// while its caller may read the table.
#[tokio::test]
async fn an_iceberg_create_retry_needs_read_access() {
    use support::catalog_grants::publish_marker;
    for control_v1 in [false, true] {
        let fixture = Fixture::new(Kind::Schema, control_v1).await;
        publish_marker(&fixture.storage).await.expect("marker");
        let catalog = fixture.catalog_id("default").await;
        let schema = fixture.id("sales").await;
        fixture
            .grant_on("CATALOG", &catalog, &["USE_CATALOG"])
            .await;
        fixture
            .grant_on("SCHEMA", &schema, &["USE_SCHEMA", "CREATE_TABLE"])
            .await;
        let create = Kind::Schema
            .child_creates("sales")
            .into_iter()
            .find(|change| change.what == "Iceberg create table")
            .expect("create");
        let create = || {
            let key = Some("0190d6a4-0000-7000-8000-0000000000b2");
            let body = create.body.clone();
            send_keyed(&fixture.app, OWNER, create.method, &create.uri, body, key)
        };
        let (status, first) = create().await;
        assert_eq!(status, StatusCode::OK, "{control_v1}: {first}");
        let (status, body) = create().await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{control_v1}: {body}");
        assert!(
            body.to_string().contains("completed_read_access_required"),
            "{body}"
        );
        let tables = "/api/v1/catalogs/default/schemas/sales/tables";
        let tables = fixture.admin("GET", tables, None).await;
        let table = id_of(&tables["tables"], "iceberg_child");
        fixture.grant_on("TABLE", &table, &["SELECT"]).await;
        assert_eq!(create().await, (StatusCode::OK, first), "{control_v1}");
    }
}

const STAGED: &str = "staged/metadata/v1.metadata.json";

/// A schema in which [`OWNER`] may create tables, and one metadata file to register.
async fn registration_fixture(control_v1: bool) -> Fixture {
    let fixture = Fixture::new(Kind::Schema, control_v1).await;
    let catalog = fixture.catalog_id("default").await;
    let schema = fixture.id("sales").await;
    fixture
        .grant_on("CATALOG", &catalog, &["USE_CATALOG"])
        .await;
    fixture
        .grant_on("SCHEMA", &schema, &["USE_SCHEMA", "CREATE_TABLE"])
        .await;
    let metadata = json!({
        "format-version": 2,
        "table-uuid": "550e8400-e29b-41d4-a716-446655440000",
        "location": format!("tenant={TENANT}/workspace={WORKSPACE}/warehouse/orders"),
        "last-sequence-number": 0,
        "last-updated-ms": 1_700_000_000_000_i64,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{"schema-id": 0, "type": "struct", "fields": [
            {"id": 1, "name": "id", "type": "long", "required": true},
        ]}],
        "snapshots": [], "snapshot-log": [], "metadata-log": [],
        "properties": {"team": "finance"},
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 0,
        "refs": {},
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
    });
    fixture
        .storage
        .put_raw(
            STAGED,
            bytes::Bytes::from(metadata.to_string()),
            arco_core::storage::WritePrecondition::None,
        )
        .await
        .expect("stage metadata");
    fixture
}

async fn register(
    fixture: &Fixture,
    user: &str,
    key: &str,
    metadata: &str,
    overwrite: bool,
) -> (StatusCode, Value) {
    let uri = format!("{ICEBERG}/namespaces/sales/register");
    let body = json!({"name": "orders", "metadata-location": metadata, "overwrite": overwrite});
    let (status, body) = send_keyed(&fixture.app, user, "POST", &uri, Some(body), Some(key)).await;
    (status, without_request_id(body))
}

/// The key of a registration lets its request meet the table that it made. It opens
/// nothing for another caller, for another request of the same caller, or, when the
/// receipt names no caller, for anyone but an administrator. They get the answers of
/// an unused key, whatever metadata file they name.
async fn a_registration_key_admits_only_its_own_request(bound: bool, overwrite: bool) {
    use support::catalog_grants::publish_marker;
    const KEY: &str = "0190d6a4-0000-7000-8000-0000000000c1";
    const UNUSED: &str = "0190d6a4-0000-7000-8000-0000000000c2";
    const MISSING: &str = "staged/metadata/missing.metadata.json";
    // A legacy record without a caller follows the rule of the other legacy creates.
    for (control_v1, creator) in [(true, ADMIN), (true, OWNER), (false, ADMIN), (false, OWNER)] {
        if !control_v1 && !bound {
            continue;
        }
        let case = format!(
            "control_v1={control_v1} bound={bound} creator={creator} overwrite={overwrite}"
        );
        let fixture = registration_fixture(control_v1).await;
        if bound {
            publish_marker(&fixture.storage).await.expect("marker");
        }
        let first = register(&fixture, creator, KEY, STAGED, false).await;
        assert_eq!(first.0, StatusCode::OK, "{case}: {}", first.1);
        let own = first.1["metadata-location"].as_str().expect("location");
        let before = fixture.content("sales").await;

        let wanted = if overwrite {
            StatusCode::FORBIDDEN
        } else {
            StatusCode::CONFLICT
        };
        for metadata in [STAGED, MISSING, own] {
            if bound && creator == OWNER && metadata == STAGED {
                continue;
            }
            let reply = register(&fixture, OWNER, KEY, metadata, overwrite).await;
            assert_eq!(reply.0, wanted, "{case} {metadata}: {}", reply.1);
            let unused = register(&fixture, OWNER, UNUSED, metadata, overwrite).await;
            assert_eq!(reply, unused, "{case} {metadata}");
        }
        assert_eq!(fixture.content("sales").await, before, "{case}");

        // The request itself is still answered, here to those who may read the table.
        if !bound || creator == ADMIN {
            let reply = register(&fixture, ADMIN, KEY, STAGED, overwrite).await;
            assert_eq!(reply, first, "{case}");
        } else {
            let (status, body) = register(&fixture, OWNER, KEY, STAGED, overwrite).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{case}: {body}");
            let text = body.to_string();
            assert!(text.contains("completed_read_access_required"), "{body}");
            let tables = "/api/v1/catalogs/default/schemas/sales/tables";
            let tables = fixture.admin("GET", tables, None).await;
            let table = id_of(&tables["tables"], "orders");
            fixture.grant_on("TABLE", &table, &["SELECT"]).await;
            let reply = register(&fixture, OWNER, KEY, STAGED, overwrite).await;
            assert_eq!(reply, first, "{case}");
        }
        assert_eq!(fixture.content("sales").await, before, "{case}");
    }
}

#[tokio::test]
async fn a_registration_key_without_a_caller_admits_nobody() {
    a_registration_key_admits_only_its_own_request(false, false).await;
}

#[tokio::test]
async fn a_registration_key_without_a_caller_admits_no_overwrite() {
    a_registration_key_admits_only_its_own_request(false, true).await;
}

#[tokio::test]
async fn a_registration_key_of_a_caller_admits_no_changed_request() {
    a_registration_key_admits_only_its_own_request(true, false).await;
}

#[tokio::test]
async fn a_registration_key_of_a_caller_admits_no_changed_overwrite() {
    a_registration_key_admits_only_its_own_request(true, true).await;
}

/// A creator who may not read the table is not told whether it still exists. The retry
/// still finishes a publication that the first attempt left unfinished.
#[tokio::test]
async fn an_iceberg_retry_without_read_access_does_not_tell_that_the_table_is_gone() {
    use support::catalog_grants::publish_marker;
    const KEY: &str = "0190d6a4-0000-7000-8000-0000000000c3";
    for control_v1 in [false, true] {
        for registers in [false, true] {
            let case = format!("control_v1={control_v1} registers={registers}");
            let fixture = registration_fixture(control_v1).await;
            publish_marker(&fixture.storage).await.expect("marker");
            let retry = || async {
                if registers {
                    return register(&fixture, OWNER, KEY, STAGED, false).await;
                }
                let uri = format!("{ICEBERG}/namespaces/sales/tables");
                let body = Some(json!({
                    "name": "orders",
                    "schema": {"type": "struct", "schema-id": 0, "fields": [
                        {"id": 1, "name": "id", "required": true, "type": "long"},
                    ]},
                }));
                let (status, body) =
                    send_keyed(&fixture.app, OWNER, "POST", &uri, body, Some(KEY)).await;
                (status, without_request_id(body))
            };
            let (status, first) = retry().await;
            assert_eq!(status, StatusCode::OK, "{case}: {first}");
            let id = first["metadata"]["table-uuid"].as_str().expect("ID");
            let pointer = arco_iceberg::pointer::IcebergTablePointer::storage_path(
                &id.parse().expect("table UUID"),
            );
            fixture.storage.delete(&pointer).await.expect("pointer");

            let live = retry().await;
            assert_eq!(live.0, StatusCode::FORBIDDEN, "{case}: {}", live.1);
            let finished = fixture.storage.head_raw(&pointer).await.expect("head");
            assert!(finished.is_some(), "{case}: the publication is unfinished");

            let table = "/api/v1/namespaces/sales/tables/orders";
            fixture.admin("DELETE", table, None).await;
            assert_eq!(retry().await, live, "{case}: dropped");
            let tables = "/api/v1/namespaces/sales/tables";
            fixture
                .admin("POST", tables, Some(native_table("orders")))
                .await;
            assert_eq!(retry().await, live, "{case}: replaced");

            fixture.grant_on("TABLE", id, &["SELECT"]).await;
            let (status, body) = retry().await;
            assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
        }
    }
}

/// Storage that fails one operation on the paths that contain a text, until it is told
/// to stop, and keeps the paths that were read.
struct FaultyBackend {
    inner: Arc<dyn StorageBackend>,
    fault: Mutex<Option<(&'static str, &'static str)>>,
    reads: Mutex<Vec<String>>,
}

impl FaultyBackend {
    /// Puts the storage under the requests of `fixture`.
    fn under(fixture: &mut Fixture) -> Arc<Self> {
        let faulty = Arc::new(Self {
            inner: Arc::clone(&fixture.backend),
            fault: Mutex::default(),
            reads: Mutex::default(),
        });
        let backend: Arc<dyn StorageBackend> = faulty.clone();
        fixture.app = server(&backend, fixture.control_v1).test_router();
        faulty
    }

    fn fail(&self, fault: Option<(&'static str, &'static str)>) {
        *self.fault.lock().expect("fault") = fault;
    }

    fn check(&self, operation: &str, path: &str) -> arco_core::Result<()> {
        match *self.fault.lock().expect("fault") {
            Some((failing, text)) if failing == operation && path.contains(text) => {
                Err(arco_core::Error::storage("injected failure"))
            }
            _ => Ok(()),
        }
    }

    fn take_reads_of(&self, text: &str) -> usize {
        let reads = std::mem::take(&mut *self.reads.lock().expect("reads"));
        reads.iter().filter(|path| path.contains(text)).count()
    }
}

#[async_trait::async_trait]
impl StorageBackend for FaultyBackend {
    async fn get(&self, path: &str) -> arco_core::Result<bytes::Bytes> {
        self.reads.lock().expect("reads").push(path.to_string());
        self.check("get", path)?;
        self.inner.get(path).await
    }

    async fn get_range(
        &self,
        path: &str,
        range: std::ops::Range<u64>,
    ) -> arco_core::Result<bytes::Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: bytes::Bytes,
        precondition: arco_core::storage::WritePrecondition,
    ) -> arco_core::Result<arco_core::storage::WriteResult> {
        self.check("put", path)?;
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<arco_core::storage::ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<arco_core::storage::ObjectMeta>> {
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

/// The registration of `sales.orders` by `creator` that failed after its catalog entry.
struct Interrupted {
    fixture: Fixture,
    storage: Arc<FaultyBackend>,
    table: String,
}

const REGISTER_KEY: &str = "0190d6a4-0000-7000-8000-0000000000e1";
const UNUSED_REGISTER_KEY: &str = "0190d6a4-0000-7000-8000-0000000000e2";
/// May create tables in the schema, like [`OWNER`].
const OTHER: &str = "bob";

impl Interrupted {
    async fn new(control_v1: bool, bound: bool, creator: &str) -> Self {
        let mut fixture = registration_fixture(control_v1).await;
        if bound {
            support::catalog_grants::publish_marker(&fixture.storage)
                .await
                .expect("marker");
        }
        let catalog = fixture.catalog_id("default").await;
        let schema = fixture.id("sales").await;
        seed_principal(&fixture.storage, OTHER)
            .await
            .expect("principal");
        for (privilege, object) in [
            ("USE_CATALOG", ("CATALOG", catalog.as_str())),
            ("USE_SCHEMA", ("SCHEMA", schema.as_str())),
            ("CREATE_TABLE", ("SCHEMA", schema.as_str())),
        ] {
            grant(&fixture.storage, OTHER, privilege, object)
                .await
                .expect("grant");
        }
        let storage = FaultyBackend::under(&mut fixture);
        storage.fail(Some(("put", "iceberg_pointers")));
        let (status, body) = register(&fixture, creator, REGISTER_KEY, STAGED, false).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        storage.fail(None);
        let tables = "/api/v1/catalogs/default/schemas/sales/tables";
        let tables = fixture.admin("GET", tables, None).await;
        let table = id_of(&tables["tables"], "orders");
        fixture.seed("TABLE", &table).await;
        Self {
            fixture,
            storage,
            table,
        }
    }

    async fn grant(&self, user: &str, privilege: &str) {
        grant(
            &self.fixture.storage,
            user,
            privilege,
            ("TABLE", &self.table),
        )
        .await
        .expect("grant");
    }

    async fn is_published(&self) -> bool {
        let pointer = arco_iceberg::pointer::IcebergTablePointer::storage_path(
            &self.table.parse().expect("table UUID"),
        );
        let head = self.fixture.storage.head_raw(&pointer).await;
        head.expect("head").is_some()
    }

    async fn assert_looks_unused(&self, user: &str, metadata: &str, overwrite: bool, what: &str) {
        let answer = register(&self.fixture, user, REGISTER_KEY, metadata, overwrite).await;
        let unused = register(
            &self.fixture,
            user,
            UNUSED_REGISTER_KEY,
            metadata,
            overwrite,
        )
        .await;
        assert_eq!(answer, unused, "{what}");
    }
}

/// A registration that stopped before its pointer, and a retry that cannot read the
/// metadata file for a while. The caller is told to send it again, and that finishes
/// the table. Nobody else learns from the failure that the key was used.
async fn a_failed_read_does_not_strand_a_registration(overwrite: bool) {
    for (control_v1, bound) in [(false, false), (false, true), (true, false), (true, true)] {
        let what = format!("control_v1={control_v1} bound={bound} overwrite={overwrite}");
        let creator = if bound { OWNER } else { ADMIN };
        let interrupted = Interrupted::new(control_v1, bound, creator).await;
        let Interrupted {
            fixture, storage, ..
        } = &interrupted;
        if creator == OWNER {
            interrupted.grant(OWNER, "SELECT").await;
        }
        let before = fixture.content("sales").await;

        storage.fail(Some(("get", STAGED)));
        let retry = register(fixture, creator, REGISTER_KEY, STAGED, overwrite).await;
        assert_eq!(
            retry.0,
            StatusCode::SERVICE_UNAVAILABLE,
            "{what}: {}",
            retry.1
        );
        interrupted
            .assert_looks_unused(OTHER, STAGED, overwrite, &what)
            .await;
        if !bound {
            interrupted
                .assert_looks_unused(OWNER, STAGED, overwrite, &what)
                .await;
        }
        // One who may replace the table gets as far as the file, and replaces nothing.
        interrupted.grant(OTHER, "MANAGE").await;
        interrupted
            .assert_looks_unused(OTHER, STAGED, overwrite, &what)
            .await;
        assert_eq!(fixture.content("sales").await, before, "{what}");
        assert!(!interrupted.is_published().await, "{what}");

        storage.fail(None);
        let (status, body) = register(fixture, creator, REGISTER_KEY, STAGED, overwrite).await;
        assert_eq!(status, StatusCode::OK, "{what}: {body}");
        let id = &body["metadata"]["table-uuid"];
        assert_eq!(*id, interrupted.table.as_str(), "{what}: {body}");
        assert!(interrupted.is_published().await, "{what}");
        assert_eq!(fixture.content("sales").await, before, "{what}");
    }
}

#[tokio::test]
async fn a_failed_read_does_not_strand_a_registration_to_create() {
    a_failed_read_does_not_strand_a_registration(false).await;
}

#[tokio::test]
async fn a_failed_read_does_not_strand_a_registration_to_overwrite() {
    a_failed_read_does_not_strand_a_registration(true).await;
}

/// The record of the key is a separate object on the legacy authority. While it cannot
/// be read, nobody knows whose key it is, and the retry is not refused for good.
#[tokio::test]
async fn an_unreadable_key_record_does_not_strand_a_registration() {
    let record = arco_catalog::idempotency::CatalogOperation::RegisterTableInSchema.as_str();
    for overwrite in [false, true] {
        let interrupted = Interrupted::new(false, true, OWNER).await;
        let Interrupted {
            fixture, storage, ..
        } = &interrupted;
        interrupted.grant(OWNER, "SELECT").await;
        let before = fixture.content("sales").await;
        storage.fail(Some(("get", record)));
        let (status, body) = register(fixture, OWNER, REGISTER_KEY, STAGED, overwrite).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        storage.fail(None);
        let (status, body) = register(fixture, OWNER, REGISTER_KEY, STAGED, overwrite).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(interrupted.is_published().await, "{body}");
        assert_eq!(fixture.content("sales").await, before);
    }
}

/// Without its metadata file a registration cannot be repeated. The retry is decided
/// like a new request, and replaces nothing.
#[tokio::test]
async fn a_registration_retry_without_its_metadata_file_is_a_new_request() {
    for control_v1 in [false, true] {
        let interrupted = Interrupted::new(control_v1, true, OWNER).await;
        let fixture = &interrupted.fixture;
        let before = fixture.content("sales").await;
        fixture.storage.delete(STAGED).await.expect("delete");
        for overwrite in [false, true] {
            let (status, body) = register(fixture, OWNER, REGISTER_KEY, STAGED, overwrite).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{control_v1}: {body}");
            let text = body.to_string();
            assert!(text.contains("completed_read_access_required"), "{body}");
        }
        interrupted.grant(OWNER, "MANAGE").await;
        for (overwrite, wanted, error) in [
            (false, StatusCode::CONFLICT, "AlreadyExistsException"),
            (true, StatusCode::BAD_REQUEST, "BadRequestException"),
        ] {
            let (status, body) = register(fixture, OWNER, REGISTER_KEY, STAGED, overwrite).await;
            assert_eq!(status, wanted, "{control_v1}: {body}");
            assert_eq!(body["error"]["type"], error, "{control_v1}: {body}");
        }
        assert_eq!(fixture.content("sales").await, before, "{control_v1}");
    }
}

/// The caller's own key does not tell whether another file exists or can be read.
#[tokio::test]
async fn an_own_registration_key_tells_nothing_about_another_file() {
    const SAME: &str = "staged/metadata/same-content.metadata.json";
    const ABSENT: &str = "staged/metadata/absent.metadata.json";
    for control_v1 in [false, true] {
        for overwrite in [false, true] {
            let interrupted = Interrupted::new(control_v1, true, OWNER).await;
            let Interrupted {
                fixture, storage, ..
            } = &interrupted;
            let content = fixture.storage.get_raw(STAGED).await.expect("metadata");
            fixture
                .storage
                .put_raw(SAME, content, arco_core::storage::WritePrecondition::None)
                .await
                .expect("stage a copy");
            let mut answers = Vec::new();
            for (metadata, fault) in [(SAME, None), (ABSENT, None), (SAME, Some(("get", SAME)))] {
                let what = format!("{control_v1} {overwrite} {metadata} {fault:?}");
                storage.fail(fault);
                storage.take_reads_of("staged/");
                let used = register(fixture, OWNER, REGISTER_KEY, metadata, overwrite).await;
                // The receipt holds what the request is compared with.
                if control_v1 {
                    assert_eq!(storage.take_reads_of("staged/"), 0, "{what}");
                }
                let unused =
                    register(fixture, OWNER, UNUSED_REGISTER_KEY, metadata, overwrite).await;
                assert_eq!(used, unused, "{what}");
                answers.push(used);
            }
            assert!(
                answers.iter().all(|answer| *answer == answers[0]),
                "{answers:?}"
            );
        }
    }
}

/// Another table that has the files now does not tell a creator without read access
/// that the registered table is gone.
#[tokio::test]
async fn a_table_on_the_same_files_does_not_tell_that_the_registered_one_is_gone() {
    for control_v1 in [false, true] {
        for location in ["warehouse/orders", "staged"] {
            let what = format!("control_v1={control_v1} {location}");
            let fixture = registration_fixture(control_v1).await;
            support::catalog_grants::publish_marker(&fixture.storage)
                .await
                .expect("marker");
            let (status, body) = register(&fixture, OWNER, REGISTER_KEY, STAGED, false).await;
            assert_eq!(status, StatusCode::OK, "{what}: {body}");
            let live = register(&fixture, OWNER, REGISTER_KEY, STAGED, false).await;
            assert_eq!(live.0, StatusCode::FORBIDDEN, "{what}: {}", live.1);

            let table = "/api/v1/namespaces/sales/tables/orders";
            fixture.admin("DELETE", table, None).await;
            let mut other = native_table("other");
            other["format"] = json!("parquet");
            other["location"] = json!(format!("tenant={TENANT}/workspace={WORKSPACE}/{location}"));
            let tables = "/api/v1/catalogs/default/schemas/sales/tables";
            fixture.admin("POST", tables, Some(other)).await;
            let gone = register(&fixture, OWNER, REGISTER_KEY, STAGED, false).await;
            assert_eq!(gone, live, "{what}");
        }
    }
}

/// The refusal of an Iceberg change without a principal does not tell whether the
/// workspace is ready.
#[tokio::test]
async fn an_iceberg_change_without_a_principal_is_refused_first() {
    use arco_catalog::metastore::ledger::bootstrap::BOOTSTRAP_RECEIPT_PATH;
    let fixture = Fixture::new(Kind::Schema, false).await;
    fixture
        .storage
        .put_raw(
            BOOTSTRAP_RECEIPT_PATH,
            bytes::Bytes::from_static(
                br#"{"version":2,"phase":"committed","indexed_identity":{}}"#,
            ),
            arco_core::storage::WritePrecondition::None,
        )
        .await
        .expect("receipt");
    let mut changes = Kind::Schema.child_creates("sales");
    changes.extend(Kind::Schema.changes("sales"));
    changes.retain(|change| change.uri.starts_with(ICEBERG));
    changes.push(Change {
        what: "Iceberg create namespace",
        method: "POST",
        uri: format!("{ICEBERG}/namespaces"),
        body: Some(json!({"namespace": ["child"]})),
        user: OWNER,
        identity_changed: StatusCode::CONFLICT,
    });
    changes.push(Change {
        what: "Iceberg register",
        method: "POST",
        uri: format!("{ICEBERG}/namespaces/sales/register"),
        body: Some(json!({"name": "child", "metadata-location": "warehouse/m.json"})),
        user: OWNER,
        identity_changed: StatusCode::CONFLICT,
    });
    assert_eq!(changes.len(), 5);
    for change in changes {
        let (status, body) = fixture.send("", &change).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{}: {body}", change.what);
        let (status, body) = fixture.send(ADMIN, &change).await;
        let what = change.what;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{what}: {body}");
    }
}

/// A retry of a namespace create shows the namespace only to a caller who may see it,
/// as the other schema creates do. The permission view is supplied: the ledger does
/// not compile `CREATE_SCHEMA` yet, and every other right to create one also shows it.
#[cfg(feature = "test-utils")]
mod namespace_retries {
    use arco_catalog::authz::compiler::{CompiledPermissionRow, CompiledPermissionSet};
    use arco_catalog::authz::privileges::Privilege;
    use arco_uc::permissions::CompiledPermissionSource;

    use super::*;

    #[derive(Default)]
    struct Permissions(Mutex<Vec<(&'static str, String, Privilege)>>);

    #[async_trait::async_trait]
    impl CompiledPermissionSource for Permissions {
        async fn compiled_permissions(
            &self,
            _tenant: &str,
            _workspace: &str,
        ) -> arco_catalog::Result<Arc<CompiledPermissionSet>> {
            let rows = self.0.lock().expect("rows").clone().into_iter();
            let rows = rows.map(|(object_type, id, privilege)| CompiledPermissionRow {
                principal_id: OWNER.into(),
                object_id: id.clone(),
                object_type: object_type.into(),
                privilege,
                source: "grant".into(),
                source_grant_id: Some(format!("{object_type}-{id}-{privilege}")),
                source_principal_id: OWNER.into(),
                source_object_id: id.clone(),
                inheritance_path: id,
                grant_option: false,
                group_snapshot_version: "groups".into(),
            });
            Ok(Arc::new(CompiledPermissionSet::new(
                "event_1",
                "groups",
                true,
                rows.collect(),
            )))
        }
    }

    #[tokio::test]
    async fn a_hidden_namespace_answers_like_a_dropped_one() {
        for control_v1 in [false, true] {
            for (uri, body) in [
                ("/api/v1/namespaces".to_string(), json!({"name": "child"})),
                (
                    format!("{ICEBERG}/namespaces"),
                    json!({"namespace": ["child"]}),
                ),
            ] {
                let case = format!("control_v1={control_v1} {uri}");
                let fixture = Fixture::new(Kind::Schema, control_v1).await;
                support::catalog_grants::publish_marker(&fixture.storage)
                    .await
                    .expect("marker");
                let catalog = fixture.catalog_id("default").await;
                let source = Arc::new(Permissions::default());
                let grant = |row| source.0.lock().expect("rows").push(row);
                grant(("CATALOG", catalog.clone(), Privilege::UseCatalog));
                grant(("CATALOG", catalog, Privilege::CreateSchema));
                let app = server(&fixture.backend, control_v1)
                    .test_router_with_catalog_permissions(source.clone());
                let create = || async {
                    let key = Some("0190d6a4-0000-7000-8000-0000000000d1");
                    let body = Some(body.clone());
                    let (status, body) = send_keyed(&app, OWNER, "POST", &uri, body, key).await;
                    (status, without_request_id(body))
                };
                let first = create().await;
                assert!(first.0.is_success(), "{case}: {first:?}");
                let id = fixture.id("child").await;
                let hidden = create().await;
                let wanted = match (uri.starts_with(ICEBERG), control_v1) {
                    (true, _) => StatusCode::FORBIDDEN,
                    (false, true) => StatusCode::OK,
                    (false, false) => StatusCode::CONFLICT,
                };
                assert_eq!(hidden.0, wanted, "{case}: {}", hidden.1);
                assert!(!hidden.1.to_string().contains(&id), "{case}: {}", hidden.1);

                grant(("SCHEMA", id, Privilege::UseSchema));
                assert_eq!(create().await, first, "{case}");
                source.0.lock().expect("rows").pop();
                fixture.drop_object("child").await;
                assert_eq!(create().await, hidden, "{case}: dropped");
            }
        }
    }
}

/// Another object gets the name between the permission check and the commit.
#[cfg(feature = "test-utils")]
mod swapped_during_the_request {
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use arco_catalog::authz::compiler::CompiledPermissionSet;
    use arco_core::storage::{ObjectMeta, WritePrecondition, WriteResult};
    use arco_proto::arco::controlplane::v1::{
        CommitRootTransactionRequest, DomainMutation, domain_mutation,
    };
    use arco_uc::permissions::{CompiledPermissionSource, MetastorePermissionSource};
    use bytes::Bytes;

    use super::support::{
        catalog_create_schema_request, catalog_drop_table_request, catalog_register_table_request,
        catalog_rename_table_request, catalog_update_table_request,
    };
    use super::*;

    for_each_case!(
        no_change_reaches_the_replacement,
        no_change_reaches_a_replacement_from_just_before_the_commit,
    );

    /// When another request replaces the object.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Swap {
        /// After the lookup of the object and before the decision on it.
        BeforeDecision,
        /// After the decision, when the request first writes. That is the lock of
        /// the legacy authority. The control/v1 one has already read the state that
        /// its commit is based on.
        BeforeFirstWrite,
    }

    /// Resolves permissions like production, and replaces the object once.
    struct SwappingPermissions {
        inner: MetastorePermissionSource,
        fixture: Fixture,
        /// The name of the object that is dropped.
        object: &'static str,
        /// Whether another object gets its name.
        replace: bool,
        armed: Mutex<Option<Swap>>,
        decided: AtomicBool,
        replacement: Mutex<Option<Value>>,
    }

    #[async_trait::async_trait]
    impl CompiledPermissionSource for SwappingPermissions {
        async fn compiled_permissions(
            &self,
            tenant: &str,
            workspace: &str,
        ) -> arco_catalog::Result<Arc<CompiledPermissionSet>> {
            self.swap_if(Swap::BeforeDecision).await;
            let permissions = self.inner.compiled_permissions(tenant, workspace).await;
            self.decided.store(true, Ordering::SeqCst);
            permissions
        }
    }

    impl SwappingPermissions {
        async fn swap_if(&self, now: Swap) {
            let due = |armed: &mut Swap| *armed == now;
            if self.armed.lock().expect("armed").take_if(due).is_none() {
                return;
            }
            let name = self.object;
            self.fixture.drop_object(name).await;
            if !self.replace {
                return;
            }
            self.fixture.create(name).await;
            self.fixture.create_child(name).await;
            let content = self.fixture.content(name).await;
            *self.replacement.lock().expect("replacement") = Some(content);
        }

        async fn assert_replacement_unchanged(&self, what: &str) {
            let replacement = self.replacement.lock().expect("replacement").take();
            let replacement = replacement.expect("the object was replaced during the request");
            let content = self.fixture.content(self.object).await;
            assert_eq!(content, replacement, "{what}");
        }
    }

    /// The storage of the request under test. The fixture writes past it.
    struct SwappingBackend {
        inner: Arc<dyn StorageBackend>,
        source: Arc<SwappingPermissions>,
    }

    #[async_trait::async_trait]
    impl StorageBackend for SwappingBackend {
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
            if self.source.decided.load(Ordering::SeqCst) {
                self.source.swap_if(Swap::BeforeFirstWrite).await;
            }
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
            self.inner.signed_url(path, expiry).await
        }
    }

    /// A router on the fixture that swaps the object during the first request.
    fn swapping_router(fixture: &Fixture, swap: Swap) -> (Router, Arc<SwappingPermissions>) {
        router_dropping(fixture, swap, fixture.kind.name(), true)
    }

    fn router_dropping(
        fixture: &Fixture,
        swap: Swap,
        object: &'static str,
        replace: bool,
    ) -> (Router, Arc<SwappingPermissions>) {
        let source = Arc::new(SwappingPermissions {
            inner: MetastorePermissionSource::new(Arc::clone(&fixture.backend)),
            fixture: fixture.clone(),
            object,
            replace,
            armed: Mutex::new(Some(swap)),
            decided: AtomicBool::new(false),
            replacement: Mutex::new(None),
        });
        let backend: Arc<dyn StorageBackend> = Arc::new(SwappingBackend {
            inner: Arc::clone(&fixture.backend),
            source: source.clone(),
        });
        let app = server(&backend, fixture.control_v1)
            .test_router_with_catalog_permissions(source.clone());
        (app, source)
    }

    async fn no_change_reaches_the_replacement(kind: Kind, control_v1: bool) {
        assert_swap_is_refused(kind, control_v1, Swap::BeforeDecision).await;
    }

    async fn no_change_reaches_a_replacement_from_just_before_the_commit(
        kind: Kind,
        control_v1: bool,
    ) {
        assert_swap_is_refused(kind, control_v1, Swap::BeforeFirstWrite).await;
    }

    async fn assert_swap_is_refused(kind: Kind, control_v1: bool, swap: Swap) {
        let mut changes = kind.child_creates(kind.name());
        changes.extend(kind.changes(kind.name()));
        for change in changes {
            let what = format!("{kind:?} control_v1={control_v1} {swap:?} {}", change.what);
            let fixture = Fixture::new(kind, control_v1).await;
            fixture.grant_management().await;
            let (app, source) = swapping_router(&fixture, swap);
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

    /// A caller who may create namespaces in `default` does not create that catalog
    /// when it is dropped during the request, and does not use one that replaced it.
    /// The control/v1 authority does not let it be dropped.
    #[tokio::test]
    async fn no_namespace_create_makes_or_reaches_another_default_catalog() {
        for (uri, body, missing, replaced) in [
            (
                "/api/v1/namespaces".to_string(),
                json!({"name": "child"}),
                StatusCode::NOT_FOUND,
                StatusCode::PRECONDITION_FAILED,
            ),
            (
                format!("{ICEBERG}/namespaces"),
                json!({"namespace": ["child"]}),
                StatusCode::NOT_FOUND,
                StatusCode::CONFLICT,
            ),
        ] {
            for swap in [Swap::BeforeDecision, Swap::BeforeFirstWrite] {
                for replace in [false, true] {
                    let what = format!("{uri} {swap:?} replace={replace}");
                    let fixture = Fixture::new(Kind::Catalog, false).await;
                    let id = fixture.catalog_id("default").await;
                    fixture.grant_on("CATALOG", &id, &["MANAGE"]).await;
                    let (app, source) = router_dropping(&fixture, swap, "default", replace);
                    let (status, reply) = send(&app, OWNER, "POST", &uri, Some(body.clone())).await;
                    let wanted = if replace { replaced } else { missing };
                    assert_eq!(status, wanted, "{what}: {reply}");
                    if replace {
                        source.assert_replacement_unchanged(&what).await;
                        continue;
                    }
                    let catalogs = fixture.admin("GET", "/api/v1/catalogs", None).await;
                    let names = catalogs["catalogs"].as_array().expect("catalogs").iter();
                    let names: Vec<_> = names.map(|catalog| &catalog["name"]).collect();
                    assert_eq!(names, ["lake"], "{what}: a catalog was created");
                }
            }
        }
    }

    /// A change of a table is refused when its schema was replaced, also when the
    /// replacement has a table with the same name.
    #[tokio::test]
    async fn no_table_change_reaches_a_replaced_schema() {
        let table = "/api/v1/namespaces/sales/tables/kept";
        let rename = json!({
            "source": {"namespace": ["sales"], "name": "kept"},
            "destination": {"namespace": ["sales"], "name": "moved"},
        });
        for (method, uri, body, refusal) in [
            (
                "DELETE",
                format!("{ICEBERG}/namespaces/sales/tables/kept"),
                None,
                StatusCode::CONFLICT,
            ),
            (
                "PUT",
                table.to_string(),
                Some(json!({"description": "changed"})),
                StatusCode::PRECONDITION_FAILED,
            ),
            (
                "DELETE",
                table.to_string(),
                None,
                StatusCode::PRECONDITION_FAILED,
            ),
            (
                "DELETE",
                format!("{UC}/tables/default.sales.kept"),
                None,
                StatusCode::CONFLICT,
            ),
            (
                "POST",
                format!("{ICEBERG}/tables/rename"),
                Some(rename),
                StatusCode::CONFLICT,
            ),
        ] {
            for control_v1 in [false, true] {
                for swap in [Swap::BeforeDecision, Swap::BeforeFirstWrite] {
                    let what = format!("{method} {uri} control_v1={control_v1} {swap:?}");
                    let mut fixture = Fixture::new(Kind::Schema, control_v1).await;
                    // The Iceberg drop reaches only Iceberg tables.
                    if uri.contains("/namespaces/sales/tables/") && uri.starts_with(ICEBERG) {
                        fixture.table_format = "iceberg";
                    }
                    fixture.create_child("sales").await;
                    fixture.grant_management().await;
                    let tables = "/api/v1/catalogs/default/schemas/sales/tables";
                    let tables = fixture.admin("GET", tables, None).await;
                    let id = id_of(&tables["tables"], "kept");
                    fixture.grant_on("TABLE", &id, &["MANAGE"]).await;
                    let (app, source) = swapping_router(&fixture, swap);
                    let (status, reply) = send(&app, OWNER, method, &uri, body.clone()).await;
                    assert_eq!(status, refusal, "{what}: {reply}");
                    source.assert_replacement_unchanged(&what).await;
                }
            }
        }
    }

    /// A property request that changes nothing is not answered from a replacement.
    #[tokio::test]
    async fn no_unchanged_properties_are_read_from_a_replacement() {
        for control_v1 in [false, true] {
            let fixture = Fixture::new(Kind::Schema, control_v1).await;
            fixture.grant_management().await;
            let (app, source) = swapping_router(&fixture, Swap::BeforeDecision);
            let uri = format!("{ICEBERG}/namespaces/sales/properties");
            let body = json!({"removals": ["comment"], "updates": {}});
            let (status, reply) = send(&app, OWNER, "POST", &uri, Some(body)).await;
            assert_eq!(status, StatusCode::CONFLICT, "{control_v1}: {reply}");
            source.assert_replacement_unchanged("properties").await;
        }
    }

    /// The transaction service, alone and in a root, creates a child in the
    /// object that it was authorized on or nowhere, and changes a table only in the
    /// schema that it was authorized on. It serves the legacy authority only.
    #[tokio::test]
    async fn no_transaction_reaches_the_replacement() {
        for (kind, changes_table, request) in [
            (
                Kind::Catalog,
                false,
                catalog_create_schema_request("", "", "lake", "child"),
            ),
            (
                Kind::Schema,
                false,
                catalog_register_table_request("", "", "sales", "child"),
            ),
            (
                Kind::Schema,
                true,
                catalog_update_table_request("", "", "sales", "kept", Some("changed")),
            ),
            (
                Kind::Schema,
                true,
                catalog_rename_table_request("", "", "default", "sales", "kept", "moved"),
            ),
            (
                Kind::Schema,
                true,
                catalog_drop_table_request("", "", "sales", "kept"),
            ),
        ] {
            let root = CommitRootTransactionRequest {
                mutations: vec![DomainMutation {
                    kind: request.ddl.clone().map(domain_mutation::Kind::Catalog),
                }],
            };
            for (in_root, swap) in [
                (false, Swap::BeforeDecision),
                (true, Swap::BeforeDecision),
                (false, Swap::BeforeFirstWrite),
                (true, Swap::BeforeFirstWrite),
            ] {
                let what = format!("{request:?} in_root={in_root} {swap:?}");
                let fixture = Fixture::new(kind, false).await;
                fixture.grant_management().await;
                if changes_table {
                    fixture.create_child("sales").await;
                    let tables = "/api/v1/catalogs/default/schemas/sales/tables";
                    let tables = fixture.admin("GET", tables, None).await;
                    let id = id_of(&tables["tables"], "kept");
                    fixture.grant_on("TABLE", &id, &["MANAGE"]).await;
                }
                let (app, source) = swapping_router(&fixture, swap);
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
