//! A retried create never describes another object (ADR-054, rule 4), through
//! the production router.
//!
//! The idempotency record holds the ID of the object that the first request
//! created. A replay answers with an object only when it still has that ID.

#![allow(clippy::expect_used, clippy::indexing_slicing)]

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arco_api::config::{Config, ControlV1CatalogRootConfig, ControlV1CursorKeyConfig};
use arco_core::ScopedStorage;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use serde_json::{Value, json};
use tower::ServiceExt;

#[path = "support/control_plane_transactions.rs"]
mod support;
use support::catalog_grants::seed_metastore_admin;
use support::{TENANT, WORKSPACE};

const ADMIN: &str = "admin";
const UC: &str = "/api/2.1/unity-catalog";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Catalog,
    Schema,
    Table,
}

/// Runs one check as a separate test for each object type.
macro_rules! for_each_kind {
    ($($check:ident),+ $(,)?) => {
        $(mod $check {
            use super::Kind;

            #[tokio::test]
            async fn catalog() {
                super::$check(Kind::Catalog).await;
            }

            #[tokio::test]
            async fn schema() {
                super::$check(Kind::Schema).await;
            }

            #[tokio::test]
            async fn table() {
                super::$check(Kind::Table).await;
            }
        })+
    };
}

for_each_kind!(
    an_ordinary_replay_returns_the_created_object,
    a_replay_after_the_object_was_deleted_is_a_conflict,
    a_replay_after_the_name_was_reused_is_a_conflict,
    a_replay_follows_a_rename,
    a_control_v1_replay_is_the_recorded_outcome,
);

impl Kind {
    const fn create_uri(self) -> &'static str {
        match self {
            Self::Catalog => "/api/v1/catalogs",
            Self::Schema => "/api/v1/catalogs/default/schemas",
            Self::Table => "/api/v1/catalogs/default/schemas/keep/tables",
        }
    }

    fn uc_uri(self, name: &str) -> String {
        match self {
            Self::Catalog => format!("{UC}/catalogs/{name}"),
            Self::Schema => format!("{UC}/schemas/default.{name}"),
            Self::Table => format!("{UC}/tables/default.keep.{name}"),
        }
    }

    fn body(self, name: &str, description: &str) -> Value {
        let mut body = json!({"name": name, "description": description});
        if self == Self::Table {
            body["columns"] = json!([{"name": "id", "data_type": "INT64", "nullable": false}]);
        }
        body
    }
}

struct Fixture {
    app: Router,
    storage: ScopedStorage,
}

impl Fixture {
    /// The `default` catalog with the schema `keep`, and a metastore
    /// administrator.
    async fn new(control_v1: bool) -> Self {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = support::scoped_storage(Arc::clone(&backend));
        let mut config = Config::default();
        config.unity_catalog.enabled = true;
        config.iceberg.enabled = true;
        config.iceberg.allow_write = true;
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
        let app = support::test_router_with_config_backend(config, backend);
        seed_metastore_admin(&storage, ADMIN)
            .await
            .expect("administrator");
        let fixture = Self { app, storage };
        if control_v1 {
            fixture
                .admin("POST", "/api/v1/catalogs", Some(json!({"name": "default"})))
                .await;
        }
        fixture
            .admin("POST", "/api/v1/namespaces", Some(json!({"name": "keep"})))
            .await;
        fixture
    }

    async fn send(
        &self,
        user: &str,
        method: &str,
        uri: &str,
        body: Option<Value>,
        key: Option<&str>,
    ) -> (StatusCode, Value) {
        send(&self.app, user, method, uri, body, key).await
    }

    async fn admin(&self, method: &str, uri: &str, body: Option<Value>) -> Value {
        let (status, value) = self.send(ADMIN, method, uri, body, None).await;
        assert!(status.is_success(), "{method} {uri}: {status} {value}");
        value
    }

    async fn create(
        &self,
        user: &str,
        kind: Kind,
        description: &str,
        key: Option<&str>,
    ) -> (StatusCode, Value) {
        let body = kind.body("target", description);
        self.send(user, "POST", kind.create_uri(), Some(body), key)
            .await
    }

    async fn drop_target(&self, kind: Kind) {
        self.admin("DELETE", &kind.uc_uri("target"), None).await;
    }

    async fn rename_target(&self, kind: Kind, to: &str) {
        self.rename(kind, "target", to).await;
    }

    async fn rename(&self, kind: Kind, from: &str, to: &str) {
        let (method, uri, body) = match kind {
            Kind::Catalog | Kind::Schema => ("PATCH", kind.uc_uri(from), json!({"new_name": to})),
            Kind::Table => (
                "POST",
                "/iceberg/v1/arco/tables/rename".to_string(),
                json!({
                    "source": {"namespace": ["keep"], "name": from},
                    "destination": {"namespace": ["keep"], "name": to},
                }),
            ),
        };
        self.admin(method, &uri, Some(body)).await;
    }

    /// How many live objects of `kind` the workspace has.
    async fn count(&self, kind: Kind) -> usize {
        let field = match kind {
            Kind::Catalog => "catalogs",
            Kind::Schema => "schemas",
            Kind::Table => "tables",
        };
        self.admin("GET", kind.create_uri(), None).await[field]
            .as_array()
            .map_or(0, Vec::len)
    }
}

async fn send(
    app: &Router,
    user: &str,
    method: &str,
    uri: &str,
    body: Option<Value>,
    key: Option<&str>,
) -> (StatusCode, Value) {
    let (status, bytes) = send_raw(app, user, method, uri, body, key).await;
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn send_raw(
    app: &Router,
    user: &str,
    method: &str,
    uri: &str,
    body: Option<Value>,
    key: Option<&str>,
) -> (StatusCode, Bytes) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header("X-Request-Id", "create-retry")
        .header("X-User-Id", user);
    if let Some(key) = key {
        request = request.header("Idempotency-Key", key);
    }
    let body = body.map_or_else(Body::empty, |value| Body::from(value.to_string()));
    let response = app
        .clone()
        .oneshot(request.body(body).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, bytes)
}

fn new_key() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn assert_target_changed(kind: Kind, (status, body): &(StatusCode, Value)) {
    assert_eq!(*status, StatusCode::CONFLICT, "{kind:?}: {body}");
    assert_eq!(body["code"], "CONFLICT", "{kind:?}: {body}");
    assert_eq!(
        body["message"],
        "The original create completed. Its object is no longer available to this caller. \
         Use a new Idempotency-Key only for an intentional new create.",
        "{kind:?}"
    );
    assert!(body.get("id").is_none(), "{kind:?}: {body}");
}

async fn an_ordinary_replay_returns_the_created_object(kind: Kind) {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        let key = new_key();
        let first = fixture.create(ADMIN, kind, "first", Some(&key)).await;
        assert_eq!(first.0, StatusCode::CREATED, "{kind:?}: {}", first.1);
        let count = fixture.count(kind).await;

        let replay = fixture.create(ADMIN, kind, "first", Some(&key)).await;
        assert_eq!(replay, first, "{kind:?}");
        let conflicting = fixture.create(ADMIN, kind, "other", Some(&key)).await;
        let used_key = if control_v1 {
            StatusCode::PRECONDITION_FAILED
        } else {
            StatusCode::CONFLICT
        };
        assert_eq!(conflicting.0, used_key, "{kind:?}");
        let no_key = fixture.create(ADMIN, kind, "first", None).await;
        assert_eq!(no_key.0, StatusCode::CONFLICT, "{kind:?}");
        assert_eq!(fixture.count(kind).await, count, "{kind:?}");
    }
}

async fn a_replay_after_the_object_was_deleted_is_a_conflict(kind: Kind) {
    let fixture = Fixture::new(false).await;
    let key = new_key();
    let first = fixture.create(ADMIN, kind, "first", Some(&key)).await;
    assert_eq!(first.0, StatusCode::CREATED, "{kind:?}: {}", first.1);
    fixture.drop_target(kind).await;
    let count = fixture.count(kind).await;

    let replay = fixture.create(ADMIN, kind, "first", Some(&key)).await;
    assert_target_changed(kind, &replay);
    assert_eq!(fixture.count(kind).await, count, "{kind:?} created again");
}

async fn a_replay_after_the_name_was_reused_is_a_conflict(kind: Kind) {
    let fixture = Fixture::new(false).await;
    let key = new_key();
    let first = fixture.create(ADMIN, kind, "first", Some(&key)).await;
    assert_eq!(first.0, StatusCode::CREATED, "{kind:?}: {}", first.1);
    fixture.drop_target(kind).await;
    let second = fixture.create(ADMIN, kind, "second", None).await;
    assert_eq!(second.0, StatusCode::CREATED, "{kind:?}: {}", second.1);
    assert_ne!(second.1["id"], first.1["id"], "{kind:?}");
    let count = fixture.count(kind).await;

    let replay = fixture.create(ADMIN, kind, "first", Some(&key)).await;
    assert_target_changed(kind, &replay);
    assert_eq!(fixture.count(kind).await, count, "{kind:?}");
}

/// Dropping the parent deletes the object too.
#[tokio::test]
async fn a_replay_after_the_parent_was_dropped_is_a_conflict() {
    for (kind, uri, parent) in [
        (
            Kind::Schema,
            "/api/v1/catalogs/parent/schemas",
            format!("{UC}/catalogs/parent?force=true"),
        ),
        (
            Kind::Table,
            "/api/v1/catalogs/parent/schemas/inner/tables",
            format!("{UC}/schemas/parent.inner?force=true"),
        ),
    ] {
        let fixture = Fixture::new(false).await;
        for (uri, name) in [
            ("/api/v1/catalogs", "parent"),
            ("/api/v1/catalogs/parent/schemas", "inner"),
        ] {
            fixture
                .admin("POST", uri, Some(json!({"name": name})))
                .await;
        }
        let key = new_key();
        let body = || Some(kind.body("target", "first"));
        let first = fixture.send(ADMIN, "POST", uri, body(), Some(&key)).await;
        assert_eq!(first.0, StatusCode::CREATED, "{kind:?}: {}", first.1);
        fixture.admin("DELETE", &parent, None).await;

        let replay = fixture.send(ADMIN, "POST", uri, body(), Some(&key)).await;
        assert_target_changed(kind, &replay);
    }
}

/// A rename keeps the ID, so it is still the object that the request created,
/// also when another object has taken the old name.
async fn a_replay_follows_a_rename(kind: Kind) {
    let fixture = Fixture::new(false).await;
    let key = new_key();
    let first = fixture.create(ADMIN, kind, "first", Some(&key)).await;
    assert_eq!(first.0, StatusCode::CREATED, "{kind:?}: {}", first.1);
    fixture.rename_target(kind, "renamed").await;

    for name_taken in [false, true] {
        if name_taken {
            let other = fixture.create(ADMIN, kind, "second", None).await;
            assert_eq!(other.0, StatusCode::CREATED, "{kind:?}: {}", other.1);
        }
        let (status, replay) = fixture.create(ADMIN, kind, "first", Some(&key)).await;
        assert_eq!(status, StatusCode::CREATED, "{kind:?}: {replay}");
        assert_eq!(replay["id"], first.1["id"], "{kind:?}");
        assert_eq!(replay["name"], "renamed", "{kind:?}");
        assert_eq!(replay["description"], "first", "{kind:?}");
    }
}

/// The catalog of a schema is part of its current path, not of its identity.
#[tokio::test]
async fn a_schema_replay_follows_a_rename_of_its_catalog() {
    let uri = "/api/v1/catalogs/parent/schemas";
    let fixture = Fixture::new(false).await;
    let parent = || Some(json!({"name": "parent"}));
    fixture.admin("POST", "/api/v1/catalogs", parent()).await;
    let key = new_key();
    let body = || Some(Kind::Schema.body("target", "first"));
    let first = fixture.send(ADMIN, "POST", uri, body(), Some(&key)).await;
    assert_eq!(first.0, StatusCode::CREATED, "{}", first.1);
    fixture
        .admin(
            "PATCH",
            &format!("{UC}/catalogs/parent"),
            Some(json!({"new_name": "moved"})),
        )
        .await;

    for name_taken in [false, true] {
        if name_taken {
            fixture.admin("POST", "/api/v1/catalogs", parent()).await;
            fixture
                .admin("POST", uri, Some(Kind::Schema.body("target", "second")))
                .await;
        }
        let (status, replay) = fixture.send(ADMIN, "POST", uri, body(), Some(&key)).await;
        assert_eq!(status, StatusCode::CREATED, "{name_taken}: {replay}");
        assert_eq!(replay["id"], first.1["id"], "{name_taken}");
        assert_eq!(replay["catalog"], "moved", "{name_taken}");
        assert_eq!(replay["description"], "first", "{name_taken}");
    }
}

/// The table and its schema are renamed before each catalog read of the replay in
/// turn. Whenever that happens, the answer is a path that the table had.
#[tokio::test]
async fn a_replay_describes_the_object_on_one_catalog_snapshot() {
    for read in 1.. {
        let fixture = Fixture::new(false).await;
        let key = new_key();
        let first = fixture
            .create(ADMIN, Kind::Table, "first", Some(&key))
            .await;
        assert_eq!(first.0, StatusCode::CREATED, "{}", first.1);
        fixture.rename_target(Kind::Table, "renamed").await;

        let changes = Arc::new(ChangesBeforeRead {
            inner: Arc::clone(fixture.storage.backend()),
            app: fixture.app.clone(),
            read,
            reads: AtomicUsize::new(0),
        });
        let mut config = Config::default();
        config.unity_catalog.enabled = true;
        let replaying = Fixture {
            app: support::test_router_with_config_backend(config, changes.clone()),
            storage: fixture.storage.clone(),
        };
        let (status, replay) = replaying
            .create(ADMIN, Kind::Table, "first", Some(&key))
            .await;
        assert_eq!(status, StatusCode::CREATED, "read {read}: {replay}");
        assert_eq!(replay["id"], first.1["id"], "read {read}");
        let path = (&replay["schema"], &replay["name"]);
        let (before, after) = (
            (&json!("keep"), &json!("renamed")),
            (&json!("moved"), &json!("final")),
        );
        if changes.reads.load(Ordering::SeqCst) < read {
            assert_eq!(path, before, "nothing changed");
            assert!(read > 1, "the replay read no catalog");
            break;
        }
        assert!(path == before || path == after, "read {read}: {replay}");
    }
}

/// Renames the table and its schema before the catalog pointer is read for the
/// `read`th time.
struct ChangesBeforeRead {
    inner: Arc<dyn StorageBackend>,
    app: Router,
    read: usize,
    reads: AtomicUsize,
}

#[async_trait::async_trait]
impl StorageBackend for ChangesBeforeRead {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        if path.ends_with("/manifests/catalog.pointer.json")
            && self.reads.fetch_add(1, Ordering::SeqCst) + 1 == self.read
        {
            for (method, uri, body) in [
                (
                    "POST",
                    "/iceberg/v1/arco/tables/rename",
                    json!({
                        "source": {"namespace": ["keep"], "name": "renamed"},
                        "destination": {"namespace": ["keep"], "name": "final"},
                    }),
                ),
                (
                    "PATCH",
                    "/api/2.1/unity-catalog/schemas/default.keep",
                    json!({"new_name": "moved"}),
                ),
            ] {
                let (status, body) = send(&self.app, ADMIN, method, uri, Some(body), None).await;
                assert!(status.is_success(), "{method} {uri}: {status} {body}");
            }
        }
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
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

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// The `ControlV1` authority stores the whole answer in the receipt, so it
/// never looks the name up. Its replay stays the recorded outcome.
async fn a_control_v1_replay_is_the_recorded_outcome(kind: Kind) {
    let fixture = Fixture::new(true).await;
    let key = new_key();
    let first = fixture.create(ADMIN, kind, "first", Some(&key)).await;
    assert_eq!(first.0, StatusCode::CREATED, "{kind:?}: {}", first.1);
    fixture.drop_target(kind).await;
    let count = fixture.count(kind).await;
    let replay = fixture.create(ADMIN, kind, "first", Some(&key)).await;
    assert_eq!(replay, first, "{kind:?}");
    assert_eq!(fixture.count(kind).await, count, "{kind:?} created again");

    let second = fixture.create(ADMIN, kind, "second", None).await;
    assert_eq!(second.0, StatusCode::CREATED, "{kind:?}: {}", second.1);
    let replay = fixture.create(ADMIN, kind, "first", Some(&key)).await;
    assert_eq!(replay, first, "{kind:?}");
}

/// What a replay shows to a caller that may create the object but is not the
/// administrator. The permission view is supplied, so that it can hold
/// `CREATE_CATALOG`, which the ledger does not compile yet, and can be unavailable or
/// stale.
#[cfg(feature = "test-utils")]
mod access {
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;

    use arco_api::server::Server;
    use arco_catalog::CatalogError;
    use arco_catalog::authz::compiler::{CompiledPermissionRow, CompiledPermissionSet};
    use arco_catalog::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
    };
    use arco_catalog::authz::privileges::Privilege;
    use arco_core::ControlPlaneScope;
    use arco_uc::permissions::CompiledPermissionSource;

    use super::*;

    const CREATOR: &str = "creator";
    /// Holds the same privileges as `CREATOR`.
    const TWIN: &str = "twin";

    for_each_kind!(
        a_hidden_object_answers_like_a_deleted_one,
        an_unavailable_permission_view_does_not_tell_hidden_from_deleted,
        a_replay_needs_current_access,
        a_replay_is_decided_on_the_view_that_admitted_it,
        a_replay_without_the_create_privilege_needs_a_record_of_its_caller,
    );

    /// Privileges of `CREATOR` and `TWIN`, by object type and ID. Each request may read them
    /// `reads` times.
    struct Permissions {
        rows: Mutex<Vec<(&'static str, String, Privilege)>>,
        reads: AtomicUsize,
        stale: AtomicBool,
    }

    impl Permissions {
        fn grant(&self, object_type: &'static str, id: &str, privilege: Privilege) {
            let mut rows = self.rows.lock().expect("rows");
            rows.push((object_type, id.to_string(), privilege));
        }

        fn revoke(&self, privilege: Privilege) {
            let mut rows = self.rows.lock().expect("rows");
            rows.retain(|row| row.2 != privilege);
        }

        /// Records the grants on a catalog and its schemas under its new name.
        fn follow_rename(&self, from: &str, to: &str) {
            for (_, id, _) in self.rows.lock().expect("rows").iter_mut() {
                if id == from || id.starts_with(&format!("{from}.")) {
                    id.replace_range(..from.len(), to);
                }
            }
        }
    }

    #[async_trait::async_trait]
    impl CompiledPermissionSource for Permissions {
        async fn compiled_permissions(
            &self,
            _tenant: &str,
            _workspace: &str,
        ) -> arco_catalog::Result<Arc<CompiledPermissionSet>> {
            let available = self
                .reads
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                });
            if available.is_err() {
                return Err(CatalogError::Storage {
                    message: "the permission view is unavailable".into(),
                });
            }
            let rows = self.rows.lock().expect("rows").clone();
            let rows = [CREATOR, TWIN]
                .iter()
                .flat_map(|principal| rows.iter().map(move |row| (*principal, row)))
                .map(
                    |(principal, (object_type, id, privilege))| CompiledPermissionRow {
                        principal_id: principal.into(),
                        object_id: id.clone(),
                        object_type: (*object_type).into(),
                        privilege: *privilege,
                        source: "grant".into(),
                        source_grant_id: Some(format!(
                            "{principal}-{object_type}-{id}-{privilege}"
                        )),
                        source_principal_id: principal.into(),
                        source_object_id: id.clone(),
                        inheritance_path: id.clone(),
                        grant_option: false,
                        group_snapshot_version: "groups".into(),
                    },
                )
                .collect();
            Ok(Arc::new(CompiledPermissionSet::new(
                "event_1",
                "groups",
                !self.stale.load(Ordering::SeqCst),
                rows,
            )))
        }
    }

    async fn publish_marker(storage: &ScopedStorage) {
        let attestation = MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        };
        let marker = FormatCapabilityMarkerV1::new(storage.scope(), attestation).expect("marker");
        publish_format_marker(storage, &marker)
            .await
            .expect("publish marker");
    }

    /// The object that `CREATOR` made with `key`.
    struct Created {
        fixture: Fixture,
        app: Router,
        permissions: Arc<Permissions>,
        kind: Kind,
        key: String,
        body: Value,
        first: Value,
    }

    impl Created {
        /// `CREATOR` holds what it needs to create `target`, and nothing that
        /// shows it.
        async fn new(kind: Kind, location: Option<&str>) -> Self {
            Self::new_in(kind, location, false).await
        }

        /// As [`Self::new`]. With `bound`, the scope has the format-capability
        /// marker, so its new records name their caller.
        async fn new_in(kind: Kind, location: Option<&str>, bound: bool) -> Self {
            let fixture = Fixture::new(false).await;
            if bound {
                publish_marker(&fixture.storage).await;
            }
            let permissions = Arc::new(Permissions {
                rows: Mutex::default(),
                reads: AtomicUsize::new(usize::MAX),
                stale: AtomicBool::new(false),
            });
            let scope = ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).expect("scope");
            match kind {
                Kind::Catalog => {
                    permissions.grant("METASTORE", scope.metastore_id(), Privilege::CreateCatalog);
                }
                Kind::Schema => {
                    permissions.grant("CATALOG", CATALOG, Privilege::UseCatalog);
                    permissions.grant("CATALOG", CATALOG, Privilege::CreateSchema);
                }
                Kind::Table => {
                    permissions.grant("CATALOG", CATALOG, Privilege::UseCatalog);
                    permissions.grant("SCHEMA", SCHEMA, Privilege::UseSchema);
                    permissions.grant("SCHEMA", SCHEMA, Privilege::CreateTable);
                }
            }
            let config = Config {
                debug: true,
                ..Config::default()
            };
            let backend = Arc::clone(fixture.storage.backend());
            let app = Server::with_storage_backend(config, backend)
                .test_router_with_catalog_permissions(permissions.clone());
            let mut body = kind.body("target", "first");
            if let Some(location) = location {
                body["location"] = json!(location);
            }
            let mut created = Self {
                fixture,
                app,
                permissions,
                kind,
                key: new_key(),
                body,
                first: Value::Null,
            };
            let (status, first) = created.replay().await;
            assert_eq!(status, StatusCode::CREATED, "{kind:?}: {first}");
            created.first = first;
            created
        }

        async fn replay_raw(&self) -> (StatusCode, Bytes) {
            let body = Some(self.body.clone());
            let uri = self.kind.create_uri();
            send_raw(&self.app, CREATOR, "POST", uri, body, Some(&self.key)).await
        }

        async fn replay(&self) -> (StatusCode, Value) {
            let (status, body) = self.replay_raw().await;
            (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
        }

        /// Grants `privilege` on the created object.
        fn grant(&self, privilege: Privilege) {
            let id = self.first["id"].as_str().expect("ID");
            match self.kind {
                Kind::Catalog => self.permissions.grant("CATALOG", "target", privilege),
                Kind::Schema => self
                    .permissions
                    .grant("SCHEMA", "default.target", privilege),
                Kind::Table => self.permissions.grant("TABLE", id, privilege),
            }
        }
    }

    const CATALOG: &str = "default";
    const SCHEMA: &str = "default.keep";

    async fn a_hidden_object_answers_like_a_deleted_one(kind: Kind) {
        let created = Created::new(kind, None).await;
        let hidden = created.replay_raw().await;
        created.fixture.rename_target(kind, "confidential").await;
        let renamed = created.replay_raw().await;
        created.fixture.rename(kind, "confidential", "target").await;
        created.fixture.drop_target(kind).await;
        let deleted = created.replay_raw().await;
        assert_eq!(hidden, deleted, "{kind:?}");
        assert_eq!(renamed, deleted, "{kind:?}");
        let body = serde_json::from_slice(&deleted.1).expect("JSON");
        assert_target_changed(kind, &(deleted.0, body));
    }

    async fn an_unavailable_permission_view_does_not_tell_hidden_from_deleted(kind: Kind) {
        let created = Created::new(kind, None).await;
        let permissions = &created.permissions;
        let refusals = async || {
            permissions.reads.store(0, Ordering::SeqCst);
            let unavailable = created.replay_raw().await;
            permissions.reads.store(usize::MAX, Ordering::SeqCst);
            permissions.stale.store(true, Ordering::SeqCst);
            let stale = created.replay_raw().await;
            permissions.stale.store(false, Ordering::SeqCst);
            [unavailable, stale]
        };
        let existing = refusals().await;
        created.fixture.drop_target(kind).await;
        assert_eq!(existing, refusals().await, "{kind:?}");
        for (status, _) in existing {
            assert_eq!(status, StatusCode::FORBIDDEN, "{kind:?}");
        }
    }

    /// The create check and the replay cannot disagree: a request reads one view.
    async fn a_replay_is_decided_on_the_view_that_admitted_it(kind: Kind) {
        let created = Created::new(kind, None).await;
        created.grant(read_privilege(kind));
        created.permissions.reads.store(1, Ordering::SeqCst);
        let (status, replay) = created.replay().await;
        assert_eq!(status, StatusCode::CREATED, "{kind:?}: {replay}");
        assert_eq!(replay, created.first, "{kind:?}");
    }

    /// The record of a create in a scope with the format-capability marker names
    /// its caller and admits that caller's retry (ADR-045 section 7.1). What the
    /// retry shows still needs current read access. A known limit: an older record
    /// does not name its caller, so the retry needs the create privilege.
    async fn a_replay_without_the_create_privilege_needs_a_record_of_its_caller(kind: Kind) {
        let (privilege, refusal) = match kind {
            Kind::Catalog => (Privilege::CreateCatalog, "create_catalog_denied"),
            Kind::Schema => (Privilege::CreateSchema, "create_schema_denied"),
            Kind::Table => (Privilege::CreateTable, "create_table_denied"),
        };
        for bound in [false, true] {
            let mut created = Created::new_in(kind, None, bound).await;
            created.grant(read_privilege(kind));
            let (status, replay) = created.replay().await;
            assert_eq!(status, StatusCode::CREATED, "{kind:?}: {replay}");

            created.permissions.revoke(privilege);
            let (status, replay) = created.replay().await;
            if !bound {
                assert_refused(&(status, replay), refusal);
                continue;
            }
            assert_eq!(status, StatusCode::CREATED, "{kind:?}: {replay}");
            assert_eq!(replay, created.first, "{kind:?}");

            // A caller with the same privileges learns nothing about the key, and
            // neither does the creator with another request.
            let (uri, body) = (kind.create_uri(), created.body.clone());
            let unused = new_key();
            let twin = async |key: &str| {
                send_raw(
                    &created.app,
                    TWIN,
                    "POST",
                    uri,
                    Some(body.clone()),
                    Some(key),
                )
                .await
            };
            assert_eq!(twin(&created.key).await, twin(&unused).await, "{kind:?}");
            let original = created.body.clone();
            created.body = kind.body("target", "changed");
            assert_refused(&created.replay().await, refusal);
            created.body = original;

            created.permissions.revoke(read_privilege(kind));
            created
                .permissions
                .grant("CATALOG", "unrelated", Privilege::UseCatalog);
            let hidden = created.replay_raw().await;
            created.fixture.drop_target(kind).await;
            let deleted = created.replay_raw().await;
            assert_eq!(hidden, deleted, "{kind:?}");
            let body = serde_json::from_slice(&deleted.1).expect("JSON");
            assert_target_changed(kind, &(deleted.0, body));

            // A principal without any right is not admitted.
            created.permissions.rows.lock().expect("rows").clear();
            assert_refused(&created.replay().await, refusal);
        }
    }

    /// The request names the catalog by its old name, which leads nowhere after the
    /// rename, so nobody but an administrator holds the create privilege there. The
    /// same known limit as above applies to an older record.
    #[tokio::test]
    async fn a_schema_creator_can_retry_after_a_rename_of_its_catalog() {
        for bound in [false, true] {
            let created = Created::new_in(Kind::Catalog, None, bound).await;
            let permissions = &created.permissions;
            permissions.grant("CATALOG", "target", Privilege::UseCatalog);
            permissions.grant("CATALOG", "target", Privilege::CreateSchema);
            permissions.grant("SCHEMA", "target.child", Privilege::UseSchema);
            let key = new_key();
            let uri = "/api/v1/catalogs/target/schemas";
            let create = async || {
                let body = Some(Kind::Schema.body("child", "first"));
                send(&created.app, CREATOR, "POST", uri, body, Some(&key)).await
            };
            let first = create().await;
            assert_eq!(first.0, StatusCode::CREATED, "{}", first.1);
            assert_eq!(create().await, first);

            created.fixture.rename_target(Kind::Catalog, "moved").await;
            // Grants are matched by name, so at first they stay with the old one:
            // they admit the request but do not show the schema.
            assert_target_changed(Kind::Schema, &create().await);
            permissions.follow_rename("target", "moved");
            for name_taken in [false, true] {
                if name_taken {
                    let other = Kind::Catalog.body("target", "second");
                    created
                        .fixture
                        .admin("POST", "/api/v1/catalogs", Some(other))
                        .await;
                }
                let (status, replay) = create().await;
                if !bound {
                    assert_refused(&(status, replay), "create_schema_denied");
                    continue;
                }
                assert_eq!(status, StatusCode::CREATED, "{replay}");
                assert_eq!(replay["id"], first.1["id"]);
                assert_eq!(replay["catalog"], "moved");
            }
        }
    }

    fn assert_refused((status, body): &(StatusCode, Value), refusal: &str) {
        assert_eq!(*status, StatusCode::FORBIDDEN, "{body}");
        let message = body["message"].as_str().unwrap_or_default();
        assert!(message.starts_with(refusal), "{body}");
        assert!(body.get("id").is_none(), "{body}");
    }

    /// A privilege that shows the created object and is not needed to create it.
    const fn read_privilege(kind: Kind) -> Privilege {
        match kind {
            Kind::Catalog => Privilege::UseCatalog,
            Kind::Schema => Privilege::UseSchema,
            Kind::Table => Privilege::Select,
        }
    }

    async fn a_replay_needs_current_access(kind: Kind) {
        let created = Created::new(kind, None).await;
        let privilege = read_privilege(kind);
        created.grant(privilege);
        let (status, replay) = created.replay().await;
        assert_eq!(status, StatusCode::CREATED, "{kind:?}: {replay}");
        assert_eq!(replay, created.first, "{kind:?}");

        created.permissions.revoke(privilege);
        assert_target_changed(kind, &created.replay().await);
    }

    /// `BROWSE` shows a table but not where its files are.
    #[tokio::test]
    async fn a_browser_gets_the_table_without_its_location() {
        let location = format!("gs://bucket/tenant={TENANT}/workspace={WORKSPACE}/data/target");
        let created = Created::new(Kind::Table, Some(&location)).await;
        assert_eq!(created.first["location"], json!(location));
        created
            .permissions
            .grant("CATALOG", CATALOG, Privilege::Browse);
        let (status, mut replay) = created.replay().await;
        assert_eq!(status, StatusCode::CREATED, "{replay}");
        assert!(!replay.to_string().contains("data/target"), "{replay}");
        replay["location"] = json!(location);
        assert_eq!(replay, created.first, "nothing else is withheld");

        created.grant(Privilege::Select);
        let (status, replay) = created.replay().await;
        assert_eq!(status, StatusCode::CREATED, "{replay}");
        assert_eq!(replay, created.first);
    }
}
