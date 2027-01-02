//! A retried create never describes another object (ADR-054, rule 4), through
//! the production router.
//!
//! The idempotency record holds the ID of the object that the first request
//! created. A replay answers with an object only when it still has that ID.

#![allow(clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;

use arco_api::config::{Config, ControlV1CatalogRootConfig, ControlV1CursorKeyConfig};
use arco_core::ScopedStorage;
use arco_core::storage::{MemoryBackend, StorageBackend};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use tower::ServiceExt;

#[path = "support/control_plane_transactions.rs"]
mod support;
use support::catalog_grants::{grant, seed_metastore_admin, seed_owner, seed_securable};
use support::{TENANT, WORKSPACE};

const ADMIN: &str = "admin";
const CREATOR: &str = "creator";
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
        let body = body.map_or_else(Body::empty, |value| Body::from(value.to_string()));
        let response = self
            .app
            .clone()
            .oneshot(request.body(body).expect("request"))
            .await
            .expect("response");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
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
        let (method, uri, body) = match kind {
            Kind::Catalog | Kind::Schema => {
                ("PATCH", kind.uc_uri("target"), json!({"new_name": to}))
            }
            Kind::Table => (
                "POST",
                "/iceberg/v1/arco/tables/rename".to_string(),
                json!({
                    "source": {"namespace": ["keep"], "name": "target"},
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

fn new_key() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn assert_target_changed(kind: Kind, (status, body): &(StatusCode, Value)) {
    assert_eq!(*status, StatusCode::CONFLICT, "{kind:?}: {body}");
    assert_eq!(body["code"], "CONFLICT", "{kind:?}: {body}");
    let message = body["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("was deleted or replaced") && message.contains("new Idempotency-Key"),
        "{kind:?}: {body}"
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

/// `CREATE_TABLE` does not show a table. The new name of a table that the
/// caller may not see is not disclosed.
#[tokio::test]
async fn a_replay_does_not_disclose_the_new_name_of_a_hidden_table() {
    let fixture = Fixture::new(false).await;
    let storage = &fixture.storage;
    seed_owner(storage).await.expect("owner");
    support::catalog_grants::seed_principal(storage, CREATOR)
        .await
        .expect("creator");
    for (object, privileges) in [
        (("CATALOG", "default"), &["USE_CATALOG"][..]),
        (
            ("SCHEMA", "default.keep"),
            &["USE_SCHEMA", "CREATE_TABLE"][..],
        ),
    ] {
        seed_securable(storage, object.0, object.1)
            .await
            .expect("securable");
        for privilege in privileges {
            grant(storage, CREATOR, privilege, object)
                .await
                .expect("grant");
        }
    }

    let key = new_key();
    let first = fixture
        .create(CREATOR, Kind::Table, "first", Some(&key))
        .await;
    assert_eq!(first.0, StatusCode::CREATED, "{}", first.1);
    let replay = fixture
        .create(CREATOR, Kind::Table, "first", Some(&key))
        .await;
    assert_eq!(replay, first, "an ordinary replay needs no more privileges");

    fixture.rename_target(Kind::Table, "confidential").await;
    let replay = fixture
        .create(CREATOR, Kind::Table, "first", Some(&key))
        .await;
    assert_target_changed(Kind::Table, &replay);
    assert!(
        !replay.1.to_string().contains("confidential"),
        "{}",
        replay.1
    );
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
