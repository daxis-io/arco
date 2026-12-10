//! Object-level authorization on the full application router.
//!
//! Every catalog-mutating native (`/api/v1`) and Unity Catalog route, plus
//! browser URL minting, must authorize the request principal against the
//! scope's compiled grants before touching catalog state or disclosing data.
//! These tests drive the deployed `ServerBuilder` composition with the real
//! metastore-ledger permission source (no injected view) and assert, per
//! route:
//!
//! - a valid workspace principal without the privilege gets `403` and causes
//!   no state change and no signed URL;
//! - a principal holding the privilege by grant succeeds;
//! - the owner of the securable succeeds.

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::indexing_slicing,
    reason = "route fixture tests assert concrete JSON response shapes"
)]

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arco_api::config::{Config, JwtConfig, Posture};
use arco_api::server::ServerBuilder;
use arco_catalog::CatalogReader;
use arco_core::storage::{MemoryBackend, StorageBackend};
use arco_core::{CatalogDomain, ControlPlaneScope, ScopedStorage};
use arco_proto::arco::catalog::v1::{
    CatalogDdlOperation, CreateCatalogOp, CreateSchemaOp, DropTableOp, GrantMutation,
    MetastoreMutation, catalog_ddl_operation, metastore_mutation,
};
use arco_proto::arco::controlplane::v1::{
    ApplyCatalogDdlRequest, CommitRootTransactionRequest, DomainMutation, domain_mutation,
};
use arco_test_utils::{seed_grant, seed_metastore_admin, seed_principal, seed_securable_owner};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use prost::Message;
use serde_json::{Value, json};
use tower::ServiceExt;

const TENANT: &str = "tenant1";
const WORKSPACE: &str = "workspace1";
const ADMIN: &str = "user_admin";
const GRANTEE: &str = "user_grantee";
const OWNER: &str = "user_owner";
const INTRUDER: &str = "user_intruder";
const UC: &str = "/api/2.1/unity-catalog";

struct Fixture {
    backend: Arc<dyn StorageBackend>,
    router: Router,
}

impl Fixture {
    async fn new() -> Self {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let fixture = Self {
            router: router(Arc::clone(&backend)),
            backend,
        };
        let storage = fixture.storage();
        seed_metastore_admin(&storage, ADMIN).await;
        for principal in [GRANTEE, OWNER, INTRUDER] {
            seed_principal(&storage, principal).await;
        }
        fixture
    }

    fn storage(&self) -> ScopedStorage {
        ScopedStorage::new(Arc::clone(&self.backend), TENANT, WORKSPACE).unwrap()
    }

    fn metastore_id() -> String {
        ControlPlaneScope::workspace_alias(TENANT, WORKSPACE)
            .unwrap()
            .metastore_id()
            .to_string()
    }

    /// Registers a securable owned by `owner`.
    async fn own(&self, object_id: &str, object_type: &str, owner: &str) {
        seed_securable_owner(&self.storage(), object_id, object_type, owner).await;
    }

    /// Registers a securable owned by the administrator and grants
    /// `privileges` on it to `principal`.
    async fn grant(
        &self,
        object_id: &str,
        object_type: &str,
        principal: &str,
        privileges: &[&str],
    ) {
        if object_id != Self::metastore_id() {
            self.own(object_id, object_type, ADMIN).await;
        }
        for privilege in privileges {
            seed_grant(
                &self.storage(),
                object_id,
                object_type,
                principal,
                privilege,
            )
            .await;
        }
    }

    async fn send(
        &self,
        principal: &str,
        method: Method,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .header("X-Tenant-Id", TENANT)
            .header("X-Workspace-Id", WORKSPACE)
            .header("X-User-Id", principal);
        if body.is_some() {
            request = request.header(header::CONTENT_TYPE, "application/json");
        }
        let body = body.map_or_else(Body::empty, |body| Body::from(body.to_string()));
        read(
            self.router
                .clone()
                .oneshot(request.body(body).unwrap())
                .await
                .unwrap(),
        )
        .await
    }

    async fn post(&self, principal: &str, uri: &str, body: Value) -> (StatusCode, Value) {
        self.send(principal, Method::POST, uri, Some(body)).await
    }

    async fn get_status(&self, uri: &str) -> StatusCode {
        self.send(ADMIN, Method::GET, uri, None).await.0
    }

    async fn protobuf(
        &self,
        principal: &str,
        path: &str,
        proto: &str,
        message: &impl Message,
    ) -> StatusCode {
        let request = Request::builder()
            .method(Method::POST)
            .uri(path)
            .header("X-Tenant-Id", TENANT)
            .header("X-Workspace-Id", WORKSPACE)
            .header("X-User-Id", principal)
            .header("Idempotency-Key", uuid::Uuid::now_v7().to_string())
            .header(
                header::CONTENT_TYPE,
                format!("application/x-protobuf; proto={proto}"),
            )
            .body(Body::from(message.encode_to_vec()))
            .unwrap();
        self.router.clone().oneshot(request).await.unwrap().status()
    }

    // Setup helpers run as the metastore administrator.

    async fn native_catalog(&self, name: &str) {
        let (status, body) = self
            .post(ADMIN, "/api/v1/catalogs", json!({"name": name}))
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
    }

    async fn native_schema(&self, catalog: &str, schema: &str) {
        let (status, body) = self
            .post(
                ADMIN,
                &format!("/api/v1/catalogs/{catalog}/schemas"),
                json!({"name": schema}),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
    }

    async fn namespace(&self, name: &str) {
        let (status, body) = self
            .post(ADMIN, "/api/v1/namespaces", json!({"name": name}))
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
    }

    /// Registers a native table and returns its stable ID.
    async fn native_table(&self, namespace: &str, name: &str) -> String {
        let (status, body) = self
            .post(
                ADMIN,
                &format!("/api/v1/namespaces/{namespace}/tables"),
                table_body(name),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        body["id"].as_str().unwrap().to_string()
    }

    /// Creates a UC table and returns its stable ID.
    async fn uc_table(&self, catalog: &str, schema: &str, name: &str) -> String {
        let (status, body) = self
            .post(
                ADMIN,
                &format!("{UC}/tables"),
                uc_table_body(catalog, schema, name),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = self
            .send(
                ADMIN,
                Method::GET,
                &format!("/api/v1/catalogs/{catalog}/schemas/{schema}/tables/{name}"),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["id"].as_str().unwrap().to_string()
    }

    /// Grants a principal `USE_CATALOG` and `USE_SCHEMA` on a schema's parents.
    async fn grant_usage(&self, principal: &str, catalog: &str, schema: &str) {
        seed_grant(
            &self.storage(),
            catalog,
            "CATALOG",
            principal,
            "USE_CATALOG",
        )
        .await;
        seed_grant(
            &self.storage(),
            &format!("{catalog}.{schema}"),
            "SCHEMA",
            principal,
            "USE_SCHEMA",
        )
        .await;
    }

    /// Registers the catalog and schema securables a usage grant compiles onto.
    async fn register_parents(&self, catalog: &str, schema: &str) {
        self.own(catalog, "CATALOG", ADMIN).await;
        self.own(&format!("{catalog}.{schema}"), "SCHEMA", ADMIN)
            .await;
    }
}

fn router(backend: Arc<dyn StorageBackend>) -> Router {
    let mut config = Config {
        debug: true,
        ..Config::default()
    };
    config.unity_catalog.enabled = true;
    ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .build()
        .test_router()
}

async fn read(response: axum::response::Response) -> (StatusCode, Value) {
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, body)
}

fn table_body(name: &str) -> Value {
    json!({
        "name": name,
        "description": "original",
        "columns": [{"name": "id", "data_type": "BIGINT"}]
    })
}

fn uc_table_body(catalog: &str, schema: &str, name: &str) -> Value {
    json!({
        "name": name,
        "catalog_name": catalog,
        "schema_name": schema,
        "table_type": "EXTERNAL",
        "data_source_format": "DELTA",
        "columns": [{"name": "id", "type_text": "bigint", "type_name": "LONG"}],
        "storage_location": format!("s3://bucket/{catalog}/{schema}/{name}")
    })
}

fn assert_forbidden(status: StatusCode, body: &Value, reason: &str) {
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body.to_string().contains(reason), "{reason} not in {body}");
}

const APPLY_DDL_PROTO: &str = "arco.controlplane.v1.ApplyCatalogDdlRequest";
const ROOT_PROTO: &str = "arco.controlplane.v1.CommitRootTransactionRequest";

fn ddl(op: catalog_ddl_operation::Op) -> ApplyCatalogDdlRequest {
    ApplyCatalogDdlRequest {
        ddl: Some(CatalogDdlOperation { op: Some(op) }),
    }
}

// ---------------------------------------------------------------------------
// Native /api/v1 catalog DDL
// ---------------------------------------------------------------------------

#[tokio::test]
async fn native_catalog_create_is_metastore_admin_only() {
    let fx = Fixture::new().await;

    let (status, body) = fx
        .post(INTRUDER, "/api/v1/catalogs", json!({"name": "denied"}))
        .await;
    assert_forbidden(status, &body, "create_catalog_denied");
    assert_eq!(
        fx.get_status("/api/v1/catalogs/denied").await,
        StatusCode::NOT_FOUND
    );

    fx.grant(&Fixture::metastore_id(), "METASTORE", GRANTEE, &["MANAGE"])
        .await;
    let (status, body) = fx
        .post(GRANTEE, "/api/v1/catalogs", json!({"name": "granted"}))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    fx.own(&Fixture::metastore_id(), "METASTORE", OWNER).await;
    let (status, body) = fx
        .post(OWNER, "/api/v1/catalogs", json!({"name": "owned"}))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
async fn native_schema_create_requires_catalog_manage() {
    let fx = Fixture::new().await;
    fx.native_catalog("granted").await;
    fx.native_catalog("owned").await;
    fx.grant("granted", "CATALOG", GRANTEE, &["MANAGE"]).await;
    fx.own("owned", "CATALOG", OWNER).await;

    let uri = "/api/v1/catalogs/granted/schemas";
    let (status, body) = fx.post(INTRUDER, uri, json!({"name": "denied"})).await;
    assert_forbidden(status, &body, "create_schema_denied");
    let (_, schemas) = fx.send(ADMIN, Method::GET, uri, None).await;
    assert!(!schemas.to_string().contains("denied"), "{schemas}");

    let (status, body) = fx
        .post(
            GRANTEE,
            "/api/v1/catalogs/owned/schemas",
            json!({"name": "x"}),
        )
        .await;
    assert_forbidden(status, &body, "requires_MANAGE_on_CATALOG");

    let (status, body) = fx.post(GRANTEE, uri, json!({"name": "sales"})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, body) = fx
        .post(
            OWNER,
            "/api/v1/catalogs/owned/schemas",
            json!({"name": "sales"}),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
async fn native_schema_table_registration_requires_usage_and_create_table() {
    let fx = Fixture::new().await;
    for catalog in ["granted", "owned"] {
        fx.native_catalog(catalog).await;
        fx.native_schema(catalog, "sales").await;
    }
    fx.register_parents("granted", "sales").await;
    fx.own("owned", "CATALOG", OWNER).await;
    fx.own("owned.sales", "SCHEMA", OWNER).await;

    let uri = "/api/v1/catalogs/granted/schemas/sales/tables";
    let (status, body) = fx.post(INTRUDER, uri, table_body("denied")).await;
    assert_forbidden(status, &body, "create_table_denied");
    assert_eq!(
        fx.get_status(&format!("{uri}/denied")).await,
        StatusCode::NOT_FOUND
    );

    // CREATE_TABLE alone is not enough: UC semantics require parent usage.
    seed_grant(
        &fx.storage(),
        "granted.sales",
        "SCHEMA",
        GRANTEE,
        "CREATE_TABLE",
    )
    .await;
    let (status, body) = fx.post(GRANTEE, uri, table_body("orders")).await;
    assert_forbidden(status, &body, "requires_USE_CATALOG_on_CATALOG");
    fx.grant_usage(GRANTEE, "granted", "sales").await;
    let (status, body) = fx.post(GRANTEE, uri, table_body("orders")).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let (status, body) = fx
        .post(
            OWNER,
            "/api/v1/catalogs/owned/schemas/sales/tables",
            table_body("orders"),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
async fn native_namespace_create_requires_default_catalog_manage() {
    let fx = Fixture::new().await;

    let (status, body) = fx
        .post(INTRUDER, "/api/v1/namespaces", json!({"name": "denied"}))
        .await;
    assert_forbidden(status, &body, "create_namespace_denied");
    assert_eq!(
        fx.get_status("/api/v1/namespaces/denied").await,
        StatusCode::NOT_FOUND
    );

    // A native namespace is a schema of the implicit `default` catalog.
    fx.own("default", "CATALOG", OWNER).await;
    let (status, body) = fx
        .post(OWNER, "/api/v1/namespaces", json!({"name": "owned_ns"}))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    seed_grant(&fx.storage(), "default", "CATALOG", GRANTEE, "MANAGE").await;
    let (status, body) = fx
        .post(GRANTEE, "/api/v1/namespaces", json!({"name": "granted_ns"}))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
async fn native_namespace_delete_requires_schema_manage() {
    let fx = Fixture::new().await;
    for namespace in ["victim_ns", "granted_ns", "owned_ns"] {
        fx.namespace(namespace).await;
    }
    fx.own("default", "CATALOG", ADMIN).await;
    for principal in [GRANTEE, OWNER] {
        seed_grant(
            &fx.storage(),
            "default",
            "CATALOG",
            principal,
            "USE_CATALOG",
        )
        .await;
    }
    fx.grant("default.granted_ns", "SCHEMA", GRANTEE, &["MANAGE"])
        .await;
    fx.own("default.owned_ns", "SCHEMA", OWNER).await;

    let (status, body) = fx
        .send(
            INTRUDER,
            Method::DELETE,
            "/api/v1/namespaces/victim_ns",
            None,
        )
        .await;
    assert_forbidden(status, &body, "delete_namespace_denied");
    assert_eq!(
        fx.get_status("/api/v1/namespaces/victim_ns").await,
        StatusCode::OK
    );

    let (status, body) = fx
        .send(
            GRANTEE,
            Method::DELETE,
            "/api/v1/namespaces/granted_ns",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, body) = fx
        .send(OWNER, Method::DELETE, "/api/v1/namespaces/owned_ns", None)
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
}

#[tokio::test]
async fn native_table_registration_requires_usage_and_create_table() {
    let fx = Fixture::new().await;
    fx.namespace("granted_ns").await;
    fx.namespace("owned_ns").await;
    fx.register_parents("default", "granted_ns").await;
    fx.grant_usage(GRANTEE, "default", "granted_ns").await;
    seed_grant(
        &fx.storage(),
        "default.granted_ns",
        "SCHEMA",
        GRANTEE,
        "CREATE_TABLE",
    )
    .await;
    seed_grant(&fx.storage(), "default", "CATALOG", OWNER, "USE_CATALOG").await;
    fx.own("default.owned_ns", "SCHEMA", OWNER).await;

    let (status, body) = fx
        .post(
            INTRUDER,
            "/api/v1/namespaces/granted_ns/tables",
            table_body("denied"),
        )
        .await;
    assert_forbidden(status, &body, "create_table_denied");
    assert_eq!(
        fx.get_status("/api/v1/namespaces/granted_ns/tables/denied")
            .await,
        StatusCode::NOT_FOUND
    );

    let (status, body) = fx
        .post(
            GRANTEE,
            "/api/v1/namespaces/granted_ns/tables",
            table_body("orders"),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, body) = fx
        .post(
            OWNER,
            "/api/v1/namespaces/owned_ns/tables",
            table_body("orders"),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
async fn native_table_update_requires_table_manage() {
    let fx = Fixture::new().await;
    fx.namespace("sales").await;
    let granted = fx.native_table("sales", "granted_t").await;
    let owned = fx.native_table("sales", "owned_t").await;
    fx.register_parents("default", "sales").await;
    fx.grant_usage(GRANTEE, "default", "sales").await;
    fx.grant_usage(OWNER, "default", "sales").await;
    fx.grant(&granted, "TABLE", GRANTEE, &["MANAGE"]).await;
    fx.own(&owned, "TABLE", OWNER).await;

    let update = json!({"description": "changed"});
    let uri = "/api/v1/namespaces/sales/tables/granted_t";
    let (status, body) = fx
        .send(INTRUDER, Method::PUT, uri, Some(update.clone()))
        .await;
    assert_forbidden(status, &body, "update_table_denied");
    let (_, table) = fx.send(ADMIN, Method::GET, uri, None).await;
    assert_eq!(table["description"], "original");

    let (status, body) = fx
        .send(
            GRANTEE,
            Method::PUT,
            "/api/v1/namespaces/sales/tables/owned_t",
            Some(update.clone()),
        )
        .await;
    assert_forbidden(status, &body, "requires_MANAGE_on_TABLE");

    let (status, body) = fx
        .send(GRANTEE, Method::PUT, uri, Some(update.clone()))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["description"], "changed");
    let (status, body) = fx
        .send(
            OWNER,
            Method::PUT,
            "/api/v1/namespaces/sales/tables/owned_t",
            Some(update),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn native_table_drop_requires_table_manage() {
    let fx = Fixture::new().await;
    fx.namespace("sales").await;
    let granted = fx.native_table("sales", "granted_t").await;
    let owned = fx.native_table("sales", "owned_t").await;
    fx.register_parents("default", "sales").await;
    fx.grant_usage(GRANTEE, "default", "sales").await;
    fx.grant_usage(OWNER, "default", "sales").await;
    fx.grant(&granted, "TABLE", GRANTEE, &["MANAGE"]).await;
    fx.own(&owned, "TABLE", OWNER).await;

    let uri = "/api/v1/namespaces/sales/tables/granted_t";
    let (status, body) = fx.send(INTRUDER, Method::DELETE, uri, None).await;
    assert_forbidden(status, &body, "drop_table_denied");
    assert_eq!(fx.get_status(uri).await, StatusCode::OK);

    // A missing table is authorized at its schema, so a 404 is not an oracle.
    let (status, body) = fx
        .send(
            INTRUDER,
            Method::DELETE,
            "/api/v1/namespaces/sales/tables/missing",
            None,
        )
        .await;
    assert_forbidden(status, &body, "drop_table_denied");

    let (status, body) = fx.send(GRANTEE, Method::DELETE, uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    assert_eq!(fx.get_status(uri).await, StatusCode::NOT_FOUND);
    let (status, body) = fx
        .send(
            OWNER,
            Method::DELETE,
            "/api/v1/namespaces/sales/tables/owned_t",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
}

#[tokio::test]
async fn native_lineage_write_is_metastore_admin_only() {
    let fx = Fixture::new().await;
    let edges = |target: &str| json!({"edges": [{"source_id": "upstream", "target_id": target, "edge_type": "derives_from"}]});

    let (status, body) = fx
        .post(INTRUDER, "/api/v1/lineage/edges", edges("denied_target"))
        .await;
    assert_forbidden(status, &body, "lineage_write_denied");
    assert!(
        fx.storage()
            .head_raw("manifests/lineage.pointer.json")
            .await
            .unwrap()
            .is_none(),
        "a denied lineage write must not initialize or publish lineage"
    );

    fx.grant(&Fixture::metastore_id(), "METASTORE", GRANTEE, &["MANAGE"])
        .await;
    let (status, body) = fx
        .post(GRANTEE, "/api/v1/lineage/edges", edges("granted_target"))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (_, lineage) = fx
        .send(ADMIN, Method::GET, "/api/v1/lineage/granted_target", None)
        .await;
    assert_eq!(
        lineage["upstream"].as_array().unwrap().len(),
        1,
        "{lineage}"
    );
    let (_, lineage) = fx
        .send(ADMIN, Method::GET, "/api/v1/lineage/denied_target", None)
        .await;
    assert_eq!(lineage["upstream"], json!([]), "{lineage}");

    fx.own(&Fixture::metastore_id(), "METASTORE", OWNER).await;
    let (status, body) = fx
        .post(OWNER, "/api/v1/lineage/edges", edges("owned_target"))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

// ---------------------------------------------------------------------------
// Browser URL minting
// ---------------------------------------------------------------------------

#[tokio::test]
async fn browser_url_minting_requires_metastore_select() {
    let fx = Fixture::new().await;
    fx.namespace("sales").await;
    let table_id = fx.native_table("sales", "orders").await;
    let path = CatalogReader::new(fx.storage())
        .get_mintable_paths(CatalogDomain::Catalog)
        .await
        .unwrap()
        .into_iter()
        .find(|path| path.ends_with("/tables.parquet"))
        .expect("tables.parquet is mintable");
    let mint = json!({"domain": "catalog", "paths": [path], "ttl_seconds": 60});

    let (status, body) = fx
        .post(INTRUDER, "/api/v1/browser/urls", mint.clone())
        .await;
    assert_forbidden(status, &body, "browser_url_mint_denied");
    assert!(
        body.get("urls").is_none(),
        "no signed URL on denial: {body}"
    );

    // The artifact holds every table's metadata, so a grant on one table
    // (even its ownership) does not authorize minting it.
    fx.grant(&table_id, "TABLE", GRANTEE, &["SELECT"]).await;
    let (status, body) = fx.post(GRANTEE, "/api/v1/browser/urls", mint.clone()).await;
    assert_forbidden(status, &body, "requires_SELECT_on_METASTORE");

    seed_grant(
        &fx.storage(),
        &Fixture::metastore_id(),
        "METASTORE",
        GRANTEE,
        "SELECT",
    )
    .await;
    let (status, body) = fx.post(GRANTEE, "/api/v1/browser/urls", mint.clone()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["urls"].as_array().unwrap().len(), 1, "{body}");

    fx.own(&Fixture::metastore_id(), "METASTORE", OWNER).await;
    let (status, body) = fx.post(OWNER, "/api/v1/browser/urls", mint).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

// ---------------------------------------------------------------------------
// Control-plane transaction DDL
// ---------------------------------------------------------------------------

#[tokio::test]
async fn catalog_ddl_transactions_require_object_privileges() {
    let fx = Fixture::new().await;
    let path = "/api/v1/transactions/applyCatalogDdl";
    let create = |catalog: &str| {
        ddl(catalog_ddl_operation::Op::CreateCatalog(CreateCatalogOp {
            catalog: catalog.to_string(),
            description: None,
        }))
    };

    assert_eq!(
        fx.protobuf(INTRUDER, path, APPLY_DDL_PROTO, &create("denied"))
            .await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fx.get_status("/api/v1/catalogs/denied").await,
        StatusCode::NOT_FOUND
    );
    fx.grant(&Fixture::metastore_id(), "METASTORE", GRANTEE, &["MANAGE"])
        .await;
    assert_eq!(
        fx.protobuf(GRANTEE, path, APPLY_DDL_PROTO, &create("granted"))
            .await,
        StatusCode::OK
    );
    fx.own(&Fixture::metastore_id(), "METASTORE", OWNER).await;
    assert_eq!(
        fx.protobuf(OWNER, path, APPLY_DDL_PROTO, &create("owned"))
            .await,
        StatusCode::OK
    );

    // Dropping a table needs MANAGE on the table plus parent usage.
    fx.namespace("sales").await;
    let table_id = fx.native_table("sales", "orders").await;
    let drop = ddl(catalog_ddl_operation::Op::DropTable(DropTableOp {
        catalog: "default".to_string(),
        schema: "sales".to_string(),
        table: "orders".to_string(),
    }));
    let user = "user_table_owner";
    seed_principal(&fx.storage(), user).await;
    assert_eq!(
        fx.protobuf(user, path, APPLY_DDL_PROTO, &drop).await,
        StatusCode::FORBIDDEN
    );
    let table_uri = "/api/v1/namespaces/sales/tables/orders";
    assert_eq!(fx.get_status(table_uri).await, StatusCode::OK);
    fx.register_parents("default", "sales").await;
    fx.grant_usage(user, "default", "sales").await;
    fx.own(&table_id, "TABLE", user).await;
    assert_eq!(
        fx.protobuf(user, path, APPLY_DDL_PROTO, &drop).await,
        StatusCode::OK
    );
    assert_eq!(fx.get_status(table_uri).await, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn root_transactions_authorize_catalog_and_metastore_participants() {
    let fx = Fixture::new().await;
    let path = "/api/v1/transactions/commitRootTransaction";
    let schema = CommitRootTransactionRequest {
        mutations: vec![DomainMutation {
            kind: Some(domain_mutation::Kind::Catalog(CatalogDdlOperation {
                op: Some(catalog_ddl_operation::Op::CreateSchema(CreateSchemaOp {
                    catalog: "default".to_string(),
                    schema: "denied".to_string(),
                    description: None,
                })),
            })),
        }],
    };
    assert_eq!(
        fx.protobuf(INTRUDER, path, ROOT_PROTO, &schema).await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fx.get_status("/api/v1/namespaces/denied").await,
        StatusCode::NOT_FOUND
    );

    // A metastore participant (here, a grant) is refused before the service
    // claims an idempotency key, even though the service does not yet
    // implement metastore participants.
    let grant = CommitRootTransactionRequest {
        mutations: vec![DomainMutation {
            kind: Some(domain_mutation::Kind::Metastore(MetastoreMutation {
                op: Some(metastore_mutation::Op::Grant(GrantMutation::default())),
            })),
        }],
    };
    assert_eq!(
        fx.protobuf(INTRUDER, path, ROOT_PROTO, &grant).await,
        StatusCode::FORBIDDEN
    );
    assert_ne!(
        fx.protobuf(ADMIN, path, ROOT_PROTO, &grant).await,
        StatusCode::FORBIDDEN
    );
}

// ---------------------------------------------------------------------------
// Unity Catalog facade
// ---------------------------------------------------------------------------

#[tokio::test]
async fn uc_catalog_create_is_metastore_admin_only() {
    let fx = Fixture::new().await;
    let uri = format!("{UC}/catalogs");

    let (status, body) = fx.post(INTRUDER, &uri, json!({"name": "denied"})).await;
    assert_forbidden(status, &body, "create_catalog_denied");
    assert_eq!(
        fx.get_status(&format!("{uri}/denied")).await,
        StatusCode::NOT_FOUND
    );

    fx.grant(&Fixture::metastore_id(), "METASTORE", GRANTEE, &["MANAGE"])
        .await;
    let (status, body) = fx.post(GRANTEE, &uri, json!({"name": "granted"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    fx.own(&Fixture::metastore_id(), "METASTORE", OWNER).await;
    let (status, body) = fx.post(OWNER, &uri, json!({"name": "owned"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn uc_catalog_update_and_delete_require_catalog_manage() {
    let fx = Fixture::new().await;
    for catalog in ["granted", "owned"] {
        let (status, body) = fx
            .post(ADMIN, &format!("{UC}/catalogs"), json!({"name": catalog}))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    fx.grant("granted", "CATALOG", GRANTEE, &["MANAGE"]).await;
    fx.own("owned", "CATALOG", OWNER).await;
    let patch = json!({"comment": "changed"});

    let granted = format!("{UC}/catalogs/granted");
    let (status, body) = fx
        .send(INTRUDER, Method::PATCH, &granted, Some(patch.clone()))
        .await;
    assert_forbidden(status, &body, "update_catalog_denied");
    let (status, body) = fx.send(INTRUDER, Method::DELETE, &granted, None).await;
    assert_forbidden(status, &body, "delete_catalog_denied");
    let (_, catalog) = fx.send(ADMIN, Method::GET, &granted, None).await;
    assert_eq!(catalog["comment"], Value::Null, "{catalog}");

    for (principal, catalog) in [(GRANTEE, "granted"), (OWNER, "owned")] {
        let uri = format!("{UC}/catalogs/{catalog}");
        let (status, body) = fx
            .send(principal, Method::PATCH, &uri, Some(patch.clone()))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["comment"], "changed");
        let (status, body) = fx.send(principal, Method::DELETE, &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(fx.get_status(&uri).await, StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn uc_schema_create_requires_catalog_manage() {
    let fx = Fixture::new().await;
    for catalog in ["granted", "owned"] {
        let (status, body) = fx
            .post(ADMIN, &format!("{UC}/catalogs"), json!({"name": catalog}))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    fx.grant("granted", "CATALOG", GRANTEE, &["USE_CATALOG"])
        .await;
    fx.own("owned", "CATALOG", OWNER).await;
    let uri = format!("{UC}/schemas");

    let (status, body) = fx
        .post(
            INTRUDER,
            &uri,
            json!({"name": "denied", "catalog_name": "granted"}),
        )
        .await;
    assert_forbidden(status, &body, "create_schema_denied");
    assert_eq!(
        fx.get_status(&format!("{uri}/granted.denied")).await,
        StatusCode::NOT_FOUND
    );

    // USE_CATALOG alone does not authorize schema creation.
    let (status, body) = fx
        .post(
            GRANTEE,
            &uri,
            json!({"name": "sales", "catalog_name": "granted"}),
        )
        .await;
    assert_forbidden(status, &body, "requires_MANAGE_on_CATALOG");
    seed_grant(&fx.storage(), "granted", "CATALOG", GRANTEE, "MANAGE").await;
    let (status, body) = fx
        .post(
            GRANTEE,
            &uri,
            json!({"name": "sales", "catalog_name": "granted"}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = fx
        .post(
            OWNER,
            &uri,
            json!({"name": "sales", "catalog_name": "owned"}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn uc_schema_update_and_delete_require_schema_manage() {
    let fx = Fixture::new().await;
    for catalog in ["granted", "owned"] {
        let (status, body) = fx
            .post(ADMIN, &format!("{UC}/catalogs"), json!({"name": catalog}))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = fx
            .post(
                ADMIN,
                &format!("{UC}/schemas"),
                json!({"name": "sales", "catalog_name": catalog}),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    fx.grant("granted", "CATALOG", GRANTEE, &["USE_CATALOG"])
        .await;
    fx.grant("granted.sales", "SCHEMA", GRANTEE, &["MANAGE"])
        .await;
    fx.grant("owned", "CATALOG", OWNER, &["USE_CATALOG"]).await;
    fx.own("owned.sales", "SCHEMA", OWNER).await;
    let patch = json!({"comment": "changed"});

    let granted = format!("{UC}/schemas/granted.sales");
    let (status, body) = fx
        .send(INTRUDER, Method::PATCH, &granted, Some(patch.clone()))
        .await;
    assert_forbidden(status, &body, "update_schema_denied");
    let (status, body) = fx.send(INTRUDER, Method::DELETE, &granted, None).await;
    assert_forbidden(status, &body, "delete_schema_denied");
    assert_eq!(fx.get_status(&granted).await, StatusCode::OK);

    for (principal, catalog) in [(GRANTEE, "granted"), (OWNER, "owned")] {
        let uri = format!("{UC}/schemas/{catalog}.sales");
        let (status, body) = fx
            .send(principal, Method::PATCH, &uri, Some(patch.clone()))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = fx.send(principal, Method::DELETE, &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(fx.get_status(&uri).await, StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn uc_table_create_requires_usage_and_create_table() {
    let fx = Fixture::new().await;
    for catalog in ["granted", "owned"] {
        let (status, body) = fx
            .post(ADMIN, &format!("{UC}/catalogs"), json!({"name": catalog}))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = fx
            .post(
                ADMIN,
                &format!("{UC}/schemas"),
                json!({"name": "sales", "catalog_name": catalog}),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    fx.register_parents("granted", "sales").await;
    fx.own("owned", "CATALOG", OWNER).await;
    fx.own("owned.sales", "SCHEMA", OWNER).await;
    let uri = format!("{UC}/tables");

    let (status, body) = fx
        .post(INTRUDER, &uri, uc_table_body("granted", "sales", "denied"))
        .await;
    assert_forbidden(status, &body, "create_table_denied");
    assert_eq!(
        fx.get_status(&format!("{uri}/granted.sales.denied")).await,
        StatusCode::NOT_FOUND
    );

    seed_grant(
        &fx.storage(),
        "granted.sales",
        "SCHEMA",
        GRANTEE,
        "CREATE_TABLE",
    )
    .await;
    let (status, body) = fx
        .post(GRANTEE, &uri, uc_table_body("granted", "sales", "orders"))
        .await;
    assert_forbidden(status, &body, "requires_USE_CATALOG_on_CATALOG");
    fx.grant_usage(GRANTEE, "granted", "sales").await;
    let (status, body) = fx
        .post(GRANTEE, &uri, uc_table_body("granted", "sales", "orders"))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = fx
        .post(OWNER, &uri, uc_table_body("owned", "sales", "orders"))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn uc_table_delete_requires_table_manage() {
    let fx = Fixture::new().await;
    let (status, body) = fx
        .post(ADMIN, &format!("{UC}/catalogs"), json!({"name": "main"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = fx
        .post(
            ADMIN,
            &format!("{UC}/schemas"),
            json!({"name": "sales", "catalog_name": "main"}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let granted = fx.uc_table("main", "sales", "granted_t").await;
    let owned = fx.uc_table("main", "sales", "owned_t").await;
    fx.register_parents("main", "sales").await;
    fx.grant_usage(GRANTEE, "main", "sales").await;
    fx.grant_usage(OWNER, "main", "sales").await;
    fx.grant(&granted, "TABLE", GRANTEE, &["MANAGE"]).await;
    fx.own(&owned, "TABLE", OWNER).await;

    let uri = format!("{UC}/tables/main.sales.granted_t");
    let (status, body) = fx.send(INTRUDER, Method::DELETE, &uri, None).await;
    assert_forbidden(status, &body, "delete_table_denied");
    assert_eq!(fx.get_status(&uri).await, StatusCode::OK);
    let (status, body) = fx
        .send(
            GRANTEE,
            Method::DELETE,
            &format!("{UC}/tables/main.sales.owned_t"),
            None,
        )
        .await;
    assert_forbidden(status, &body, "requires_MANAGE_on_TABLE");

    let (status, body) = fx.send(GRANTEE, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(fx.get_status(&uri).await, StatusCode::NOT_FOUND);
    let owned_uri = format!("{UC}/tables/main.sales.owned_t");
    let (status, body) = fx.send(OWNER, Method::DELETE, &owned_uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(fx.get_status(&owned_uri).await, StatusCode::NOT_FOUND);
}

// ---------------------------------------------------------------------------
// Signed workspace tokens
// ---------------------------------------------------------------------------

const JWT_SECRET: &str = "catalog-object-authz-secret";
const JWT_ISSUER: &str = "https://issuer.test";
const JWT_AUDIENCE: &str = "arco-api";

fn signed_router(backend: Arc<dyn StorageBackend>) -> Router {
    let mut config = Config {
        debug: false,
        posture: Posture::Private,
        jwt: JwtConfig {
            hs256_secret: Some(JWT_SECRET.to_string()),
            issuer: Some(JWT_ISSUER.to_string()),
            audience: Some(JWT_AUDIENCE.to_string()),
            ..JwtConfig::default()
        },
        ..Config::default()
    };
    config.unity_catalog.enabled = true;
    ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .build()
        .test_router()
}

fn workspace_token(principal: &str) -> String {
    let exp = SystemTime::now()
        .checked_add(Duration::from_secs(3600))
        .unwrap()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &json!({
            "tenant": TENANT,
            "workspace": WORKSPACE,
            "sub": principal,
            "iss": JWT_ISSUER,
            "aud": JWT_AUDIENCE,
            "exp": exp,
        }),
        &jsonwebtoken::EncodingKey::from_secret(JWT_SECRET.as_bytes()),
    )
    .unwrap()
}

async fn signed(
    router: &Router,
    principal: &str,
    method: Method,
    uri: &str,
    body: Value,
) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header(
            header::AUTHORIZATION,
            format!("Bearer {}", workspace_token(principal)),
        )
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    read(router.clone().oneshot(request).await.unwrap()).await
}

/// A valid signed workspace token authenticates, but authentication alone no
/// longer authorizes catalog DDL on either surface.
#[tokio::test]
async fn valid_workspace_token_without_grants_is_denied_on_both_surfaces() {
    let fx = Fixture::new().await;
    fx.namespace("sales").await;
    let router = signed_router(Arc::clone(&fx.backend));

    let (status, body) = signed(
        &router,
        INTRUDER,
        Method::POST,
        "/api/v1/namespaces/sales/tables",
        table_body("denied"),
    )
    .await;
    assert_forbidden(status, &body, "create_table_denied");
    let (status, body) = signed(
        &router,
        INTRUDER,
        Method::POST,
        &format!("{UC}/catalogs"),
        json!({"name": "denied"}),
    )
    .await;
    assert_forbidden(status, &body, "create_catalog_denied");

    let (status, body) = signed(
        &router,
        ADMIN,
        Method::POST,
        "/api/v1/namespaces/sales/tables",
        table_body("orders"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}
