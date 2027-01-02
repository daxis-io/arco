//! Table object authorization on the native `/api/v1` routes (ADR-045 sections
//! 3.6, 10 and 10.3).
//!
//! The router is the deployed composition over one shared storage backend, so
//! its catalog permission source recompiles grants from the same metastore
//! ledger these tests seed. Tables are created through the native API as a
//! metastore administrator, which is also the admin path under test.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking.
#![allow(clippy::expect_used)]
#![allow(clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::sync::Arc;

use arco_api::server::ServerBuilder;
use arco_catalog::metastore::events::{
    CatalogObjectRecord, GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation,
    PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_core::storage::MemoryBackend;
use arco_core::{ControlPlaneScope, ScopedStorage};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use tower::ServiceExt;

const TENANT: &str = "tenant1";
const WORKSPACE: &str = "workspace1";
const ADMIN: &str = "user_admin";
const READER: &str = "user_reader";

async fn append(storage: &ScopedStorage, event_id: &str, mutation: MetastoreMutation) {
    let scope = ControlPlaneScope::workspace_alias(storage.tenant_id(), storage.workspace_id())
        .expect("scope");
    let ledger = MetastoreLedger::new(storage.clone()).expect("ledger");
    let sequence = ledger
        .latest_watermark()
        .await
        .expect("watermark")
        .map_or(1, |watermark| watermark.sequence + 1);
    let event = MetastoreEvent::new_scoped(&scope, event_id, sequence, mutation);
    ledger.append_event(&event).await.expect("append event");
}

async fn seed_principal(storage: &ScopedStorage, principal: &str) {
    append(
        storage,
        &format!("principal_{principal}"),
        MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: principal.to_string(),
            name: principal.to_string(),
            principal_kind: PrincipalKind::User,
            owner: principal.to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        }),
    )
    .await;
}

async fn seed_securable(storage: &ScopedStorage, object_id: &str, object_type: &str) {
    append(
        storage,
        &format!("securable_{object_type}_{object_id}"),
        MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
            object_id: object_id.to_string(),
            object_type: object_type.to_string(),
            qualified_name: object_id.to_string(),
            owner: ADMIN.to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        }),
    )
    .await;
}

fn grant_record(
    object_id: &str,
    object_type: &str,
    principal: &str,
    privilege: &str,
    lifecycle_state: LifecycleState,
) -> GrantRecord {
    GrantRecord {
        grant_id: format!("grant_{principal}_{object_type}_{object_id}_{privilege}"),
        object_id: object_id.to_string(),
        object_type: object_type.to_string(),
        principal_id: principal.to_string(),
        privilege: privilege.to_string(),
        owner: "fixture".to_string(),
        lifecycle_state,
        updated_at_ms: 1,
        properties: BTreeMap::new(),
        identity_cut: None,
    }
}

async fn grant(
    storage: &ScopedStorage,
    object_id: &str,
    object_type: &str,
    principal: &str,
    privilege: &str,
) {
    append(
        storage,
        &format!("grant_{principal}_{object_type}_{object_id}_{privilege}"),
        MetastoreMutation::GrantUpserted(grant_record(
            object_id,
            object_type,
            principal,
            privilege,
            LifecycleState::Active,
        )),
    )
    .await;
}

async fn revoke(
    storage: &ScopedStorage,
    object_id: &str,
    object_type: &str,
    principal: &str,
    privilege: &str,
) {
    append(
        storage,
        &format!("revoke_{principal}_{object_type}_{object_id}_{privilege}"),
        MetastoreMutation::GrantUpserted(grant_record(
            object_id,
            object_type,
            principal,
            privilege,
            LifecycleState::Deleted,
        )),
    )
    .await;
}

/// Registers the scope's principals.
/// `ADMIN` administers the metastore; the namespace `sales` is the schema
/// `default.sales` of the implicit native catalog.
async fn seed_scope(backend: &Arc<MemoryBackend>, tenant: &str) -> ScopedStorage {
    let storage = ScopedStorage::new(backend.clone(), tenant, WORKSPACE).expect("storage");
    seed_principal(&storage, ADMIN).await;
    seed_principal(&storage, READER).await;
    let scope = ControlPlaneScope::workspace_alias(tenant, WORKSPACE).expect("scope");
    grant(&storage, scope.metastore_id(), "METASTORE", ADMIN, "MANAGE").await;
    storage
}

fn router(backend: &Arc<MemoryBackend>) -> Router {
    ServerBuilder::new()
        .debug(true)
        .storage_backend(backend.clone())
        .build()
        .test_router()
}

async fn send(
    app: &Router,
    method: &str,
    uri: &str,
    tenant: &str,
    user: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let body = body.map_or_else(Body::empty, |value| Body::from(value.to_string()));
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .header("X-Tenant-Id", tenant)
        .header("X-Workspace-Id", WORKSPACE);
    if let Some(user) = user {
        builder = builder.header("X-User-Id", user);
    }
    let request = builder.body(body).expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, value)
}

/// Creates namespace `sales` with tables `orders` and `returns` as the admin,
/// registers them as securables so grants on them compile, and returns
/// the two table IDs.
async fn create_sales(app: &Router, storage: &ScopedStorage, tenant: &str) -> (String, String) {
    let (status, body) = send(
        app,
        "POST",
        "/api/v1/namespaces",
        tenant,
        Some(ADMIN),
        Some(json!({ "name": "sales" })),
    )
    .await;
    assert!(status.is_success(), "namespace create: {status} {body}");
    for (name, object_type) in [("default", "CATALOG"), ("default.sales", "SCHEMA")] {
        let id = arco_test_utils::object_id(storage, name).await;
        seed_securable(storage, &id, object_type).await;
    }
    let mut ids = Vec::new();
    for name in ["orders", "returns"] {
        let (status, body) = send(
            app,
            "POST",
            "/api/v1/namespaces/sales/tables",
            tenant,
            Some(ADMIN),
            Some(json!({
                "name": name,
                "format": "delta",
                "columns": [{ "name": "id", "data_type": "LONG", "nullable": false }],
            })),
        )
        .await;
        assert!(status.is_success(), "table create: {status} {body}");
        let id = body
            .get("id")
            .and_then(Value::as_str)
            .expect("table id")
            .to_string();
        seed_securable(storage, &id, "TABLE").await;
        ids.push(id);
    }
    let pair: [String; 2] = ids.try_into().expect("two tables seeded");
    pair.into()
}

async fn grant_usage(storage: &ScopedStorage, principal: &str) {
    let catalog = arco_test_utils::object_id(storage, "default").await;
    let schema = arco_test_utils::object_id(storage, "default.sales").await;
    grant_usage_on(storage, principal, &catalog, &schema).await;
}

async fn grant_usage_on(storage: &ScopedStorage, principal: &str, catalog: &str, schema: &str) {
    grant(storage, catalog, "CATALOG", principal, "USE_CATALOG").await;
    grant(storage, schema, "SCHEMA", principal, "USE_SCHEMA").await;
}

fn names(list: &Value) -> Vec<String> {
    list["tables"]
        .as_array()
        .expect("tables")
        .iter()
        .filter_map(|table| table["name"].as_str().map(str::to_string))
        .collect()
}

#[tokio::test]
async fn native_read_needs_usage_and_a_table_grant_and_hides_otherwise() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = seed_scope(&backend, TENANT).await;
    let app = router(&backend);
    let (orders, _returns) = create_sales(&app, &storage, TENANT).await;

    grant(&storage, &orders, "TABLE", READER, "SELECT").await;
    let (hidden_status, hidden) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables/orders",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!(hidden_status, StatusCode::NOT_FOUND, "{hidden}");

    let (missing_status, missing) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables/absent",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!(missing_status, StatusCode::NOT_FOUND, "{missing}");
    assert_eq!(
        hidden.to_string().replace("orders", "NAME"),
        missing.to_string().replace("absent", "NAME"),
        "a hidden table must be indistinguishable from a missing one"
    );

    grant_usage(&storage, READER).await;
    let (status, body) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables/orders",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["name"], "orders");
}

#[tokio::test]
async fn native_list_hides_an_unusable_namespace_and_filters_each_table() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = seed_scope(&backend, TENANT).await;
    let app = router(&backend);
    let (orders, _returns) = create_sales(&app, &storage, TENANT).await;

    let (status, _) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "no usage hides the namespace"
    );

    grant_usage(&storage, READER).await;
    grant(&storage, &orders, "TABLE", READER, "SELECT").await;
    let (status, body) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(names(&body), vec!["orders".to_string()]);
}

#[tokio::test]
async fn native_register_without_create_table_leaves_no_durable_effect() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = seed_scope(&backend, TENANT).await;
    let app = router(&backend);
    let _ = create_sales(&app, &storage, TENANT).await;
    let create = json!({
        "name": "staged",
        "format": "delta",
        "columns": [{ "name": "id", "data_type": "LONG", "nullable": false }],
    });

    grant_usage(&storage, READER).await;
    let (status, body) = send(
        &app,
        "POST",
        "/api/v1/namespaces/sales/tables",
        TENANT,
        Some(READER),
        Some(create.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    let (status, _) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables/staged",
        TENANT,
        Some(ADMIN),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "a denied register must create nothing"
    );

    let schema = arco_test_utils::object_id(&storage, "default.sales").await;
    grant(&storage, &schema, "SCHEMA", READER, "CREATE_TABLE").await;
    let (status, body) = send(
        &app,
        "POST",
        "/api/v1/namespaces/sales/tables",
        TENANT,
        Some(READER),
        Some(create),
    )
    .await;
    assert!(status.is_success(), "authorized register: {status} {body}");
}

#[tokio::test]
async fn native_drop_needs_table_manage_and_a_denied_drop_keeps_the_table() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = seed_scope(&backend, TENANT).await;
    let app = router(&backend);
    let (orders, _returns) = create_sales(&app, &storage, TENANT).await;

    grant_usage(&storage, READER).await;
    grant(&storage, &orders, "TABLE", READER, "SELECT").await;
    let (status, body) = send(
        &app,
        "DELETE",
        "/api/v1/namespaces/sales/tables/orders",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let absent = send(
        &app,
        "DELETE",
        "/api/v1/namespaces/sales/tables/absent",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!((status, body), absent);

    let (status, _) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables/orders",
        TENANT,
        Some(ADMIN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "a denied drop must leave the table");

    grant(&storage, &orders, "TABLE", READER, "MANAGE").await;
    let (status, body) = send(
        &app,
        "DELETE",
        "/api/v1/namespaces/sales/tables/orders",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert!(status.is_success(), "owner drop: {status} {body}");
}

#[tokio::test]
async fn native_catalog_scoped_table_read_is_authorized_the_same_way() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = seed_scope(&backend, TENANT).await;
    let app = router(&backend);
    let (_orders, _returns) = create_sales(&app, &storage, TENANT).await;

    let (status, _) = send(
        &app,
        "GET",
        "/api/v1/catalogs/default/schemas/sales/tables/orders",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn native_table_reads_deny_a_request_without_a_principal() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = seed_scope(&backend, TENANT).await;
    let app = router(&backend);
    let _ = create_sales(&app, &storage, TENANT).await;

    let (status, _) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables/orders",
        TENANT,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn native_revoke_is_re_evaluated_on_the_next_lookup_and_listing() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = seed_scope(&backend, TENANT).await;
    let app = router(&backend);
    let (orders, returns) = create_sales(&app, &storage, TENANT).await;

    grant_usage(&storage, READER).await;
    grant(&storage, &orders, "TABLE", READER, "SELECT").await;
    grant(&storage, &returns, "TABLE", READER, "SELECT").await;
    let (status, _) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables/returns",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    revoke(&storage, &returns, "TABLE", READER, "SELECT").await;

    let (status, _) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables/returns",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "the revoked lookup is hidden"
    );
    let (status, body) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(names(&body), vec!["orders".to_string()]);
}

#[tokio::test]
async fn native_another_tenant_with_the_same_name_stays_isolated() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = seed_scope(&backend, TENANT).await;
    let other = seed_scope(&backend, "tenant2").await;
    let app = router(&backend);
    let _ = create_sales(&app, &storage, TENANT).await;
    let (other_orders, _other_returns) = create_sales(&app, &other, "tenant2").await;

    grant_usage(&other, READER).await;
    grant(&other, &other_orders, "TABLE", READER, "SELECT").await;

    let (status, body) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables/orders",
        "tenant2",
        Some(READER),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, _) = send(
        &app,
        "GET",
        "/api/v1/namespaces/sales/tables/orders",
        TENANT,
        Some(READER),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "grants in another tenant must not reveal this tenant's table"
    );
}

#[path = "support/native_table_read_io.rs"]
mod native_table_read_io;
